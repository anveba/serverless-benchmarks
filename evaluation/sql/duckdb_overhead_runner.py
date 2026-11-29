"""Identical diagnostic SQL execution core for EC2 and Lambda; no deployment code."""
from datetime import date
from decimal import Decimal
import importlib.util
import json
import os
import resource
from pathlib import Path
import tempfile
import time


# Fixed synthetic controls; no external input, files, or user-provided SQL.
CONTROL_SQL = {
    'expr_mod32': 'SELECT sum(i % 32) FROM diagnostic_input',
    'expr_mask31': 'SELECT sum(i & 31) FROM diagnostic_input',
    'expr_mod97': 'SELECT sum(i % 97) FROM diagnostic_input',
    'expr_mul97': 'SELECT sum(i - (((i * 11335171421) >> 40) * 97)) FROM diagnostic_input',
    'cpu_scan': 'SELECT sum((i % 97) * (i % 89)) FROM diagnostic_input',
    'cpu_group': 'SELECT i % 32 AS bucket, count(*), sum(i % 997) FROM diagnostic_input GROUP BY 1 ORDER BY 1',
}
# Only referenced columns are materialized, keeping SF1 preparation within the fixed budget.
MATERIALIZED_COLUMNS={
    'q6':{'lineitem':('l_extendedprice','l_discount','l_shipdate','l_quantity')},
    'q3':{'customer':('c_custkey','c_mktsegment'),
          'orders':('o_orderkey','o_custkey','o_orderdate','o_shippriority'),
          'lineitem':('l_orderkey','l_extendedprice','l_discount','l_shipdate')},
    'q12':{'orders':('o_orderkey','o_orderpriority'),
           'lineitem':('l_orderkey','l_shipmode','l_commitdate','l_receiptdate','l_shipdate')},
}

STAGE_NAMES = ('import_s','open_s','extension_s','credentials_s','setup_s',
               'instrumentation_setup_s','sql_fetch_s','instrumentation_collect_s',
               'result_conversion_and_json_s','close_s','handler_s')


def queries():
    path = Path(__file__).with_name('queries.py')
    if not path.exists():
        path = Path(__file__).resolve().parents[2] / 'benchmarks/700.analytics/710.sql-query/python/queries.py'
    spec = importlib.util.spec_from_file_location('diagnostic_queries', path)
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def json_value(value):
    if isinstance(value, Decimal): return float(value)
    if isinstance(value, date): return value.isoformat()
    return value


def cgroup_cpu():
    try:
        lines=Path('/sys/fs/cgroup/cpu.stat').read_text().splitlines()
        return {key:int(value) for key,value in (line.split() for line in lines)}
    except (OSError,ValueError):return None


def execute(event, manifest):
    started = time.perf_counter()
    query = event.get('query')
    profile = event.get('profile', False)
    if type(profile) is not bool: raise ValueError('profile must be boolean')
    if query == 'noop':
        return {'query': query, 'result': {'ok': True},
                'measurement': {'handler_s': time.perf_counter() - started}}
    if query == 'minimal':
        if event.get('mode') != 'memory' or event.get('profile',False) or type(event.get('threads',1)) is not int or event.get('threads',1) != 1:
            raise ValueError('Minimal control requires memory mode, profiling off and one thread')
        times = {key:0. for key in STAGE_NAMES}; times['handler_s'] = time.perf_counter()-started
        return {'query':query,'result':{'queries':{query:[[1]]}},'measurement':times,'io':None,
                'configuration':{'duckdb':None,'threads':1,'memory_limit':None,'profile':False,
                                 'mode':'memory','fresh_connection':False,'external_file_cache':False}}
    synthetic = query in CONTROL_SQL
    sql = None if synthetic else queries()
    if not synthetic and query not in sql.QUERIES: raise ValueError('Unknown fixed query')
    mode = event.get('mode', 's3')
    if mode not in (('memory',) if synthetic else ('s3','local','materialized')): raise ValueError('Invalid mode for fixed query')
    if mode=='materialized' and query not in MATERIALIZED_COLUMNS:raise ValueError('Unsupported materialized query')
    threads = event.get('threads', 2)
    if type(threads) is not int or threads not in (1, 2): raise ValueError('Use one or two DuckDB threads')
    import duckdb
    if duckdb.__version__ != '2.0.0': raise ValueError('Diagnostic requires DuckDB 2.0.0')
    import_done = time.perf_counter()
    times = {'import_s': import_done - started}
    with tempfile.TemporaryDirectory(prefix='sebs-duckdb-diagnostic-') as work:
        begin = time.perf_counter()
        options = {'threads': threads, 'memory_limit': '1536MB', 'home_directory': work,
                   'temp_directory': work, 'enable_external_file_cache': False,
                   'autoinstall_known_extensions': False, 'autoload_known_extensions': False}
        extension_dir = os.environ.get('SEBS_DIAGNOSTIC_EXTENSION_DIR')
        if extension_dir: options['extension_directory'] = extension_dir
        con = duckdb.connect(config=options)
        times['open_s'] = time.perf_counter() - begin
        try:
            cpu_before = resource.getrusage(resource.RUSAGE_SELF)
            begin = time.perf_counter()
            if mode == 's3': con.execute('LOAD httpfs')
            times['extension_s'] = time.perf_counter() - begin
            cpu_after = resource.getrusage(resource.RUSAGE_SELF)
            times['extension_user_cpu_s'] = cpu_after.ru_utime - cpu_before.ru_utime
            times['extension_system_cpu_s'] = cpu_after.ru_stime - cpu_before.ru_stime
            begin = time.perf_counter()
            if mode == 's3':
                import boto3
                credentials = boto3.Session().get_credentials()
                if credentials is None: raise RuntimeError('No AWS runtime credentials')
                frozen = credentials.get_frozen_credentials()
                secret = ('CREATE SECRET diagnostic (TYPE s3, KEY_ID ' + literal(frozen.access_key)
                          + ', SECRET ' + literal(frozen.secret_key)
                          + ', REGION ' + literal(manifest['region']))
                if frozen.token: secret += ', SESSION_TOKEN ' + literal(frozen.token)
                try: con.execute(secret + ')')
                except Exception: raise RuntimeError('Storage credential setup failed') from None
            times['credentials_s'] = time.perf_counter() - begin
            begin = time.perf_counter()
            if synthetic:
                count = 10000000 if query == 'cpu_group' else 20000000
                con.execute('CREATE TABLE diagnostic_input AS SELECT i FROM range(' + str(count) + ') t(i)')
            for table in (() if synthetic else sql.TABLES[query]):
                files = [f for f in manifest['files'] if f['table'] == table]
                paths = ([f['path'] for f in files] if mode in ('local','materialized')
                         else ['s3://' + manifest['bucket'] + '/' + f['key'] for f in files])
                if not paths: raise ValueError('Missing required table files')
                expression='read_parquet(['+','.join(literal(p) for p in paths)+'])'
                if mode=='materialized':
                    columns=','.join(MATERIALIZED_COLUMNS[query][table])
                    con.execute('CREATE TABLE '+table+' AS SELECT '+columns+' FROM '+expression)
                else:con.execute('CREATE VIEW '+table+' AS SELECT * FROM '+expression)
            times['setup_s'] = time.perf_counter() - begin
            if mode=='materialized' and any(p.stat().st_size for p in Path(work).rglob('*') if p.is_file()):
                raise RuntimeError('Materialized preparation spilled; no benchmark SQL submitted')
            begin = time.perf_counter()
            profile_path = Path(work) / 'profile.json'
            if profile:
                if mode=='s3':con.execute("CALL enable_logging('HTTP')")
                con.execute("SET enable_profiling='json'")
                con.execute('SET profiling_output=' + literal(profile_path))
            times['instrumentation_setup_s'] = time.perf_counter() - begin
            group_before = cgroup_cpu()
            cpu_before = resource.getrusage(resource.RUSAGE_SELF)
            begin = time.perf_counter()
            rows = con.execute(CONTROL_SQL[query] if synthetic else sql.QUERIES[query]).fetchall()
            times['sql_fetch_s'] = time.perf_counter() - begin
            cpu_after = resource.getrusage(resource.RUSAGE_SELF)
            group_after = cgroup_cpu()
            sql_cgroup = ({k:group_after[k]-value for k,value in group_before.items() if k in group_after}
                          if group_before is not None and group_after is not None else None)
            times['sql_user_cpu_s'] = cpu_after.ru_utime - cpu_before.ru_utime
            times['sql_system_cpu_s'] = cpu_after.ru_stime - cpu_before.ru_stime
            sql_resources = {name: getattr(cpu_after, field) - getattr(cpu_before, field) for name,field in (
                ('input_blocks','ru_inblock'),('output_blocks','ru_oublock'),('major_faults','ru_majflt'),
                ('voluntary_switches','ru_nvcsw'),('involuntary_switches','ru_nivcsw'))}
            begin = time.perf_counter()
            io = None
            if profile:
                full_profile = json.loads(profile_path.read_text())
                if mode=='materialized' and full_profile.get('system',{}).get('peak_temp_dir_size',0)>0:
                    raise RuntimeError('Materialized query reported spill; preserve failed attempt')
                con.execute('PRAGMA disable_profiling')
                requests = (dict(con.execute("SELECT request.type, count(*) FROM duckdb_logs_parsed('HTTP') GROUP BY 1").fetchall()) if mode=='s3' else {})
                io = {'profile_io': full_profile.get('io'), 'http_requests': requests}
                if mode in ('local','memory','materialized'):io['operator_profile']=full_profile
            if mode=='materialized' and any(p.stat().st_size for p in Path(work).rglob('*') if p.is_file() and p!=profile_path):
                raise RuntimeError('Materialized query spilled; preserve failed attempt')
            times['instrumentation_collect_s'] = time.perf_counter() - begin
            begin = time.perf_counter()
            result = {'queries': {query: [[json_value(v) for v in row] for row in rows]}}
            json.dumps(result)
            times['result_conversion_and_json_s'] = time.perf_counter() - begin
        finally:
            begin = time.perf_counter(); con.close()
            times['close_s'] = time.perf_counter() - begin
    times['handler_s'] = time.perf_counter() - started
    return {'query': query, 'result': result, 'measurement': times, 'io': io, 'sql_resources': sql_resources, 'sql_cgroup':sql_cgroup,
            'configuration': {'duckdb': duckdb.__version__, 'threads': threads, 'memory_limit': '1536MB',
                              'profile': profile, 'mode': mode, 'fresh_connection': True,
                              'external_file_cache': False}}
