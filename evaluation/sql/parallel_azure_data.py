"""Reconstruct original SF10 files locally and compare saved S3 object identities."""
import argparse
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import time

ROOT = Path(__file__).resolve().parents[2]


def etag(path, original, chunk_bytes=8*1024*1024):
    expected=original.strip('"')
    hashes=[];whole=hashlib.md5();sha=hashlib.sha256()
    with Path(path).open('rb') as stream:
        while True:
            block=stream.read(chunk_bytes)
            if not block:break
            hashes.append(hashlib.md5(block).digest());whole.update(block);sha.update(block)
    value=(hashlib.md5(b''.join(hashes)).hexdigest()+'-'+str(len(hashes))) if '-' in expected else whole.hexdigest()
    return value,sha.hexdigest()


def restore(folder, root=ROOT):
    import duckdb
    if duckdb.__version__!='2.0.0':raise ValueError('Use measured DuckDB 2.0.0 before generating any data')
    root=Path(root);folder=Path(folder);folder.mkdir(parents=True,exist_ok=True)
    status=folder/'reconstruction.json'
    if status.exists():raise ValueError('Reconstruction already recorded; inspect saved report instead of regenerating')
    plan=json.loads((root/'results/sql-parallel-aws-ec2-scale/plan.json').read_text())
    generator=root/'benchmarks/700.analytics/710.sql-query/input.py'
    spec=importlib.util.spec_from_file_location('sebs_azure_frozen_generator',generator)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    if module.SIZES['large']!={'scale_factor':10,'file_size':'64MB','row_group_size':122880}:
        raise ValueError('Generator parameters differ from measured SF10')
    state={'state':'generating','started_at':datetime.now(timezone.utc).isoformat(),
           'duckdb':'2.0.0','generator_sha256':hashlib.sha256(generator.read_bytes()).hexdigest(),
           'benchmark_queries_submitted':0,'cloud_calls':0}
    def save():
        tmp=status.with_suffix('.tmp');tmp.write_text(json.dumps(state,indent=2)+'\n');tmp.replace(status)
    save();begin=time.perf_counter()
    try:
        print('Generating/reusing SF10 with the original SeBS generator; no cloud access.',flush=True)
        files=module._parquet_files('large',module.SIZES['large'])
        expected={(r['table'],Path(r['key']).name):r for r in plan['input_objects']}
        actual={(table,p.name):p for table,paths in files.items() for p in paths}
        records=[]
        for identity,path in actual.items():
            old=expected.get(identity)
            if old is None:
                records.append({'table':identity[0],'path':str(path),'match':False,'reason':'Unexpected file'});continue
            checksum,sha=etag(path,old['etag'])
            records.append({'table':identity[0],'key':old['key'],'path':str(path),
                            'bytes':path.stat().st_size,'sha256':sha,'historical_etag':old['etag'],
                            'reconstructed_etag':checksum,
                            'match':path.stat().st_size==old['bytes'] and checksum==old['etag'].strip('"')})
        state.update(state='complete',files=records,missing=[list(k) for k in expected.keys()-actual.keys()],
                     matches=sum(r['match'] for r in records),original_objects=len(expected),
                     all_original_object_identities_match=set(actual)==set(expected) and all(r['match'] for r in records),
                     elapsed_s=time.perf_counter()-begin,finished_at=datetime.now(timezone.utc).isoformat(),
                     identity_scope='Historical size and S3 ETag comparison (8 MiB multipart); SHA256 frozen for future Azure checks. No original SHA256 was available.')
        save()
        for table in files:
            rows=[r for r in records if r['table']==table]
            print(table,'original object identities matching:',sum(r['match'] for r in rows),'/',len(rows),flush=True)
        print('All original object identities match:',state['all_original_object_identities_match'])
        print('Saved:',status)
        print('No uploads, cloud resources or benchmark query invocations.')
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__);save();raise
    return state



def validate(folder, root=ROOT, validation_id=None):
    """Check regenerated Parquet with the frozen AWS answers, outside cloud timing."""
    import datetime
    import decimal
    import duckdb
    from evaluation.sql.parallel_ec2_replay_worker import rows_match
    root=Path(root);folder=Path(folder);report=json.loads((folder/'reconstruction.json').read_text())
    if validation_id is not None and (not validation_id or not all(c.isalnum() or c in '-_' for c in validation_id)):
        raise ValueError('Invalid validation ID')
    destination=folder/('validation-'+validation_id+'.json' if validation_id else 'validation.json')
    if destination.exists():raise ValueError('Local validation already recorded; inspect it instead of repeating')
    if report['state']!='complete' or len(report['files'])!=46:raise ValueError('Expected complete 46-file reconstruction')
    for record in report['files']:
        if hashlib.sha256(Path(record['path']).read_bytes()).hexdigest()!=record['sha256']:
            raise ValueError('Reconstructed file changed before validation')
    plan=json.loads((root/'results/sql-parallel-aws-ec2-scale/plan.json').read_text())
    query_file=root/'benchmarks/700.analytics/710.sql-query/python/queries.py'
    spec=importlib.util.spec_from_file_location('sebs_azure_validation_queries',query_file)
    queries=importlib.util.module_from_spec(spec);spec.loader.exec_module(queries)
    # Read exact source counts, not PostgreSQL ANALYZE estimates from older diagnostics.
    import tempfile
    with duckdb.connect(str(Path(tempfile.gettempdir())/'sebs-tpch/sf10/tpch.duckdb'),read_only=True) as generated:
        counts={table:generated.execute('SELECT count(*) FROM '+table).fetchall()[0][0]
                for table in ('customer','orders','lineitem','supplier','nation')}
    state={'state':'running','scope':'Local preparation validation, not a cloud performance observation',
           'cloud_queries_submitted':0,'queries':{},'table_counts':{},
           'original_file_identities_match':report['all_original_object_identities_match'],
           'generator_database_exact_counts':counts}
    def save():
        tmp=destination.with_suffix('.tmp');tmp.write_text(json.dumps(state,indent=2)+'\n');tmp.replace(destination)
    save()
    def normalize(value):
        if isinstance(value,decimal.Decimal):return float(value)
        if isinstance(value,datetime.date):return value.isoformat()
        return value
    try:
        with duckdb.connect(config={'threads':2,'memory_limit':'1536MB'}) as con:
            for table,expected in counts.items():
                con.read_parquet([r['path'] for r in report['files'] if r['table']==table]).create_view(table)
                actual=con.execute('SELECT count(*) FROM '+table).fetchall()[0][0]
                state['table_counts'][table]=actual
                if actual!=expected:raise ValueError('TPC-H SF10 row count differs: '+table)
                print(table,'rows:',actual,flush=True)
            for query in ('q6','q1','q12'):
                begin=time.perf_counter();rows=[[normalize(v) for v in row] for row in con.execute(queries.QUERIES[query]).fetchall()]
                state['queries'][query]={'rows':rows,'valid':rows_match(rows,plan['expected'][query]),'preparation_s':time.perf_counter()-begin}
                save();print(query,'frozen AWS answer valid:',state['queries'][query]['valid'],flush=True)
                if not state['queries'][query]['valid']:raise ValueError('Frozen answer differs')
        state.update(state='complete',all_answers_valid=True)
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__);raise
    finally:save()
    print('Saved:',destination,'; no cloud resources or benchmark invocations.')
    return state

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',nargs='?',choices=['restore','validate'],default='restore')
    parser.add_argument('--state-dir',type=Path,default=ROOT/'results/sql-parallel-azure/input')
    parser.add_argument('--validation-id')
    args=parser.parse_args()
    if args.command=='restore':restore(args.state_dir)
    else:validate(args.state_dir,validation_id=args.validation_id)


if __name__=='__main__':main()
