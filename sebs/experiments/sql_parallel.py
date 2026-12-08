# Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
"""Fixed TPC-H stage plans through native SeBS triggers; not a SQL optimizer."""
import copy
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Lock

from sebs.experiments.result import Result
from sebs.experiments.sql_workload import SqlWorkload
from sebs.faas.function import Trigger
from sebs.utils import serialize


def validate_settings(settings):
    settings = copy.deepcopy(settings)
    allowed = {'queries', 'workers', 'repetitions', 'memory', 'threads',
               'duckdb-memory-mb', 'input-size', 'profile', 'access-mode', 's3-accounting', 'blob-accounting', 'variants'}
    if set(settings) - allowed:
        raise ValueError('Unknown sql-parallel settings: ' + str(sorted(set(settings) - allowed)))
    queries = settings.get('queries', ['q6'])
    if (not isinstance(queries, list) or not queries or
            any(not isinstance(q, str) or q not in {'q1', 'q6', 'q12'} for q in queries) or
            len(set(queries)) != len(queries)):
        raise ValueError('queries must be a nonempty unique list of q1, q6, q12')
    workers = settings.get('workers', [1, 2, 4, 8, 16])
    if (not isinstance(workers, list) or not workers or
            any(type(w) is not int or not 1 <= w <= 64 for w in workers) or
            len(set(workers)) != len(workers)):
        raise ValueError('workers must be unique integers between 1 and 64')
    defaults = {'repetitions': 3, 'memory': 3008, 'threads': 2, 'duckdb-memory-mb': 1536}
    for key, default in defaults.items():
        settings.setdefault(key, default)
        if type(settings[key]) is not int or settings[key] < 1:
            raise ValueError(key + ' must be a positive integer')
    if settings['memory'] < 128 or settings['memory'] > 10240:
        raise ValueError('memory must be between 128 and 10240 MiB for Lambda')
    if settings['duckdb-memory-mb'] > int(settings['memory'] * .75):
        raise ValueError('duckdb-memory-mb must leave at least 25% function memory headroom')
    settings.setdefault('input-size', 'small')
    if settings['input-size'] not in {'test', 'small', 'large'}:
        raise ValueError('input-size must be test, small, or large')
    settings.setdefault('profile', False)
    if type(settings['profile']) is not bool:
        raise ValueError('profile must be a boolean')
    settings.setdefault('access-mode', 'httpfs')
    if settings['access-mode'] not in {'httpfs', 'download', 'azure'}:
        raise ValueError('Invalid access-mode')
    settings.setdefault('s3-accounting', False)
    if type(settings['s3-accounting']) is not bool:
        raise ValueError('s3-accounting must be a boolean')
    if settings['s3-accounting'] and (settings['access-mode'] != 'httpfs' or not settings['profile']):
        raise ValueError('S3 accounting requires httpfs and profiling')
    settings.setdefault('blob-accounting', False)
    if type(settings['blob-accounting']) is not bool:
        raise ValueError('blob-accounting must be a boolean')
    if settings['blob-accounting'] and (settings['access-mode'] != 'azure' or not settings['profile']):
        raise ValueError('Blob accounting requires native Azure access and profiling')
    variants = settings.get('variants')
    if variants is not None:
        if not isinstance(variants, list) or not variants:
            raise ValueError('variants must be a nonempty explicit subset')
        parsed = []
        for variant in variants:
            if not isinstance(variant, dict) or set(variant) != {'mode', 'workers'}:
                raise ValueError('variant must contain mode and workers')
            mode, count = variant['mode'], variant['workers']
            if (mode not in ('single', 'parallel') or type(count) is not int
                    or (mode == 'single' and count != 1) or (mode == 'parallel' and count not in workers)):
                raise ValueError('variant is outside configured worker counts')
            parsed.append((mode, count))
        if len(set(parsed)) != len(parsed):
            raise ValueError('Duplicate variant')
    settings.update(queries=queries, workers=workers)
    return settings


def split_files(files, count):
    if not files:
        raise ValueError('Cannot partition an empty input file list')
    groups = [[] for _ in range(min(count, len(files)))]
    for index, key in enumerate(files):
        groups[index % len(groups)].append(key)
    return groups


def parallel_query(query, tables, workers, prefix, stage):
    """stage(name, tasks, concurrency) returns benchmark result envelopes.

    Every producing stage completes before its consumer starts. Workers is an
    invocation limit, not a guarantee of distinct Lambda execution environments.
    """
    if query in {'q1', 'q6'}:
        tasks = [{'stage': query + '.partial', 'inputs': {'lineitem': group},
                  'output': {'type': 'object', 'prefix': f'{prefix}/partial-{index}'}}
                 for index, group in enumerate(split_files(tables['lineitem'], workers))]
        outputs = stage('partial', tasks, workers)
    elif query == 'q12':
        shuffled = {}
        for table in ['lineitem', 'orders']:
            tasks = [{'stage': 'q12.partition_' + table, 'inputs': {table: group},
                      'output': {'type': 'partitions', 'prefix': f'{prefix}/{table}-{index}',
                                 'key': 'orderkey', 'count': workers}}
                     for index, group in enumerate(split_files(tables[table], workers))]
            partitions = {}
            for output in stage('partition_' + table, tasks, workers):
                for partition, keys in output['result']['partitions'].items():
                    partitions.setdefault(partition, []).extend(keys)
            shuffled[table] = partitions
        common = shuffled['lineitem'].keys() & shuffled['orders'].keys()
        tasks = [{'stage': 'q12.join',
                  'inputs': {t: shuffled[t][p] for t in shuffled},
                  'output': {'type': 'object', 'prefix': f'{prefix}/join-{p}'}}
                 for p in sorted(common, key=int)]
        if not tasks:
            return []
        outputs = stage('join', tasks, workers)
    else:
        raise ValueError('Unsupported parallel query: ' + query)
    partials = [output['result']['key'] for output in outputs]
    return stage('final', [{'stage': query + '.final', 'inputs': {'partials': partials},
                           'output': {'type': 'rows'}}], 1)[0]['result']['rows']


def schedule(settings):
    """Include the whole-query baseline and distributed one-worker control."""
    plan = []
    variants = ([(v['mode'], v['workers']) for v in settings['variants']]
                if settings.get('variants') is not None else [('single', 1)] + [('parallel', w) for w in settings['workers']])
    for repetition in range(settings['repetitions']):
        # Rotate ordering rather than always giving a particular variant first access.
        shift = repetition % len(variants)
        ordered = variants[shift:] + variants[:shift]
        for query in settings['queries']:
            for mode, workers in ordered:
                plan.append({'repetition': repetition + 1, 'query': query,
                             'mode': mode, 'workers': workers})
    return plan


class SqlParallel(SqlWorkload):
    @staticmethod
    def name():
        return 'sql-parallel'

    @staticmethod
    def typename():
        return 'Experiment.SqlParallel'

    def prepare(self, sebs_client, deployment_client):
        self._settings = validate_settings(self.config.experiment_settings(self.name()))
        if deployment_client.name() not in ('aws', 'gcp'):
            raise ValueError('sql-parallel runs natively on AWS and GCP; Azure uses an attachment')
        self._out = Path(sebs_client.output_dir) / self.name()
        self._out.mkdir(parents=True, exist_ok=True)
        if any(self._out.iterdir()):
            raise ValueError('Use a fresh output directory; sql-parallel state already exists')
        self._sebs, self._deployment = sebs_client, deployment_client
        self._benchmark = sebs_client.get_benchmark('710.sql-query', deployment_client, self.config)
        self._input = self._benchmark.prepare_input(
            deployment_client.system_resources, size=self._settings['input-size'],
            replace_existing=self.config.update_storage)
        memory = self._settings['memory']
        self._benchmark.benchmark_config.memory = memory
        self._function = deployment_client.get_function(self._benchmark)
        self._function.config.memory = memory
        deployment_client.update_function(
            self._function, self._benchmark, self._benchmark.system_variant,
            self._benchmark.container_uri if self._benchmark.system_variant.is_container else '')
        sebs_client.cache_client.update_function(self._function)
        # GCP gen2 functions are only invocable over HTTP in SeBS
        trigger_type = Trigger.TriggerType.get('http' if deployment_client.name() == 'gcp' else 'library')
        triggers = self._function.triggers(trigger_type)
        self._trigger = triggers[0] if triggers else deployment_client.create_trigger(self._function, trigger_type)
        self._storage = deployment_client.system_resources.get_storage()

    def prepare_existing(self, attachment, output_dir, session=None, check_only=False):
        """Bind an existing function/input to this experiment without deployment."""
        from sebs.experiments.sql_attachment import bind
        return bind(self, attachment, output_dir, session, check_only)

    def _write(self, name, value):
        path = self._out / name
        temporary = path.with_suffix(path.suffix + '.tmp')
        temporary.write_text(json.dumps(value, indent=2) + '\n')
        temporary.replace(path)

    def _checkpoint(self):
        self._results.end()
        self._write('invocations.json', json.loads(serialize(self._results)))
        self._write('tasks.json', self._tasks)
        self._write('runs.json', self._runs)

    def _journal(self, record, execution):
        """Append one response/native report; caller holds the result lock.

        Each closed JSONL record survives a coordinator process failure. This
        does not promise fsync/power-loss durability. Full snapshots are built
        between logical queries, never in a measured stage.
        """
        entry = {'task': record, 'function': self._function.name,
                 'execution': json.loads(serialize(execution)) if execution is not None else None}
        with (self._out / 'task-journal.jsonl').open('a') as journal:
            journal.write(json.dumps(entry, separators=(',', ':')) + '\n')

    def _stage(self, name, tasks, limit):
        def execute(index, task):
            payload = copy.deepcopy(self._input)
            payload.update(self._options)
            payload.update(task)
            if 'stage' in task:
                payload['operation'] = 'stage'
            begin = time.perf_counter()
            record = {'run_id': self._current, 'stage': name, 'task': index,
                      'inputs': task.get('inputs'), 'output_spec': task.get('output'),
                      'outcome': 'unknown', 'failure': True,
                      'started_s': begin - stage_begin}
            envelope, execution = None, None
            try:
                execution = self._trigger.sync_invoke(payload)
                record.update(request_id=execution.request_id, cold_start=execution.stats.cold_start,
                              outcome='response', failure=execution.stats.failure)
                envelope = execution.output.get('result', {})
                if not execution.stats.failure:
                    if not isinstance(envelope, dict) or not isinstance(envelope.get('result'), dict):
                        raise ValueError('Malformed benchmark response')
                    # Save responses and object keys; provider reports live in invocations.json.
                    record['response'] = envelope
            except Exception as error:
                record.update(failure=True, error=f'{type(error).__name__}: {error}')
            finally:
                response_done = time.perf_counter()
                record['client_s'] = response_done - begin
                record['response_done_s'] = response_done - stage_begin
                with self._lock:
                    record['record_lock_wait_s'] = time.perf_counter() - response_done
                    record_begin = time.perf_counter()
                    if execution is not None:
                        self._results.add_invocation(self._function, execution)
                    self._tasks.append(record)
                    checkpoint_begin = time.perf_counter()
                    self._journal(record, execution)
                    record['checkpoint_s'] = time.perf_counter() - checkpoint_begin
                    record['recording_s'] = time.perf_counter() - record_begin
                    record['recorded_s'] = time.perf_counter() - stage_begin
            return record, envelope

        stage_begin = time.perf_counter()
        with ThreadPoolExecutor(max_workers=limit) as pool:
            outcomes = list(pool.map(lambda indexed: execute(*indexed), enumerate(tasks)))
        self._stages.append({'stage': name, 'tasks': len(tasks), 'max_in_flight': limit,
                             'wall_s': time.perf_counter() - stage_begin,
                             'checkpoint_s': sum(r['checkpoint_s'] for r, _ in outcomes),
                             'recording_s': sum(r['recording_s'] for r, _ in outcomes),
                             'max_record_lock_wait_s': max(r['record_lock_wait_s'] for r, _ in outcomes),
                             'last_response_s': max(r['response_done_s'] for r, _ in outcomes),
                             'launch_span_s': max(r['started_s'] for r, _ in outcomes) -
                                              min(r['started_s'] for r, _ in outcomes)})
        if any(record['failure'] for record, _ in outcomes):
            raise RuntimeError('Stage failed; inspect tasks.json; no query retried')
        return [envelope for _, envelope in outcomes]

    def run(self):
        if (self._out / 'status.json').exists() or (self._out / 'task-journal.jsonl').exists():
            raise ValueError('Run already recorded; use process or a fresh output directory')
        self._lock = Lock()
        self._tasks, self._runs = [], []
        self._results = Result(self.config, self._deployment.config)
        self._results.begin()
        self._options = {'threads': self._settings['threads'],
                         'memory_limit_mb': self._settings['duckdb-memory-mb'],
                         'profile': self._settings['profile'],
                         's3_accounting': self._settings['s3-accounting'],
                         **({'sebs_blob_accounting': True} if self._settings['blob-accounting'] else {}),
                         'access_mode': self._settings['access-mode']}
        plan = schedule(self._settings)
        trace = {'settings': self._settings, 'input': self._input, 'plan': plan,
                 'automatic_retries': False, 'warmup': False,
                 'measurement_use': ('Blob request accounting diagnostic; do not pool latency with profile-off runs'
                                     if self._settings['blob-accounting'] else 'S3 request accounting diagnostic; do not pool latency with profile-off runs'
                                     if self._settings['s3-accounting'] else 'profile-off performance'
                                     if not self._settings['profile'] else 'profile-on diagnostic'),
                 'validation_in_timing': False, 'coordinator': 'machine running SeBS',
                 'coordinator_timing': 'v2: incremental journal included in stage/client; full snapshots '
                                       'between queries; overlapping lock waits are not additive',
                 'task_evidence': 'task-journal.jsonl contains each response and native invocation; '
                                  'tasks.json/invocations.json are finalized snapshots',
                 'intermediates': 'retained in benchmark output prefix; remove deployment after collection'}
        self._write('trace.json', trace)
        state = {'state': 'running', 'completed': 0, 'total': len(plan), 'current': None}
        self._write('status.json', state)
        try:
            for index, item in enumerate(plan):
                self._current = f"run-{index:04d}-{uuid.uuid4().hex[:12]}"
                self._stages = []
                state['current'] = {**item, 'run_id': self._current}
                self._write('status.json', state)
                record = {**item, 'run_id': self._current, 'valid': False}
                self._runs.append(record)
                self._checkpoint()
                begin = time.perf_counter()
                if item['mode'] == 'single':
                    outputs = self._stage('single', [{'queries': [item['query']]}], 1)
                    rows = outputs[0]['result']['queries'][item['query']]
                else:
                    rows = parallel_query(item['query'], self._input['tables'], item['workers'],
                                          'sql-parallel/' + self._current, self._stage)
                record.update(client_s=time.perf_counter() - begin, stages=self._stages, rows=rows)
                validation_input = {**self._input, 'queries': [item['query']]}
                error = self._benchmark.validate_output(validation_input,
                    {'result': {'queries': {item['query']: rows}}}, self._storage)
                record.update(valid=error is None, validation_error=error)
                self._checkpoint()
                if error is not None:
                    raise RuntimeError('Invalid answer; inspect runs.json; no query retried')
                state['completed'] += 1
                self.logging.info(f"{item['query']} {item['mode']} workers={item['workers']} "
                                  f"valid=True client={record['client_s']:.3f}s")
            state.update(state='complete', current=None)
        except BaseException as error:
            state.update(state='failed', error=f'{type(error).__name__}: {error}')
            raise
        finally:
            self._checkpoint()
            self._write('status.json', state)


def summarize(directory):
    """Read local evidence; efficiency uses billed compute, not total dollar cost."""
    from statistics import mean, median
    directory = Path(directory)
    runs = json.loads((directory / 'runs.json').read_text())
    tasks = json.loads((directory / 'tasks.json').read_text())
    provider = directory / 'invocations-processed.json'
    if not provider.exists():
        provider = directory / 'invocations.json'
    native = json.loads(provider.read_text())
    invocations = {key: value for function in native['_invocations'].values()
                   for key, value in function.items()}

    def usage(attempts):
        bills = [invocations.get(t.get('request_id'), {}).get('billing', {}) for t in attempts]
        complete = bool(attempts) and all(
            t.get('outcome') == 'response' and b.get('_billed_time') is not None and
            b.get('_memory') is not None for t, b in zip(attempts, bills))
        return sum(b['_memory'] / 1024 * b['_billed_time'] / 1000
                   for b in bills) if complete else None

    def temperature(attempts):
        if not attempts:
            return 'unknown'
        flags = [invocations.get(t.get('request_id'), {}).get('stats', {}).get(
                    'cold_start', t.get('cold_start')) for t in attempts]
        if any(flag is True for flag in flags):
            return 'cold'
        return 'warm' if all(flag is False for flag in flags) else 'unknown'

    groups = {}
    for run in runs:
        groups.setdefault((run['query'], run['mode'], run['workers']), []).append(run)
    summary = []
    for (query, mode, workers), records in groups.items():
        ids = {record['run_id'] for record in records}
        attempts = [task for task in tasks if task['run_id'] in ids]
        total_usage = usage(attempts)
        latencies = [r['client_s'] for r in records if 'client_s' in r]
        all_valid = all(r.get('valid') is True and 'client_s' in r for r in records)
        row = {'query': query, 'mode': mode, 'workers': workers, 'runs': len(records),
               'valid': sum(r.get('valid') is True for r in records),
               'mean_s': mean(latencies) if latencies else None,
               'median_s': median(latencies) if latencies else None,
               'invocation_attempts': len(attempts), 'billing_complete': total_usage is not None,
               'intermediate_bytes_written': sum(t.get('response', {}).get('result', {}).get(
                   'bytes_written', 0) for t in attempts),
               'billed_GB_seconds': total_usage,
               'GB_seconds_per_query': total_usage / len(records) if total_usage is not None and all_valid else None}
        temperatures = {}
        for label in ['warm', 'cold', 'unknown']:
            selected = [r for r in records if temperature(
                [t for t in attempts if t['run_id'] == r['run_id']]) == label]
            selected_ids = {r['run_id'] for r in selected}
            samples = [r['client_s'] for r in selected if r.get('valid') is True and 'client_s' in r]
            selected_usage = usage([t for t in attempts if t['run_id'] in selected_ids])
            temperatures[label] = {
                'runs': len(selected), 'valid': len(samples),
                'mean_s': mean(samples) if samples else None,
                'GB_seconds_per_query': selected_usage / len(selected)
                    if selected and len(samples) == len(selected) and selected_usage is not None else None}
        row['temperature'] = temperatures
        summary.append(row)

    def compare(row, baseline):
        speedup = baseline['mean_s'] / row['mean_s'] if baseline and baseline.get('mean_s') and row.get('mean_s') else None
        base_usage = baseline.get('GB_seconds_per_query') if baseline else None
        own_usage = row.get('GB_seconds_per_query')
        relative = own_usage / base_usage if base_usage and own_usage is not None else None
        row.update(speedup=speedup, relative_compute_usage=relative,
                   compute_efficiency=speedup / relative if speedup is not None and relative else None)

    for row in summary:
        baseline = next((r for r in summary if r['query'] == row['query'] and r['mode'] == 'single'), None)
        valid_baseline = baseline if baseline and baseline['valid'] == baseline['runs'] else None
        compare(row, valid_baseline if row['valid'] == row['runs'] else None)
        for label, values in row['temperature'].items():
            compare(values, baseline['temperature'][label] if baseline else None)

    def number(value, digits=3):
        return f'{value:.{digits}f}' if value is not None else 'n/a'

    lines = ['| Query | Mode | Workers | Valid | Mean s | Speedup | GB-s/query | Relative compute | Compute efficiency | Warm/cold/unknown runs |',
             '|---|---|---:|---:|---:|---:|---:|---:|---:|---|']
    for row in summary:
        counts = '/'.join(str(row['temperature'][label]['runs']) for label in ['warm', 'cold', 'unknown'])
        lines.append(f"| {row['query']} | {row['mode']} | {row['workers']} | {row['valid']}/{row['runs']} | "
                     f"{number(row['mean_s'])} | {number(row['speedup'], 2)} | {number(row['GB_seconds_per_query'])} | "
                     f"{number(row['relative_compute_usage'], 2)} | {number(row['compute_efficiency'], 2)} | {counts} |")
    lines.extend(['', 'Warm-only comparisons (a run is warm only when every task is known warm):', '',
                  '| Query | Mode | Workers | Warm runs | Mean s | Speedup | GB-s/query | Compute efficiency |',
                  '|---|---|---:|---:|---:|---:|---:|---:|'])
    for row in summary:
        warm = row['temperature']['warm']
        lines.append(f"| {row['query']} | {row['mode']} | {row['workers']} | {warm['valid']}/{warm['runs']} | "
                     f"{number(warm['mean_s'])} | {number(warm['speedup'], 2)} | "
                     f"{number(warm['GB_seconds_per_query'])} | {number(warm['compute_efficiency'], 2)} |")
    note = ('Compute efficiency = speedup / relative billed GB-seconds per query; higher is better, baseline=1. '
            'This is a latency-compute tradeoff score, not a percentage cost saving or total dollar cost. '
            'S3, invocation charges, storage and coordinator costs are excluded. '
            'Cold means at least one task reported cold; it does not mean all tasks were cold. '
            'Incomplete billing/invalid runs do not yield compute efficiency. '
            'Cold-start classification does not establish identical data-cache conditions.')
    path = directory / 'summary.json'
    path.write_text(json.dumps({'groups': summary, 'cost_note': note}, indent=2) + '\n')
    (directory / 'summary.md').write_text('\n'.join(lines) + '\n\n' + note + '\n')
    print('\n'.join(lines))
    print(note)
    print('Saved:', path, directory / 'summary.md')
    return summary
