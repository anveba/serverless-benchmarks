"""Prepare an offline, immutable attachment for missing Lambda S3 diagnostics."""
import argparse
import base64
import copy
import hashlib
import json
from pathlib import Path


def read(path):
    return json.loads(Path(path).read_text())


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def prepare(attachment, cluster_dir, config, output_dir):
    attachment, cluster_dir, config, output_dir = map(Path, (attachment, cluster_dir, config, output_dir))
    original = read(attachment)
    plan = read(cluster_dir / 'plan.json')
    configuration = read(config)
    package = cluster_dir / 'package.zip'
    code_hash = base64.b64encode(bytes.fromhex(digest(package))).decode()
    if digest(package) != plan['package_sha256'] or code_hash != plan['lambda_code_sha256']:
        raise ValueError('Frozen package does not match the cluster plan')
    if (original['schema_version'] != 1 or original['account'] != plan['account']
            or original['region'] != plan['region'] or plan['region'] != 'us-east-1'):
        raise ValueError('Attachment account/region/schema differs')
    if original['deployment']['credentials'] != {'account_id': plan['account']}:
        raise ValueError('Attachment must contain account metadata only, without credentials')
    identity = hashlib.sha256(json.dumps(original['input'], sort_keys=True).encode()).hexdigest()
    if identity != original['input_identity'] or original['input'] != plan['input']:
        raise ValueError('Frozen input differs from the original attachment')
    def objects(items):
        result = sorted((r['key'], r['bytes'], r['etag'], r.get('version_id')) for r in items)
        if len(set(r[0] for r in result)) != len(result):
            raise ValueError('Duplicate input object')
        return result
    if objects(original['input_objects']) != objects(plan['input_objects']):
        raise ValueError('Input object identities differ')
    if original['expected'] != plan['expected'] or original['concurrency_budget'] < 16:
        raise ValueError('Reference answers or recorded concurrency budget differ')
    if original['input']['scale_factor'] != 10 or original['input']['access_mode'] != 'httpfs':
        raise ValueError('Expected frozen SF10 httpfs inputs')
    exp = configuration['experiments']
    settings = exp['sql-parallel']
    if (configuration['deployment']['name'] != 'aws' or exp['architecture'] != 'x64'
            or exp['runtime'] != {'language': 'python', 'version': '3.12'}
            or not settings.get('profile') or not settings.get('s3-accounting')
            or (settings['memory'], settings['threads'], settings['duckdb-memory-mb']) != (3008, 2, 1536)):
        raise ValueError('Expected the instrumented native AWS experiment configuration')
    exp['update_code'] = False
    exp['update_storage'] = False
    settings.update(workers=[1, 2, 16], repetitions=1, queries=['q6', 'q1', 'q12'])
    frozen = copy.deepcopy(original)
    frozen['code_sha256'] = code_hash
    manifest = {'scope': 'Offline preparation only; native SeBS checks the live package and objects before invocation',
                'queries': settings['queries'], 'workers': settings['workers'], 'logical_queries': 12,
                'input_objects': len(frozen['input_objects']), 'package_sha256': digest(package),
                'original_code_sha256': original['code_sha256'], 'attached_code_sha256': code_hash,
                'sources': [{'path': str(p), 'sha256': digest(p)} for p in
                            (attachment, cluster_dir / 'plan.json', package, config)]}
    files = {'attachment.json': frozen, 'config.json': configuration, 'prepare.json': manifest}
    bodies = {name: json.dumps(data, indent=2) + '\n' for name, data in files.items()}
    # Check every destination before writing, so reruns cannot silently replace a frozen plan.
    for name, body in bodies.items():
        target = output_dir / name
        if target.exists() and target.read_text() != body:
            raise ValueError('Prepared evidence already exists with different content: ' + str(target))
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, body in bodies.items():
        target = output_dir / name
        if not target.exists():
            with target.open('x') as stream:
                stream.write(body)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--attachment', type=Path, default=Path('results/sql-parallel-aws-ec2/native-sebs/attachment.json'))
    parser.add_argument('--cluster-dir', type=Path, default=Path('results/sql-parallel-aws-ec2-cluster'))
    parser.add_argument('--config', type=Path, default=Path('configs/sql-parallel-aws-s3.example.json'))
    parser.add_argument('--output-dir', type=Path, default=Path('results/sql-parallel-aws-s3-gaps-prepared'))
    args = parser.parse_args()
    report = prepare(args.attachment, args.cluster_dir, args.config, args.output_dir)
    print('Frozen package and input identities verified. Logical diagnostic queries:', report['logical_queries'])
    print('Workers:', report['workers'], 'input objects:', report['input_objects'])
    print('Saved:', args.output_dir)
    print('Offline preparation only; no AWS calls, code deployments, data generation or query execution.')


if __name__ == '__main__':
    main()
