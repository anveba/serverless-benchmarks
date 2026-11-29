"""S3 diagnostics for the missing 16/32-physical-worker configurations."""
import argparse
import json
from pathlib import Path
from evaluation.sql.parallel_ec2 import read
from evaluation.sql.parallel_ec2_cluster_s3 import run as run_diagnostic
from evaluation.sql.parallel_ec2_scale_install import cluster_context, owned_stack
from evaluation.sql.parallel_ec2_scale_replay import require_previous_runs


def run(directory,run_id,session=None,resume=False):
    return run_diagnostic(directory,run_id,session,context_provider=cluster_context,
                          stack_provider=owned_stack,previous_checker=require_previous_runs,workers=[16,32],resume=resume)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['run','resume','status'])
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-scale'))
    parser.add_argument('--run-id',default='s3-counts-32-01')
    args=parser.parse_args()
    if args.command in ('run','resume'):run(args.state_dir,args.run_id,resume=args.command=='resume')
    else:print(json.dumps(read(args.state_dir/'s3-diagnostics'/args.run_id/'status.json'),indent=2))


if __name__=='__main__':main()
