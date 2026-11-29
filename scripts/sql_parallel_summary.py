#!/usr/bin/env python3
"""Summarize saved native sql-parallel results without cloud calls."""
import argparse

from sebs.experiments.sql_parallel import summarize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', help='The sql-parallel subdirectory in an experiment output')
    args = parser.parse_args()
    summarize(args.directory)


if __name__ == '__main__':
    main()
