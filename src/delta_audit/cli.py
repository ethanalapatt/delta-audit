"""Command-line interface; stdout contains only machine-readable statistics."""

import argparse
import json
from pathlib import Path
import sys

import duckdb

from .engine import compare, replay
from .schema import AuditError, load_schema


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="delta-audit")
    command = parser.add_subparsers(dest="command", required=True)
    diff = command.add_parser("compare", help="emit deterministic CDC JSONL")
    diff.add_argument("old", type=Path)
    diff.add_argument("new", type=Path)
    restore = command.add_parser("replay", help="validate and apply a CDC report to a base snapshot")
    restore.add_argument("base", type=Path)
    restore.add_argument("report", type=Path)
    for sub in (diff, restore):
        sub.add_argument("--schema", required=True, type=Path)
        sub.add_argument("--output", required=True, type=Path)
    opts = parser.parse_args(argv)
    try:
        schema = load_schema(opts.schema)
        if opts.command == "compare":
            result = compare(opts.old, opts.new, schema, opts.output)
        else:
            result = replay(opts.base, opts.report, schema, opts.output)
    except (AuditError, duckdb.Error, OSError, UnicodeError) as exc:
        print(f"delta-audit: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0
