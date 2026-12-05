#!/usr/bin/env sh
set -eu
cli=${1:-delta-audit}
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
sample="$root/examples"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT HUP INT TERM

echo 'Compare composite-key snapshots:'
"$cli" compare "$sample/old.csv" "$sample/new.csv"   --schema "$sample/schema.json" --output "$scratch/events.jsonl"
cat "$scratch/events.jsonl"
echo 'Replay the changes to Parquet:'
"$cli" replay "$sample/old.csv" "$scratch/events.jsonl"   --schema "$sample/schema.json" --output "$scratch/replayed.parquet"
echo 'Audit the replayed Parquet against the intended CSV target:'
"$cli" compare "$scratch/replayed.parquet" "$sample/new.csv"   --schema "$sample/schema.json" --output "$scratch/verified.jsonl"
