"""Seeded two-snapshot CLI benchmark. Emit one machine-readable row per run."""

import argparse
import csv
import json
from pathlib import Path
import platform
import random
import subprocess
import sys
import tempfile
from time import perf_counter

import duckdb


SCHEMA = Path(__file__).resolve().parents[1] / "examples" / "schema.json"
REGIONS = ("west", "east", "north", "south", "eu-west", "central", "island", "intl")
NOTES = (r"\N", "", "core", "SKU migrated, verify", "supplier confirmed", "café")
SEED = 20261204


def make_snapshots(path, rows):
    rng = random.Random(SEED)
    region_by_id = {i: rng.choice(REGIONS) for i in range(rows + rows // 50)}
    prices = {i: rng.randint(1, 999_999) for i in region_by_id}
    notes = {i: rng.choice(NOTES) for i in region_by_id}
    mutants = rng.sample(range(rows), rows // 20 + rows // 50)
    deletes = set(mutants[:rows // 50])
    updates = set(mutants[rows // 50:])
    old_ids = list(range(rows))
    new_ids = [i for i in region_by_id if i not in deletes]
    rng.shuffle(old_ids)
    rng.shuffle(new_ids)

    def write(name, ids, new):
        with (path / name).open("w", encoding="utf-8", newline="") as stream:
            out = csv.writer(stream)
            out.writerow(["region", "item_id", "price", "updated_at", "active", "note"])
            for i in ids:
                cents = prices[i] + (1 if new and i in updates else 0)
                price = f"{cents // 100}.{cents % 100:02d}"
                # Equivalent per-snapshot timestamp spellings should not count as updates.
                ts = "2026-12-01T17:30:00Z" if new else "2026-12-01T09:30:00-08:00"
                out.writerow([region_by_id[i], i, price, ts, "true" if i % 7 else "false", notes[i]])

    write("base.csv", old_ids, False)
    write("target.csv", new_ids, True)
    return {"delete": len(deletes), "insert": rows // 50, "update": len(updates),
            "unchanged": rows - len(deletes) - len(updates), "old_rows": rows, "new_rows": rows}


def cli(verb, a, b, out, env_dir):
    start = perf_counter()
    run = subprocess.run([sys.executable, "-m", "delta_audit", verb, a, b,
                          "--schema", str(SCHEMA), "--output", out],
                         cwd=env_dir, check=True, timeout=120, capture_output=True, text=True)
    return json.loads(run.stdout), round(perf_counter() - start, 6)


def one_run(n, repetition, parent):
    with tempfile.TemporaryDirectory(prefix="delta-bench-", dir=parent) as name:
        path = Path(name)
        expected = make_snapshots(path, n)
        compare, compare_s = cli("compare", "base.csv", "target.csv", "events.jsonl", path)
        if compare != expected:
            raise RuntimeError(f"wrong benchmark output: {compare!r} instead of {expected!r}")
        replay, replay_s = cli("replay", "base.csv", "events.jsonl", "rebuilt.parquet", path)
        if any(replay[k] != expected[k] for k in ("insert", "update", "delete", "old_rows", "new_rows")):
            raise RuntimeError(f"wrong replay count: {replay!r}")
        verify, verify_s = cli("compare", "rebuilt.parquet", "target.csv", "verify.jsonl", path)
        if verify["unchanged"] != n:
            raise RuntimeError(f"replay did not reproduce the target: {verify!r}")
        print(json.dumps({
            "run": repetition, "seed": SEED, **compare, "compare_s": compare_s,
            "replay_s": replay_s, "verify_s": verify_s,
            "cdc_bytes": (path / "events.jsonl").stat().st_size,
            "input_bytes": sum((path / p).stat().st_size for p in ("base.csv", "target.csv")),
            "os": platform.system(), "arch": platform.machine(), "kernel": platform.release(),
            "python": platform.python_version(), "duckdb": duckdb.__version__,
        }, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--directory", type=Path, default=Path("."))
    args = parser.parse_args()
    if not 50 <= args.rows <= 250_000 or not 1 <= args.repeat <= 20:
        parser.error("rows must be 50–250,000, repeat must be 1–20")
    for i in range(1, args.repeat + 1):
        one_run(args.rows, i, args.directory.resolve())


if __name__ == "__main__":
    main()
