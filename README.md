# DeltaAudit

A Python/DuckDB CLI for reconciling warehouse snapshots without treating
every formatting change as a data change. It turns two CSV or Parquet
snapshots into a deterministic change-data-capture (CDC) report, then verifies
and replays that report to Parquet. No warehouse account, network access,
server, or external data is needed at runtime.

- **Reject ambiguous inputs:** duplicate composite keys, null keys, missing
  columns, invalid types and implicit decimal rounding fail closed.
- **Compare values, not spellings:** a time-zone offset change is not an
  update if the UTC instant is unchanged. A null string becoming an empty
  string **is** an update.
- **Trace every change:** sorted insert/update/delete events include the
  composite key, full before and after images, and changed columns.
- **Verify replay:** checks canonical JSONL, schema, ordering, counts, before
  images, and whole-snapshot SHA-256 digests before writing a normalized
  Parquet file. A changed row that was outside the CDC event set is detected.

## Quick start

Python 3.10+ and DuckDB 1.4+. Use a fresh virtual environment:

```sh
python -m venv .venv
. .venv/bin/activate
pip install -e .
./scripts/demo.sh
python -m unittest discover -s tests -v
```

The demo's old and new snapshots differ by one insert, one update, and one
delete. One row looks different on disk but is logically unchanged; another
changes from missing to empty. Re-auditing the replayed Parquet reports zero
changes and three unchanged rows.

## CLI

```sh
delta-audit compare examples/old.csv examples/new.csv \
  --schema examples/schema.json --output changes.jsonl

delta-audit replay examples/old.csv changes.jsonl \
  --schema examples/schema.json --output replayed.parquet
```

Both commands print a one-line JSON summary to stdout. On a bad input or
replay conflict they exit 2 and print a diagnostic to stderr without
publishing a partial result. Existing outputs are never overwritten.

## Schema and normalization

Declare the exact columns and ordered composite keys in a
[JSON schema](examples/schema.json). Physical column order may change. Key
columns cannot be null. Non-key columns are nullable unless the schema
explicitly sets `"nullable": false`. These are logical row types:

| Type | Meaning |
|---|---|
| `text` | Exact valid UTF-8; preserves case, whitespace and empty strings. No Unicode normalization. NUL bytes are rejected. |
| `integer` | Signed 64-bit integer. Leading zeroes and an optional sign normalize. |
| `decimal` | Exact fixed-point decimal, precision 1–38; decimal only (no exponent notation or float coercion). Excess trailing zeros are allowed; nonzero digits beyond scale are rejected. |
| `boolean` | `true` / `false` (case-insensitive), or a native Parquet BOOLEAN. |
| `timestamp` | UTC microseconds. CSV/string values require a numeric offset or `Z` and at most six fractional digits. Parquet zoned instants are preserved; native naive timestamps are **declared UTC** by this tool, not localized. Sub-microsecond native data and all zoned nanosecond Parquet columns are rejected. |

CSV uses UTF-8, a header, and comma/double-quote syntax. An **unquoted**
`\N` is null; a quoted `"\N"` is literal. Both an empty CSV field and a quoted
empty string are empty text, not null. Empty values for non-text types are
invalid. Parquet native NULLs map to actual nulls. Untrusted input should still
be handled outside production data or outputs.

## Evidence and limits

- [Architecture and CDC format](ARCHITECTURE.md)
- [Tests, measurements, and defensible project descriptions](RESUME_EVIDENCE.md)
- [Reproducible benchmark and raw runs](benchmarks/README.md)

AI was used to help architect and build this project.
