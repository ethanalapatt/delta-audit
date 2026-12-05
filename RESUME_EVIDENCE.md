# DeltaAudit evidence

DeltaAudit is a Python and DuckDB CLI for typed CSV and flat Parquet reconciliation. It normalizes exact decimal and UTC timestamp values, validates composite key uniqueness, distinguishes null from empty values, emits deterministic JSONL change records, and verifies snapshot hashes before and after typed Parquet replay.

- Local verification: 19 CLI integration tests passed with Python 3.12.16 and DuckDB 1.4.4 on Linux x86-64. The shipped demo found one insert, one update, and one delete, and found no differences after replay.
- The seeded benchmark harness checks output counts and independently compares the replayed artifact against the target. See the [benchmark instructions](benchmarks/README.md).
- No production use, remote CI result, live CDC integration, or personal contribution is established by this file. Keep local and synthetic qualification explicit.
