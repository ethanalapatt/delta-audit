# DeltaAudit design

## Data flow

```mermaid
flowchart LR
  A[Old CSV or Parquet] --> V[Validate explicit schema]
  B[New CSV or Parquet] --> V
  V --> T[Normalize values and validate key uniqueness]
  T --> J[DuckDB full outer join on composite key]
  T --> H[Sorted snapshot fingerprints]
  J --> C[Canonical sorted CDC events]
  H --> C
  C --> R[Separate replay checks base and target]
  R --> P[Verified normalized Parquet]
```

### Normalize before joining

CSV is initially read as text; before loading, a strict Python CSV reader
validates the physical header. Parquet must have flat scalar columns and
compatible physical types. Exactly one occurrence of each declared column
is required. Column order is flexible at ingestion and stable at output.
SQL validates nullability, numerical grammar, decimal scale, timestamp
precision/range and exact text semantics. Column identifiers
are quoted; input paths and replay data are bound parameters. Numeric type
specifiers are reconstructed only from validated schema integers. The temporary
Parquet target uses an escaped SQL string literal. DuckDB's automatic extension
installation and loading are disabled.

The composite key is checked after converting types: e.g. `+001` and `1`
are the same integer key. Each input must be independently unique and
null-free on all key columns. There is no arbitrary last-wins row selection.
A key change is a delete plus an insert. Schema/key changes need a separate
migration; this tool does not infer them.

A full outer join matches exact typed keys. Any non-key difference is
tested with `IS DISTINCT FROM`, so null-to-null does not match an update and
null-to-empty does for a text column. Only inserts, updates and deletes go
to the output file. Comparison scans both snapshots and is **not** a source-side
incremental fetch.

### CDC JSONL v1

For each report, the line order is:

1. Manifest: version and normalized logical schema fingerprint.
2. Zero or more events: strictly increasing lexicographic typed composite
   key. Each event includes `kind`, `key`, `before`, `after`, and `changed`.
   Insert has no before image; delete has no after image. Update lists only
   semantically changed columns in schema order. Inserts/deletes list all columns.
3. Footer: per-kind counts, original and target row counts, unchanged count,
   SHA-256 of the exact event-section bytes, and both whole-snapshot digests.

Each line uses UTF-8 canonical JSON (key-sorted compact objects and a single
LF terminator). Integers are JSON integers, booleans JSON booleans, text JSON
strings, decimals are fixed-scale strings and timestamps UTC ISO strings
with six fractional digits. Snapshot fingerprints hash canonical array
rows in schema-column order, sorted by normalized key. A report is
byte-identical for physically reordered source rows with the same logical data.

### Replay and output

The report is parsed and validated before publication. In addition to wire
syntax and digest, replay validates operation/key ordering, key/image agreement
and changed columns. SQL checks stale before images and conflicting inserts.
It then checks the full base digest, so an untouched row cannot drift silently.
The result is the union of unmodified rows and event after images, sorted by key,
and verified against the declared target digest before serialization to Parquet.
The example and benchmark independently compare the *persisted result* against
the intended target.

Outputs stage in a sibling temporary file and are published as a hard link
to the verified file, so readers see either no file or the complete file and
a preexisting output is never overwritten. This requires filesystem hard-link
support and is not a power-loss durability guarantee. Use local inputs,
a trusted output directory and permissions appropriate to the dataset.

## Limits

The engine supports CSV, flat Parquet, and the five explicit scalar logical
types. It materializes normalized snapshots in an in-process DuckDB instance;
the CLI does not promise bounded memory or warehouse-scale performance.
CDC streams contain full before/after images, which may expose sensitive
data and may exceed input size at a high change rate. No redaction, signing,
encryption, authentication, remote ingestion, concurrent writers, or schema
migration. SHA-256 detects accidental tampering or a stale trusted source,
not authenticity of a report obtained from an untrusted party. Low-level
DuckDB parser errors can contain snippets of input; don’t forward error logs
containing private warehouse records. No certification or production deployment
is claimed.
