"""Snapshot loading, SQL reconciliation, and validated CDC replay."""

from collections import Counter
from contextlib import contextmanager
import csv
import hashlib
import os
from pathlib import Path
import tempfile

import duckdb

from .schema import AuditError, Column, Schema, canonical_json, ident, parse_json, string_literal


KINDS = ("insert", "update", "delete")
VERSION = 1
# Offset required; no more than six digits before conversion to UTC microseconds.
RFC3339 = r"[0-9]{4}-[0-9]{2}-[0-9]{2}T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})"
MIN_TIMESTAMP = "TIMESTAMP '0001-01-01 00:00:00'"
MAX_TIMESTAMP = "TIMESTAMP '9999-12-31 23:59:59.999999'"
INSERT_CHUNK = 500
PARQUET_INTS = {
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
}
PARQUET_TIMES = {"TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP WITH TIME ZONE"}


def connect():
    return duckdb.connect(config={
        "threads": 2, "preserve_insertion_order": False,
        "autoload_known_extensions": False, "autoinstall_known_extensions": False
    })


@contextmanager
def staged_output(path: Path):
    """Publish a complete file without replacing an existing destination."""
    path = path.absolute()
    if os.path.lexists(path):
        raise AuditError(f"output already exists: {path}")
    fd, name = tempfile.mkstemp(prefix=".delta-audit-", suffix=".tmp", dir=path.parent)
    os.close(fd)
    temp = Path(name)
    try:
        yield temp
        # Link, don't rename-over: refuse any destination created by a concurrent writer.
        try:
            os.link(temp, path)
        except FileExistsError as exc:
            raise AuditError(f"output already exists: {path}") from exc
    finally:
        temp.unlink(missing_ok=True)


def _conversion(col: Column, native_type: str) -> tuple[str, str]:
    source = ident(col.name)
    raw = f"CAST({source} AS VARCHAR)"
    trimmed = f"trim({raw})"
    if col.type == "text":
        return raw, f"strpos({raw}, chr(0)) = 0"
    if col.type == "integer":
        expression = f"try_cast({trimmed} AS BIGINT)"
        return expression, f"regexp_full_match({trimmed}, '[+-]?[0-9]+') AND {expression} IS NOT NULL"
    if col.type == "boolean":
        expression = f"CASE lower({trimmed}) WHEN 'true' THEN TRUE WHEN 'false' THEN FALSE END"
        return expression, f"{expression} IS NOT NULL"
    if col.type == "decimal":
        expression = f"try_cast({trimmed} AS {col.sql_type})"
        syntax = f"regexp_full_match({trimmed}, '[+-]?[0-9]+(\\.[0-9]+)?')"
        scale = f"length(rtrim(split_part({trimmed}, '.', 2), '0')) <= {col.scale}"
        return expression, f"{syntax} AND {scale} AND {expression} IS NOT NULL"

    if native_type == "TIMESTAMP WITH TIME ZONE":
        # Convert the stored instant without local timezone or an ICU dependency.
        expression = f"CASE WHEN isfinite({source}) THEN make_timestamp(epoch_us({source})) END"
        syntax = "TRUE"
    elif native_type in {"TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"}:
        expression = f"try_cast({source} AS TIMESTAMP)"
        syntax = f"epoch_ns({source}) % 1000 = 0" if native_type == "TIMESTAMP_NS" else "TRUE"
    else:
        suffix = f"regexp_extract({trimmed}, '([+-][0-9]{{2}}:[0-9]{{2}})$', 1)"
        hours = f"try_cast(substr({suffix}, 2, 2) AS INTEGER)"
        minutes = f"try_cast(substr({suffix}, 5, 2) AS INTEGER)"
        offset = f"CASE WHEN left({suffix}, 1) = '-' THEN -1 ELSE 1 END"
        local = f"try_cast(regexp_replace({trimmed}, '(Z|[+-][0-9]{{2}}:[0-9]{{2}})$', '') AS TIMESTAMP)"
        expression = f"({local} - coalesce(({hours} * 60 + {minutes}) * ({offset}), 0) * INTERVAL '1 minute')"
        syntax = (f"regexp_full_match({trimmed}, {string_literal(RFC3339)}) "
                  f"AND ({suffix} = '' OR ({hours} < 24 AND {minutes} < 60))")
    bounds = f"{expression} BETWEEN {MIN_TIMESTAMP} AND {MAX_TIMESTAMP}"
    return expression, f"{syntax} AND coalesce(({bounds}), FALSE)"


def _supported_physical(col: Column, source_type: str) -> bool:
    if source_type == "VARCHAR":
        return True
    if col.type == "integer":
        return source_type in PARQUET_INTS
    if col.type == "decimal":
        return source_type in PARQUET_INTS or source_type.startswith("DECIMAL(")
    if col.type == "timestamp":
        return source_type in PARQUET_TIMES
    return col.type == "boolean" and source_type == "BOOLEAN"


def _check_columns(actual, schema, label):
    if len(actual) != len(schema.names) or set(actual) != set(schema.names):
        missing = sorted(set(schema.names) - set(actual))
        extra = sorted(set(actual) - set(schema.names))
        raise AuditError(f"{label}: schema mismatch; missing={missing!r}, unexpected={extra!r}")
    if len(set(actual)) != len(actual):
        raise AuditError(f"{label}: duplicate source column names")


def load_snapshot(conn, path: Path, schema: Schema, table: str, label: str) -> int:
    path = path.resolve()
    if not path.is_file():
        raise AuditError(f"{label}: not a local file: {path}")
    if any(c in str(path) for c in "*?["):
        raise AuditError(f"{label}: glob characters are not supported in input paths")
    raw, dest = ident(table + "_raw"), ident(table)
    extension = path.suffix.lower()
    if extension == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as handle:
            try:
                header = next(csv.reader(handle, strict=True), [])
            except csv.Error as exc:
                raise AuditError(f"{label}: invalid CSV header: {exc}") from exc
        if len(set(header)) != len(header):
            raise AuditError(f"{label}: duplicate source column names")
        _check_columns(header, schema, label)
        reader = r"""read_csv(?, all_varchar=true, header=true, delim=',', quote='"',
                    escape='"', nullstr='\N', allow_quoted_nulls=false, strict_mode=true,
                    null_padding=false)"""
    elif extension == ".parquet":
        physical_fields = conn.execute(
            "SELECT name, logical_type, num_children FROM parquet_schema(?)", [str(path)]
        ).fetchall()
        if any(row[2] for row in physical_fields[1:]):
            raise AuditError(f"{label}: nested Parquet columns are not supported")
        _check_columns([row[0] for row in physical_fields[1:]], schema, label)
        for name, logical_type, _ in physical_fields[1:]:
            annotation = logical_type or ""
            if "isAdjustedToUTC=1" in annotation and "NANOS=NanoSeconds" in annotation:
                # DuckDB reads zoned nanosecond Parquet as microseconds and would
                # discard precision before the value-level validation can see it.
                raise AuditError(f"{label}: zoned nanosecond Parquet column {name!r} is not supported")
        reader = "read_parquet(?)"
    else:
        raise AuditError(f"{label}: expected a .csv or .parquet input")
    conn.execute(f"CREATE TEMP TABLE {raw} AS SELECT * FROM {reader}", [str(path)])
    physical = {row[0]: row[1] for row in conn.execute(f"DESCRIBE {raw}").fetchall()}
    _check_columns(list(physical), schema, label)

    projections, metrics = [], ["count(*)"]
    for col in schema.columns:
        quoted = ident(col.name)
        source_type = physical[col.name]
        if not _supported_physical(col, source_type):
            raise AuditError(f"{label}: incompatible physical type {source_type} for {col.name!r}")
        expression, valid = _conversion(col, source_type)
        projections.append(f"{expression} AS {quoted}")
        metrics.extend([
            f"count(*) FILTER (WHERE {quoted} IS NOT NULL AND NOT coalesce(({valid}), FALSE))",
            f"count(*) FILTER (WHERE {quoted} IS NULL)" if not col.nullable else "0"
        ])
    diagnostics = conn.execute(f"SELECT {', '.join(metrics)} FROM {raw}").fetchone()
    failures = []
    for i, col in enumerate(schema.columns):
        invalid, nulls = diagnostics[1 + i * 2:3 + i * 2]
        if invalid:
            failures.append(f"{col.name!r}: {invalid} invalid {col.type} value(s)")
        if nulls:
            failures.append(f"{col.name!r}: {nulls} prohibited NULL value(s)")
    if failures:
        raise AuditError(f"{label}: " + "; ".join(failures))
    conn.execute(f"CREATE TEMP TABLE {dest} AS SELECT {', '.join(projections)} FROM {raw}")
    conn.execute(f"DROP TABLE {raw}")
    keys = ", ".join(map(ident, schema.keys))
    count = conn.execute(f"SELECT count(*) FROM (SELECT {keys} FROM {dest} GROUP BY {keys} HAVING count(*) > 1)").fetchone()[0]
    if count:
        raise AuditError(f"{label}: {count} duplicate composite key group(s) after normalization")
    return diagnostics[0]


def _rows(cursor):
    while rows := cursor.fetchmany(1024):
        yield from rows


def _wire_image(schema: Schema, row: tuple) -> dict:
    return {col.name: col.wire(value) for col, value in zip(schema.columns, row)}


def _nonnull_image(schema: Schema, image, kind) -> tuple:
    if not isinstance(image, dict) or set(image) != set(schema.names):
        raise AuditError(f"invalid {kind} image columns in event")
    return tuple(col.from_wire(image[col.name]) for col in schema.columns)


def _snapshot_digest(conn, schema: Schema, query: str) -> str:
    digest = hashlib.sha256()
    for row in _rows(conn.execute(query)):
        # An array in schema column order; full row semantics, stable across storage formats.
        digest.update(canonical_json([col.wire(value) for col, value in zip(schema.columns, row)]))
    return digest.hexdigest()


def _ordered_snapshot(schema: Schema, table: str) -> str:
    cols = ", ".join(map(ident, schema.names))
    keys = ", ".join(map(ident, schema.keys))
    return f"SELECT {cols} FROM {ident(table)} ORDER BY {keys}"


def _event_query(schema: Schema) -> str:
    keys = ", ".join(f"coalesce(o.{ident(k)}, n.{ident(k)})" for k in schema.keys)
    on = " AND ".join(f"o.{ident(k)} = n.{ident(k)}" for k in schema.keys)
    before = ", ".join(f"o.{ident(c)}" for c in schema.names)
    after = ", ".join(f"n.{ident(c)}" for c in schema.names)
    different = " OR ".join(f"o.{ident(c)} IS DISTINCT FROM n.{ident(c)}" for c in schema.names)
    marker = ident(schema.keys[0])
    return f"""SELECT CASE WHEN o.{marker} IS NULL THEN 'insert'
                            WHEN n.{marker} IS NULL THEN 'delete'
                            ELSE 'update' END,
                    {before}, {after}
              FROM snapshot_old o FULL OUTER JOIN snapshot_new n ON {on}
              WHERE o.{marker} IS NULL OR n.{marker} IS NULL OR ({different})
              ORDER BY {keys}"""


def compare(old: Path, new: Path, schema: Schema, output: Path) -> dict:
    counts = dict.fromkeys(KINDS, 0)
    digest = hashlib.sha256()
    n = len(schema.columns)
    with connect() as conn:
        old_count = load_snapshot(conn, old, schema, "snapshot_old", "old snapshot")
        new_count = load_snapshot(conn, new, schema, "snapshot_new", "new snapshot")
        old_digest = _snapshot_digest(conn, schema, _ordered_snapshot(schema, "snapshot_old"))
        new_digest = _snapshot_digest(conn, schema, _ordered_snapshot(schema, "snapshot_new"))
        with staged_output(output) as temp, temp.open("wb") as stream:
            stream.write(canonical_json({"kind": "manifest", "version": VERSION, "schema_sha256": schema.fingerprint}))
            for row in _rows(conn.execute(_event_query(schema))):
                kind = row[0]
                before = None if kind == "insert" else _wire_image(schema, row[1:1+n])
                after = None if kind == "delete" else _wire_image(schema, row[1+n:])
                key = [((before if after is None else after)[k]) for k in schema.keys]
                changed = [name for name in schema.names
                           if kind != "update" or before[name] != after[name]]
                data = canonical_json({
                    "kind": kind, "key": key, "before": before, "after": after,
                    "changed": changed,
                })
                stream.write(data)
                digest.update(data)
                counts[kind] += 1
            totals = {**counts, "old_rows": old_count, "new_rows": new_count, "unchanged": old_count - counts["update"] - counts["delete"]}
            stream.write(canonical_json({"kind": "footer", **totals, "events_sha256": digest.hexdigest(),
                                         "old_sha256": old_digest, "new_sha256": new_digest}))
    return totals


def _create_event_table(conn, schema: Schema):
    keys = [schema.columns[pos].sql_type for pos in schema.key_positions]
    images = [col.sql_type for col in schema.columns]
    key_defs = [f"k_{i} {kind} NOT NULL" for i, kind in enumerate(keys)]
    before = [f"b_{i} {kind}" for i, kind in enumerate(images)]
    after = [f"a_{i} {kind}" for i, kind in enumerate(images)]
    fields = ["kind VARCHAR NOT NULL", *key_defs, *before, *after]
    conn.execute(f"CREATE TEMP TABLE cdc ({', '.join(fields)})")
    # Same-length typed vectors unnest in lockstep. One query per batch:
    # binding values this way avoids both SQL interpolation and per-row inserts.
    arrays = [f"unnest(CAST(? AS {kind}[]))" for kind in ("VARCHAR", *keys, *images, *images)]
    return f"INSERT INTO cdc SELECT {', '.join(arrays)}"


def _insert_events(conn, sql, rows):
    conn.execute(sql, [list(values) for values in zip(*rows)])


def _parse_event(obj, schema: Schema) -> tuple:
    if not isinstance(obj, dict) or set(obj) != {"kind", "key", "before", "after", "changed"}:
        raise AuditError("invalid CDC event fields")
    kind, raw_key = obj["kind"], obj["key"]
    if kind not in KINDS or not isinstance(raw_key, list) or len(raw_key) != len(schema.keys):
        raise AuditError("invalid CDC event kind or key")
    absent = (None,) * len(schema.columns)
    if (kind == "insert") != (obj["before"] is None) or (kind == "delete") != (obj["after"] is None):
        raise AuditError("invalid CDC before/after shape")
    before = absent if kind == "insert" else _nonnull_image(schema, obj["before"], "before")
    after = absent if kind == "delete" else _nonnull_image(schema, obj["after"], "after")
    keys = tuple(schema.columns[idx].from_wire(v) for v, idx in zip(raw_key, schema.key_positions))
    for image in (before, after):
        if image is not absent and tuple(image[i] for i in schema.key_positions) != keys:
            raise AuditError("event key does not match its images")
    expected = [c.name for c, old, new in zip(schema.columns, before, after) if kind != "update" or old != new]
    if obj["changed"] != expected or (kind == "update" and not expected):
        raise AuditError("event changed columns do not match its images")
    return (kind, *keys, *before, *after)


def _strict_canonical_line(data: bytes):
    obj = parse_json(data)
    try:
        if canonical_json(obj) != data:
            raise AuditError("CDC lines must be canonical JSON with a line terminator")
    except UnicodeError as exc:
        raise AuditError("CDC contains invalid Unicode escapes") from exc
    return obj


def load_report(conn, path: Path, schema: Schema) -> dict:
    sql = _create_event_table(conn, schema)
    counts = Counter(dict.fromkeys(KINDS, 0))
    digest = hashlib.sha256()
    pending = []
    footer = None
    prior_key = None
    with path.open("rb") as source:
        manifest = _strict_canonical_line(source.readline())
        expected = {"kind": "manifest", "version": VERSION, "schema_sha256": schema.fingerprint}
        if manifest != expected or type(manifest["version"]) is not int:
            raise AuditError("CDC manifest does not match this schema or version")
        for line in source:
            if footer is not None:
                raise AuditError("unexpected data after CDC footer")
            obj = _strict_canonical_line(line)
            if isinstance(obj, dict) and obj.get("kind") == "footer":
                footer = obj
                continue
            values = _parse_event(obj, schema)
            key = values[1:1+len(schema.keys)]
            if prior_key is not None and key <= prior_key:
                raise AuditError("CDC keys must be unique and strictly ordered")
            prior_key = key
            counts[values[0]] += 1
            digest.update(line)
            pending.append(values)
            if len(pending) == INSERT_CHUNK:
                _insert_events(conn, sql, pending)
                pending.clear()
    if footer is None:
        raise AuditError("CDC footer missing: report may be truncated")
    numeric = {*KINDS, "old_rows", "new_rows", "unchanged"}
    hashes = {"events_sha256", "old_sha256", "new_sha256"}
    if set(footer) != {"kind", *hashes, *numeric} or any(
        type(footer[k]) is not int or footer[k] < 0 for k in numeric
    ):
        raise AuditError("invalid CDC footer totals")
    if any(type(footer[k]) is not str or len(footer[k]) != 64
           or not set(footer[k]) <= set("0123456789abcdef") for k in hashes):
        raise AuditError("invalid CDC footer hash")
    if (footer["events_sha256"] != digest.hexdigest() or any(footer[k] != counts[k] for k in KINDS)
            or footer["old_rows"] != footer["unchanged"] + counts["update"] + counts["delete"]
            or footer["new_rows"] != footer["unchanged"] + counts["update"] + counts["insert"]):
        raise AuditError("CDC footer digest or totals do not match the report")
    if pending:
        _insert_events(conn, sql, pending)
    return footer


def replay(base: Path, report: Path, schema: Schema, output: Path) -> dict:
    if output.suffix.lower() != ".parquet":
        raise AuditError("replay output must have a .parquet suffix")
    with connect() as conn:
        count = load_snapshot(conn, base, schema, "base", "base snapshot")
        footer = load_report(conn, report, schema)
        if count != footer["old_rows"]:
            raise AuditError("base snapshot row count differs from the CDC report")
        on = " AND ".join(f"b.{ident(k)} = c.k_{i}" for i, k in enumerate(schema.keys))
        before_mismatch = " OR ".join(f"b.{ident(c)} IS DISTINCT FROM c.b_{i}" for i, c in enumerate(schema.names))
        marker = ident(schema.keys[0])
        failures = conn.execute(f"""
            SELECT count(*) FROM cdc c LEFT JOIN base b ON {on}
            WHERE (c.kind = 'insert' AND b.{marker} IS NOT NULL)
               OR (c.kind <> 'insert' AND (b.{marker} IS NULL OR ({before_mismatch})))
        """).fetchone()[0]
        if failures:
            raise AuditError(f"{failures} event(s) do not match the supplied base before images")
        if _snapshot_digest(conn, schema, _ordered_snapshot(schema, "base")) != footer["old_sha256"]:
            raise AuditError("base snapshot digest differs; untouched rows may have drifted")
        keep = ", ".join(f"b.{ident(c)}" for c in schema.names)
        added = ", ".join(f"c.a_{i} AS {ident(c)}" for i, c in enumerate(schema.names))
        key_order = ", ".join(map(ident, schema.keys))
        query = f"""
            SELECT * FROM (
                SELECT {keep} FROM base b ANTI JOIN cdc c ON {on}
                UNION ALL
                SELECT {added} FROM cdc c WHERE kind IN ('insert', 'update')
            ) ORDER BY {key_order}
        """
        if _snapshot_digest(conn, schema, query) != footer["new_sha256"]:
            raise AuditError("replayed snapshot does not match the target digest")
        with staged_output(output) as temp:
            conn.execute(f"COPY ({query}) TO {string_literal(str(temp))} (FORMAT PARQUET)")
        return {"old_rows": count, "new_rows": footer["new_rows"],
                "insert": footer["insert"], "update": footer["update"], "delete": footer["delete"]}
