"""Explicit, stable logical types and JSON wire representations."""

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re


class AuditError(Exception):
    """Invalid input, unsafe reconciliation, or inconsistent report."""


def _unique_properties(pairs):
    obj = {}
    for name, value in pairs:
        if name in obj:
            raise AuditError(f"duplicate JSON property {name!r}")
        obj[name] = value
    return obj


def _reject_constant(value):
    raise AuditError(f"non-JSON constant {value!r}")


def parse_json(data):
    try:
        return json.loads(
            data, object_pairs_hook=_unique_properties, parse_constant=_reject_constant
        )
    except (ValueError, UnicodeError) as exc:
        raise AuditError(f"invalid JSON: {exc}") from exc


def canonical_json(value) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                       allow_nan=False) + "\n").encode("utf-8")


def ident(name: str) -> str:
    """Quote a SQL identifier, not an expression or a data value."""
    return '"' + name.replace('"', '""') + '"'


def string_literal(value: str) -> str:
    """SQL string literal for COPY target; input scans use bound parameters."""
    return "'" + value.replace("'", "''") + "'"


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool
    precision: int | None = None
    scale: int | None = None

    @property
    def sql_type(self) -> str:
        if self.type == "decimal":
            return f"DECIMAL({self.precision},{self.scale})"
        return {"text": "VARCHAR", "integer": "BIGINT", "boolean": "BOOLEAN",
                "timestamp": "TIMESTAMP"}[self.type]

    def wire(self, value):
        if value is None:
            return None
        if self.type == "decimal":
            # Honor scale regardless of the context precision or scientific notation.
            return format(value.copy_abs() if value.is_zero() else value, f".{self.scale}f")
        if self.type == "timestamp":
            utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
            return utc.isoformat(timespec="microseconds").replace("+00:00", "Z")
        return value

    def from_wire(self, value):
        if value is None:
            if not self.nullable:
                raise AuditError(f"null is not allowed for {self.name!r}")
            return None
        if self.type == "text":
            if type(value) is str and "\x00" not in value:
                return value
        elif self.type == "integer":
            if type(value) is int and -(1 << 63) <= value < (1 << 63):
                return value
        elif self.type == "boolean":
            if type(value) is bool:
                return value
        elif self.type == "decimal" and type(value) is str:
            frac = rf"\.[0-9]{{{self.scale}}}" if self.scale else ""
            if re.fullmatch(r"-?(?:0|[1-9][0-9]*)" + frac, value):
                digits = value.lstrip("-").split(".", 1)[0].lstrip("0")
                if len(digits) <= self.precision - self.scale:
                    out = Decimal(value)
                    if self.wire(out) == value:
                        return out
        elif self.type == "timestamp" and type(value) is str:
            if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z", value):
                try:
                    out = datetime.fromisoformat(value[:-1] + "+00:00")
                    if self.wire(out) == value:
                        return out.replace(tzinfo=None)
                except ValueError:
                    pass
        raise AuditError(f"invalid CDC value for {self.name!r}")


@dataclass(frozen=True)
class Schema:
    columns: tuple[Column, ...]
    keys: tuple[str, ...]

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)

    @property
    def key_positions(self) -> tuple[int, ...]:
        return tuple(self.names.index(key) for key in self.keys)

    @property
    def fingerprint(self) -> str:
        cols = []
        for col in self.columns:
            item = {"name": col.name, "type": col.type, "nullable": col.nullable}
            if col.type == "decimal":
                item.update(precision=col.precision, scale=col.scale)
            cols.append(item)
        return hashlib.sha256(canonical_json({"columns": cols, "keys": self.keys})).hexdigest()


def load_schema(path: Path) -> Schema:
    raw = parse_json(path.read_bytes())
    if not isinstance(raw, dict) or set(raw) != {"keys", "columns"}:
        raise AuditError("schema must contain only keys and columns")
    keys = raw["keys"]
    items = raw["columns"]
    if not isinstance(keys, list) or not keys or not all(type(k) is str for k in keys):
        raise AuditError("keys must be a nonempty list of column names")
    if len(set(keys)) != len(keys):
        raise AuditError("duplicate key column in schema")
    if not isinstance(items, list) or not 1 <= len(items) <= 128:
        raise AuditError("schema must declare 1 to 128 columns")
    seen = set()
    cols = []
    for item in items:
        if not isinstance(item, dict) or not {"name", "type"} <= set(item):
            raise AuditError("each column requires a name and type")
        name, kind = item["name"], item["type"]
        if (type(name) is not str or not name or any(ord(ch) < 32 for ch in name)
                or name.casefold().startswith("__da_")):
            raise AuditError("column name is empty, reserved, or contains control characters")
        folded = name.casefold()
        if folded in seen:
            raise AuditError(f"duplicate case-insensitive column name {name!r}")
        seen.add(folded)
        if type(kind) is not str or kind not in {"text", "integer", "boolean", "decimal", "timestamp"}:
            raise AuditError(f"unsupported type for {name!r}")
        allowed_fields = {"name", "type", "nullable"}
        precision = scale = None
        if kind == "decimal":
            allowed_fields |= {"precision", "scale"}
            precision, scale = item.get("precision"), item.get("scale")
            if (type(precision) is not int or type(scale) is not int
                    or not 1 <= precision <= 38 or not 0 <= scale <= precision):
                raise AuditError(f"invalid decimal precision/scale for {name!r}")
        if set(item) - allowed_fields:
            raise AuditError(f"unexpected schema field for {name!r}")
        nullable = item.get("nullable", name not in keys)
        if type(nullable) is not bool or (name in keys and nullable):
            raise AuditError(f"key column {name!r} cannot be nullable, and nullable must be boolean")
        cols.append(Column(name, kind, nullable, precision, scale))
    if not set(keys) <= {c.name for c in cols}:
        raise AuditError("key is not declared in columns")
    return Schema(tuple(cols), tuple(keys))
