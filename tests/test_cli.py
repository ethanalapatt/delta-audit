"""Integration tests exercise the CLI, persisted CDC and Parquet output."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import duckdb


ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"


class CLI(unittest.TestCase):
    def setUp(self):
        resource = tempfile.TemporaryDirectory(prefix="delta-audit-test-")
        self.addCleanup(resource.cleanup)
        self.directory = Path(resource.name)
        self.schema = EXAMPLES / "schema.json"
        self.old = EXAMPLES / "old.csv"
        self.new = EXAMPLES / "new.csv"
        self.cdc = self.directory / "changes.jsonl"
        self.replayed = self.directory / "replay.parquet"

    def cli(self, command, old, new, output, status=0):
        task = subprocess.run(
            [sys.executable, "-m", "delta_audit", command, str(old), str(new),
             "--schema", str(self.schema), "--output", str(output)],
            check=False, text=True, capture_output=True, timeout=12,
        )
        self.assertEqual(task.returncode, status, (task.stdout, task.stderr))
        if status:
            self.assertFalse(task.stdout)
            return task.stderr
        return json.loads(task.stdout)

    def case(self, name, content):
        path = self.directory / name
        path.write_text(content, encoding="utf-8")
        return path

    def rows(self):
        return [json.loads(s) for s in self.cdc.read_text().splitlines()]

    def compare_example(self):
        return self.cli("compare", self.old, self.new, self.cdc)

    def test_example_cdc_and_verified_replay(self):
        stats = self.compare_example()
        self.assertEqual(stats, dict(insert=1, update=1, delete=1, unchanged=1, old_rows=3, new_rows=3))
        manifest, insert, update, delete, footer = self.rows()
        self.assertEqual(manifest["version"], 1)
        self.assertEqual([insert["kind"], update["kind"], delete["kind"]], ["insert", "update", "delete"])
        self.assertEqual([insert["key"], update["key"], delete["key"]], [["east", 104], ["west", 102], ["west", 103]])
        self.assertEqual(update["changed"], ["note"])
        self.assertIsNone(update["before"]["note"])
        self.assertEqual(update["after"]["note"], "")
        self.assertEqual(update["after"]["updated_at"], "2026-11-05T17:00:00.000000Z")
        event_lines = self.cdc.read_bytes().splitlines(keepends=True)[1:-1]
        self.assertEqual(footer["events_sha256"], hashlib.sha256(b"".join(event_lines)).hexdigest())
        self.cli("replay", self.old, self.cdc, self.replayed)
        verification = self.cli("compare", self.replayed, self.new, self.directory / "verify.jsonl")
        self.assertEqual(verification["unchanged"], 3)
        self.assertEqual(sum(verification[k] for k in ("insert", "update", "delete")), 0)

    def test_report_bytes_ignore_source_order(self):
        self.compare_example()
        rows = self.new.read_text().splitlines()
        new = self.case("reordered.csv", "\n".join([rows[0], *rows[1:][::-1]]) + "\n")
        alternate = self.directory / "other.jsonl"
        self.cli("compare", self.old, new, alternate)
        self.assertEqual(self.cdc.read_bytes(), alternate.read_bytes())

    def test_lexical_equivalence_and_real_changes(self):
        m = self.case("lexical.csv", self.old.read_text().replace(
            "west,101,12.30,2026-11-05T09:00:00-08:00,true",
            "west,+0101,+012.3000,2026-11-05T18:30:00+01:30,TRUE",
        ))
        self.assertEqual(self.cli("compare", self.old, m, self.cdc)["unchanged"], 3)

    def test_literal_quoted_null_marker_is_not_missing(self):
        m = self.case("quoted-marker.csv", self.old.read_text().replace(
            "2026-11-05T09:00:00-08:00,true,\\N", '2026-11-05T09:00:00-08:00,true,"\\N"',
        ))
        self.assertEqual(self.cli("compare", self.old, m, self.cdc)["update"], 1)
        self.assertEqual(self.rows()[1]["after"]["note"], "\\N")

    def test_duplicate_after_normalization(self):
        cells = self.old.read_text()
        m = self.case("dupe.csv", cells + cells.splitlines()[1].replace("west,101", "west,0101") + "\n")
        error = self.cli("compare", self.old, m, self.cdc, status=2)
        self.assertIn("duplicate composite key", error)
        self.assertFalse(self.cdc.exists())

    def test_prohibited_null_key(self):
        m = self.case("null-key.csv", self.new.read_text().replace("west,102", "west,\\N"))
        error = self.cli("compare", self.old, m, self.cdc, status=2)
        self.assertIn("prohibited NULL", error)
        self.assertFalse(self.cdc.exists())

    def test_inexact_decimal_and_invalid_timestamp(self):
        base = self.old.read_text()
        for pattern, replacement, message in [
            ("12.30", "12.301", "invalid decimal"),
            ("12.30", "1e2", "invalid decimal"),
            ("09:00:00-08:00", "09:00:00", "invalid timestamp"),
            ("09:00:00-08:00", "09:00:00-24:00", "invalid timestamp"),
            ("09:00:00-08:00", "09:00:00.1234567Z", "invalid timestamp"),
            ("09:00:00-08:00", "24:00:00Z", "invalid timestamp"),
        ]:
            with self.subTest(replacement=replacement):
                m = self.case("invalid.csv", base.replace(pattern, replacement, 1))
                self.assertIn(message, self.cli("compare", self.old, m, self.cdc, status=2))
                self.assertFalse(self.cdc.exists())

    def test_schema_mismatch_and_header_duplicates(self):
        for text, message in [
            (self.old.read_text().replace("region,item_id", "region,region", 1), "duplicate source column"),
            (self.old.read_text().replace("region,item_id", "ward,item_id", 1), "schema mismatch"),
            (self.old.read_text().replace("price,updated_at", "price,updated_at,extra", 1), "schema mismatch"),
        ]:
            with self.subTest(message=message):
                m = self.case("header.csv", text)
                self.assertIn(message, self.cli("compare", self.old, m, self.cdc, status=2))

    def test_preexisting_output_never_overwritten(self):
        self.cdc.write_text("keep me")
        self.assertIn("output already exists", self.cli("compare", self.old, self.new, self.cdc, status=2))
        self.assertEqual(self.cdc.read_text(), "keep me")

    def test_changed_base_row_detected_without_output(self):
        self.compare_example()
        changed = self.case("wrong-base.csv", self.old.read_text().replace("7.10", "7.11", 1))
        error = self.cli("replay", changed, self.cdc, self.replayed, status=2)
        self.assertIn("before images", error)
        self.assertFalse(self.replayed.exists())

    def test_untouched_base_row_drift_detected(self):
        self.compare_example()
        changed = self.case("wrong-base.csv", self.old.read_text().replace("12.30", "12.31", 1))
        error = self.cli("replay", changed, self.cdc, self.replayed, status=2)
        self.assertIn("base snapshot digest", error)
        self.assertFalse(self.replayed.exists())

    def test_truncated_and_modified_cdc_rejected(self):
        self.compare_example()
        lines = self.cdc.read_bytes().splitlines(keepends=True)
        self.cdc.write_bytes(b"".join(lines[:-1]))
        self.assertIn("footer missing", self.cli("replay", self.old, self.cdc, self.replayed, status=2))
        self.cdc.write_bytes(b"".join(lines).replace(b"new listing", b"bad listing"))
        self.assertIn("digest or totals", self.cli("replay", self.old, self.cdc, self.replayed, status=2))
        self.assertFalse(self.replayed.exists())

    def test_changed_target_fingerprint_is_rejected(self):
        self.compare_example()
        raw = self.cdc.read_bytes()
        fingerprint = self.rows()[-1]["new_sha256"]
        self.cdc.write_bytes(raw.replace(fingerprint.encode(), b"0" * 64))
        self.assertIn("target digest", self.cli("replay", self.old, self.cdc, self.replayed, status=2))
        self.assertFalse(self.replayed.exists())

    def test_supports_quoted_identifiers_paths_and_large_decimal(self):
        odd = 'id "quoted"; SELECT 1'
        self.schema = self.case("custom.json", json.dumps({
            "keys": [odd], "columns": [
                {"name": odd, "type": "text"},
                {"name": "amount", "type": "decimal", "precision": 38, "scale": 4},
            ]
        }))
        header = '"' + odd.replace('"', '""') + '",amount\n'
        a = "1234567890123456789012345678901234.5678"
        b = "1234567890123456789012345678901234.5679"
        old = self.case("old''.csv", header + f"ÿ,{a}\n")
        new = self.case("new.csv", header + f"ÿ,{b}\n")
        out = self.directory / "quote's.parquet"
        self.assertEqual(self.cli("compare", old, new, self.cdc)["update"], 1)
        self.assertEqual(self.rows()[1]["after"]["amount"], b)
        self.cli("replay", old, self.cdc, out)
        self.assertEqual(self.cli("compare", out, new, self.directory / "verify.jsonl")["unchanged"], 1)

    def test_reject_parquet_floats_for_exact_decimal(self):
        self.schema = self.case("decimal.json", '{"keys":["id"],"columns":[{"name":"id","type":"integer"},{"name":"x","type":"decimal","precision":7,"scale":2}]}')
        p = self.directory / "float.parquet"
        with duckdb.connect() as conn:
            conn.execute("COPY (SELECT 1 id, 1.23::DOUBLE x) TO ? (FORMAT PARQUET)", [str(p)])
        self.assertIn("incompatible physical type DOUBLE", self.cli("compare", p, p, self.cdc, status=2))

    def test_native_zoned_parquet_preserves_instant(self):
        self.schema = self.case("ts.json", '{"keys":["id"],"columns":[{"name":"id","type":"integer"},{"name":"ts","type":"timestamp"}]}')
        expected = self.case("zoned.csv", "id,ts\n1,2026-11-05T19:00:00+02:00\n")
        p = self.directory / "zoned.parquet"
        with duckdb.connect() as conn:
            conn.execute("COPY (SELECT 1 id, TIMESTAMPTZ '2026-11-05 17:00:00+00' ts) TO ? (FORMAT PARQUET)", [str(p)])
        self.assertEqual(self.cli("compare", p, expected, self.cdc)["unchanged"], 1)

    def test_reject_native_submicrosecond_timestamp(self):
        self.schema = self.case("ts.json", '{"keys":["id"],"columns":[{"name":"id","type":"integer"},{"name":"ts","type":"timestamp"}]}')
        p = self.directory / "nanosecond.parquet"
        with duckdb.connect() as conn:
            conn.execute("COPY (SELECT 1 id, TIMESTAMP_NS '2026-11-05 17:00:00.000000001' ts) TO ? (FORMAT PARQUET)", [str(p)])
        self.assertIn("invalid timestamp", self.cli("compare", p, p, self.cdc, status=2))
        self.assertFalse(self.cdc.exists())

    def test_missing_csv_fields_are_not_synthesized(self):
        text = self.old.read_text()
        m = self.case("short.csv", text.replace("false,retired", "false"))
        self.cli("compare", self.old, m, self.cdc, status=2)
        self.assertFalse(self.cdc.exists())

    def test_empty_snapshot_is_not_null_row(self):
        empty = self.case("empty.csv", self.old.read_text().splitlines()[0] + "\n")
        self.assertEqual(self.cli("compare", self.old, empty, self.cdc)["delete"], 3)
        self.cli("replay", self.old, self.cdc, self.replayed)
        out = self.cli("compare", self.replayed, empty, self.directory / "empty-verify.jsonl")
        self.assertEqual(out["new_rows"], 0)
        self.assertEqual(out["old_rows"], 0)


if __name__ == "__main__":
    unittest.main()
