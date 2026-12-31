"""Reference tests of the manifest and physical identity algorithm, not Spark/Delta execution."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from generate_sources import generate
spec = importlib.util.spec_from_file_location("bronze_notebook", ROOT / "notebooks" / "01_bronze_manifest_ingestion.py")
bronze = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bronze)

def physical_rows(root, entries):
    for entry in entries:
        data = (root / entry["path"]).read_bytes()
        if len(data) != entry["bytes"] or hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ValueError("File integrity mismatch")
        lines = data.decode("utf-8", errors="strict").split("\n")
        if lines[-1] != "":
            raise ValueError("Missing final newline")
        lines.pop()
        if entry["format"] == "csv" and lines.pop(0) != entry["expected_keys"]:
            raise ValueError("Unexpected CSV header")
        if len(lines) != entry["records"]:
            raise ValueError("Manifest count mismatch")
        for ordinal, line in enumerate(lines, 1):
            yield bronze.row_identity(entry["file_id"], ordinal), entry["file_id"], ordinal, line

def apply_reference(db, root, entries, fail_after=None):
    """SQLite transaction is a reference model for the insert-only key and replay algorithm."""
    with db:
        before = db.total_changes
        for i, row in enumerate(physical_rows(root, entries), 1):
            db.execute("INSERT OR IGNORE INTO raw VALUES(?,?,?,?)", row)
            if fail_after is not None and i == fail_after:
                raise RuntimeError("simulated transaction failure")
        return db.total_changes - before

class BronzeReplayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name) / "input"
        cls.m = generate(cls.root, 1000, 25)
        cls.entries = bronze.validate_manifest(cls.m)
        cls.expected = sum(cls.m["source_counts"].values())
    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()
    def create_db(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE raw(row_id TEXT PRIMARY KEY, file_id TEXT, ordinal INTEGER, payload TEXT)")
        return db
    def test_manifest_guardrails(self):
        for edit in ["bad_version", "path_traversal", "duplicate", "bad_hash", "incorrect_count"]:
            m = copy.deepcopy(self.m)
            if edit == "bad_version": m["schema_version"] = "9.0"
            if edit == "path_traversal": m["files"][0]["path"] = "../secrets.csv"
            if edit == "duplicate": m["files"].append(m["files"][0])
            if edit == "bad_hash": m["files"][0]["sha256"] = "garbage"
            if edit == "incorrect_count": m["source_counts"]["erp_orders"] += 1
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                bronze.validate_manifest(m)
    def test_replay_and_physical_duplicates(self):
        db = self.create_db()
        self.assertEqual(apply_reference(db, self.root, self.entries), self.expected)
        self.assertEqual(apply_reference(db, self.root, self.entries), 0)
        self.assertEqual(db.execute("SELECT count(*) FROM raw").fetchone()[0], self.expected)
        # The same logical file in a different snapshot has the same file identity.
        e = self.entries[0]
        self.assertEqual(e["file_id"], bronze.file_identity(e["path"], e["sha256"]))
        self.assertNotEqual(bronze.row_identity(e["file_id"], 1), bronze.row_identity(e["file_id"], 2))
        self.assertNotEqual(e["file_id"], bronze.file_identity(e["path"], "0"*64))
        # Logical retries stay in raw history, with different physical identifiers.
        ids = []
        for _, _, _, payload in physical_rows(self.root, [x for x in self.entries if x["source"] == "logistics_events"]):
            ids.append(json.loads(payload)["event_id"])
        self.assertGreater(len(ids), len(set(ids)))
    def test_incremental_and_transaction_failure(self):
        db = self.create_db()
        with self.assertRaises(RuntimeError):
            apply_reference(db, self.root, self.entries[:3], fail_after=2)
        self.assertEqual(db.execute("SELECT count(*) FROM raw").fetchone()[0], 0)
        partial = apply_reference(db, self.root, self.entries[:3])
        remaining = apply_reference(db, self.root, self.entries)
        self.assertEqual(partial + remaining, self.expected)
        self.assertEqual(apply_reference(db, self.root, self.entries), 0)
    def test_detect_corruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            entry = self.entries[0]
            dest = Path(tmp) / entry["path"]
            dest.parent.mkdir(parents=True)
            dest.write_bytes((self.root / entry["path"]).read_bytes() + b"corrupt")
            with self.assertRaises(ValueError):
                list(physical_rows(Path(tmp), [entry]))

if __name__ == "__main__":
    unittest.main()
