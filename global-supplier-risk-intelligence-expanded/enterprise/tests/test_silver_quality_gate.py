"""Source contract and independent quality-count reference tests; not Spark execution."""
import csv
import importlib.util
import json
from collections import Counter
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from generate_sources import generate, CONTRACTS
spec = importlib.util.spec_from_file_location("silver_notebook", ROOT / "notebooks" / "02_silver_quality_gate.py")
silver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(silver)

class SilverReferenceTests(unittest.TestCase):
    def test_contract_alignment(self):
        self.assertEqual(set(silver.SOURCES), set(CONTRACTS))
        for source, (fmt, keys) in CONTRACTS.items():
            self.assertEqual(tuple(silver.BASE) + tuple(silver.SOURCES[source]), keys)
            self.assertEqual(source in silver.CSV, fmt == "csv")

    def test_exact_live_fixture_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "fixture"
            manifest = generate(root, 10000, 125, 42)
            all_rows = []
            for entry in manifest["files"]:
                source = entry["path"].split("/")[0]
                with (root / entry["path"]).open() as f:
                    rows = list(csv.DictReader(f)) if source in silver.CSV else [json.loads(line) for line in f]
                all_rows.extend((source, r) for r in rows)
            suppliers = {r["supplier_id"] for s, r in all_rows if s == "supplier_cdc" and r["operation"] == "I"}
            counts = Counter()
            seen = {}
            for source, row in sorted(all_rows, key=lambda x: x[1]["arrived_at"]):
                if ((source == "erp_orders" and (int(row["quantity"]) <= 0 or row["supplier_id"] not in suppliers)) or
                    (source == "quality_inspections" and int(row["defective_units"]) > int(row["inspected_units"]))):
                    counts["QUARANTINED"] += 1
                    continue
                key = source, row["event_id"]
                payload = {k: v for k, v in row.items() if k != "arrived_at"}
                if key in seen:
                    self.assertEqual(seen[key], payload)
                    counts["DUPLICATE"] += 1
                else:
                    seen[key] = payload
                    counts["ACCEPTED"] += 1
            self.assertEqual(sum(counts.values()), 64213)
            self.assertEqual(counts, {"ACCEPTED": 64070, "DUPLICATE": 86, "QUARANTINED": 57})

if __name__ == "__main__":
    unittest.main()
