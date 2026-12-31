import csv
import hashlib
import json
import sys
import tempfile
import unittest
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from generate_sources import CONTRACTS, generate, parse_ts

def read(root, manifest, source):
    result = []
    for file in manifest["files"]:
        rel = file["path"]
        if rel.startswith(source + "/"):
            with (root / rel).open(encoding="utf-8", newline="") as f:
                rows = list(csv.DictReader(f)) if rel.endswith(".csv") else [json.loads(line) for line in f]
            assert len(rows) == file["records"]
            for row in rows:
                assert f"arrival_month={row['arrived_at'][:7]}" in rel
                assert set(row) == set(CONTRACTS[source][1])
                assert parse_ts(row["arrived_at"]) >= parse_ts(row["event_at"])
                assert parse_ts(row["event_at"]) < parse_ts(manifest["business_cutoff_exclusive"])
            result.extend(rows)
    return result

class SourceContractsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name) / "one"
        cls.m = generate(cls.root, 1400, 30, 42)
        cls.rows = {s: read(cls.root, cls.m, s) for s in CONTRACTS}
    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()
    def test_manifest_and_partition_contract(self):
        for source, rows in self.rows.items():
            self.assertEqual(len(rows), self.m["source_counts"][source])
        for f in self.m["files"]:
            payload = (self.root / f["path"]).read_bytes()
            self.assertEqual(len(payload), f["bytes"])
            self.assertEqual(hashlib.sha256(payload).hexdigest(), f["sha256"])
    def test_determinism_and_no_overwrite(self):
        other = Path(self.tmp.name) / "two"
        self.assertEqual(generate(other, 1400, 30, 42), self.m)
        with self.assertRaises(FileExistsError):
            generate(self.root, 1400, 30, 42)
    def test_supplier_versions_and_orders(self):
        master = defaultdict(list)
        for e in self.rows["supplier_cdc"]:
            master[e["supplier_id"]].append(e)
        self.assertEqual(len(master), 30)
        for versions in master.values():
            versions.sort(key=lambda e: e["event_at"])
            self.assertEqual(versions[0]["operation"], "I")
            self.assertEqual([e["supplier_version"] for e in versions], list(range(1, len(versions)+1)))
        base = [e for e in self.rows["erp_orders"] if e["order_line_id"].startswith("POL")]
        self.assertEqual(len({e["order_line_id"] for e in base}), 1400)
        self.assertTrue(all(e["supplier_id"] in master and int(e["quantity"]) > 0 for e in base))
        headers = defaultdict(set)
        for e in base:
            headers[e["order_id"]].add((e["supplier_id"], e["event_at"], e["currency"], e["facility_id"]))
        self.assertTrue(all(len(v) == 1 for v in headers.values()))
    def test_faults_and_idempotent_keys(self):
        order = self.rows["erp_orders"]
        logistics = self.rows["logistics_events"]
        qc = self.rows["quality_inspections"]
        faults = self.m["expected_anomalies"]
        self.assertEqual(sum(int(r["quantity"]) < 0 for r in order), faults["erp_orders_negative_quantity"])
        self.assertEqual(sum(r["supplier_id"] == "UNKNOWN" for r in order), faults["erp_orders_unknown_supplier"])
        self.assertEqual(len(order) - len({r["event_id"] for r in order}), faults["erp_orders_duplicate_retry"])
        self.assertEqual(len(logistics) - len({r["event_id"] for r in logistics}), faults["logistics_events_duplicate_retry"])
        self.assertEqual(sum(int(r["defective_units"]) > int(r["inspected_units"]) for r in qc), faults.get("quality_inspections_defects_exceed_units", 0))
        for source in ["erp_orders", "logistics_events"]:
            seen = {}
            for row in self.rows[source]:
                payload = {k: v for k, v in row.items() if k != "arrived_at"}
                if row["event_id"] in seen:
                    self.assertEqual(payload, seen[row["event_id"]])
                seen[row["event_id"]] = payload
    def test_shipment_quality_financial_relationships(self):
        orders = {r["order_line_id"]: r for r in self.rows["erp_orders"] if r["order_line_id"].startswith("POL")}
        events = {r["event_id"]: r for r in self.rows["logistics_events"]}
        shipments = defaultdict(dict)
        shipped = Counter()
        for r in events.values():
            self.assertIn(r["order_line_id"], orders)
            shipments[r["shipment_id"]][r["event_type"]] = r
            if r["event_type"] == "DELIVERED":
                shipped[r["order_line_id"]] += r["quantity"]
        for q in shipped:
            self.assertLessEqual(shipped[q], int(orders[q]["quantity"]))
        observed = 0
        for s in shipments.values():
            if "DELIVERED" in s:
                self.assertIn("DISPATCHED", s)
                self.assertLess(s["DISPATCHED"]["event_at"], s["DELIVERED"]["event_at"])
                observed += s["DISPATCHED"]["arrived_at"] > s["DELIVERED"]["arrived_at"]
        self.assertGreaterEqual(observed, self.m["expected_anomalies"]["logistics_events_out_of_order_dispatch"])
        for r in self.rows["quality_inspections"]:
            ship = shipments[r["shipment_id"]]["DELIVERED"]
            self.assertGreaterEqual(r["event_at"], ship["event_at"])
            self.assertLessEqual(int(r["inspected_units"]), ship["quantity"])
        issued = {}
        for r in sorted(self.rows["finance_events"], key=lambda r: r["event_at"]):
            ship = shipments[r["shipment_id"]]["DELIVERED"]
            order = orders[r["order_line_id"]]
            self.assertEqual(Decimal(r["amount"]), ship["quantity"] * Decimal(order["unit_price"]))
            self.assertEqual(r["currency"], order["currency"])
            if r["event_type"] == "ISSUED":
                issued[r["invoice_id"]] = r
            else:
                self.assertIn(r["invoice_id"], issued)
                self.assertGreater(r["event_at"], issued[r["invoice_id"]]["event_at"])

if __name__ == "__main__":
    unittest.main()
