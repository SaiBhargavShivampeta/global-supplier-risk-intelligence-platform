"""Execute portable integrity/history SQL against the exact seeded fixture in SQLite.
Databricks integration and Delta writes still need a live execution."""
import csv
from decimal import Decimal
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
def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "notebooks" / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
silver = load("02_silver_quality_gate")
integrity = load("03_silver_integrity_and_scd2")

class IntegrityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name) / "snapshot"
        m = generate(root, 10000, 125, 42)
        cls.db = sqlite3.connect(":memory:")
        rows = []
        for entry in m["files"]:
            source = entry["path"].split("/")[0]
            with (root / entry["path"]).open() as f:
                parsed = list(csv.DictReader(f)) if source in silver.CSV else [json.loads(line) for line in f]
            rows.extend((source, row) for row in parsed)
        suppliers = {r["supplier_id"] for s,r in rows if s=="supplier_cdc" and r["operation"]=="I"}
        for source, spec in silver.SOURCES.items():
            cols = {**silver.BASE, **spec}
            schema = ", ".join(f"{k} {'INTEGER' if t=='int' or t.startswith('decimal') or t=='boolean' else 'TEXT'}" for k,t in cols.items())
            cls.db.execute(f"CREATE TABLE {source} ({schema}, row_id TEXT)")
        seen = set()
        for num, (source,row) in enumerate(sorted(rows, key=lambda item: item[1]["arrived_at"])):
            if ((source=="erp_orders" and (int(row["quantity"])<=0 or row["supplier_id"] not in suppliers)) or
                (source=="quality_inspections" and int(row["defective_units"])>int(row["inspected_units"]))):
                continue
            key = source,row["event_id"]
            if key in seen:
                continue
            seen.add(key)
            cols = {**silver.BASE, **silver.SOURCES[source]}
            vals = []
            for k,t in cols.items():
                v = row[k]
                if t.startswith("decimal"):
                    # Exact scaled integer arithmetic in reference; both money fields share cents.
                    v = int(Decimal(str(v)) * 10**int(t.split(",")[1].rstrip(")")))
                elif t=="int":
                    v = int(v)
                vals.append(v)
            cls.db.execute(f"INSERT INTO {source} VALUES ({','.join('?' for _ in range(len(vals)+1))})", (*vals,str(num)))
        for table, fields in {"erp_orders":["order_line_id"],"supplier_cdc":["supplier_id", "supplier_version"],
                              "logistics_events":["shipment_id","order_line_id"], "finance_events":["invoice_id","shipment_id"],
                              "fx_rates":["rate_date","currency"],"quality_inspections":["shipment_id"]}.items():
            for field in fields:
                cls.db.execute(f"CREATE INDEX ix_{table}_{field} ON {table}({field})")
        cls.db.commit()
        assert len(seen)==64070

    @classmethod
    def tearDownClass(cls):
        cls.db.close()
        cls.tmp.cleanup()

    def count(self, query):
        return self.db.execute("SELECT COUNT(*) FROM ("+query+")").fetchone()[0]

    def test_all_cross_system_rules(self):
        for name, query in integrity.integrity_queries("").items():
            with self.subTest(check=name):
                self.assertEqual(self.count(query), 0)

    def test_scd2_history_and_point_in_time(self):
        history=integrity.history_query("")
        self.assertEqual(self.count(history),150)
        self.assertEqual(self.count(f"SELECT * FROM ({history}) WHERE is_current"),125)
        self.assertEqual(self.count(f"SELECT * FROM ({history}) WHERE effective_to<=effective_from"),0)
        self.assertEqual(self.count(f"""SELECT o.order_line_id FROM erp_orders o LEFT JOIN ({history}) h
            ON o.supplier_id=h.supplier_id AND o.event_at>=h.effective_from
            AND (o.event_at<h.effective_to OR h.effective_to IS NULL)
            GROUP BY o.order_line_id HAVING COUNT(h.supplier_id)<>1"""),0)
        self.assertEqual(self.db.execute(f"SELECT supplier_version,is_current FROM ({history}) WHERE supplier_id='SUP000005' ORDER BY supplier_version").fetchall(),[(1,0),(2,1)])

    def test_late_supplier_change(self):
        # Rebuild history before and after the same update becomes visible.
        history=integrity.history_query("")
        self.db.execute("SAVEPOINT late_supplier")
        try:
            version=self.db.execute("SELECT * FROM supplier_cdc WHERE supplier_id='SUP000005' AND supplier_version=2").fetchone()
            self.db.execute("DELETE FROM supplier_cdc WHERE supplier_id='SUP000005' AND supplier_version=2")
            lookup=f"SELECT supplier_version,effective_to FROM ({history}) WHERE supplier_id='SUP000005' ORDER BY supplier_version"
            self.assertEqual(self.db.execute(lookup).fetchall(),[(1,None)])
            self.db.execute("INSERT INTO supplier_cdc VALUES ("+",".join("?" for _ in version)+")",version)
            boundary=self.db.execute("SELECT event_at FROM supplier_cdc WHERE supplier_id='SUP000005' AND supplier_version=2").fetchone()[0]
            self.assertEqual(self.db.execute(lookup).fetchall(),[(1,boundary),(2,None)])
        finally:
            self.db.execute("ROLLBACK TO late_supplier")
            self.db.execute("RELEASE late_supplier")

    def test_invalid_relations_detected(self):
        queries=integrity.integrity_queries("")
        for sql, check in [
            ("UPDATE supplier_cdc SET supplier_version=9 WHERE supplier_id='SUP000005' AND supplier_version=2","SUPPLIER_VERSION_SEQUENCE"),
            ("UPDATE logistics_events SET quantity=quantity+1 WHERE event_id=(SELECT MIN(event_id) FROM logistics_events WHERE event_type='DELIVERED')","DELIVERY_PREDECESSOR"),
            ("UPDATE finance_events SET amount=amount+1 WHERE event_id=(SELECT MIN(event_id) FROM finance_events WHERE event_type='ISSUED')","INVOICE_SHIPMENT_AND_AMOUNT"),
            ("UPDATE quality_inspections SET shipment_id='MISSING' WHERE inspection_id=(SELECT MIN(inspection_id) FROM quality_inspections)","INSPECTION_DELIVERY_REFERENCE")]:
            with self.subTest(check=check):
                self.db.execute("SAVEPOINT corrupt")
                try:
                    self.db.execute(sql)
                    self.assertGreater(self.count(queries[check]),0)
                finally:
                    self.db.execute("ROLLBACK TO corrupt")
                    self.db.execute("RELEASE corrupt")

if __name__=="__main__":
    unittest.main()
