"""Run the shared Gold SQL against seeded relational data; SQLite reference, not Spark."""
import importlib.util
from pathlib import Path
import unittest
import test_integrity_and_scd2 as fixture

ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location("gold",ROOT/"notebooks"/"04_gold_procurement_analytics.py")
gold=importlib.util.module_from_spec(spec)
spec.loader.exec_module(gold)

class GoldTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.IntegrityTests.setUpClass()
        cls.db=fixture.IntegrityTests.db
        cls.db.execute("CREATE TABLE supplier_history AS "+fixture.integrity.history_query(""))
        cls.db.execute("CREATE INDEX gold_fx_key ON fx_rates(rate_date,currency)")
        cls.db.execute("CREATE INDEX gold_supplier_key ON supplier_history(supplier_id,effective_from)")
        # Reference fixture is scaled integer. Convert to dollar and rate units for
        # portable SQL; SQLite uses floating point, so money tests allow tiny error.
        cls.db.execute("UPDATE erp_orders SET unit_price=unit_price/100.0")
        cls.db.execute("UPDATE finance_events SET amount=amount/100.0")
        cls.db.execute("UPDATE fx_rates SET usd_per_unit=usd_per_unit/1000000.0")
        cls.cutoff="2026-01-01T00:00:00Z"
        cls.db.execute("CREATE TABLE fact AS "+gold.fact_query("",cls.cutoff).replace(" AS STRING"," AS TEXT"))
        cls.db.commit()

    @classmethod
    def tearDownClass(cls):
        fixture.IntegrityTests.tearDownClass()

    def one(self,query):
        return self.db.execute(query).fetchone()

    def test_fact_grain_and_source_totals(self):
        self.assertEqual(self.one("SELECT COUNT(*),COUNT(DISTINCT order_line_id) FROM fact"),(10000,10000))
        for col,source,formula,condition in [
            ("ordered_units","erp_orders","SUM(quantity)","1=1"),
            ("delivered_units","logistics_events","SUM(quantity)","event_type='DELIVERED'"),
            ("inspected_units","quality_inspections","SUM(inspected_units)","1=1"),
            ("defective_units","quality_inspections","SUM(defective_units)","1=1"),
            ("invoices_issued","finance_events","COUNT(*)","event_type='ISSUED'"),
            ("invoices_paid","finance_events","COUNT(*)","event_type='PAID'")]:
            self.assertEqual(self.one(f"SELECT SUM({col}) FROM fact"),self.one(f"SELECT {formula} FROM {source} WHERE {condition}"))
        self.assertEqual(self.one("SELECT COUNT(*) FROM fact WHERE delivered_units>ordered_units OR on_time_units>delivered_units OR outstanding_invoice_usd < -0.000001"),(0,))

    def test_money_and_rates(self):
        committed=self.one("""SELECT SUM(o.quantity*o.unit_price*f.usd_per_unit)
        FROM erp_orders o JOIN fx_rates f ON DATE(o.event_at)=f.rate_date AND o.currency=f.currency""")[0]
        invoiced=self.one("""SELECT SUM(i.amount*f.usd_per_unit) FROM finance_events i JOIN fx_rates f
        ON DATE(i.event_at)=f.rate_date AND i.currency=f.currency WHERE i.event_type='ISSUED'""")[0]
        paid=self.one("""SELECT SUM(i.amount*f.usd_per_unit) FROM finance_events i JOIN fx_rates f
        ON DATE(i.event_at)=f.rate_date AND i.currency=f.currency JOIN finance_events p
        ON i.invoice_id=p.invoice_id AND p.event_type='PAID' WHERE i.event_type='ISSUED'""")[0]
        measured=self.one("SELECT SUM(committed_usd),SUM(invoiced_usd),SUM(outstanding_invoice_usd) FROM fact")
        for actual,expected in zip(measured,(committed,invoiced,invoiced-paid)):
            self.assertAlmostEqual(actual,expected,delta=0.01)
        self.db.execute("CREATE TEMP VIEW kpis AS "+gold.aggregate_query("fact",["supplier_id","order_month"]))
        self.assertEqual(self.one("SELECT SUM(order_lines),SUM(ordered_units),SUM(delivered_units) FROM kpis"),self.one("SELECT COUNT(*),SUM(ordered_units),SUM(delivered_units) FROM fact"))
        self.assertEqual(self.one("SELECT COUNT(*) FROM kpis WHERE on_time_complete_rate NOT BETWEEN 0 AND 1 OR defect_rate NOT BETWEEN 0 AND 1 OR fill_rate NOT BETWEEN 0 AND 1"),(0,))

    def test_cutoff_and_overdue(self):
        cutoff="2025-01-01T00:00:00Z"
        q=gold.fact_query("",cutoff).replace(" AS STRING"," AS TEXT")
        self.db.execute("CREATE TEMP VIEW early_fact AS "+q)
        self.assertEqual(self.one("SELECT COUNT(*) FROM early_fact"),self.one(f"SELECT COUNT(*) FROM erp_orders WHERE event_at<'{cutoff}'"))
        self.assertEqual(self.one("SELECT SUM(delivered_units) FROM early_fact"),self.one(f"SELECT SUM(quantity) FROM logistics_events WHERE event_type='DELIVERED' AND event_at<'{cutoff}'"))
        self.assertEqual(self.one(f"SELECT COUNT(*) FROM early_fact WHERE overdue_open_line=1 AND (promised_at>='{cutoff}' OR remaining_units=0)"),(0,))
        with self.assertRaises(ValueError):
            gold.validate_cutoff("2025-02-30T00:00:00Z")

if __name__=="__main__":
    unittest.main()
