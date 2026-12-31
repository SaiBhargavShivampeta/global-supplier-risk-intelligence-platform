"""Test shared temporal SQL using the seeded SQLite relational reference."""
import importlib.util
from pathlib import Path
import unittest
import test_integrity_and_scd2 as fixture

spec=importlib.util.spec_from_file_location("pit",Path(__file__).resolve().parents[1]/"notebooks"/"05_point_in_time_features.py")
pit=importlib.util.module_from_spec(spec)
spec.loader.exec_module(pit)

class PointInTimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.IntegrityTests.setUpClass()
        cls.db=fixture.IntegrityTests.db
        cls.db.execute("CREATE INDEX pit_order_promised ON erp_orders(promised_at,arrived_at)")
        cls.db.execute("CREATE INDEX pit_delivery_line ON logistics_events(order_line_id,event_type,arrived_at)")
        cls.db.execute("CREATE INDEX pit_quality_time ON quality_inspections(event_at,arrived_at)")
        cls.db.execute("CREATE TABLE calendar(prediction_at TEXT,history_start TEXT,horizon_end TEXT,label_maturity TEXT,split TEXT)")
        cls.db.executemany("INSERT INTO calendar VALUES (?,?,?,?,?)",pit.calendar_rows())
        cls.db.execute("CREATE TABLE features AS "+pit.feature_query("","calendar"))
        cls.db.execute("CREATE TABLE labels AS "+pit.label_query("","calendar"))
        cls.db.commit()

    @classmethod
    def tearDownClass(cls):
        fixture.IntegrityTests.tearDownClass()

    def test_temporal_splits_and_labels(self):
        for split in ("TRAIN","VALIDATION","TEST"):
            n,labeled,positive=self.db.execute("""SELECT COUNT(*),COUNT(l.risk_label),SUM(l.risk_label)
              FROM features f LEFT JOIN labels l USING(prediction_at,supplier_id) WHERE f.split=?""",(split,)).fetchone()
            self.assertEqual(n,labeled)
            self.assertGreater(positive,0)
            self.assertLess(positive,n)
        self.assertEqual(self.db.execute("""SELECT COUNT(*) FROM features f JOIN labels l USING(prediction_at,supplier_id)
            WHERE f.known_due_next_30d<>l.label_due_lines OR f.split='SCORE'""").fetchone()[0],0)
        for prior,next_ in [("TRAIN","VALIDATION"),("VALIDATION","TEST"),("TEST","SCORE")]:
            last=self.db.execute("SELECT MAX(label_maturity) FROM calendar WHERE split=?",(prior,)).fetchone()[0]
            first=self.db.execute("SELECT MIN(prediction_at) FROM calendar WHERE split=?",(next_,)).fetchone()[0]
            self.assertLessEqual(last,first)
        self.assertGreater(self.db.execute("SELECT COUNT(*) FROM features WHERE split='SCORE'").fetchone()[0],0)

    def test_no_future_receipts_in_features(self):
        d="2025-08-01T00:00:00Z"
        self.db.execute(f"CREATE TEMP VIEW one_calendar AS SELECT * FROM calendar WHERE prediction_at='{d}'")
        sql=pit.feature_query("","one_calendar")+" ORDER BY supplier_id"
        before=self.db.execute(sql).fetchall()
        self.assertGreater(len(before),0)
        self.db.execute("SAVEPOINT future_changes")
        try:
            self.db.execute("UPDATE logistics_events SET quantity=quantity+999 WHERE arrived_at>=?",(d,))
            self.db.execute("UPDATE quality_inspections SET defective_units=defective_units+999 WHERE arrived_at>=?",(d,))
            self.db.execute("UPDATE erp_orders SET quantity=quantity+999 WHERE arrived_at>=?",(d,))
            self.db.execute("UPDATE supplier_cdc SET payment_terms_days=999 WHERE arrived_at>=?",(d,))
            self.assertEqual(before,self.db.execute(sql).fetchall())
        finally:
            self.db.execute("ROLLBACK TO future_changes")
            self.db.execute("RELEASE future_changes")

    def test_feature_allowlist_and_grain(self):
        cols={r[1] for r in self.db.execute("PRAGMA table_info(features)")}
        self.assertTrue(set(pit.FEATURES)<=cols)
        self.assertFalse(any("label" in f for f in pit.FEATURES))
        self.assertEqual(self.db.execute("""SELECT COUNT(*) FROM (SELECT prediction_at,supplier_id FROM features
           GROUP BY prediction_at,supplier_id HAVING COUNT(*)<>1)""").fetchone()[0],0)
        self.assertEqual(self.db.execute("""SELECT COUNT(*) FROM features WHERE payment_terms_days IS NULL OR exposure_index IS NULL
          OR late_history_90d>due_history_90d OR defective_90d>inspected_90d OR on_time_history_units>ordered_history_units""").fetchone()[0],0)

if __name__=="__main__":
    unittest.main()
