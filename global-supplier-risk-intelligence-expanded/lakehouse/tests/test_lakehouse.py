"""Local tests; Spark/Delta integration is verified by the Databricks job itself."""
import importlib.util
import pathlib
import unittest
import numpy as np
import pandas as pd
import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]

def load(name):
    path = ROOT / "notebooks" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

bronze = load("01_bronze_ingestion")
model = load("04_model_forecast")

def pandas_monthly(orders, suppliers):
    o = orders.copy()
    o["month"] = pd.to_datetime(o.order_date).dt.to_period("M").dt.to_timestamp()
    m = o.groupby(["supplier_id", "month"], as_index=False).agg(
        order_count=("order_id", "size"), total_units=("units_ordered", "sum"),
        defective_units=("defective_units", "sum"), late_orders=("late_flag", "sum"),
        total_delay_days=("delay_days", "sum"), total_spend_usd=("order_value_usd", "sum"))
    m = m.merge(suppliers, on="supplier_id", validate="many_to_one")
    m["defect_rate"] = m.defective_units / m.total_units
    m["late_rate"] = m.late_orders / m.order_count
    m["avg_delay_days"] = m.total_delay_days / m.order_count
    m["risk_score"] = (.4*np.clip(m.defect_rate/.15*100, 0, 100)
                       + .3*np.clip(m.late_rate/.5*100, 0, 100)
                       + .15*np.clip(m.avg_delay_days/12*100, 0, 100)
                       + .15*np.clip(m.exposure_index*100, 0, 100)).round(2)
    return m

class LakehouseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.orders, cls.suppliers = bronze.generate_demo()
        cls.monthly = pandas_monthly(cls.orders, cls.suppliers)

    def test_generator_contract(self):
        o, s = self.orders, self.suppliers
        self.assertEqual(len(o), 50_000)
        self.assertEqual(len(s), 125)
        self.assertTrue(o.order_id.is_unique and s.supplier_id.is_unique)
        self.assertTrue(o.supplier_id.isin(s.supplier_id).all())
        self.assertTrue((o.defective_units.between(0, o.units_ordered)).all())
        self.assertTrue(((o.late_flag == 0) == (o.delay_days == 0)).all())

    def test_generator_reproducible(self):
        a, b = bronze.generate_demo(rows=100, suppliers=10)
        c, d = bronze.generate_demo(rows=100, suppliers=10)
        pd.testing.assert_frame_equal(a, c)
        pd.testing.assert_frame_equal(b, d)

    def test_gold_reconciliation_reference(self):
        m = self.monthly
        self.assertEqual(int(m.order_count.sum()), 50_000)
        self.assertTrue(m.risk_score.between(0, 100).all())
        self.assertFalse(m.duplicated(["supplier_id", "month"]).any())

    def test_label_exact_next_calendar_month(self):
        d = self.monthly[self.monthly.supplier_id == self.monthly.supplier_id.iloc[0]].sort_values("month")
        d = d.iloc[[0, 2]].copy()
        _, labeled = model.prepare_monthly(d)
        self.assertEqual(len(labeled), 0, "A skipped calendar month must not become the target")

    def test_temporal_split_and_model(self):
        _, labels = model.prepare_monthly(self.monthly)
        train, val, test = model.chronological_split(labels)
        self.assertLess(train.target_month.max(), val.month.min())
        self.assertLess(val.target_month.max(), test.month.min())
        self.assertNotIn("future_risk_score", model.FEATURES)
        self.assertNotIn("label", model.FEATURES)
        name, fitted, candidates, metrics, split = model.train_candidates(labels)
        self.assertIn(name, candidates)
        self.assertEqual(metrics["rows"], len(test))
        probs = fitted.predict_proba(test[model.FEATURES])[:, list(fitted.classes_).index(1)]
        self.assertTrue(np.all((probs >= 0) & (probs <= 1)))
        print(f"Reference synthetic holdout: {metrics}; champion={name}; split={split}")

    def test_bundle_notebook_paths_and_dag(self):
        config = yaml.safe_load((ROOT / "databricks.yml").read_text())
        tasks = config["resources"]["jobs"]["supplier_risk"]["tasks"]
        visited = set()
        for task in tasks:
            self.assertTrue((ROOT / task["notebook_task"]["notebook_path"]).is_file())
            self.assertTrue({d["task_key"] for d in task.get("depends_on", [])}.issubset(visited))
            visited.add(task["task_key"])
        self.assertEqual(visited, {"bronze", "silver", "gold", "forecast"})

    def test_notebook_python_syntax(self):
        for path in (ROOT / "notebooks").glob("*.py"):
            compile(path.read_text(), str(path), "exec")

if __name__ == "__main__":
    unittest.main()
