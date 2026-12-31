"""Local sklearn tournament tests (MLflow and Spark integration are live-only)."""
import importlib.util
from pathlib import Path
import unittest
import test_point_in_time_features as fixture
import numpy as np
import pandas as pd

spec=importlib.util.spec_from_file_location("risk_models",Path(__file__).resolve().parents[1]/"notebooks"/"06_train_supplier_risk_models.py")
risk=importlib.util.module_from_spec(spec)
spec.loader.exec_module(risk)

class RiskModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.PointInTimeTests.setUpClass()
        cls.data=pd.read_sql_query("""SELECT f.*,l.risk_label FROM features f
            LEFT JOIN labels l USING(prediction_at,supplier_id)""",fixture.PointInTimeTests.db)
        cls.data["exposure_index"]/=10000.0
        cls.parts=risk.partition_data(cls.data)
        cls.champion,cls.models=risk.select_models(*cls.parts[:3])

    @classmethod
    def tearDownClass(cls):
        fixture.PointInTimeTests.tearDownClass()

    def test_allowlist_and_partitions(self):
        self.assertEqual(tuple(risk.FEATURES),fixture.pit.FEATURES)
        self.assertEqual(tuple(len(x) for x in self.parts),(238,32,29,72,22))
        self.assertTrue(self.parts[4].risk_label.isna().all())
        invalid=self.data.copy()
        invalid.loc[invalid.split=="SCORE","risk_label"]=1
        with self.assertRaises(ValueError):
            risk.partition_data(invalid)

    def test_model_training_and_reproducible_selection(self):
        self.assertIn("random_forest",self.models)
        self.assertIn("prior_baseline",self.models)
        self.assertIn("hist_gradient_boosting",self.models)
        name,models=risk.select_models(*self.parts[:3])
        self.assertEqual(name,self.champion)
        model,t,m=self.models[name]
        other,t2,m2=models[name]
        np.testing.assert_allclose(risk.probability(model,self.parts[4]),risk.probability(other,self.parts[4]))
        self.assertEqual(t,t2)
        self.assertEqual(m,m2)
        test=risk.metrics(self.parts[3].risk_label,risk.probability(model,self.parts[3]),t)
        self.assertEqual(test["tp"]+test["tn"]+test["fp"]+test["fn"],72)
        self.assertTrue(0<=test["average_precision"]<=1)

    def test_threshold_cost(self):
        y=np.array([1,0,1,0])
        p=np.array([.8,.7,.6,.2])
        t=risk.choose_threshold(y,p)
        self.assertAlmostEqual(t,.6)
        metrics=risk.metrics(y,p,t)
        self.assertEqual(metrics["policy_cost"],1)
        self.assertEqual(metrics["alert_all_cost"],2)
        self.assertEqual(metrics["alert_none_cost"],6)
        self.assertEqual(metrics["alert_rate"],.75)

if __name__=="__main__":
    unittest.main()
