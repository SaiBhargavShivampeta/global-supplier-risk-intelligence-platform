"""Tests of drift, dashboard structure and control-tower SQL in the reference fixture."""
import importlib.util
import json
from pathlib import Path
import unittest
import numpy as np
import test_gold_analytics as gold_fixture

ROOT=Path(__file__).resolve().parents[1]
def load(path):
    spec=importlib.util.spec_from_file_location(path.stem, path)
    mod=importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod
governance=load(ROOT/"notebooks"/"07_model_governance.py")
tower=load(ROOT/"notebooks"/"08_control_tower.py")
dash=load(ROOT/"src"/"build_dashboard.py")

class ReleaseTests(unittest.TestCase):
    def test_registry_identity_precedes_tags(self):
        from types import SimpleNamespace as Version
        tag = {"source_run_id": "current"}
        match = governance.matches_source_run
        self.assertFalse(match(Version(run_id="prior", tags=tag), "current"))
        self.assertTrue(match(Version(run_id="current", tags=None), "current"))
        record = {"key": "source_run_id", "value": "current"}
        for tags in (tag, lambda: tag, [record], [Version(**record)]):
            self.assertTrue(match(Version(run_id=None, tags=tags), "current"))
        self.assertFalse(match(Version(run_id=None, tags=[]), "current"))

    def test_registry_requires_ready_artifact(self):
        from types import SimpleNamespace
        for status in ("FAILED_REGISTRATION", "PENDING_REGISTRATION", None):
            for reused in (True, False):
                self.assertEqual(governance.registry_state(SimpleNamespace(status=status), reused),
                                 "REGISTRY_NOT_READY")
        ready=SimpleNamespace(status="READY")
        self.assertEqual(governance.registry_state(ready, True), "REUSED")
        self.assertEqual(governance.registry_state(ready, False), "REGISTERED")

    def test_drift(self):
        a=np.arange(100,dtype=float)
        self.assertAlmostEqual(governance.feature_drift(a,a)[0],0)
        self.assertGreater(governance.feature_drift(a,a+100)[0],.25)
        self.assertGreater(governance.feature_drift(np.ones(100),np.ones(100)*2)[0],.25)
        self.assertEqual(governance.feature_drift(a,a[:22])[3],"LOW_SAMPLE")
        self.assertEqual(governance.feature_drift([np.nan],[0])[3],"NO_REFERENCE")

    def test_dashboard_structure(self):
        spec=json.loads((ROOT/"dashboards"/"supplier_control_tower.lvdash.json").read_text())
        self.assertEqual(spec,dash.dashboard())
        datasets={x["name"] for x in spec["datasets"]}
        names=set()
        for page in spec["pages"]:
            occupied=set()
            for item in page["layout"]:
                w=item["widget"]; pos=item["position"]
                self.assertNotIn(w["name"],names); names.add(w["name"])
                self.assertIn(w["queries"][0]["query"]["datasetName"],datasets)
                self.assertLessEqual(pos["x"]+pos["width"],12)
                cells={(x,y) for x in range(pos["x"],pos["x"]+pos["width"]) for y in range(pos["y"],pos["y"]+pos["height"])}
                self.assertFalse(occupied & cells); occupied|=cells
        self.assertEqual(len(spec["pages"]),3)
        self.assertGreaterEqual(len(names),20)

    def test_control_tower_no_unscored_supplier_loss(self):
        gold_fixture.GoldTests.setUpClass()
        db=gold_fixture.GoldTests.db
        try:
            db.execute("CREATE VIEW fact_order_line AS SELECT * FROM fact")
            db.execute("CREATE TABLE supplier_risk_predictions(supplier_id TEXT,prediction_at TEXT,risk_probability REAL,alert BOOLEAN,model_name TEXT,mlflow_run_id TEXT)")
            db.execute("CREATE TABLE supplier_risk_explanations(supplier_id TEXT,prediction_at TEXT,mlflow_run_id TEXT,feature TEXT,probability_delta REAL,sensitivity_rank INT)")
            db.execute("INSERT INTO supplier_risk_predictions VALUES ('SUP000005','2026-01-01',0.8,1,'rf','run1')")
            db.execute("INSERT INTO supplier_risk_explanations VALUES ('SUP000005','2026-01-01','run1','late_rate_90d',0.2,1)")
            for name,q in tower.control_queries("workspace").items():
                if name=="control_tower_pipeline_quality": continue
                for schema in ("enterprise_gold","enterprise_silver","enterprise_bronze"):
                    q=q.replace("workspace."+schema+".","")
                db.execute(f"CREATE VIEW {name} AS "+q)
            self.assertEqual(db.execute("SELECT COUNT(*),COUNT(DISTINCT supplier_id) FROM control_tower_suppliers").fetchone(),(125,125))
            self.assertEqual(db.execute("SELECT COUNT(*) FROM control_tower_suppliers WHERE risk_status='NOT_SCORED' AND risk_probability IS NULL").fetchone()[0],124)
            self.assertEqual(db.execute("SELECT order_lines,suppliers,scored_suppliers,not_scored,review_alerts FROM control_tower_overview").fetchone(),(10000,125,1,124,1))
        finally:
            gold_fixture.GoldTests.tearDownClass()

if __name__=="__main__":
    unittest.main()
