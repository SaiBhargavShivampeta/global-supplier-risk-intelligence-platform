import copy
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest

spec = importlib.util.spec_from_file_location("deployment", Path(__file__).resolve().parents[1] / "notebooks/10_deploy_lakeflow_jobs.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class Settings:
    def __init__(self, d):
        self.d = d
        self.name = d["name"]
    def as_dict(self):
        return self.d

class MockClient:
    def __init__(self):
        self.jobs = self
        self.workspace = self
        self.saved = {}
        self.missing = None
    def get_status(self, path):
        if path == self.missing:
            raise RuntimeError("Missing notebook")
        return SimpleNamespace(object_type="NOTEBOOK")
    def list(self, name):
        return [self.get(i) for i, d in self.saved.items() if d["name"] == name]
    def get(self, job_id):
        return SimpleNamespace(job_id=job_id, settings=Settings(self.saved[job_id]))
    def create(self, **kwargs):
        job_id = len(self.saved)+1
        self.saved[job_id] = copy.deepcopy(kwargs)
        return SimpleNamespace(job_id=job_id)

class DeploymentTests(unittest.TestCase):
    def test_bundle_parity(self):
        import yaml
        root = Path(__file__).resolve().parents[1]
        config = yaml.safe_load((root / "databricks.yml").read_text())
        jobs = config["resources"]["jobs"]
        self.assertEqual(set(jobs), {"enterprise_refresh", "incremental_logistics"})
        snapshot = "snapshot_" + "a" * 32
        plans = m.plans("/Users/test/notebooks", "workspace", snapshot)
        for key, plan in zip(("enterprise_refresh", "incremental_logistics"), plans):
            job = jobs[key]
            self.assertFalse({"schedule", "trigger", "continuous", "job_clusters"} & job.keys())
            self.assertEqual(job["max_concurrent_runs"], 1)
            for task in job["tasks"]:
                notebook = task["notebook_task"]
                path = root / notebook["notebook_path"]
                self.assertTrue(path.is_file())
                self.assertEqual(path.resolve().parent, root / "notebooks")
                notebook["notebook_path"] = "/Users/test/notebooks/" + path.stem
                params = notebook["base_parameters"]
                self.assertEqual(params["catalog"], "${var.catalog}")
                params["catalog"] = "workspace"
                if "snapshot_id" in params:
                    self.assertEqual(params["snapshot_id"], "${var.snapshot_id}")
                    params["snapshot_id"] = snapshot
            self.assertEqual(list(map(m.signature, job["tasks"])), list(map(m.signature, plan["tasks"])))

    def setUp(self):
        self.defs = m.plans("/Workspace/Users/example/project/notebooks", "workspace", "snapshot_"+"a"*32)
        self.client = MockClient()
    def test_dag_and_serverless_manual(self):
        tasks = self.defs[0]["tasks"]
        self.assertEqual(len(tasks), 8)
        self.assertEqual(len(self.defs[1]["tasks"]), 1)
        for i, t in enumerate(tasks):
            self.assertEqual(t["depends_on"], [{"task_key": tasks[i-1]["task_key"]}] if i else [])
            self.assertNotIn("new_cluster", t)
            self.assertTrue(t["notebook_task"]["notebook_path"].startswith("/Users/"))
        for d in self.defs:
            self.assertNotIn("schedule", d)
            self.assertEqual(d["max_concurrent_runs"], 1)
        self.assertEqual(tasks[0]["notebook_task"]["base_parameters"]["snapshot_id"], "snapshot_"+"a"*32)
    def test_create_then_reuse(self):
        first = m.deploy(self.client, self.defs, lambda x: x)
        second = m.deploy(self.client, self.defs, lambda x: x)
        self.assertEqual([r[2] for r in first], ["CREATED", "CREATED"])
        self.assertEqual([r[2] for r in second], ["REUSED", "REUSED"])
        self.assertEqual(len(self.client.saved), 2)
    def test_collision_no_overwrite(self):
        self.client.create(**dict(self.defs[1], tags={}))
        with self.assertRaises(RuntimeError):
            m.deploy(self.client, self.defs, lambda x: x)
        self.assertEqual(len(self.client.saved), 1)
    def test_missing_preflight_no_create(self):
        self.client.missing = self.defs[1]["tasks"][0]["notebook_task"]["notebook_path"]
        with self.assertRaises(RuntimeError):
            m.deploy(self.client, self.defs, lambda x: x)
        self.assertEqual(self.client.saved, {})
    def test_invalid_path(self):
        with self.assertRaises(ValueError):
            m.normalize_path("/Users/a/../b")

if __name__ == "__main__":
    unittest.main()
