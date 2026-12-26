# Databricks notebook source
# MAGIC %md
# MAGIC # 10 / Deploy native Lakeflow Jobs
# MAGIC Create two manually triggered serverless jobs using workspace authentication.
# MAGIC No pipeline execution, source generation, schedule activation, or job reset.

# COMMAND ----------
import re
from pathlib import Path

TAG = {"project": "supplier-risk-enterprise", "managed_by": "enterprise-deployer-v1"}
BATCH = (
    ("bronze", "01_bronze_manifest_ingestion"),
    ("silver", "02_silver_quality_gate"),
    ("integrity", "03_silver_integrity_and_scd2"),
    ("gold", "04_gold_procurement_analytics"),
    ("features", "05_point_in_time_features"),
    ("ml", "06_train_supplier_risk_models"),
    ("governance", "07_model_governance"),
    ("control_tower", "08_control_tower"),
)

def normalize_path(path):
    path = path.strip().rstrip("/")
    if path.startswith("/Workspace/"):
        path = path[len("/Workspace"):]
    if not path.startswith("/Users/") or any(p in ("", ".", "..") for p in path[1:].split("/")):
        raise ValueError("Use an absolute /Users/... workspace notebook directory")
    return path

def plans(directory, catalog, snapshot):
    directory = normalize_path(directory)
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    if not re.fullmatch(r"snapshot_[a-f0-9]{32}", snapshot):
        raise ValueError("A valid immutable snapshot ID is required")
    def task(key, notebook, parent=None):
        parameters = {"catalog": catalog}
        if key == "bronze":
            parameters["snapshot_id"] = snapshot
        return {
            "task_key": key,
            "notebook_task": {"notebook_path": f"{directory}/{notebook}",
                              "source": "WORKSPACE", "base_parameters": parameters},
            "depends_on": [{"task_key": parent}] if parent else [],
            "timeout_seconds": 3600,
            "max_retries": 1 if key in ("bronze", "incremental_logistics") else 0,
        }
    return [
        {"name": "Supplier Risk Enterprise | Batch Refresh", "max_concurrent_runs": 1,
         "tags": dict(TAG),
         "tasks": [task(k, n, BATCH[i-1][0] if i else None) for i, (k, n) in enumerate(BATCH)]},
        {"name": "Supplier Risk Enterprise | Incremental Logistics", "max_concurrent_runs": 1,
         "tags": dict(TAG), "tasks": [task("incremental_logistics", "09_incremental_streaming_logistics")]},
    ]

def signature(task):
    nt = task.get("notebook_task") or {}
    return (task["task_key"], normalize_path(nt.get("notebook_path", "")),
            nt.get("source") or "WORKSPACE", nt.get("base_parameters") or {},
            sorted(d["task_key"] for d in task.get("depends_on") or []),
            task.get("timeout_seconds"), task.get("max_retries") or 0,
            task.get("run_if") or "ALL_SUCCESS",
            bool(task.get("existing_cluster_id") or task.get("new_cluster") or task.get("job_cluster_key")))

def assert_matches(settings, plan):
    actual = settings.as_dict()
    if (actual.get("name") != plan["name"]
            or any((actual.get("tags") or {}).get(k) != v for k, v in TAG.items())
            or actual.get("max_concurrent_runs") != 1
            or actual.get("schedule") or actual.get("trigger") or actual.get("continuous")
            or sorted(map(signature, actual.get("tasks") or []))
               != sorted(map(signature, plan["tasks"]))):
        raise RuntimeError(f"Existing job differs from managed definition: {plan['name']}. "
                           "No automatic overwrite or reset. Inspect it in Jobs & Pipelines.")

def deploy(client, definitions, task_factory):
    # Preflight every notebook and existing job before making changes.
    pending = []
    for definition in definitions:
        for task in definition["tasks"]:
            path = task["notebook_task"]["notebook_path"]
            status = client.workspace.get_status(path=path)
            kind = getattr(status.object_type, "value", status.object_type)
            if kind != "NOTEBOOK":
                raise RuntimeError(f"Expected a Databricks notebook at {path}; found {kind}")
        existing = [j for j in client.jobs.list(name=definition["name"])
                    if j.settings and j.settings.name == definition["name"]]
        if len(existing) > 1:
            raise RuntimeError(f"Ambiguous duplicate job names: {definition['name']}")
        job_id = existing[0].job_id if existing else None
        if job_id is not None:
            assert_matches(client.jobs.get(job_id=job_id).settings, definition)
        pending.append((definition, job_id))
    results = []
    for definition, job_id in pending:
        state = "REUSED"
        if job_id is None:
            settings = dict(definition)
            settings["tasks"] = [task_factory(t) for t in definition["tasks"]]
            job_id = client.jobs.create(**settings).job_id
            if job_id is None:
                raise RuntimeError("Jobs API did not return a job ID")
            state = "CREATED"
        assert_matches(client.jobs.get(job_id=job_id).settings, definition)
        results.append((definition["name"], str(job_id), state, len(definition["tasks"]), "MANUAL"))
    return results

# COMMAND ----------
def run(spark, dbutils):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.jobs import Task
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("snapshot_id", "")
    dbutils.widgets.text("notebook_directory", "")
    catalog = dbutils.widgets.get("catalog").strip()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    snapshot = dbutils.widgets.get("snapshot_id").strip()
    landing = Path(f"/Volumes/{catalog}/enterprise_landing/raw")
    if not snapshot:
        ready = sorted(p.name for p in landing.iterdir()
                       if re.fullmatch(r"snapshot_[a-f0-9]{32}", p.name)
                       and (p / "manifest.json").is_file())
        if len(ready) != 1:
            raise ValueError("Set snapshot_id widget to the already-verified snapshot")
        snapshot = ready[0]
    if not re.fullmatch(r"snapshot_[a-f0-9]{32}", snapshot) or not (landing / snapshot / "manifest.json").is_file():
        raise ValueError("A valid existing snapshot manifest is required")
    directory = dbutils.widgets.get("notebook_directory").strip()
    if not directory:
        user = spark.sql("SELECT current_user() AS u").first()["u"]
        directory = (f"/Users/{user}/supplier-risk-enterprise/"
                     "global-supplier-risk-intelligence-expanded/enterprise/notebooks")
    client = WorkspaceClient()
    definitions = plans(directory, catalog, snapshot)
    results = deploy(client, definitions, Task.from_dict)
    display(spark.createDataFrame(results, "job_name STRING, job_id STRING, deployment_status STRING, "
                                  "task_count INT, trigger_mode STRING"))
    print("Native job deployment verified by API readback | 2 jobs | 9 tasks | no runs submitted")
    print("Open Jobs & Pipelines to inspect the DAG. No previous pipeline stages were rerun.")

if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
