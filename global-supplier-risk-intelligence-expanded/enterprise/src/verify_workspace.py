"""Read-only live acceptance checks for the fixed synthetic workspace."""
import argparse
import json
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
BASELINE = dict(physical=64213, files=128, systems=6, identities=64213,
                outcomes=64213, accepted=64070, quarantined=57, duplicates=86,
                classified=64213, missing_rows=0, current_suppliers=125, suppliers=125,
                interval_errors=0, lines=10000, unique_lines=10000, ordered=7559730,
                delivered=7420427, shipment_keys=10975, shipment_errors=0,
                predictions=22, scored_suppliers=22, scoring_errors=0)


def workspace_ids():
    path = ROOT / "data/workspace_ids.json"
    if not path.is_file():
        raise FileNotFoundError("See docs/acceptance.md for local workspace configuration")
    return json.loads(path.read_text(encoding="utf-8-sig"))


def cli(*args):
    result = subprocess.run(["databricks", *args, "-p", "supplier-risk", "-o", "json"],
                            capture_output=True, encoding="utf8", timeout=90)
    if result.returncode:
        raise RuntimeError(f"CLI failed for {args[0]} {args[1]} (output suppressed)")
    return json.loads(result.stdout)


def query(warehouse, statement):
    request = dict(warehouse_id=warehouse, statement=statement, wait_timeout="30s",
                   row_limit=1000)
    started = time.monotonic()
    result = cli("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(request))
    while result["status"]["state"] in ("PENDING", "RUNNING"):
        if time.monotonic() - started > 300:
            raise TimeoutError(result["statement_id"])
        time.sleep(3)
        result = cli("api", "get", "/api/2.0/sql/statements/" + result["statement_id"])
    if result["status"]["state"] != "SUCCEEDED":
        raise RuntimeError((result["statement_id"], result["status"]["state"]))
    manifest = result["manifest"]
    if manifest.get("truncated") or manifest["total_chunk_count"] != 1:
        raise ValueError("Expected a complete single-chunk result")
    names = [c["name"] for c in manifest["schema"]["columns"]]
    rows = [dict(zip(names, values)) for values in result["result"]["data_array"]]
    return rows, round(time.monotonic() - started, 3)


def check_baseline(row):
    actual = {k: int(v) for k, v in row.items()}
    if actual != BASELINE:
        raise ValueError({k: (v, actual.get(k)) for k, v in BASELINE.items()
                          if actual.get(k) != v})


def check_run(run_id):
    run = cli("jobs", "get-run", str(run_id))
    tasks = {t["task_key"]: t["state"].get("result_state") for t in run["tasks"]}
    print("run", run_id, run["state"]["life_cycle_state"], tasks)
    if (run["job_id"] != workspace_ids()["stream_job"] or run["state"].get("result_state") != "SUCCESS"
            or tasks != {"incremental_logistics": "SUCCESS"}):
        raise ValueError("Expected a successful native logistics replay")
    return run


def check_batch(warehouse, run_id):
    """Bind the latest derived outputs to a specific replay of the fixed snapshot."""
    import runpy
    definition = runpy.run_path(str(ROOT / "notebooks/10_deploy_lakeflow_jobs.py"))
    expected = {key for key, _ in definition["BATCH"]}
    run = cli("jobs", "get-run", str(run_id))
    tasks = {t["task_key"]: t for t in run["tasks"]}
    if (run["job_id"] != workspace_ids()["batch_job"] or run["state"].get("result_state") != "SUCCESS"
            or set(tasks) != expected or len(run["tasks"]) != len(expected)
            or any(t["state"].get("result_state") != "SUCCESS" for t in tasks.values())):
        raise ValueError("Incomplete native batch run")
    start, end = int(run["start_time"]), int(run["end_time"])
    rows, _ = query(warehouse, f"""
        SELECT snapshot_id, total_files, new_files, skipped_files, inserted_records,
               skipped_records, expected_records, status
        FROM workspace.enterprise_bronze.ingestion_runs
        WHERE unix_millis(finished_at) BETWEEN {start} AND {end}""")
    snapshot = tasks["bronze"]["notebook_task"]["base_parameters"]["snapshot_id"]
    if not snapshot or rows != [dict(snapshot_id=snapshot, total_files="128", new_files="0",
                                    skipped_files="128", inserted_records="0", skipped_records="64213",
                                    expected_records="64213", status="SUCCESS")]:
        raise ValueError("Bronze audit does not confirm a single zero-insert replay")
    rows, _ = query(warehouse, f"""
        SELECT count(*) AS scores, count(DISTINCT p.mlflow_run_id) AS runs
        FROM workspace.enterprise_gold.supplier_risk_predictions p
        JOIN workspace.enterprise_gold.model_governance g USING (mlflow_run_id)
        WHERE unix_millis(p.scored_at) BETWEEN {start} AND {end}
          AND unix_millis(g.reviewed_at) BETWEEN {start} AND {end}""")
    if rows != [{"scores": str(BASELINE["predictions"]), "runs": "1"}]:
        raise ValueError("Scoring and governance do not match the requested run window")
    print("batch", run_id, "all tasks succeeded, zero new Bronze rows, fresh scores and review")


def policy_comparison(metrics):
    tn, fp, fn, tp = (int(metrics["test_" + key]) for key in ("tn", "fp", "fn", "tp"))
    if min(tn, fp, fn, tp) < 0 or tn + fp + fn + tp != metrics["test_rows"]:
        raise ValueError("Holdout count mismatch")
    if 3 * fn + fp != metrics["test_policy_cost"]:
        raise ValueError("Policy cost mismatch")
    return {"model": 3 * fn + fp, "alert_all": tn + fp, "alert_none": 3 * (tp + fn)}


def check_model(warehouse, require_ready=False):
    import re
    rows, _ = query(warehouse, """SELECT mlflow_run_id, feature_delta_version, model_name,
        test_average_precision, test_rows FROM workspace.enterprise_gold.model_governance""")
    row, = rows
    run_id = row["mlflow_run_id"]
    if not re.fullmatch("[a-f0-9]{32}", run_id):
        raise ValueError("Invalid MLflow run ID")
    run = cli("api", "get", "/api/2.0/mlflow/runs/get?run_id=" + run_id)["run"]
    params = {x["key"]: x["value"] for x in run["data"]["params"]}
    metrics = {x["key"]: x["value"] for x in run["data"]["metrics"]}
    if (run["info"]["status"] != "FINISHED" or params["champion"] != row["model_name"]
            or params["delta_version"] != row["feature_delta_version"]
            or metrics["test_rows"] != int(row["test_rows"])
            or abs(metrics["test_average_precision"] - float(row["test_average_precision"])) > 1e-9):
        raise ValueError("Governance and MLflow disagree")
    print("holdout cost", policy_comparison(metrics))
    versions = cli("model-versions", "list", "workspace.enterprise_gold.supplier_delivery_risk")
    states = [v["status"] for v in versions if v.get("run_id") == run_id]
    print("matching registry states", states)
    if require_ready and states != ["READY"]:
        raise ValueError("Expected exactly one READY version for the scoring run")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--replay-run", type=int)
    parser.add_argument("--batch-run", type=int)
    parser.add_argument("--require-ready", action="store_true")
    parser.add_argument("--samples", type=int, choices=range(1, 6), default=1)
    args = parser.parse_args()
    if args.batch_run:
        check_batch(args.warehouse, args.batch_run)
    if args.replay_run:
        run = check_run(args.replay_run)
        report, _ = query(args.warehouse, """SELECT stage,stream_new_rows,cdf_new_rows,
            physical_rows,canonical_keys,shipment_keys,unix_millis(completed_at) AS completed
            FROM workspace.enterprise_streaming.stream_run_report""")
        check_replay(report, run)
    statement = (ROOT / "src/reconcile.sql").read_text()
    for _ in range(args.samples):
        # Include the clock to avoid reusing a cached final result.
        rows, elapsed = query(args.warehouse, "SELECT current_timestamp() AS measured, r.* FROM ("
                              + statement + ") r")
        row, = rows
        print("reconciliation", row.pop("measured"), elapsed, "seconds", flush=True)
        check_baseline(row)
    check_model(args.warehouse, args.require_ready)
    spec = json.loads((ROOT / "dashboards/supplier_control_tower.lvdash.json").read_text())
    draft = cli("lakeview", "get", workspace_ids()["dashboard"])
    if (draft["warehouse_id"] != args.warehouse or draft["lifecycle_state"] != "ACTIVE"
            or json.loads(draft["serialized_dashboard"]) != spec):
        raise ValueError("Workspace dashboard differs from release")
    for dataset in spec["datasets"]:
        rows, elapsed = query(args.warehouse, "".join(dataset["queryLines"]))
        if not rows:
            raise ValueError(f"Empty dashboard dataset {dataset['name']}")
        print(dataset["name"], len(rows), elapsed, "seconds", flush=True)
        if dataset["name"] == "operations":
            print("needs_review", rows[0]["needs_review"])


def check_replay(report, run):
    stages = {"first_arrival_cohort", "second_arrival_cohort", "replay_no_new_data"}
    if len(report) != 3 or {row["stage"] for row in report} != stages:
        raise ValueError("Missing or repeated stage")
    for row in report:
        if not run["start_time"] <= int(row["completed"]) <= run["end_time"]:
            raise ValueError("Report outside run window")
        fields = ("stream_new_rows", "cdf_new_rows", "physical_rows", "canonical_keys", "shipment_keys")
        if tuple(int(row[k]) for k in fields) != (0, 0, 21792, 21756, 10975):
            raise ValueError("Unexpected replay counts")


if __name__ == "__main__":
    main()
