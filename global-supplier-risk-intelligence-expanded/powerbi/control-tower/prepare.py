"""Prepare an ignored Power BI Import project from the verified enterprise release."""
import argparse
import json
import shutil
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
ENTERPRISE = HERE.parents[1] / "enterprise"
LOCAL = HERE / "data" / "release"
FIELDS = {
    "suppliers": "supplier_id supplier_name region country_code category order_lines overdue_open_lines on_time_complete_pct defect_pct committed_usd undelivered_commitment_usd outstanding_invoice_usd prediction_at risk_probability risk_status top_sensitivity next_action",
    "overdue": "order_line_id supplier_id facility_id promised_at remaining_units undelivered_commitment_usd",
    "monthly": "order_month order_lines on_time_complete_pct defect_pct committed_usd overdue_open_lines",
    "overview": "order_lines committed_usd outstanding_invoice_usd fill_pct on_time_complete_pct defect_pct overdue_open_lines scored_suppliers review_alerts suppliers not_scored",
}
CONTROL = "10000 416289569.772067 48892882.103484 98.16 76.66 8.19 28 22 22 125 103"


def read_gold():
    sys.path.insert(0, str(ENTERPRISE / "src"))
    from build_dashboard import dashboard
    from verify_workspace import query, workspace_ids
    warehouse = workspace_ids()["warehouse"]
    result = {}
    for dataset in dashboard()["datasets"]:
        name = dataset["name"]
        if name in FIELDS:
            sql = "".join(dataset["queryLines"])
            if not sql.strip().upper().startswith("SELECT ") or ";" in sql:
                raise ValueError("Expected one read-only Gold query")
            result[name], _ = query(warehouse, sql)
    return result


def previous_export():
    text = (ENTERPRISE / "data/executive.html").read_text(encoding="utf8")
    return json.JSONDecoder().raw_decode(text.split("const data=", 1)[1])[0]


def check(ok, description):
    if not ok:
        raise ValueError(description)


def reconcile(raw):
    data = {k: [{col: row[col] for col in fields.split()} for row in raw[k]]
            for k, fields in FIELDS.items()}
    suppliers, overdue, monthly, overview = (data[k] for k in FIELDS)
    check(len(overview) == 1, "Expected one control record")
    control = overview[0]
    for key, expected in zip(FIELDS["overview"].split(), CONTROL.split(), strict=True):
        check(Decimal(control[key]) == Decimal(expected), "Release mismatch in " + key)
    keys = {s["supplier_id"] for s in suppliers}
    check(len(keys) == len(suppliers) == 125 and None not in keys, "Supplier keys")
    check(len({r["order_line_id"] for r in overdue}) == len(overdue) == 28, "Overdue grain")
    counts = Counter(r["supplier_id"] for r in overdue)
    check(set(counts) <= keys, "Orphan line")
    check({m["order_month"] for m in monthly} ==
          {f"{y}-{m:02d}" for y in (2024, 2025) for m in range(1, 13)}
          and len(monthly) == 24, "Order cohort coverage")
    for rows in (suppliers, monthly):
        for key in ("order_lines", "committed_usd", "overdue_open_lines"):
            check(sum(Decimal(r[key]) for r in rows) == Decimal(control[key]), "Mismatch " + key)
    check(sum(Decimal(r["outstanding_invoice_usd"]) for r in suppliers) ==
          Decimal(control["outstanding_invoice_usd"]), "Invoice reconciliation")
    check(Counter(s["risk_status"] for s in suppliers) ==
          {"NOT_SCORED": 103, "REVIEW_ALERT": 22}, "Scoring cohort")
    for s in suppliers:
        check(counts[s["supplier_id"]] == int(s["overdue_open_lines"]), "Overdue relationship")
        value = s["risk_probability"]
        if s["risk_status"] == "NOT_SCORED":
            check(value is None, "Missing score must stay null")
        else:
            check(0 <= Decimal(value) <= 1, "Probability range")
    return data


def prepare(data, refresh_only=False):
    LOCAL.mkdir(exist_ok=True, parents=True)
    project = LOCAL / "ControlTower.pbip"
    if not refresh_only and project.exists():
        raise FileExistsError("Project exists. Use --refresh-only for subsequent exports.")
    dest = LOCAL / "gold.json"
    tmp = dest.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf8")
    tmp.replace(dest)
    if not refresh_only:
        # Keep user edits and the Desktop cache separate from the checked-in definition.
        for kind in ["Report", "SemanticModel"]:
            shutil.copytree(HERE / ("Tower." + kind), LOCAL / ("Tower." + kind),
                            ignore=shutil.ignore_patterns(".pbi", "*.local.*"))
        expr = LOCAL / "Tower.SemanticModel/definition/expressions.tmdl"
        template = expr.read_text(encoding="utf8")
        check(template.count("GOLD_FILE") == 1, "Unexpected Power Query parameter")
        expr.write_text(template.replace("GOLD_FILE", str(dest)), encoding="utf8")
        shutil.copyfile(HERE / "Tower.pbip", project)
    print("Gold reconciled | 125 suppliers | 24 cohorts | 28 open overdue | 22 scored")
    print(project)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--gold", action="store_true", help="Read existing Gold views using supplier-risk")
    source.add_argument("--previous-export", action="store_true", help="Use the prior enterprise HTML data payload")
    parser.add_argument("--refresh-only", action="store_true", help="Only update local JSON")
    args = parser.parse_args()
    prepare(reconcile(read_gold() if args.gold else previous_export()), args.refresh_only)
