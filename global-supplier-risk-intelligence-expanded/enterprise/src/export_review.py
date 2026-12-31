"""Generate the local interactive report from the approved synthetic dashboard queries."""
import json
from pathlib import Path
from build_dashboard import dashboard
from verify_workspace import query, workspace_ids

ROOT = Path(__file__).resolve().parents[1]


def render(data, output):
    output.parent.mkdir(parents=True, exist_ok=True)
    template = (ROOT / "dashboards/review.template.html").read_text(encoding="utf8")
    output.write_text(template.replace("__DATA__",json.dumps(data).replace("<",r"\u003c")), encoding="utf8")


if __name__ == "__main__":
    data = {}
    warehouse = workspace_ids()["warehouse"]
    for dataset in dashboard()["datasets"]:
        name = dataset["name"]
        if name in ("overview","suppliers","monthly","overdue","regional"):
            rows,_ = query(warehouse,"".join(dataset["queryLines"]))
            data[name] = [{k:v for k,v in row.items() if k!="mlflow_run_id"} for row in rows]
    render(data,ROOT/"data/executive.html")
