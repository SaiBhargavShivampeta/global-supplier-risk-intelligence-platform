# Databricks notebook source
# MAGIC %md
# MAGIC # 00 / Generate enterprise source feeds
# MAGIC Creates a new immutable source snapshot in a dedicated Unity Catalog volume.
# MAGIC The generator is imported from the version-controlled project, not duplicated in this notebook.
# MAGIC Start with 10,000 order lines for the first Free Edition run; scale after verification.

# COMMAND ----------
import hashlib
import importlib.util
import json
import re
import shutil
import tempfile
import uuid
from pathlib import Path

def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()

def publish_snapshot(source, destination, manifest):
    """Copy and verify all files; publish manifest last as the readiness marker."""
    destination.mkdir(parents=True, exist_ok=False)
    for entry in manifest["files"]:
        relative = Path(entry["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Unsafe manifest path")
        src, dst = source / relative, destination / relative
        if src.stat().st_size != entry["bytes"] or sha256_file(src) != entry["sha256"]:
            raise ValueError(f"Source checksum mismatch: {relative}")
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst)
        if dst.stat().st_size != entry["bytes"] or sha256_file(dst) != entry["sha256"]:
            raise ValueError(f"Published checksum mismatch: {relative}")
    # No downstream ingestion may process a directory lacking this marker.
    (destination / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

def load_generator(project_root):
    path = project_root / "src" / "generate_sources.py"
    if not path.is_file():
        raise FileNotFoundError(f"Source generator not found: {path}")
    spec = importlib.util.spec_from_file_location("enterprise_source_generator", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.generate

# COMMAND ----------
def run(spark, dbutils):
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("order_lines", "10000")
    dbutils.widgets.text("suppliers", "125")
    dbutils.widgets.text("seed", "42")
    dbutils.widgets.text("project_root", "")
    catalog = dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog identifier")
    order_lines = int(dbutils.widgets.get("order_lines"))
    suppliers = int(dbutils.widgets.get("suppliers"))
    seed = int(dbutils.widgets.get("seed"))
    if not 2 <= suppliers <= order_lines <= 100_000:
        raise ValueError("First deployment guardrail: 2 <= suppliers <= order_lines <= 100000")
    # Serverless CWD isn't guaranteed; explicit path widget or known Git folder fallback.
    override = dbutils.widgets.get("project_root").strip()
    user = spark.sql("SELECT current_user() AS user").first()["user"]
    candidates = [Path(override)] if override else [
        Path.cwd(), Path.cwd().parent,
        Path("/Workspace/Users") / user / "supplier-risk-enterprise" / "global-supplier-risk-intelligence-expanded" / "enterprise"
    ]
    root = next((p for p in candidates if (p / "src" / "generate_sources.py").is_file()), None)
    if root is None:
        raise FileNotFoundError("Set the project_root widget to the absolute Workspace path of the enterprise directory")
    generate = load_generator(root)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.enterprise_landing")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.enterprise_landing.raw")
    snapshot = f"snapshot_{uuid.uuid4().hex}"
    dest = Path(f"/Volumes/{catalog}/enterprise_landing/raw") / snapshot
    # Generate on driver-local temporary storage. Copy to Unity Catalog after validation.
    # Partial snapshot directories without manifest are ignored by the future Bronze reader.
    with tempfile.TemporaryDirectory(prefix="supplier-risk-") as temp:
        local = Path(temp) / "source_snapshot"
        manifest = generate(local, order_lines, suppliers, seed)
        publish_snapshot(local, dest, manifest)
    print(f"Snapshot ready: {dest}")
    print(f"Files: {len(manifest['files'])} | Physical events: {sum(manifest['source_counts'].values()):,}")
    print("Expected injected anomalies (test controls, not model features):")
    print(json.dumps(manifest["expected_anomalies"], indent=2))
    display(spark.createDataFrame([(name, count) for name, count in manifest["source_counts"].items()],
                                  "source STRING, physical_records LONG"))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
