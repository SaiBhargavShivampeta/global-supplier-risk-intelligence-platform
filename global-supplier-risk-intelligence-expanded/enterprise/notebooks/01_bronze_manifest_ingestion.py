# Databricks notebook source
# MAGIC %md
# MAGIC # 01 / Manifest-driven Bronze ingestion
# MAGIC A file is processed only if its immutable identity is absent from Bronze.
# MAGIC Raw retry records remain distinct by physical row ordinal; business-key deduplication belongs in Silver.
# MAGIC File integrity is validated before an insert-only Delta MERGE. Run twice to prove replay behavior.

# COMMAND ----------
import hashlib
import json
import re
import uuid
from collections import Counter
from pathlib import Path

BASE = ("event_id", "event_at", "arrived_at")
CONTRACTS = {
    "erp_orders": ("csv", BASE + ("order_line_id", "order_id", "supplier_id", "product_id", "facility_id",
                                  "quantity", "unit_price", "currency", "promised_at")),
    "supplier_cdc": ("jsonl", BASE + ("supplier_id", "supplier_version", "operation", "supplier_name",
                                      "country_code", "region", "category", "payment_terms_days", "exposure_index", "active")),
    "logistics_events": ("jsonl", BASE + ("shipment_id", "order_line_id", "carrier_id", "event_type", "quantity")),
    "quality_inspections": ("csv", BASE + ("inspection_id", "shipment_id", "order_line_id", "inspected_units", "defective_units")),
    "finance_events": ("jsonl", BASE + ("invoice_id", "shipment_id", "order_line_id", "event_type", "amount", "currency")),
    "fx_rates": ("csv", BASE + ("rate_date", "currency", "usd_per_unit")),
}

def file_identity(relative_path, sha256):
    return hashlib.sha256(f"{relative_path}|{sha256}".encode("utf-8")).hexdigest()

def row_identity(file_id, ordinal):
    return hashlib.sha256(f"{file_id}:{ordinal}".encode("utf-8")).hexdigest()

def validate_manifest(manifest, max_file_bytes=32*1024*1024):
    if manifest.get("schema_version") != "1.0" or manifest.get("synthetic") is not True:
        raise ValueError("Unsupported manifest schema or non-synthetic input")
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError("Manifest has no files")
    seen, totals, result = set(), Counter(), []
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError("Invalid manifest entry")
        path = entry.get("path", "")
        if not isinstance(path, str):
            raise ValueError("Invalid source path")
        match = re.fullmatch(r"([a-z_]+)/arrival_month=(\d{4}-(?:0[1-9]|1[0-2]))/events\.(csv|jsonl)", path)
        if not match or match[1] not in CONTRACTS or match[3] != CONTRACTS[match[1]][0]:
            raise ValueError(f"Invalid source path or format: {path}")
        if path in seen:
            raise ValueError(f"Duplicate manifest path: {path}")
        seen.add(path)
        sha = entry.get("sha256", "")
        size, records = entry.get("bytes"), entry.get("records")
        if not isinstance(sha, str) or not re.fullmatch("[a-f0-9]{64}", sha):
            raise ValueError("Invalid SHA-256")
        if type(size) is not int or not 0 < size <= max_file_bytes:
            raise ValueError("Invalid file size or file exceeds 32 MiB binary-reader guardrail")
        if type(records) is not int or not 0 < records <= size:
            raise ValueError("Invalid manifest record count")
        source, month, fmt = match.groups()
        totals[source] += records
        result.append(dict(path=path, source=source, arrival_month=month, format=fmt,
                           file_id=file_identity(path, sha), sha256=sha, bytes=size, records=records,
                           expected_keys=",".join(CONTRACTS[source][1])))
    if dict(totals) != manifest.get("source_counts"):
        raise ValueError("Source totals do not reconcile to manifest")
    return result

# COMMAND ----------
def run(spark, dbutils):
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("snapshot_id", "")
    catalog = dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    landing = Path(f"/Volumes/{catalog}/enterprise_landing/raw")
    chosen = dbutils.widgets.get("snapshot_id").strip()
    if not chosen:
        ready = sorted(p.name for p in landing.iterdir()
                       if re.fullmatch(r"snapshot_[a-f0-9]{32}", p.name) and (p / "manifest.json").is_file())
        if len(ready) != 1:
            raise ValueError(f"Set snapshot_id explicitly; found {len(ready)} ready snapshots: {ready[:20]}")
        chosen = ready[0]
    if not re.fullmatch(r"snapshot_[a-f0-9]{32}", chosen):
        raise ValueError("Invalid snapshot_id")
    root = landing / chosen
    manifest_path = root / "manifest.json"
    if not manifest_path.is_file():
        raise ValueError("Snapshot is not ready (manifest missing)")
    files = validate_manifest(json.loads(manifest_path.read_text(encoding="utf-8")))
    expected_rows = sum(e["records"] for e in files)
    run_id = str(uuid.uuid4())
    schema = f"{catalog}.enterprise_bronze"
    target = f"{schema}.raw_events"
    audit = f"{schema}.ingestion_runs"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {target} (
        row_id STRING NOT NULL, file_id STRING NOT NULL, source_system STRING NOT NULL,
        source_path STRING NOT NULL, source_file_sha256 STRING NOT NULL,
        arrival_month STRING NOT NULL, source_format STRING NOT NULL, row_ordinal LONG NOT NULL,
        payload STRING, payload_sha256 STRING, structural_status STRING,
        schema_version STRING, first_snapshot_id STRING, ingestion_run_id STRING, ingested_at TIMESTAMP
    ) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {audit} (
        run_id STRING, snapshot_id STRING, total_files LONG, new_files LONG, skipped_files LONG,
        expected_records LONG, inserted_records LONG, skipped_records LONG, status STRING, finished_at TIMESTAMP
    ) USING DELTA""")
    metadata = spark.createDataFrame([(e["file_id"], e["records"]) for e in files],
                                     "file_id STRING, expected_records LONG")
    # Bronze itself is authoritative: no separate ingestion ledger that could get out of sync.
    existing = (spark.table(target).join(metadata.select("file_id"), "file_id", "inner")
                .groupBy("file_id").agg(F.count("*").alias("record_count"),
                                        F.countDistinct("row_id").alias("unique_rows")).collect())
    existing_counts = {r["file_id"]: (r["record_count"], r["unique_rows"]) for r in existing}
    for e in files:
        if e["file_id"] in existing_counts and existing_counts[e["file_id"]] != (e["records"], e["records"]):
            raise ValueError(f"Previously ingested file has inconsistent record count: {e['path']}")
    new = [e for e in files if e["file_id"] not in existing_counts]
    inserted = sum(e["records"] for e in new)

    if new:
        # Exact manifest paths only, not unbounded recursive globbing.
        rows = [(str(root / e["path"]), e["file_id"], e["source"], e["path"], e["sha256"],
                 e["arrival_month"], e["format"], e["bytes"], e["records"], e["expected_keys"]) for e in new]
        meta = spark.createDataFrame(rows, """source_uri STRING, file_id STRING, source_system STRING,
            source_path STRING, source_file_sha256 STRING, arrival_month STRING, source_format STRING,
            expected_bytes LONG, expected_records LONG, expected_keys STRING""")
        binary = spark.read.format("binaryFile").load([r[0] for r in rows])
        # Volume paths can be represented as /Volumes/... or dbfs:/Volumes/...
        joined = (binary.withColumn("source_uri", F.regexp_replace("path", "^(dbfs:|file:)", ""))
                  .join(meta, "source_uri", "inner")
                  .withColumn("_text", F.decode("content", "UTF-8"))
                  .withColumn("_lines", F.split("_text", "\n", -1))
                  .withColumn("_header_count", F.when(F.col("source_format") == "csv", 1).otherwise(0)))
        checked = joined.select(
            "file_id",
            (F.col("length") == F.col("expected_bytes")).alias("bytes_ok"),
            (F.sha2("content", 256) == F.col("source_file_sha256")).alias("sha_ok"),
            ((F.size("_lines") - 1 - F.col("_header_count")) == F.col("expected_records")).alias("count_ok"),
            (F.element_at("_lines", -1) == "").alias("newline_ok"),
            (~F.contains("_text", F.lit("\ufffd"))).alias("utf8_ok"),
            ((F.col("source_format") != "csv") | (F.element_at("_lines", 1) == F.col("expected_keys"))).alias("header_ok")
        ).collect()
        seen = {r["file_id"] for r in checked}
        if len(checked) != len(new) or seen != {e["file_id"] for e in new}:
            raise ValueError("Some manifest files were not read exactly once")
        for r in checked:
            if not all(r[key] for key in ("bytes_ok", "sha_ok", "count_ok", "newline_ok", "utf8_ok", "header_ok")):
                raise ValueError(f"File integrity/contract validation failed: {r['file_id']}")

        raw = (joined.select("file_id", "source_system", "source_path", "source_file_sha256", "arrival_month",
                             "source_format", "expected_keys", "_header_count", F.size("_lines").alias("_line_count"),
                             F.posexplode("_lines").alias("_line_pos", "payload"))
               .filter((F.col("_line_pos") >= F.col("_header_count")) & (F.col("_line_pos") < F.col("_line_count") - 1))
               .withColumn("row_ordinal", (F.col("_line_pos") - F.col("_header_count") + 1).cast("long"))
               .withColumn("row_id", F.sha2(F.concat_ws(":", "file_id", F.col("row_ordinal").cast("string")), 256))
               .withColumn("payload_sha256", F.sha2("payload", 256)))
        # JSON key-set checks are structural only; Silver enforces types, business rules and event identity.
        keys = F.array_sort(F.map_keys(F.from_json("payload", "MAP<STRING,STRING>")))
        expected = F.array_sort(F.split("expected_keys", ","))
        raw = raw.withColumn("structural_status", F.when(F.col("source_format") == "jsonl",
                   F.when(keys == expected, F.lit("JSON_KEYS_VALIDATED")).otherwise(F.lit("JSON_INVALID_CONTRACT")))
                   .otherwise(F.lit("CSV_HEADER_VALIDATED")))
        raw = (raw.withColumn("schema_version", F.lit("1.0")).withColumn("first_snapshot_id", F.lit(chosen))
               .withColumn("ingestion_run_id", F.lit(run_id)).withColumn("ingested_at", F.current_timestamp())
               .select("row_id", "file_id", "source_system", "source_path", "source_file_sha256", "arrival_month",
                       "source_format", "row_ordinal", "payload", "payload_sha256", "structural_status",
                       "schema_version", "first_snapshot_id", "ingestion_run_id", "ingested_at"))
        summary = raw.agg(F.count("*").alias("rows"), F.countDistinct("row_id").alias("unique_rows")).first()
        if summary["rows"] != inserted or summary["unique_rows"] != inserted:
            raise ValueError("Pre-merge record reconciliation failed")
        raw.createOrReplaceTempView("enterprise_bronze_incoming")
        # Insert only: no updates, deletes, overwrites, or business-key deduplication.
        spark.sql(f"""MERGE INTO {target} t USING enterprise_bronze_incoming s
                      ON t.row_id = s.row_id WHEN NOT MATCHED THEN INSERT *""")
    # Persisted verification after the transaction, including skipped files.
    after = (spark.table(target).join(metadata.select("file_id"), "file_id", "inner")
             .groupBy("file_id").agg(F.count("*").alias("rows"), F.countDistinct("row_id").alias("unique_rows")).collect())
    counts = {r["file_id"]: (r["rows"], r["unique_rows"]) for r in after}
    if any(counts.get(e["file_id"]) != (e["records"], e["records"]) for e in files):
        raise ValueError("Persisted Bronze reconciliation failed")
    actual_inserted = spark.table(target).filter(F.col("ingestion_run_id") == run_id).count()
    if actual_inserted != inserted:
        raise ValueError(f"Expected {inserted} inserted records but measured {actual_inserted}; check concurrent runs")
    stats = spark.createDataFrame([(run_id, chosen, len(files), len(new), len(files)-len(new), expected_rows,
                                    inserted, expected_rows-inserted, "SUCCESS")],
                                  """run_id STRING, snapshot_id STRING, total_files LONG, new_files LONG, skipped_files LONG,
                                  expected_records LONG, inserted_records LONG, skipped_records LONG, status STRING""") \
        .withColumn("finished_at", F.current_timestamp())
    stats.write.format("delta").mode("append").saveAsTable(audit)
    print(f"Bronze complete: {chosen} | inserted {inserted:,} | skipped {expected_rows-inserted:,}")
    display(stats)

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
