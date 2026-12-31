# Databricks notebook source
# MAGIC %md
# MAGIC # 01 / Bronze ingestion
# MAGIC Preserve input records and ingestion metadata. Reuse existing Bronze snapshots; never overwrite them.

# COMMAND ----------
import re
import numpy as np
import pandas as pd

def generate_demo(rows=50_000, suppliers=125, seed=42):
    """Generate reproducible demonstration data, not real procurement records."""
    if rows < suppliers or suppliers < 2:
        raise ValueError("rows must be >= suppliers >= 2")
    rng = np.random.default_rng(seed)
    sid = np.arange(1, suppliers + 1)
    regions = ["North America", "Europe", "APAC", "LATAM", "Middle East"]
    categories = ["Electronic Components", "Mechanical", "Packaging", "Raw Materials", "Logistics"]
    region = rng.choice(regions, suppliers)
    base_defect = rng.uniform(.003, .12, suppliers)
    base_delay = rng.uniform(.02, .42, suppliers)
    exposure = rng.uniform(.08, .92, suppliers)
    master = pd.DataFrame({"supplier_id": sid,
                           "supplier_name": [f"Supplier {s:03d}" for s in sid],
                           "region": region, "category": rng.choice(categories, suppliers),
                           "exposure_index": exposure.round(3)})
    ids = rng.choice(sid, rows)
    dates = pd.Timestamp("2024-01-01") + pd.to_timedelta(rng.integers(0, 730, rows), unit="D")
    units = rng.integers(25, 1500, rows)
    seasonal = (pd.DatetimeIndex(dates).month.to_numpy() - 1) / 11 * .02
    defect = rng.binomial(units, np.clip(base_defect[ids-1] + seasonal + rng.normal(0, .008, rows), .001, .40))
    late = rng.binomial(1, np.clip(base_delay[ids-1] + seasonal, .01, .85))
    delays = np.where(late == 1, rng.integers(1, 19, rows), 0)
    orders = pd.DataFrame({"order_id": [f"PO{i:07d}" for i in range(1, rows+1)],
                           "supplier_id": ids, "order_date": dates.strftime("%Y-%m-%d"),
                           "units_ordered": units, "defective_units": defect, "late_flag": late,
                           "delay_days": delays, "order_value_usd": (units*rng.uniform(4, 120, rows)).round(2)})
    return orders, master

# COMMAND ----------
def run(spark, dbutils):
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog", "workspace")
    catalog = dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog identifier")
    for schema in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing")
    landing = f"/Volumes/{catalog}/bronze/landing"
    targets = {"orders": {"order_id", "supplier_id", "order_date", "units_ordered", "defective_units",
                          "late_flag", "delay_days", "order_value_usd"},
               "suppliers": {"supplier_id", "supplier_name", "region", "category", "exposure_index"}}
    existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN {catalog}.bronze").collect()}
    missing = set(targets) - existing
    if missing:
        files = {f.name for f in dbutils.fs.ls(landing)}
        if not files.intersection({"orders.csv", "suppliers.csv"}) and not existing.intersection(targets):
            orders, suppliers = generate_demo()
            orders.to_csv(f"{landing}/orders.csv", index=False)
            suppliers.to_csv(f"{landing}/suppliers.csv", index=False)
            files = {f.name for f in dbutils.fs.ls(landing)}
        for name in sorted(missing):
            if f"{name}.csv" not in files:
                raise ValueError(f"Missing {name}.csv; refusing to replace partial source data.")
            raw = spark.read.option("header", True).option("mode", "FAILFAST").csv(f"{landing}/{name}.csv")
            absent = targets[name] - set(raw.columns)
            if absent:
                raise ValueError(f"{name}: missing fields {sorted(absent)}")
            raw = raw.withColumn("ingested_at", F.current_timestamp()).withColumn("source_system", F.lit("synthetic_csv"))
            raw.write.format("delta").mode("errorifexists").saveAsTable(f"{catalog}.bronze.{name}")
    for name, required in targets.items():
        table = spark.table(f"{catalog}.bronze.{name}")
        if not required.issubset(table.columns):
            raise ValueError(f"Existing Bronze {name} does not match contract")
        count = table.count()
        if not count:
            raise ValueError(f"Bronze {name} is empty")
        print(f"Bronze {name}: {count:,} rows (existing snapshots preserved)")

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
