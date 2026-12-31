# Databricks notebook source
# MAGIC %md
# MAGIC # 02 / Silver quality
# MAGIC Explicit type conversion, referential integrity, duplicate quarantine and reconciliation.

# COMMAND ----------
import re
import uuid
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Invalid catalog identifier")
BRONZE = f"{catalog}.bronze"
SILVER = f"{catalog}.silver"
run_id = str(uuid.uuid4())

def typed(df, column, dtype):
    return df.withColumn(column, F.expr(f"try_cast(`{column}` AS {dtype})"))

def reason(condition, label):
    # Unknown/null is a failed check, not a silently dropped record.
    return F.when(~F.coalesce(condition, F.lit(False)), F.lit(label))

# COMMAND ----------
sup = spark.table(f"{BRONZE}.suppliers")
sup = typed(sup, "supplier_id", "BIGINT")
sup = typed(sup, "exposure_index", "DOUBLE")
sup = sup.withColumn("_duplicates", F.count("*").over(Window.partitionBy("supplier_id")))
sup = sup.withColumn("rejection_reason", F.concat_ws("; ",
    reason(F.col("supplier_id") > 0, "invalid_supplier_id"),
    reason(F.length(F.trim("supplier_name")) > 0, "missing_supplier_name"),
    reason(F.length(F.trim("region")) > 0, "missing_region"),
    reason(F.length(F.trim("category")) > 0, "missing_category"),
    reason(F.col("exposure_index").between(0, 1), "invalid_exposure_index"),
    reason(F.col("_duplicates") == 1, "duplicate_supplier_id")
)).drop("_duplicates")
sup_valid = sup.filter(F.col("rejection_reason") == "").drop("rejection_reason")
sup_rejected = sup.filter(F.col("rejection_reason") != "")

# COMMAND ----------
orders = spark.table(f"{BRONZE}.orders").withColumn("order_id", F.trim(F.col("order_id")))
for name, dtype in [("supplier_id", "BIGINT"), ("order_date", "DATE"),
                    ("units_ordered", "BIGINT"), ("defective_units", "BIGINT"),
                    ("late_flag", "INT"), ("delay_days", "INT"), ("order_value_usd", "DECIMAL(18,2)")]:
    orders = typed(orders, name, dtype)
orders = orders.withColumn("_duplicates", F.count("*").over(Window.partitionBy("order_id")))
known = sup_valid.select("supplier_id").withColumn("_known_supplier", F.lit(True))
orders = orders.join(known, "supplier_id", "left")
orders = orders.withColumn("rejection_reason", F.concat_ws("; ",
    reason(F.length("order_id") > 0, "missing_order_id"),
    reason(F.col("_duplicates") == 1, "duplicate_order_id"),
    reason(F.col("_known_supplier") == True, "unknown_supplier"),
    reason(F.col("order_date").isNotNull(), "invalid_order_date"),
    reason(F.col("units_ordered") > 0, "invalid_units_ordered"),
    reason((F.col("defective_units") >= 0) & (F.col("defective_units") <= F.col("units_ordered")), "invalid_defective_units"),
    reason(F.col("late_flag").isin(0, 1), "invalid_late_flag"),
    reason(((F.col("late_flag") == 0) & (F.col("delay_days") == 0)) |
           ((F.col("late_flag") == 1) & (F.col("delay_days") > 0)), "inconsistent_delay"),
    reason(F.col("order_value_usd") >= 0, "invalid_order_value")
)).drop("_duplicates", "_known_supplier")
orders_valid = orders.filter(F.col("rejection_reason") == "").drop("rejection_reason")
orders_rejected = orders.filter(F.col("rejection_reason") != "")

# COMMAND ----------
# Validate before refreshing published tables. Quarantine all ambiguous duplicate keys.
results = []
for source, accepted, rejected in [("suppliers", sup_valid, sup_rejected), ("orders", orders_valid, orders_rejected)]:
    incoming = spark.table(f"{BRONZE}.{source}").count()
    good, bad = accepted.count(), rejected.count()
    if incoming != good + bad or good == 0:
        raise ValueError(f"{source}: reconciliation failed or no valid rows")
    results.append((source, incoming, good, bad))
for name, data in [("suppliers_clean", sup_valid), ("rejected_suppliers", sup_rejected),
                   ("orders_clean", orders_valid), ("rejected_orders", orders_rejected)]:
    data.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.{name}")

# Preserve the audit schema from the earlier live notebook; separate run-aware history.
audit = spark.createDataFrame(results, "dataset STRING, input_rows LONG, accepted_rows LONG, rejected_rows LONG") \
    .withColumn("checked_at", F.current_timestamp())
audit.write.format("delta").mode("append").saveAsTable(f"{SILVER}.quality_audit")
audit.withColumn("run_id", F.lit(run_id)).write.format("delta").mode("append").saveAsTable(f"{SILVER}.quality_run_history")
display(audit)
