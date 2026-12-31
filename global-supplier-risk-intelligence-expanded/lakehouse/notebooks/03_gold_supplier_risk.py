# Databricks notebook source
# MAGIC %md
# MAGIC # 03 / Gold supplier risk
# MAGIC One row per supplier and calendar month. Scores are illustrative, configurable business rules.

# COMMAND ----------
import re
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Invalid catalog identifier")
orders = spark.table(f"{catalog}.silver.orders_clean")
suppliers = spark.table(f"{catalog}.silver.suppliers_clean")
monthly = (orders.withColumn("month", F.trunc("order_date", "month"))
    .groupBy("supplier_id", "month")
    .agg(F.count("*").alias("order_count"), F.sum("units_ordered").alias("total_units"),
         F.sum("defective_units").alias("defective_units"), F.sum("late_flag").alias("late_orders"),
         F.sum("delay_days").alias("total_delay_days"), F.sum("order_value_usd").alias("total_spend_usd"))
    .join(suppliers.select("supplier_id", "supplier_name", "region", "category", "exposure_index"), "supplier_id", "inner")
    .withColumn("defect_rate", F.col("defective_units") / F.col("total_units"))
    .withColumn("late_rate", F.col("late_orders") / F.col("order_count"))
    .withColumn("avg_delay_days", F.col("total_delay_days") / F.col("order_count")))

# COMMAND ----------
def clip_score(value):
    return F.least(F.lit(100.0), F.greatest(F.lit(0.0), value))

monthly = (monthly
    .withColumn("quality_component", clip_score(F.col("defect_rate") / .15 * 100))
    .withColumn("delivery_component", clip_score(F.col("late_rate") / .50 * 100))
    .withColumn("delay_component", clip_score(F.col("avg_delay_days") / 12 * 100))
    .withColumn("exposure_component", clip_score(F.col("exposure_index") * 100))
    .withColumn("risk_score", F.round(.40 * F.col("quality_component") + .30 * F.col("delivery_component") +
                                     .15 * F.col("delay_component") + .15 * F.col("exposure_component"), 2))
    .withColumn("risk_level", F.when(F.col("risk_score") >= 70, "High")
                .when(F.col("risk_score") >= 40, "Medium").otherwise("Low")))
latest = (monthly.withColumn("_rank", F.row_number().over(Window.partitionBy("supplier_id").orderBy(F.col("month").desc())))
    .filter(F.col("_rank") == 1).drop("_rank"))

# COMMAND ----------
source_count = orders.count()
gold_count = monthly.agg(F.sum("order_count")).first()[0]
if source_count == 0 or source_count != gold_count:
    raise ValueError("Gold order reconciliation failed")
if monthly.filter(F.col("risk_score").isNull() | ~F.col("risk_score").between(0, 100)).count():
    raise ValueError("Invalid risk score")
for name, data in [("supplier_monthly", monthly), ("supplier_risk", latest)]:
    data.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.{name}")
print(f"Reconciled {source_count:,} accepted orders")
display(latest.select("supplier_id", "supplier_name", "region", "month", "risk_score", "risk_level", "total_spend_usd")
        .orderBy(F.col("risk_score").desc()).limit(20))
