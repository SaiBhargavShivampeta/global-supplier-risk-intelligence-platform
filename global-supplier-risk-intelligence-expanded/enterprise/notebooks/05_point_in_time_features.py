# Databricks notebook source
# MAGIC %md
# MAGIC # 05 / Point-in-time supplier delivery-risk dataset
# MAGIC Predict whether at least 20% of a supplier's known order lines due in the next 30 days
# MAGIC will miss complete on-time fulfillment. Features only use records received before prediction.
# MAGIC Labels mature 14 days after the horizon; time splits are purged at boundaries.

# COMMAND ----------
import re
from datetime import datetime, timedelta, timezone

FEATURES = (
    "known_due_next_30d", "due_history_90d", "late_history_90d", "late_rate_90d",
    "ordered_history_units", "on_time_history_units", "inspected_90d", "defective_90d",
    "defect_rate_90d", "payment_terms_days", "exposure_index",
)
DATA_END = datetime(2026, 1, 1, tzinfo=timezone.utc)

def calendar_rows():
    start = datetime(2024, 4, 1, tzinfo=timezone.utc)
    val = datetime(2025, 4, 1, tzinfo=timezone.utc)
    test = datetime(2025, 8, 1, tzinfo=timezone.utc)
    d = start
    stamp = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = []
    while d <= DATA_END:
        horizon = d + timedelta(days=30)
        maturity = horizon + timedelta(days=14)
        if maturity <= val:
            split = "TRAIN"
        elif d >= val and maturity <= test:
            split = "VALIDATION"
        elif d >= test and maturity <= DATA_END:
            split = "TEST"
        elif d == DATA_END:
            split = "SCORE"
        else:
            split = None  # purge overlap and immature historical labels
        if split:
            rows.append((stamp(d), stamp(d-timedelta(days=90)), stamp(horizon),
                         stamp(maturity), split))
        d = d.replace(year=d.year+(d.month==12), month=d.month%12+1)
    return rows

def feature_query(schema, calendar):
    s = lambda n: f"{schema}.{n}" if schema else n
    o,l,q,c = map(s, ("erp_orders","logistics_events","quality_inspections","supplier_cdc"))
    return f"""
    WITH known_orders AS (
      SELECT w.prediction_at, w.history_start, w.horizon_end, w.label_maturity, w.split,
             o.order_line_id,o.supplier_id,o.quantity,o.promised_at
      FROM {calendar} w JOIN {o} o
        ON o.event_at<w.prediction_at AND o.arrived_at<w.prediction_at
        AND o.promised_at>=w.history_start AND o.promised_at<w.horizon_end
    ), past_orders AS (
      SELECT k.prediction_at,k.supplier_id,k.order_line_id,k.quantity,
        COALESCE(SUM(d.quantity),0) AS known_on_time_units
      FROM known_orders k LEFT JOIN {l} d ON k.order_line_id=d.order_line_id
        AND d.event_type='DELIVERED' AND d.event_at<=k.promised_at
        AND d.event_at<k.prediction_at AND d.arrived_at<k.prediction_at
      WHERE k.promised_at<k.prediction_at
      GROUP BY k.prediction_at,k.supplier_id,k.order_line_id,k.quantity
    ), history AS (
      SELECT prediction_at,supplier_id,COUNT(*) AS due_history_90d,
        SUM(CASE WHEN known_on_time_units<quantity THEN 1 ELSE 0 END) AS late_history_90d,
        SUM(quantity) AS ordered_history_units, SUM(known_on_time_units) AS on_time_history_units
      FROM past_orders GROUP BY prediction_at,supplier_id
    ), cohort AS (
      SELECT prediction_at,horizon_end,label_maturity,split,supplier_id,
        COUNT(*) AS known_due_next_30d
      FROM known_orders WHERE promised_at>=prediction_at
      GROUP BY prediction_at,horizon_end,label_maturity,split,supplier_id
      HAVING COUNT(*)>=3
    ), quality AS (
      SELECT w.prediction_at,o.supplier_id,SUM(q.inspected_units) AS inspected_90d,
        SUM(q.defective_units) AS defective_90d
      FROM {calendar} w JOIN {q} q ON q.event_at>=w.history_start
        AND q.event_at<w.prediction_at AND q.arrived_at<w.prediction_at
      JOIN {o} o ON q.order_line_id=o.order_line_id
        AND o.event_at<w.prediction_at AND o.arrived_at<w.prediction_at
      GROUP BY w.prediction_at,o.supplier_id
    ), dim_rank AS (
      SELECT a.prediction_at,a.supplier_id,c.payment_terms_days,c.exposure_index,
        c.supplier_version, ROW_NUMBER() OVER (PARTITION BY a.prediction_at,a.supplier_id
              ORDER BY c.event_at DESC,c.supplier_version DESC,c.row_id) AS rn
      FROM cohort a JOIN {c} c ON a.supplier_id=c.supplier_id
        AND c.event_at<a.prediction_at AND c.arrived_at<a.prediction_at
    )
    SELECT a.*, COALESCE(h.due_history_90d,0) AS due_history_90d,
      COALESCE(h.late_history_90d,0) AS late_history_90d,
      CASE WHEN h.due_history_90d>0 THEN 1.0*h.late_history_90d/h.due_history_90d END AS late_rate_90d,
      COALESCE(h.ordered_history_units,0) AS ordered_history_units,
      COALESCE(h.on_time_history_units,0) AS on_time_history_units,
      COALESCE(q.inspected_90d,0) AS inspected_90d,COALESCE(q.defective_90d,0) AS defective_90d,
      CASE WHEN q.inspected_90d>0 THEN 1.0*q.defective_90d/q.inspected_90d END AS defect_rate_90d,
      d.payment_terms_days,d.exposure_index,d.supplier_version
    FROM cohort a LEFT JOIN history h ON a.prediction_at=h.prediction_at AND a.supplier_id=h.supplier_id
      LEFT JOIN quality q ON a.prediction_at=q.prediction_at AND a.supplier_id=q.supplier_id
      LEFT JOIN dim_rank d ON a.prediction_at=d.prediction_at AND a.supplier_id=d.supplier_id AND d.rn=1
    """

def label_query(schema, calendar):
    s = lambda n: f"{schema}.{n}" if schema else n
    return f"""
    WITH matured_lines AS (
      SELECT w.prediction_at,o.supplier_id,o.order_line_id,o.quantity,
        COALESCE(SUM(d.quantity),0) AS final_on_time_units
      FROM {calendar} w JOIN {s("erp_orders")} o
        ON o.event_at<w.prediction_at AND o.arrived_at<w.prediction_at
        AND o.promised_at>=w.prediction_at AND o.promised_at<w.horizon_end
      LEFT JOIN {s("logistics_events")} d ON o.order_line_id=d.order_line_id
        AND d.event_type='DELIVERED' AND d.event_at<=o.promised_at AND d.arrived_at<w.label_maturity
      WHERE w.split<>'SCORE'
      GROUP BY w.prediction_at,o.supplier_id,o.order_line_id,o.quantity
    )
    SELECT prediction_at,supplier_id,COUNT(*) AS label_due_lines,
       SUM(CASE WHEN final_on_time_units<quantity THEN 1 ELSE 0 END) AS label_late_lines,
       CASE WHEN 5*SUM(CASE WHEN final_on_time_units<quantity THEN 1 ELSE 0 END)>=COUNT(*) THEN 1 ELSE 0 END AS risk_label
    FROM matured_lines GROUP BY prediction_at,supplier_id HAVING COUNT(*)>=3
    """

# COMMAND ----------
def run(spark,dbutils):
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog","workspace")
    catalog=dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Invalid catalog")
    spark.conf.set("spark.sql.session.timeZone","UTC")
    silver, gold=f"{catalog}.enterprise_silver", f"{catalog}.enterprise_gold"
    # Prerequisite: successfully run integrity gate 03 on this single synthetic dataset.
    schedule=spark.createDataFrame(calendar_rows(),"prediction_at STRING,history_start STRING,horizon_end STRING,label_maturity STRING,split STRING")
    for col in ("prediction_at","history_start","horizon_end","label_maturity"):
        schedule=schedule.withColumn(col,F.to_timestamp(col))
    schedule.createOrReplaceTempView("risk_calendar")
    x=spark.sql(feature_query(silver,"risk_calendar"))
    y=spark.sql(label_query(silver,"risk_calendar"))
    joined=x.join(y,["prediction_at","supplier_id"],"left")
    duplicate=joined.groupBy("prediction_at","supplier_id").count().filter("count <> 1").limit(1).count()
    invalid=joined.filter("""payment_terms_days IS NULL OR exposure_index IS NULL
         OR (split <> 'SCORE' AND (risk_label IS NULL OR known_due_next_30d<>label_due_lines))
         OR (split = 'SCORE' AND risk_label IS NOT NULL)
         OR late_history_90d>due_history_90d OR defective_90d>inspected_90d
         OR on_time_history_units>ordered_history_units""").limit(1).count()
    if duplicate or invalid:
        raise ValueError("Feature/label grain, coverage or business constraints failed")
    summary=joined.groupBy("split").agg(F.count("*").alias("rows"),
                  F.sum("risk_label").alias("positive_labels"),F.count("risk_label").alias("labeled_rows"))
    stats={r.split:r for r in summary.collect()}
    for split in ("TRAIN","VALIDATION","TEST"):
        if split not in stats or not 0<stats[split].positive_labels<stats[split].rows:
            raise ValueError(f"Missing or single-class split: {split}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold}")
    target=f"{gold}.supplier_risk_dataset"
    joined.write.format("delta").mode("overwrite").saveAsTable(target)
    columns=", ".join(["prediction_at","supplier_id","split",*FEATURES])
    spark.sql(f"CREATE OR REPLACE VIEW {gold}.supplier_risk_features AS SELECT {columns} FROM {target}")
    spark.sql(f"""CREATE OR REPLACE VIEW {gold}.supplier_risk_labels AS
                 SELECT prediction_at,supplier_id,split,label_maturity,label_due_lines,label_late_lines,risk_label
                 FROM {target} WHERE split<>'SCORE'""")
    print(f"Point-in-time dataset complete | rows {sum(r.rows for r in stats.values()):,} | features {len(FEATURES)}")
    display(summary.orderBy("split"))
    display(spark.table(f"{gold}.supplier_risk_features").filter("split='SCORE'").limit(20))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark,dbutils)
