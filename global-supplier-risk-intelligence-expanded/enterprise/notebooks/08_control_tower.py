# Databricks notebook source
# MAGIC %md
# MAGIC # 08 / Executive control tower
# MAGIC Publish dashboard semantic views; all suppliers included, including unscored suppliers.
# MAGIC Revised historical KPIs and future model predictions are labeled separately.

# COMMAND ----------
import re

def control_queries(catalog):
    g=f"{catalog}.enterprise_gold"; s=f"{catalog}.enterprise_silver"; b=f"{catalog}.enterprise_bronze"
    return {
      "control_tower_suppliers":f"""
      WITH k AS (SELECT supplier_id,COUNT(*) AS order_lines,SUM(due_line) AS due_lines,
         SUM(overdue_open_line) AS overdue_open_lines,SUM(ordered_units) AS ordered_units,
         SUM(delivered_units) AS delivered_units,SUM(committed_usd) AS committed_usd,
         SUM(undelivered_commitment_usd) AS undelivered_commitment_usd,
         SUM(outstanding_invoice_usd) AS outstanding_invoice_usd,
         100.0*SUM(on_time_complete_due_line)/NULLIF(SUM(due_line),0) AS on_time_complete_pct,
         100.0*SUM(defective_units)/NULLIF(SUM(inspected_units),0) AS defect_pct
         FROM {g}.fact_order_line GROUP BY supplier_id),
      e AS (SELECT supplier_id,prediction_at,mlflow_run_id,feature,probability_delta FROM {g}.supplier_risk_explanations WHERE sensitivity_rank=1)
      SELECT h.supplier_id,h.supplier_name,h.region,h.country_code,h.category,
         COALESCE(k.order_lines,0) AS order_lines,COALESCE(k.overdue_open_lines,0) AS overdue_open_lines,
         k.on_time_complete_pct,k.defect_pct,COALESCE(k.committed_usd,0) AS committed_usd,
         COALESCE(k.undelivered_commitment_usd,0) AS undelivered_commitment_usd,
         COALESCE(k.outstanding_invoice_usd,0) AS outstanding_invoice_usd,
         p.prediction_at,p.risk_probability,100.0*p.risk_probability AS risk_probability_pct,
         p.alert,p.model_name,p.mlflow_run_id,e.feature AS top_sensitivity,e.probability_delta,
         CASE WHEN p.supplier_id IS NULL THEN 'NOT_SCORED'
           WHEN p.alert THEN 'REVIEW_ALERT' ELSE 'NO_ALERT' END AS risk_status
      FROM {s}.supplier_history h LEFT JOIN k ON h.supplier_id=k.supplier_id
      LEFT JOIN {g}.supplier_risk_predictions p ON h.supplier_id=p.supplier_id
      LEFT JOIN e ON p.supplier_id=e.supplier_id AND p.prediction_at=e.prediction_at AND p.mlflow_run_id=e.mlflow_run_id
      WHERE h.is_current
      """,
      "control_tower_monthly":f"""SELECT order_month, COUNT(*) AS order_lines,
        ROUND(100.0*SUM(on_time_complete_due_line)/NULLIF(SUM(due_line),0),2) AS on_time_complete_pct,
        ROUND(100.0*SUM(defective_units)/NULLIF(SUM(inspected_units),0),2) AS defect_pct,
        SUM(committed_usd) AS committed_usd,SUM(overdue_open_line) AS overdue_open_lines
        FROM {g}.fact_order_line GROUP BY order_month""",
      "control_tower_overview":f"""WITH f AS (SELECT COUNT(*) AS order_lines,SUM(committed_usd) AS committed_usd,
        SUM(outstanding_invoice_usd) AS outstanding_invoice_usd,
        ROUND(100.0*SUM(delivered_units)/NULLIF(SUM(ordered_units),0),2) AS fill_pct,
        ROUND(100.0*SUM(on_time_complete_due_line)/NULLIF(SUM(due_line),0),2) AS on_time_complete_pct,
        ROUND(100.0*SUM(defective_units)/NULLIF(SUM(inspected_units),0),2) AS defect_pct,
        SUM(overdue_open_line) AS overdue_open_lines FROM {g}.fact_order_line),
        p AS (SELECT COUNT(*) AS scored_suppliers,SUM(CASE WHEN alert THEN 1 ELSE 0 END) AS review_alerts FROM {g}.supplier_risk_predictions),
        h AS (SELECT COUNT(*) AS suppliers FROM {s}.supplier_history WHERE is_current)
        SELECT f.*,p.*,h.suppliers,h.suppliers-p.scored_suppliers AS not_scored FROM f CROSS JOIN p CROSS JOIN h""",
      "control_tower_pipeline_quality":f"""SELECT source_system,
        COUNT(*) AS physical_records,SUM(CASE WHEN disposition='ACCEPTED' THEN 1 ELSE 0 END) AS accepted,
        SUM(CASE WHEN disposition='DUPLICATE' THEN 1 ELSE 0 END) AS duplicates,
        SUM(CASE WHEN disposition='QUARANTINED' THEN 1 ELSE 0 END) AS quarantined
        FROM {s}.event_dispositions GROUP BY source_system""",
    }

def run(spark,dbutils):
    dbutils.widgets.text("catalog","workspace")
    catalog=dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Invalid catalog")
    gold=f"{catalog}.enterprise_gold"
    queries=control_queries(catalog)
    for name,q in queries.items():
        spark.sql(f"CREATE OR REPLACE VIEW {gold}.{name} AS {q}")
    overview=spark.table(f"{gold}.control_tower_overview").first()
    suppliers=spark.table(f"{gold}.control_tower_suppliers")
    if suppliers.count()!=overview.suppliers or suppliers.select("supplier_id").distinct().count()!=overview.suppliers:
        raise ValueError("Control tower supplier grain is not unique")
    if suppliers.filter("risk_status <> 'NOT_SCORED'").count()!=overview.scored_suppliers:
        raise ValueError("Control tower scoring coverage mismatch")
    print(f"Control tower complete | suppliers {overview.suppliers} | scored {overview.scored_suppliers} | review alerts {overview.review_alerts} | unscored {overview.not_scored}")
    display(spark.table(f"{gold}.control_tower_overview"))
    display(suppliers.orderBy("risk_probability",ascending=False))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark,dbutils)
