# Databricks notebook source
# MAGIC %md
# MAGIC # 04 / Gold procurement analytics
# MAGIC One fact row per purchase-order line: quantity, on-time fulfillment,
# MAGIC inspection outcomes, USD commitment and invoice exposure.
# MAGIC This is revised business-time history, NOT an as-known feature dataset.
# MAGIC Child facts are pre-aggregated independently to prevent fan-out.

# COMMAND ----------
import re
from datetime import datetime, timezone

def validate_cutoff(value):
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", value):
        raise ValueError("cutoff must be an ISO UTC timestamp, e.g. 2026-01-01T00:00:00Z")
    datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return value

def fact_query(schema, cutoff):
    cutoff = validate_cutoff(cutoff)
    s = lambda name: f"{schema}.{name}" if schema else name
    orders, history, logistics, quality, finance, fx = map(s, (
        "erp_orders", "supplier_history", "logistics_events", "quality_inspections", "finance_events", "fx_rates"))
    return f"""
    WITH orders AS (
        SELECT o.*, h.supplier_version, h.supplier_name, h.country_code,
               h.region, h.category, h.payment_terms_days, h.exposure_index,
               f.usd_per_unit AS order_fx_rate
        FROM {orders} o
        JOIN {history} h ON o.supplier_id=h.supplier_id AND o.event_at>=h.effective_from
          AND (o.event_at<h.effective_to OR h.effective_to IS NULL)
        JOIN {fx} f ON DATE(o.event_at)=f.rate_date AND o.currency=f.currency
        WHERE o.event_at<'{cutoff}'
    ), shipments AS (
        SELECT l.order_line_id,
          SUM(CASE WHEN l.event_type='DISPATCHED' THEN l.quantity ELSE 0 END) AS dispatched_units,
          SUM(CASE WHEN l.event_type='DELIVERED' THEN l.quantity ELSE 0 END) AS delivered_units,
          SUM(CASE WHEN l.event_type='DELIVERED' AND l.event_at<=o.promised_at THEN l.quantity ELSE 0 END) AS on_time_units,
          SUM(CASE WHEN l.event_type='DELIVERED' THEN 1 ELSE 0 END) AS delivered_shipments,
          MAX(CASE WHEN l.event_type='DELIVERED' THEN l.event_at END) AS last_delivery_at
        FROM {logistics} l JOIN orders o ON l.order_line_id=o.order_line_id
        WHERE l.event_at<'{cutoff}' GROUP BY l.order_line_id
    ), inspections AS (
        SELECT q.order_line_id, SUM(q.inspected_units) AS inspected_units,
          SUM(q.defective_units) AS defective_units, COUNT(*) AS inspection_count
        FROM {quality} q WHERE q.event_at<'{cutoff}' GROUP BY q.order_line_id
    ), invoices AS (
        SELECT i.order_line_id, COUNT(*) AS invoices_issued,
          SUM(CASE WHEN p.invoice_id IS NOT NULL THEN 1 ELSE 0 END) AS invoices_paid,
          SUM(CAST(i.amount*f.usd_per_unit AS DECIMAL(28,6))) AS invoiced_usd,
          SUM(CASE WHEN p.invoice_id IS NOT NULL THEN CAST(i.amount*f.usd_per_unit AS DECIMAL(28,6)) ELSE 0 END) AS paid_at_issue_fx_usd
        FROM {finance} i
        JOIN {fx} f ON DATE(i.event_at)=f.rate_date AND i.currency=f.currency
        LEFT JOIN {finance} p ON i.invoice_id=p.invoice_id AND p.event_type='PAID' AND p.event_at<'{cutoff}'
        WHERE i.event_type='ISSUED' AND i.event_at<'{cutoff}'
        GROUP BY i.order_line_id
    ), joined AS (
        SELECT o.order_line_id, o.order_id, o.supplier_id, o.supplier_version, o.supplier_name,
          o.country_code, o.region, o.category, o.product_id, o.facility_id,
          o.event_at AS order_event_at, o.promised_at, o.arrived_at AS order_arrived_at,
          o.row_id AS order_source_row_id, o.currency, o.unit_price, o.order_fx_rate,
          o.payment_terms_days, o.exposure_index, o.quantity AS ordered_units,
          COALESCE(s.dispatched_units,0) AS dispatched_units,
          COALESCE(s.delivered_units,0) AS delivered_units,
          COALESCE(s.on_time_units,0) AS on_time_units,
          COALESCE(s.delivered_shipments,0) AS delivered_shipments, s.last_delivery_at,
          COALESCE(q.inspected_units,0) AS inspected_units,
          COALESCE(q.defective_units,0) AS defective_units,
          COALESCE(q.inspection_count,0) AS inspection_count,
          COALESCE(i.invoices_issued,0) AS invoices_issued,
          COALESCE(i.invoices_paid,0) AS invoices_paid,
          COALESCE(i.invoiced_usd,0) AS invoiced_usd,
          COALESCE(i.paid_at_issue_fx_usd,0) AS paid_at_issue_fx_usd
        FROM orders o LEFT JOIN shipments s ON o.order_line_id=s.order_line_id
        LEFT JOIN inspections q ON o.order_line_id=q.order_line_id
        LEFT JOIN invoices i ON o.order_line_id=i.order_line_id
    )
    SELECT *, '{cutoff}' AS business_cutoff_exclusive,
       'REVISED_BUSINESS_TIME' AS reporting_basis,
       SUBSTR(CAST(order_event_at AS STRING), 1, 7) AS order_month,
       CAST(ordered_units*unit_price*order_fx_rate AS DECIMAL(28,6)) AS committed_usd,
       ordered_units-delivered_units AS remaining_units,
       CAST((ordered_units-delivered_units)*unit_price*order_fx_rate AS DECIMAL(28,6)) AS undelivered_commitment_usd,
       CAST(invoiced_usd AS DECIMAL(32,6))-CAST(paid_at_issue_fx_usd AS DECIMAL(32,6)) AS outstanding_invoice_usd,
       CASE WHEN promised_at<'{cutoff}' THEN 1 ELSE 0 END AS due_line,
       CASE WHEN promised_at<'{cutoff}' AND on_time_units=ordered_units THEN 1 ELSE 0 END AS on_time_complete_due_line,
       CASE WHEN promised_at<'{cutoff}' AND delivered_units<ordered_units THEN 1 ELSE 0 END AS overdue_open_line,
       CASE WHEN delivered_units=ordered_units THEN 'COMPLETE'
            WHEN delivered_units>0 THEN 'PARTIAL' ELSE 'NOT_DELIVERED' END AS fulfillment_status
    FROM joined
    """

def aggregate_query(fact, dimensions):
    columns = ", ".join(dimensions)
    return f"""
    SELECT {columns}, business_cutoff_exclusive, reporting_basis,
      COUNT(*) AS order_lines,
      SUM(ordered_units) AS ordered_units, SUM(delivered_units) AS delivered_units,
      SUM(on_time_units) AS on_time_units, SUM(remaining_units) AS remaining_units,
      SUM(due_line) AS due_lines, SUM(on_time_complete_due_line) AS on_time_complete_due_lines,
      SUM(overdue_open_line) AS overdue_open_lines,
      SUM(inspected_units) AS inspected_units, SUM(defective_units) AS defective_units,
      SUM(invoices_issued) AS invoices_issued, SUM(invoices_paid) AS invoices_paid,
      SUM(committed_usd) AS committed_usd,
      SUM(undelivered_commitment_usd) AS undelivered_commitment_usd,
      SUM(invoiced_usd) AS invoiced_usd, SUM(outstanding_invoice_usd) AS outstanding_invoice_usd,
      CASE WHEN SUM(due_line)>0 THEN 1.0*SUM(on_time_complete_due_line)/SUM(due_line) END AS on_time_complete_rate,
      CASE WHEN SUM(inspected_units)>0 THEN 1.0*SUM(defective_units)/SUM(inspected_units) END AS defect_rate,
      CASE WHEN SUM(ordered_units)>0 THEN 1.0*SUM(delivered_units)/SUM(ordered_units) END AS fill_rate
    FROM {fact}
    GROUP BY {columns}, business_cutoff_exclusive, reporting_basis
    """

# COMMAND ----------
def run(spark, dbutils):
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("business_cutoff", "2026-01-01T00:00:00Z")
    catalog = dbutils.widgets.get("catalog")
    cutoff = validate_cutoff(dbutils.widgets.get("business_cutoff"))
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    silver, gold = f"{catalog}.enterprise_silver", f"{catalog}.enterprise_gold"
    # Detect history with missing or duplicate source lineage before the temporal join.
    h = spark.table(f"{silver}.supplier_history").select(F.col("source_row_id").alias("row_id"))
    c = spark.table(f"{silver}.supplier_cdc").select("row_id")
    if h.count()!=c.count() or h.distinct().count()!=h.count() or c.join(h,"row_id","left_anti").limit(1).count():
        raise ValueError("Supplier history is stale or nonunique; rerun notebook 03")
    fact = spark.sql(fact_query(silver, cutoff))
    fact.createOrReplaceTempView("gold_order_candidate")
    actual = spark.sql("""
        SELECT COUNT(*) AS n, COUNT(DISTINCT order_line_id) AS unique_lines,
          SUM(ordered_units) AS ordered, SUM(delivered_units) AS delivered,
          SUM(inspected_units) AS inspected, SUM(defective_units) AS defective,
          SUM(invoices_issued) AS issued, SUM(invoices_paid) AS paid
        FROM gold_order_candidate
    """).first()
    queries = {
      "n": f"SELECT COUNT(*) FROM {silver}.erp_orders WHERE event_at<'{cutoff}'",
      "ordered": f"SELECT COALESCE(SUM(quantity),0) FROM {silver}.erp_orders WHERE event_at<'{cutoff}'",
      "delivered": f"SELECT COALESCE(SUM(quantity),0) FROM {silver}.logistics_events WHERE event_type='DELIVERED' AND event_at<'{cutoff}'",
      "inspected": f"SELECT COALESCE(SUM(inspected_units),0) FROM {silver}.quality_inspections WHERE event_at<'{cutoff}'",
      "defective": f"SELECT COALESCE(SUM(defective_units),0) FROM {silver}.quality_inspections WHERE event_at<'{cutoff}'",
      "issued": f"SELECT COUNT(*) FROM {silver}.finance_events WHERE event_type='ISSUED' AND event_at<'{cutoff}'",
      "paid": f"SELECT COUNT(*) FROM {silver}.finance_events WHERE event_type='PAID' AND event_at<'{cutoff}'",
    }
    if actual.n == 0 or actual.n != actual.unique_lines:
        raise ValueError("Empty or duplicate Gold fact grain")
    for key, query in queries.items():
        expected = spark.sql(query).first()[0]
        if actual[key] != expected:
            raise ValueError(f"Gold reconciliation mismatch {key}: {actual[key]} vs {expected}")
    invalid = spark.sql("""SELECT COUNT(*) FROM gold_order_candidate WHERE
       delivered_units>ordered_units OR dispatched_units>ordered_units OR delivered_units>dispatched_units
       OR on_time_units>delivered_units OR defective_units>inspected_units OR invoices_paid>invoices_issued
       OR outstanding_invoice_usd<0 OR remaining_units<0 OR committed_usd<0""").first()[0]
    if invalid:
        raise ValueError(f"Invalid Gold fact rows: {invalid}")
    # Money reconciled directly from issued and paid invoices using issue-date FX.
    finance_check = spark.sql(f"""
      SELECT COALESCE(SUM(CAST(i.amount*f.usd_per_unit AS DECIMAL(28,6))),0) AS issued,
        COALESCE(SUM(CASE WHEN p.invoice_id IS NOT NULL THEN CAST(i.amount*f.usd_per_unit AS DECIMAL(28,6)) ELSE 0 END),0) AS paid
      FROM {silver}.finance_events i JOIN {silver}.fx_rates f
        ON DATE(i.event_at)=f.rate_date AND i.currency=f.currency
      LEFT JOIN {silver}.finance_events p ON p.invoice_id=i.invoice_id AND p.event_type='PAID' AND p.event_at<'{cutoff}'
      WHERE i.event_type='ISSUED' AND i.event_at<'{cutoff}'
    """).first()
    money = spark.sql("SELECT SUM(invoiced_usd) AS issued, SUM(paid_at_issue_fx_usd) AS paid FROM gold_order_candidate").first()
    if money.issued != finance_check.issued or money.paid != finance_check.paid:
        raise ValueError("Gold financial totals do not reconcile")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold}")
    target = f"{gold}.fact_order_line"
    fact.write.format("delta").mode("overwrite").saveAsTable(target)
    if spark.table(target).count()!=actual.n:
        raise ValueError("Persisted Gold fact count mismatch")
    for view, dims in [
        ("supplier_monthly_kpis", ["supplier_id","supplier_name","region","order_month"]),
        ("region_monthly_kpis", ["region","order_month"]),
        ("facility_monthly_kpis", ["facility_id","order_month"]),
        ("supplier_kpis", ["supplier_id","supplier_name","region"]),
    ]:
        spark.sql(f"CREATE OR REPLACE VIEW {gold}.{view} AS {aggregate_query(target,dims)}")
    spark.sql(f"""CREATE OR REPLACE VIEW {gold}.overdue_order_lines AS
                  SELECT * FROM {target} WHERE overdue_open_line=1""")
    print(f"Gold complete | order lines {actual.n:,} | ordered units {actual.ordered:,} | delivered units {actual.delivered:,} | cutoff {cutoff}")
    display(spark.sql(f"""SELECT COUNT(*) AS order_lines, SUM(committed_usd) AS committed_usd,
       SUM(outstanding_invoice_usd) AS outstanding_invoice_usd, SUM(overdue_open_line) AS overdue_open_lines,
       SUM(on_time_complete_due_line)*1.0/NULLIF(SUM(due_line),0) AS on_time_complete_rate,
       SUM(defective_units)*1.0/NULLIF(SUM(inspected_units),0) AS defect_rate FROM {target}"""))
    display(spark.table(f"{gold}.supplier_kpis").orderBy(F.desc("outstanding_invoice_usd")).limit(20))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
