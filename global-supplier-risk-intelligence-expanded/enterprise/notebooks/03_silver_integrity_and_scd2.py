# Databricks notebook source
# MAGIC %md
# MAGIC # 03 / Relational integrity and supplier SCD Type 2
# MAGIC Validate accepted events across systems, with business-time lifecycle checks.
# MAGIC Publish supplier history only after all integrity checks pass. Incomplete shipments and
# MAGIC unpaid invoices are legitimate; missing required predecessors and mismatched facts are not.

# COMMAND ----------
import re

def integrity_queries(schema):
    """Each query returns violation rows; zero rows is the release criterion."""
    s = lambda name: f"{schema}.{name}" if schema else name
    supplier, orders, logistics, quality, finance, fx = map(s, (
        "supplier_cdc", "erp_orders", "logistics_events", "quality_inspections", "finance_events", "fx_rates"))
    checks = {}
    for table, keys, label in [
        (supplier, "supplier_id, supplier_version", "SUPPLIER_VERSION"),
        (orders, "order_line_id", "ORDER_LINE"),
        (logistics, "shipment_id, event_type", "SHIPMENT_STATE"),
        (quality, "inspection_id", "INSPECTION"),
        (finance, "invoice_id, event_type", "INVOICE_STATE"),
        (fx, "rate_date, currency", "FX_DATE_CURRENCY"),
    ]:
        checks[f"UNIQUE_{label}"] = f"SELECT {keys} FROM {table} GROUP BY {keys} HAVING COUNT(*) > 1"
    checks["SUPPLIER_VERSION_SEQUENCE"] = f"""
        SELECT * FROM (SELECT supplier_id, supplier_version, operation, event_at,
           ROW_NUMBER() OVER (PARTITION BY supplier_id ORDER BY supplier_version, event_at, row_id) AS seq,
           LAG(event_at) OVER (PARTITION BY supplier_id ORDER BY supplier_version, event_at, row_id) AS prev_effective
           FROM {supplier}) v
        WHERE supplier_version <> seq OR (seq = 1 AND operation <> 'I')
          OR (seq > 1 AND (operation <> 'U' OR event_at <= prev_effective))
    """
    checks["ORDER_SUPPLIER_HISTORY"] = f"""
        SELECT o.order_line_id FROM {orders} o
        LEFT JOIN {supplier} s ON o.supplier_id = s.supplier_id AND s.operation = 'I'
            AND s.event_at <= o.event_at
        WHERE s.supplier_id IS NULL
    """
    checks["PURCHASE_ORDER_HEADER_CONSISTENCY"] = f"""
        SELECT order_id FROM {orders} GROUP BY order_id
        HAVING COUNT(DISTINCT supplier_id) > 1 OR COUNT(DISTINCT currency) > 1
            OR COUNT(DISTINCT facility_id) > 1 OR COUNT(DISTINCT event_at) > 1
    """
    checks["ORDER_FX_REFERENCE"] = f"""
        SELECT o.order_line_id FROM {orders} o LEFT JOIN {fx} f
        ON DATE(o.event_at) = f.rate_date AND o.currency = f.currency WHERE f.currency IS NULL
    """
    checks["SHIPMENT_ORDER_REFERENCE"] = f"""
        SELECT l.event_id FROM {logistics} l LEFT JOIN {orders} o ON l.order_line_id=o.order_line_id
        WHERE o.order_line_id IS NULL OR l.event_at < o.event_at OR l.quantity > o.quantity
    """
    checks["DELIVERY_PREDECESSOR"] = f"""
        SELECT d.event_id FROM {logistics} d LEFT JOIN {logistics} p
          ON d.shipment_id=p.shipment_id AND p.event_type='DISPATCHED'
        WHERE d.event_type='DELIVERED' AND (p.shipment_id IS NULL OR d.event_at < p.event_at
            OR d.order_line_id<>p.order_line_id OR d.carrier_id<>p.carrier_id OR d.quantity<>p.quantity)
    """
    checks["DISPATCHED_QUANTITY_RECONCILIATION"] = f"""
        SELECT o.order_line_id FROM {orders} o JOIN {logistics} l ON o.order_line_id=l.order_line_id
        WHERE l.event_type='DISPATCHED' GROUP BY o.order_line_id, o.quantity
        HAVING SUM(l.quantity) > o.quantity
    """
    checks["INSPECTION_DELIVERY_REFERENCE"] = f"""
        SELECT q.inspection_id FROM {quality} q LEFT JOIN {logistics} d
          ON q.shipment_id=d.shipment_id AND d.event_type='DELIVERED'
        WHERE d.shipment_id IS NULL OR q.order_line_id<>d.order_line_id
          OR q.event_at<d.event_at OR q.inspected_units>d.quantity
    """
    checks["INVOICE_SHIPMENT_AND_AMOUNT"] = f"""
        SELECT i.invoice_id FROM {finance} i LEFT JOIN {logistics} d
          ON i.shipment_id=d.shipment_id AND d.event_type='DELIVERED'
        LEFT JOIN {orders} o ON i.order_line_id=o.order_line_id
        WHERE i.event_type='ISSUED' AND (d.shipment_id IS NULL OR o.order_line_id IS NULL
          OR i.order_line_id<>d.order_line_id OR i.event_at<d.event_at OR i.currency<>o.currency
          OR i.amount<>d.quantity*o.unit_price)
    """
    checks["PAYMENT_PREDECESSOR"] = f"""
        SELECT p.event_id FROM {finance} p LEFT JOIN {finance} i
          ON p.invoice_id=i.invoice_id AND i.event_type='ISSUED'
        WHERE p.event_type='PAID' AND (i.invoice_id IS NULL OR p.event_at<i.event_at
          OR p.amount<>i.amount OR p.currency<>i.currency OR p.shipment_id<>i.shipment_id
          OR p.order_line_id<>i.order_line_id)
    """
    checks["INVOICE_FX_REFERENCE"] = f"""
        SELECT i.event_id FROM {finance} i LEFT JOIN {fx} f
        ON DATE(i.event_at)=f.rate_date AND i.currency=f.currency WHERE f.currency IS NULL
    """
    checks["ONE_INVOICE_PER_SHIPMENT"] = f"""
        SELECT shipment_id FROM {finance} WHERE event_type='ISSUED'
        GROUP BY shipment_id HAVING COUNT(*)>1
    """
    return checks

def history_query(schema):
    source = f"{schema}.supplier_cdc" if schema else "supplier_cdc"
    return f"""
        SELECT supplier_id, supplier_version, supplier_name, country_code, region, category,
               payment_terms_days, exposure_index, active, event_at AS effective_from,
               LEAD(event_at) OVER (PARTITION BY supplier_id ORDER BY supplier_version) AS effective_to,
               CASE WHEN LEAD(event_at) OVER (PARTITION BY supplier_id ORDER BY supplier_version)
                    IS NULL THEN TRUE ELSE FALSE END AS is_current,
               arrived_at AS change_arrived_at, row_id AS source_row_id
        FROM {source}
    """

# COMMAND ----------
def run(spark, dbutils):
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog", "workspace")
    catalog = dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    schema = f"{catalog}.enterprise_silver"
    bronze = spark.table(f"{catalog}.enterprise_bronze.raw_events")
    dispositions = spark.table(f"{schema}.event_dispositions")
    raw_count = bronze.count()
    stats = dispositions.groupBy("disposition").count().collect()
    counts = {r.disposition: r["count"] for r in stats}
    if raw_count == 0 or sum(counts.values()) != raw_count or set(counts) - {"ACCEPTED", "DUPLICATE", "QUARANTINED"}:
        raise ValueError("Upstream disposition totals do not reconcile")
    if dispositions.select("row_id").distinct().count() != raw_count:
        raise ValueError("Duplicate physical disposition IDs")
    if bronze.select("row_id").join(dispositions.select("row_id"), "row_id", "left_anti").limit(1).count():
        raise ValueError("Silver does not cover the current Bronze input; rerun notebook 02")
    if counts.get("ACCEPTED", 0) == 0:
        raise ValueError("No accepted events")
    # Run independently to bound plan complexity; no write takes place on failed validation.
    results = []
    for name, query in integrity_queries(schema).items():
        violations = spark.sql(query).count()
        results.append((name, violations, "PASS" if violations == 0 else "FAIL"))
    report = spark.createDataFrame(results, "check_name STRING, violation_count LONG, status STRING")
    display(report.orderBy("check_name"))
    failed = [name for name, n, _ in results if n]
    if failed:
        raise ValueError(f"Relational checks failed: {failed}; investigate before publishing supplier history")
    # Full recomputation with immutable source-row lineage, business-time intervals [from,to).
    # No claims of as-known history: use CDC arrival time separately in point-in-time builds.
    history = spark.sql(history_query(schema))
    history.createOrReplaceTempView("enterprise_supplier_history_candidate")
    checks = spark.sql("""
        SELECT COUNT(*) AS total_versions, COUNT(DISTINCT supplier_id) AS suppliers,
               SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions,
               SUM(CASE WHEN effective_to IS NOT NULL AND effective_to <= effective_from THEN 1 ELSE 0 END) AS bad_intervals
        FROM enterprise_supplier_history_candidate
    """).first()
    if checks.total_versions == 0 or checks.current_versions != checks.suppliers or checks.bad_intervals:
        raise ValueError("Invalid SCD2 history")
    # Each order must match exactly one business-time supplier version.
    unmatched = spark.sql(f"""
        SELECT o.order_line_id FROM {schema}.erp_orders o
        LEFT JOIN enterprise_supplier_history_candidate h
          ON o.supplier_id=h.supplier_id AND o.event_at>=h.effective_from
          AND (o.event_at<h.effective_to OR h.effective_to IS NULL)
        GROUP BY o.order_line_id HAVING COUNT(h.supplier_id)<>1
    """).count()
    if unmatched:
        raise ValueError(f"{unmatched} orders lack exactly one effective supplier version")
    target = f"{schema}.supplier_history"
    history.write.format("delta").mode("overwrite").saveAsTable(target)
    if spark.table(target).count() != checks.total_versions:
        raise ValueError("Supplier history publication count mismatch")
    # Late and out-of-order arrivals are operational observations, not integrity failures.
    timing = spark.sql(f"""
        SELECT 'ERP_ARRIVAL_OVER_24_HOURS' AS metric, COUNT(*) AS records
          FROM {schema}.erp_orders WHERE arrived_at > event_at + INTERVAL 1 DAY
        UNION ALL
        SELECT 'DISPATCH_RECEIVED_AFTER_DELIVERY', COUNT(*)
          FROM {schema}.logistics_events d JOIN {schema}.logistics_events p
          ON d.shipment_id=p.shipment_id AND d.event_type='DELIVERED' AND p.event_type='DISPATCHED'
          WHERE p.arrived_at > d.arrived_at
    """)
    print(f"Integrity complete | checks {len(results)} | accepted {counts['ACCEPTED']:,} | suppliers {checks.suppliers:,} | SCD2 versions {checks.total_versions:,} | current {checks.current_versions:,}")
    display(timing)
    display(spark.table(target).filter(F.col("supplier_id") == "SUP000005").orderBy("supplier_version"))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
