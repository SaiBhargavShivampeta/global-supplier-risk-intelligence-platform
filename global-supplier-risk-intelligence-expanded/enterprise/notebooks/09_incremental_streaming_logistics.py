# Databricks notebook source
# MAGIC %md
# MAGIC # 09 / Incremental logistics stream and shipment state
# MAGIC Replay two arrival cohorts from the verified synthetic Bronze dataset into
# MAGIC an isolated append-only Delta feed. Actual Spark Structured Streaming
# MAGIC with AvailableNow and durable checkpoint, followed by CDF-driven
# MAGIC idempotent Silver and Gold MERGE. No writes to original lakehouse tables.

# COMMAND ----------
import re

def event_merge_sql(schema, changes="changed_events"):
    return f"""
      MERGE INTO {schema}.silver_logistics t USING (
        WITH affected AS (SELECT DISTINCT event_id FROM {changes} WHERE event_id IS NOT NULL),
        versions AS (SELECT l.* FROM {schema}.stream_ledger l JOIN affected a USING(event_id) WHERE validation_status='VALID'),
        ranked AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY event_id ORDER BY arrived_at,row_id) AS rn,
              MIN(business_hash) OVER(PARTITION BY event_id) AS low_hash,
              MAX(business_hash) OVER(PARTITION BY event_id) AS high_hash
              FROM versions)
        SELECT event_id,shipment_id,order_line_id,carrier_id,event_type,quantity,event_at,arrived_at,
               row_id AS canonical_row_id,business_hash,
               CASE WHEN low_hash=high_hash THEN 'ACCEPTED' ELSE 'CONFLICT' END AS event_status
        FROM ranked WHERE rn=1
      ) s ON t.event_id=s.event_id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """

def shipment_merge_sql(schema, changes="changed_events"):
    return f"""
      MERGE INTO {schema}.gold_shipments t USING (
        WITH affected_ids AS (SELECT DISTINCT event_id FROM {changes} WHERE event_id IS NOT NULL),
        affected_shipments AS (SELECT DISTINCT l.shipment_id
           FROM {schema}.stream_ledger l JOIN affected_ids a USING(event_id) WHERE l.shipment_id IS NOT NULL),
        aggregated AS (SELECT a.shipment_id,
           COUNT(CASE WHEN e.event_type='DISPATCHED' THEN 1 END) AS dispatch_events,
           COUNT(CASE WHEN e.event_type='DELIVERED' THEN 1 END) AS delivery_events,
           COALESCE(SUM(CASE WHEN e.event_type='DISPATCHED' THEN e.quantity ELSE 0 END),0) AS dispatched_units,
           COALESCE(SUM(CASE WHEN e.event_type='DELIVERED' THEN e.quantity ELSE 0 END),0) AS delivered_units,
           MIN(CASE WHEN e.event_type='DISPATCHED' THEN e.arrived_at END) AS dispatch_received_at,
           MIN(CASE WHEN e.event_type='DELIVERED' THEN e.arrived_at END) AS delivery_received_at
          FROM affected_shipments a LEFT JOIN {schema}.silver_logistics e
            ON a.shipment_id=e.shipment_id AND e.event_status='ACCEPTED'
          GROUP BY a.shipment_id)
        SELECT *, CASE WHEN dispatch_events>1 OR delivery_events>1 THEN 'STATE_CONFLICT'
              WHEN delivery_events=1 AND dispatch_events=0 THEN 'DELIVERY_BEFORE_DISPATCH'
              WHEN dispatch_events=1 AND delivery_events=1 AND dispatched_units<>delivered_units THEN 'QUANTITY_MISMATCH'
              WHEN delivery_events=1 THEN 'DELIVERED'
              WHEN dispatch_events=1 THEN 'IN_TRANSIT' ELSE 'NO_VALID_EVENT' END AS shipment_status,
              CASE WHEN dispatch_received_at>delivery_received_at THEN TRUE ELSE FALSE END AS out_of_order_receipt
        FROM aggregated
      ) s ON t.shipment_id=s.shipment_id
      WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """

# COMMAND ----------
def run(spark,dbutils):
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog","workspace")
    catalog=dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Invalid catalog")
    spark.conf.set("spark.sql.session.timeZone","UTC")
    schema=f"{catalog}.enterprise_streaming"
    bronze=f"{catalog}.enterprise_bronze.raw_events"
    feed=f"{schema}.arrival_feed"; ledger=f"{schema}.stream_ledger"
    silver=f"{schema}.silver_logistics"; gold=f"{schema}.gold_shipments"; state=f"{schema}.pipeline_cursor"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.checkpoints")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {feed}
       (row_id STRING, payload STRING, arrival_month STRING) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {ledger} (
       row_id STRING,payload STRING,arrival_month STRING,event_id STRING,shipment_id STRING,
       order_line_id STRING,carrier_id STRING,event_type STRING,quantity INT,event_at TIMESTAMP,
       arrived_at TIMESTAMP,business_hash STRING,validation_status STRING)
       USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {silver} (
       event_id STRING,shipment_id STRING,order_line_id STRING,carrier_id STRING,event_type STRING,
       quantity INT,event_at TIMESTAMP,arrived_at TIMESTAMP,canonical_row_id STRING,business_hash STRING,event_status STRING) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {gold} (
       shipment_id STRING,dispatch_events LONG,delivery_events LONG,dispatched_units LONG,delivered_units LONG,
       dispatch_received_at TIMESTAMP,delivery_received_at TIMESTAMP,shipment_status STRING,out_of_order_receipt BOOLEAN) USING DELTA""")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {state} (pipeline STRING,last_ledger_version LONG) USING DELTA")
    spark.sql(f"""MERGE INTO {state} t USING (SELECT 'logistics_v1' AS pipeline,CAST(0 AS BIGINT) AS last_ledger_version) s
       ON t.pipeline=s.pipeline WHEN NOT MATCHED THEN INSERT *""")
    checkpoint=f"/Volumes/{catalog}/enterprise_streaming/checkpoints/logistics_v1"
    def process_stream():
        # Stable stream source and checkpoint across runs. Parse in the streaming plan.
        incoming=spark.readStream.table(feed)
        parsed=incoming.withColumn("_j",F.from_json("payload","MAP<STRING,STRING>"))
        for col in ("event_id","shipment_id","order_line_id","carrier_id","event_type"):
            parsed=parsed.withColumn(col,F.col("_j").getItem(col))
        parsed=parsed.withColumn("quantity",F.expr("try_cast(_j['quantity'] as int)"))
        for col in ("event_at","arrived_at"):
            parsed=parsed.withColumn(col,F.expr(f"try_cast(_j['{col}'] as timestamp)"))
        mandatory=F.lit(True)
        for c in ("event_id","shipment_id","order_line_id","carrier_id","event_type","quantity","event_at","arrived_at"):
            mandatory=mandatory & F.col(c).isNotNull()
        valid=mandatory & (F.col("quantity")>0) & F.col("event_type").isin("DISPATCHED","DELIVERED") & (F.col("arrived_at")>=F.col("event_at")) & (F.date_format("arrived_at","yyyy-MM")==F.col("arrival_month"))
        parsed=parsed.withColumn("business_hash",F.sha2(F.to_json(F.struct("event_id","shipment_id","order_line_id","carrier_id","event_type","quantity","event_at")),256))
        parsed=parsed.withColumn("validation_status",F.when(valid,"VALID").otherwise("INVALID"))
        cols=["row_id","payload","arrival_month","event_id","shipment_id","order_line_id","carrier_id","event_type","quantity","event_at","arrived_at","business_hash","validation_status"]
        q=(parsed.select(*cols).writeStream.format("delta").outputMode("append")
           .option("checkpointLocation",checkpoint).trigger(availableNow=True).toTable(ledger))
        if not q.awaitTermination(1800):
            q.stop()
            raise TimeoutError("Streaming trigger did not finish within 30 minutes; resume with same checkpoint")
        if q.exception() is not None:
            raise RuntimeError(str(q.exception()))

    def advance():
        latest=int(spark.sql(f"DESCRIBE HISTORY {ledger} LIMIT 1").first()["version"])
        old=spark.table(state).filter("pipeline='logistics_v1'").collect()
        if len(old)!=1 or old[0].last_ledger_version>latest:
            raise ValueError("Invalid incremental cursor")
        previous=int(old[0].last_ledger_version)
        if latest==previous:
            return 0
        changes=(spark.read.format("delta").option("readChangeFeed","true").option("startingVersion",previous+1)
                 .option("endingVersion",latest).table(ledger))
        if changes.filter("_change_type <> 'insert'").limit(1).count():
            raise ValueError("Append-only ledger changed in place. Cursor held for investigation.")
        changed=changes.select("event_id","row_id")
        new_count=changed.count()
        if new_count:
            changed.createOrReplaceTempView("changed_events")
            spark.sql(event_merge_sql(schema))
            spark.sql(shipment_merge_sql(schema))
        # Advance only after both idempotent MERGEs succeed. A failed run safely replays.
        spark.sql(f"UPDATE {state} SET last_ledger_version={latest} WHERE pipeline='logistics_v1'")
        return new_count

    # Source remains immutable, and arrival cohorts are staged exactly once by physical row ID.
    original=spark.table(bronze).filter("source_system='logistics_events'")
    expected=original.count()
    results=[]
    for name,condition in [("first_arrival_cohort","arrival_month<'2025-01'"),
                            ("second_arrival_cohort","arrival_month>='2025-01'"),
                            ("replay_no_new_data","1=0")]:
        before=spark.table(ledger).count()
        original.filter(condition).select("row_id","payload","arrival_month").createOrReplaceTempView("stream_feed_candidate")
        spark.sql(f"""MERGE INTO {feed} t USING stream_feed_candidate s ON t.row_id=s.row_id
                   WHEN NOT MATCHED THEN INSERT *""")
        process_stream()
        changed=advance()
        after=spark.table(ledger).count()
        if name=="replay_no_new_data" and (after!=before or changed!=0):
            raise ValueError("Replay was not idempotent")
        results.append((name,after-before,changed,after,spark.table(silver).count(),spark.table(gold).count()))
    raw=spark.table(ledger)
    if raw.count()!=expected or raw.select("row_id").distinct().count()!=expected:
        raise ValueError("Streaming physical count or identity mismatch")
    if original.select("row_id").join(raw.select("row_id"),"row_id","left_anti").limit(1).count():
        raise ValueError("Missing original logistics event")
    accepted=spark.table(silver).filter("event_status='ACCEPTED'")
    reference=spark.table(f"{catalog}.enterprise_silver.logistics_events")
    if accepted.count()!=reference.count():
        raise ValueError("Streaming canonical event count differs from verified batch reference")
    compare=["event_id","shipment_id","order_line_id","carrier_id","event_type","quantity","event_at","arrived_at"]
    if accepted.select(*compare).exceptAll(reference.select(*compare)).limit(1).count() or reference.select(*compare).exceptAll(accepted.select(*compare)).limit(1).count():
        raise ValueError("Streaming event content differs from verified Silver")
    delivered=spark.table(gold).agg(F.sum("delivered_units")).first()[0]
    ref_delivered=reference.filter("event_type='DELIVERED'").agg(F.sum("quantity")).first()[0]
    if delivered!=ref_delivered:
        raise ValueError("Incremental shipment delivered units not reconciled")
    report=spark.createDataFrame(results,"stage STRING,stream_new_rows LONG,cdf_new_rows LONG,physical_rows LONG,canonical_keys LONG,shipment_keys LONG")
    report.withColumn("completed_at",F.current_timestamp()).write.format("delta").mode("overwrite").saveAsTable(f"{schema}.stream_run_report")
    print(f"STREAMING COMPLETE | physical {expected:,} | canonical {accepted.count():,} | delivered units {delivered:,} | replay 0")
    display(report)
    display(spark.table(gold).groupBy("shipment_status","out_of_order_receipt").count())

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark,dbutils)
