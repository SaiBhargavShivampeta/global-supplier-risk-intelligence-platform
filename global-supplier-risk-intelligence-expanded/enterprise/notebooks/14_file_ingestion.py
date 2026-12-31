# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
"""Bounded JSON to Delta benchmark. Uses scratch files outside the landing volume."""
import json
import uuid
from time import perf_counter

sql=spark.sql
sql("CREATE SCHEMA IF NOT EXISTS workspace.enterprise_lab")
sql("CREATE VOLUME IF NOT EXISTS workspace.enterprise_lab.benchmarks")
key=uuid.uuid4().hex[:12]
results=[]
for copies in (10,100):
    folder=f"/Volumes/workspace/enterprise_lab/benchmarks/{key}/{copies}"
    target=f"workspace.enterprise_lab.ingest_{key}_{copies}"
    # Generate only performance fixtures. Perturb size and creation time, never ML data.
    start=perf_counter()
    source=sql(f"""WITH a AS (
      SELECT sha2(concat('{key}',id,'/',order_line_id),256) AS line_id,
        supplier_id,facility_id,product_id,currency,unit_price,
        1+pmod(xxhash64(order_line_id,id),1500) AS quantity,
        timestampadd(SECOND,pmod(xxhash64(id,order_line_id),86400),order_event_at) AS created_at
      FROM workspace.enterprise_gold.fact_order_line VERSION AS OF 1 CROSS JOIN range({copies}))
      SELECT * FROM a""")
    dbutils.fs.mkdirs(folder)
    assert not dbutils.fs.ls(folder)
    source.repartition(4 if copies==10 else 16).write.mode("append").json(folder)
    generated=perf_counter()
    parsed=spark.read.schema(source.schema).option("mode","FAILFAST").json(folder)
    parsed.createOrReplaceTempView("parsed_orders")
    sql(f"CREATE TABLE {target} USING DELTA AS SELECT * FROM parsed_orders").collect()
    written=perf_counter()
    def totals(frame):
        return frame.selectExpr("count(*) AS n","count(distinct line_id) AS unique_ids",
            "sum(quantity) AS units","sum(quantity*unit_price) AS control_total",
            "count_if(created_at IS NULL OR quantity IS NULL OR unit_price IS NULL OR supplier_id IS NULL) AS invalid").first()
    actual=totals(spark.table(target))
    expected=totals(source)
    assert actual==expected and actual.n==actual.unique_ids==copies*10000 and actual.invalid==0
    raw_bytes=sum(x.size for x in dbutils.fs.ls(folder))
    delta_bytes=sql(f"DESCRIBE DETAIL {target}").first().sizeInBytes
    checked=perf_counter()
    results.append(dict(table=target,rows=actual.n,raw_bytes=raw_bytes,delta_bytes=delta_bytes,
        generation_s=generated-start,ingest_s=written-generated,checks_s=checked-written,
        rows_s=actual.n/(written-generated)))
    print(results[-1])
    if checked-start>60 or raw_bytes>40000000:
        break
dbutils.notebook.exit(json.dumps(results))
