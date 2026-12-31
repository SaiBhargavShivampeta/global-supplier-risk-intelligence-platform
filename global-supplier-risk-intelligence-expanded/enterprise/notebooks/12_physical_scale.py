# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
"""Materialize unique order-line keys in new scratch Delta tables. No source snapshots."""
import json
import time
import uuid

schema="workspace.enterprise_lab"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
suffix=uuid.uuid4().hex[:10]
results=[]
for copies in [10,100]:
    table=f"{schema}.lines_{copies}_{suffix}"
    start=time.perf_counter()
    spark.sql(f"""CREATE TABLE {table} USING DELTA AS
       SELECT concat(id,'-',order_line_id) line_key, supplier_id,order_month,
              region,ordered_units,delivered_units,committed_usd,outstanding_invoice_usd,
              promised_at,defective_units,inspected_units
       FROM workspace.enterprise_gold.fact_order_line VERSION AS OF 1 CROSS JOIN range({copies})""").collect()
    written=time.perf_counter()
    stats=spark.sql(f"""SELECT count(*) n,count(distinct line_key) keys_n,
       sum(ordered_units) ordered,sum(delivered_units) delivered,sum(committed_usd) spend
       FROM {table}""").first()
    checked=time.perf_counter()
    assert stats.n==stats.keys_n==10000*copies
    assert stats.ordered==7559730*copies and stats.delivered==7420427*copies
    from decimal import Decimal
    assert stats.spend==Decimal('416289569.772067')*copies
    info=spark.sql(f"DESCRIBE DETAIL {table}").first()
    results.append(dict(table=table,rows=stats.n,bytes=info.sizeInBytes,files=info.numFiles,
                        write_s=written-start,verify_s=checked-written,rows_s=stats.n/(written-start)))
    print(results[-1])
    if checked-start>60 or info.sizeInBytes>50000000:
        break
dbutils.notebook.exit(json.dumps(results))
