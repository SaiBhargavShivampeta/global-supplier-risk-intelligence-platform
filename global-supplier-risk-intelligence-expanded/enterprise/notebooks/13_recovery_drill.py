# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
"""One isolated drill. Only tables with a fresh UUID are ever changed."""
import json
import uuid
from time import perf_counter

start=perf_counter()
key="drill_"+uuid.uuid4().hex
schema="workspace.enterprise_lab"
base=f"{schema}.{key}"
feed,ledger,state,rebuild=[base+s for s in ("_feed","_ledger","_state","_rebuild")]
sql=spark.sql
sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
sql(f"CREATE VOLUME IF NOT EXISTS {schema}.drills")
checkpoint=f"/Volumes/workspace/enterprise_lab/drills/{key}"
audit=[]

def record(stage, rows):
    audit.append(dict(stage=stage,rows=rows,seconds=round(perf_counter()-start,2)))
    print(audit[-1])

def stream(target, location):
    q=(spark.readStream.table(feed).writeStream.format("delta").outputMode("append")
       .option("checkpointLocation",location).trigger(availableNow=True).toTable(target))
    if not q.awaitTermination(180):
        q.stop()
        raise TimeoutError("Drill stream timed out")
    if q.exception() is not None:
        raise RuntimeError("Stream failed")
    return spark.table(target).count()

def compare(a,b):
    assert not spark.table(a).exceptAll(spark.table(b)).limit(1).count()
    assert not spark.table(b).exceptAll(spark.table(a)).limit(1).count()

def version(table):
    return int(sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])

sql(f"CREATE TABLE {feed} USING DELTA AS SELECT id FROM range(100)")
sql(f"CREATE TABLE {ledger} (id BIGINT) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true)")
sql(f"CREATE TABLE {state} (id BIGINT) USING DELTA")
assert stream(ledger,checkpoint)==100
cursor=0
latest=version(ledger)
def apply_window(first,last):
    sql(f"""MERGE INTO {state} t USING
         (SELECT id FROM table_changes('{ledger}',{first},{last}) WHERE _change_type='insert') s
         ON t.id=s.id WHEN NOT MATCHED THEN INSERT *""")
try:
    apply_window(cursor+1,latest)
    raise InterruptedError("Injected after commit before cursor save")
except InterruptedError:
    assert cursor==0
    record("interrupted",spark.table(state).count())
apply_window(cursor+1,latest)
cursor=latest
compare(feed,state)
record("replayed",spark.table(state).count())
sql(f"INSERT INTO {feed} SELECT id+100 FROM range(40)")
assert stream(ledger,checkpoint)==140
latest=version(ledger)
apply_window(cursor+1,latest)
cursor=latest
assert stream(ledger,checkpoint)==140
compare(feed,state)
record("checkpoint_resumed_and_replayed",140)

# An isolated bad append and restore leave the original stream source untouched.
good=version(state)
sql(f"INSERT INTO {state} VALUES (-1)")
assert spark.table(state).count()==141
sql(f"RESTORE TABLE {state} TO VERSION AS OF {good}")
compare(feed,state)
record("delta_restored",140)

# Force a real unavailable CDF range without deleting files or shortening retention.
sql(f"ALTER TABLE {state} SET TBLPROPERTIES (delta.enableChangeDataFeed=true)")
try:
    sql(f"SELECT count(*) FROM table_changes('{state}',0,{version(state)})").collect()
except Exception as error:
    message=str(error).lower()
    if not any(k in message for k in ("change data was not recorded","delta_missing_change_data","change data feed was not enabled")):
        raise
    record("blocked_unavailable_cdf",140)
else:
    raise AssertionError("Missing CDF range was silently accepted")
# New generation for a lost checkpoint or an unreadable window. Keep old generations.
assert stream(rebuild,checkpoint+"_new")==140
compare(feed,rebuild)
assert stream(rebuild,checkpoint+"_new")==140
record("verified_new_generation",140)
dbutils.notebook.exit(json.dumps(dict(key=key,events=audit)))
