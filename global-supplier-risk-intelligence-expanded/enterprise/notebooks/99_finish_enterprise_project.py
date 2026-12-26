# Databricks notebook source
# MAGIC %md
# MAGIC # Finish the enterprise project
# MAGIC Resume after the already-completed Bronze, Silver and Gold phases.
# MAGIC Does not generate source data or rerun existing Bronze/Silver/Gold notebooks.
# MAGIC Runs missing feature/model stages, validates the frozen model, and publishes dashboard views.
# MAGIC A failure stops the sequence; rerunning resumes from durable outputs.
# COMMAND ----------
import re
import time

dbutils.widgets.text("catalog","workspace")
dbutils.widgets.dropdown("retrain","false",["false","true"])
catalog=dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
    raise ValueError("Invalid catalog")
gold=f"{catalog}.enterprise_gold"
silver=f"{catalog}.enterprise_silver"
bronze=f"{catalog}.enterprise_bronze"
for table in (f"{bronze}.raw_events",f"{silver}.event_dispositions",
              f"{silver}.supplier_history",f"{gold}.fact_order_line"):
    if not spark.catalog.tableExists(table) or spark.table(table).limit(1).count()==0:
        raise ValueError(f"Missing verified upstream output: {table}. Resume after notebook 04.")
physical=spark.table(f"{bronze}.raw_events").count()
if spark.table(f"{silver}.event_dispositions").count()!=physical:
    raise ValueError("Bronze/Silver mismatch; do not proceed with stale Gold.")
orders=spark.table(f"{gold}.fact_order_line")
if orders.count()!=orders.select("order_line_id").distinct().count():
    raise ValueError("Gold grain mismatch")
results=[]
def stage(name):
    started=time.monotonic()
    print(f"START {name}")
    dbutils.notebook.run("./"+name,3600,{"catalog":catalog})
    results.append((name,"SUCCESS",round(time.monotonic()-started,2)))
    print(f"SUCCESS {name}")
def skip(name):
    results.append((name,"REUSED",0.0))
    print(f"REUSED {name}")
feature=f"{gold}.supplier_risk_dataset"
if spark.catalog.tableExists(feature) and spark.table(feature).filter("split='SCORE'").limit(1).count():
    skip("05_point_in_time_features")
else:
    stage("05_point_in_time_features")
version=int(spark.sql(f"DESCRIBE HISTORY {feature} LIMIT 1").first()["version"])
pred=f"{gold}.supplier_risk_predictions"
reusable=False
if dbutils.widgets.get("retrain")=="false" and spark.catalog.tableExists(pred):
    ids=spark.table(pred).select("feature_delta_version","mlflow_run_id").distinct().collect()
    if len(ids)==1 and ids[0].feature_delta_version==version:
        import mlflow
        # Serverless rejects implicit Spark registry configuration lookup.
        mlflow.set_tracking_uri("databricks")
        mlflow.set_registry_uri("databricks-uc")
        run=mlflow.MlflowClient().get_run(ids[0].mlflow_run_id)
        reusable=run.info.status=="FINISHED" and spark.table(pred).count()==spark.table(feature).filter("split='SCORE'").count()
if reusable:
    skip("06_train_supplier_risk_models")
else:
    stage("06_train_supplier_risk_models")
stage("07_model_governance")
stage("08_control_tower")
display(spark.createDataFrame(results,"stage STRING,status STRING,elapsed_seconds DOUBLE"))
display(spark.table(f"{gold}.control_tower_overview"))
display(spark.table(f"{gold}.model_governance"))
print("ENTERPRISE WORKFLOW COMPLETE | Existing upstream data preserved | Dashboard views ready")
