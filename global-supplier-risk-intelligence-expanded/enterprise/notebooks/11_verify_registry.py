# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
"""Register the existing scored run once and verify the UC artifact by scoring it."""
import os
import json
import mlflow
import numpy as np

os.environ["MLFLOW_USE_DATABRICKS_SDK_MODEL_ARTIFACTS_REPO_FOR_UC"] = "True"
mlflow.set_tracking_uri("databricks")
mlflow.set_registry_uri("databricks-uc")
client=mlflow.MlflowClient()
gold="workspace.enterprise_gold"
name=gold+".supplier_delivery_risk"
g,=spark.table(gold+".model_governance").collect()
rid=g.mlflow_run_id
assert g.release_status=="SYNTHETIC_HUMAN_REVIEW_ONLY"
assert client.get_run(rid).info.status=="FINISHED"
info=mlflow.models.get_model_info(g.model_uri)
assert info.signature and info.run_id==rid
from databricks.sdk import WorkspaceClient
versions=list(WorkspaceClient().model_versions.list(full_name=name))
matches=[v for v in versions if v.run_id==rid]
if not matches:
    v=mlflow.register_model(g.model_uri,name,await_registration_for=120)
else:
    v,=matches
v=client.get_model_version(name,v.version)
assert str(v.status)=="READY" and v.run_id==rid
client.set_model_version_tag(name,v.version,"release_status",g.release_status)
model=mlflow.sklearn.load_model(f"models:/{name}/{v.version}")
data=spark.sql(f"SELECT * FROM {gold}.supplier_risk_dataset VERSION AS OF {int(g.feature_delta_version)} WHERE split='SCORE'").toPandas()
pred=spark.table(gold+".supplier_risk_predictions").filter(f"mlflow_run_id='{rid}'").toPandas()
joined=data.merge(pred,on=["supplier_id","prediction_at"],validate="one_to_one")
assert len(joined)==len(data)==len(pred)==g.score_rows>0
p=model.predict_proba(joined[info.signature.inputs.input_names()].astype(float))[:,list(model.classes_).index(1)]
err=float(np.max(np.abs(p-joined.risk_probability.to_numpy())))
assert err<1e-8
dbutils.notebook.exit(json.dumps(dict(version=str(v.version),status=str(v.status),scores=len(p),max_error=err)))
