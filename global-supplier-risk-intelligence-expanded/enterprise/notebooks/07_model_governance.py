# Databricks notebook source
# MAGIC %md
# MAGIC # 07 / Model governance and monitoring
# MAGIC Verify frozen run lineage, evaluate feature distribution shifts and provide local probability sensitivities.
# MAGIC Synthetic model remains human-review only; no automatic promotion or supplier sanctions.

# COMMAND ----------
import re
FEATURES = ["known_due_next_30d","due_history_90d","late_history_90d","late_rate_90d",
            "ordered_history_units","on_time_history_units","inspected_90d","defective_90d",
            "defect_rate_90d","payment_terms_days","exposure_index"]

def feature_drift(train, current):
    import numpy as np
    a=np.asarray(train,dtype=float); b=np.asarray(current,dtype=float)
    if not len(a) or not len(b) or np.isinf(a).any() or np.isinf(b).any():
        raise ValueError("Empty or infinite drift sample")
    av=a[np.isfinite(a)]; bv=b[np.isfinite(b)]
    if not len(av):
        return None, float(np.isnan(a).mean()),float(np.isnan(b).mean()),"NO_REFERENCE"
    # Quantile bins from training only, explicit missing bin, escape bins for constant features.
    if np.min(av)==np.max(av):
        v=float(av[0]); edges=np.array([-np.inf, v,np.nextafter(v,np.inf),np.inf])
    else:
        edges=np.r_[-np.inf,np.unique(np.quantile(av,[.2,.4,.6,.8])),np.inf]
    def distribution(vals,valid):
        counts=np.r_[np.histogram(valid,bins=edges)[0],np.isnan(vals).sum()].astype(float)
        counts+=0.5
        return counts/counts.sum()
    p=distribution(a,av); q=distribution(b,bv)
    psi=float(np.sum((q-p)*np.log(q/p)))
    status="LOW_SAMPLE" if min(len(a),len(b))<30 else ("SHIFT_REVIEW" if psi>=.25 else "WATCH" if psi>=.1 else "STABLE")
    return psi,float(np.isnan(a).mean()),float(np.isnan(b).mean()),status

def matches_source_run(version, run_id):
    # Prefer the immutable run ID. A mutable tag must never override another run.
    if version.run_id:
        return version.run_id == run_id
    tags = version.tags
    if callable(tags):
        tags = tags()
    tags = tags or {}
    if isinstance(tags, dict):
        return tags.get("source_run_id") == run_id
    # Some UC clients return a sequence of tag records instead of a mapping.
    for tag in tags:
        key, value = (tag["key"], tag["value"]) if isinstance(tag, dict) else (tag.key, tag.value)
        if key == "source_run_id":
            return value == run_id
    return False

def registry_state(version, reused):
    # A returned version number can still represent an incomplete artifact upload.
    if str(version.status) != "READY":
        return "REGISTRY_NOT_READY"
    return "REUSED" if reused else "REGISTERED"

def sensitivities(model,train,score):
    import numpy as np
    idx=list(model.classes_).index(1)
    original=model.predict_proba(score[FEATURES])[:,idx]
    result={}
    for f in FEATURES:
        median=train[f].median()
        if not np.isfinite(median):
            continue
        perturbed=score[FEATURES].copy()
        perturbed[f]=median
        result[f]=original-model.predict_proba(perturbed)[:,idx]
    return original,result

def run(spark,dbutils):
    import mlflow
    # Serverless rejects implicit Spark registry configuration lookup.
    mlflow.set_tracking_uri("databricks")
    mlflow.set_registry_uri("databricks-uc")
    import mlflow.sklearn
    import numpy as np
    import pandas as pd
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog","workspace")
    catalog=dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Invalid catalog")
    spark.conf.set("spark.sql.session.timeZone","UTC")
    gold=f"{catalog}.enterprise_gold"
    pred=spark.table(f"{gold}.supplier_risk_predictions")
    identity=pred.select("mlflow_run_id","model_uri","model_name","feature_delta_version","decision_threshold").distinct().collect()
    if len(identity)!=1:
        raise ValueError("Expected one immutable model and feature version per scoring batch")
    row=identity[0]
    run_id, uri, name, version, threshold=row
    run=mlflow.MlflowClient().get_run(run_id)
    if run.info.status!="FINISHED":
        raise ValueError("Training run is not finished")
    if run.data.params.get("champion")!=name or int(run.data.params.get("delta_version",-1))!=version:
        raise ValueError("MLflow lineage does not match prediction batch")
    data=spark.sql(f"SELECT * FROM {gold}.supplier_risk_dataset VERSION AS OF {int(version)}")
    if data.count()>100000:
        raise ValueError("Driver monitoring limit exceeded")
    train=data.filter("split='TRAIN'").select(*FEATURES).toPandas()
    score=data.filter("split='SCORE'").select("supplier_id","prediction_at",*FEATURES).toPandas()
    train[FEATURES]=train[FEATURES].astype("float64")
    score[FEATURES]=score[FEATURES].astype("float64")
    p=pred.select("supplier_id","prediction_at","risk_probability","alert").toPandas()
    score=score.merge(p,on=["supplier_id","prediction_at"],how="outer",validate="one_to_one",indicator=True)
    if not (score["_merge"]=="both").all() or len(score)==0:
        raise ValueError("Scoring cohort does not match published predictions")
    model=mlflow.sklearn.load_model(uri)
    actual,delta=sensitivities(model,train,score)
    if not np.allclose(actual,score.risk_probability.to_numpy(),atol=1e-10,rtol=1e-10):
        raise ValueError("Published probabilities do not match frozen model")
    if not np.array_equal(actual>=threshold,score.alert.to_numpy()):
        raise ValueError("Published alert differs from frozen policy")
    drift=[]
    for f in FEATURES:
        psi,na,nb,status=feature_drift(train[f],score[f])
        drift.append((run_id,int(version),f,len(train),len(score),psi,na,nb,status))
    monitor=spark.createDataFrame(drift,"""mlflow_run_id STRING,feature_delta_version LONG,feature STRING,
        reference_rows LONG,score_rows LONG,psi DOUBLE,reference_missing_rate DOUBLE,score_missing_rate DOUBLE,status STRING""")
    monitor.withColumn("checked_at",F.current_timestamp()).write.format("delta").mode("overwrite").saveAsTable(f"{gold}.model_feature_monitoring")
    explanation=[]
    for i,s in enumerate(score.itertuples(index=False)):
        for rank,(f,values) in enumerate(sorted(delta.items(),key=lambda v:(-abs(float(v[1][i])),v[0]))[:3],1):
            explanation.append((str(s.supplier_id),s.prediction_at.to_pydatetime(),run_id,f,rank,float(values[i]),float(train[f].median())))
    spark.createDataFrame(explanation,"""supplier_id STRING,prediction_at TIMESTAMP,mlflow_run_id STRING,
        feature STRING,sensitivity_rank INT,probability_delta DOUBLE,reference_median DOUBLE""").write.format("delta").mode("overwrite").saveAsTable(f"{gold}.supplier_risk_explanations")
    m=run.data.metrics
    ap=float(m["test_average_precision"]); baseline=float(m["test_prior_average_precision"])
    brier=float(m["test_brier"]); baseline_brier=float(m["test_prior_brier"])
    outcome="ABOVE_BASELINE_REVIEW" if ap>baseline and brier<=baseline_brier else "BASELINE_NOT_BEATEN_REVIEW"
    # Best-effort UC registration for traceability, not promotion; Free Edition permissions may block it.
    # Never assign a production alias. Reuse a version tagged with the same source run.
    registered_name=f"{gold}.supplier_delivery_risk"
    registry_status="NOT_REGISTERED"
    registered_version=None
    previous_registry=mlflow.get_registry_uri()
    try:
        mlflow.set_registry_uri("databricks-uc")
        client=mlflow.MlflowClient()
        try:
            versions=client.search_model_versions(f"name = '{registered_name}'")
        except Exception as error:
            if getattr(error, "error_code", None) != "RESOURCE_DOES_NOT_EXIST":
                raise
            versions=[]
        existing=next((v for v in versions if matches_source_run(v, run_id)),None)
        token=getattr(versions, "token", None)
        if callable(token):
            token=token()
        if existing is None and token:
            raise ValueError("Incomplete registry search, skipping registration")
        if existing is not None:
            registered_version=str(existing.version)
            registry_status=registry_state(existing, True)
        else:
            version_info=mlflow.register_model(uri,registered_name,await_registration_for=120)
            registered_version=str(version_info.version)
            client.set_model_version_tag(registered_name,registered_version,"source_run_id",run_id)
            client.set_model_version_tag(registered_name,registered_version,"release_status","SYNTHETIC_HUMAN_REVIEW_ONLY")
            registry_status=registry_state(version_info, False)
    except Exception as e:
        registry_status="REGISTRY_UNAVAILABLE_OR_DENIED"
        print(f"Registry not verified ({type(e).__name__})")
    finally:
        mlflow.set_registry_uri(previous_registry)
    governance=spark.createDataFrame([(run_id,name,uri,int(version),len(train),len(score),ap,baseline,brier,baseline_brier,
        float(m["test_roc_auc"]),float(m["test_recall"]),float(m["test_precision"]),int(m["test_rows"]),
        outcome,"SYNTHETIC_HUMAN_REVIEW_ONLY",registered_name,registered_version,registry_status)],"""mlflow_run_id STRING,model_name STRING,model_uri STRING,
        feature_delta_version LONG,training_rows LONG,score_rows LONG,test_average_precision DOUBLE,
        baseline_average_precision DOUBLE,test_brier DOUBLE,baseline_brier DOUBLE,test_roc_auc DOUBLE,
        test_recall DOUBLE,test_precision DOUBLE,test_rows LONG,benchmark_status STRING,release_status STRING,registered_model_name STRING,registered_model_version STRING,registry_status STRING""")
    governance.withColumn("reviewed_at",F.current_timestamp()).write.format("delta").mode("overwrite").saveAsTable(f"{gold}.model_governance")
    print(f"Governance complete | {name} | {outcome} | {len(score)} verified predictions | {len(drift)} drift checks")
    display(governance)
    display(monitor)

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark,dbutils)
