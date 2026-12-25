# Databricks notebook source
# MAGIC %md
# MAGIC # 06 / Supplier risk model tournament and MLflow
# MAGIC Train on past cohorts, calibrate on the first validation month, choose model and threshold on later validation months,
# MAGIC and evaluate the untouched temporal test cohort once. Batch-score the latest unlabeled cohort.

# COMMAND ----------
import re

FEATURES = [
    "known_due_next_30d","due_history_90d","late_history_90d","late_rate_90d",
    "ordered_history_units","on_time_history_units","inspected_90d","defective_90d",
    "defect_rate_90d","payment_terms_days","exposure_index",
]
SEED = 42
FALSE_NEGATIVE_COST = 3
FALSE_POSITIVE_COST = 1

def partition_data(data):
    import numpy as np
    import pandas as pd
    keys=["supplier_id","prediction_at"]
    required=set(keys+FEATURES+["split","risk_label"])
    if not required.issubset(data.columns) or data.duplicated(keys).any():
        raise ValueError("Missing required columns or duplicate supplier/date")
    data=data.copy()
    data["prediction_at"]=pd.to_datetime(data["prediction_at"],utc=True)
    if data["prediction_at"].isna().any() or data["supplier_id"].isna().any():
        raise ValueError("Missing keys")
    if set(data.split)!={"TRAIN","VALIDATION","TEST","SCORE"}:
        raise ValueError("Expected all four temporal partitions")
    if data.loc[data.split=="SCORE","risk_label"].notna().any():
        raise ValueError("Score cohort contains labels")
    data[FEATURES]=data[FEATURES].apply(pd.to_numeric,errors="raise").astype("float64")
    if np.isinf(data[FEATURES].to_numpy()).any():
        raise ValueError("Infinite model feature")
    train=data[data.split=="TRAIN"].sort_values(keys)
    val=data[data.split=="VALIDATION"].sort_values(keys)
    test=data[data.split=="TEST"].sort_values(keys)
    score=data[data.split=="SCORE"].sort_values(keys)
    # Purged outer splits from notebook 05; repeat the label-maturity guard.
    for a,b in [(train,val),(val,test),(test,score)]:
        if a.prediction_at.max()+pd.Timedelta(days=44)>b.prediction_at.min():
            raise ValueError("Temporal label horizon overlap between partitions")
    # Calibration data is distinct from model selection, and labels must have
    # matured before the selection predictions. With 3 validation months,
    # use first month for calibration and last month for selection.
    cal=val[val.prediction_at==val.prediction_at.min()]
    select=val[val.prediction_at>=cal.prediction_at.max()+pd.Timedelta(days=44)]
    for name,part in [("train",train),("calibration",cal),("selection",select),("test",test)]:
        if part.empty or part.risk_label.isna().any() or set(part.risk_label)!={0,1}:
            raise ValueError(f"{name} needs two classes and no missing labels")
    if score.empty:
        raise ValueError("Missing unlabeled scoring rows")
    return train,cal,select,test,score

def candidate_models():
    from sklearn.dummy import DummyClassifier
    from sklearn.ensemble import RandomForestClassifier, HistGradientBoostingClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    def pipe(est):
        return make_pipeline(SimpleImputer(strategy="median", add_indicator=True),est)
    models={
      "prior_baseline":pipe(DummyClassifier(strategy="prior")),
      "logistic_regression":make_pipeline(SimpleImputer(strategy="median",add_indicator=True),
                         StandardScaler(),LogisticRegression(max_iter=1000,random_state=SEED)),
      "random_forest":pipe(RandomForestClassifier(n_estimators=200,max_depth=5,min_samples_leaf=5,
                              random_state=SEED,n_jobs=2)),
      "hist_gradient_boosting":pipe(HistGradientBoostingClassifier(max_iter=100,max_leaf_nodes=7,
                                       min_samples_leaf=10,l2_regularization=2,random_state=SEED)),
    }
    try:
        from xgboost import XGBClassifier
    except ImportError:
        pass
    else:
        models["xgboost"]=pipe(XGBClassifier(n_estimators=120,max_depth=3,learning_rate=.05,
             subsample=.9,colsample_bytree=.9,reg_lambda=2,random_state=SEED,n_jobs=2,
             eval_metric="logloss"))
    return models

def fit_calibrated(est,train,cal):
    from sklearn.calibration import CalibratedClassifierCV
    est.fit(train[FEATURES],train.risk_label.astype(int))
    try:
        from sklearn.frozen import FrozenEstimator
    except ImportError:
        calibrated=CalibratedClassifierCV(est,cv="prefit",method="sigmoid")
    else:
        calibrated=CalibratedClassifierCV(FrozenEstimator(est),method="sigmoid")
    calibrated.fit(cal[FEATURES],cal.risk_label.astype(int))
    return calibrated

def probability(model,frame):
    import numpy as np
    idx=list(model.classes_).index(1)
    p=model.predict_proba(frame[FEATURES])[:,idx]
    if not np.isfinite(p).all() or ((p<0)|(p>1)).any():
        raise ValueError("Invalid predicted probabilities")
    return p

def choose_threshold(y,p):
    import numpy as np
    y=np.asarray(y,dtype=int); p=np.asarray(p,dtype=float)
    # Illustrative business loss: missed risk costs three times a false alert.
    # Include all-alert and no-alert policies; ties prioritize recall.
    thresholds=np.unique(np.r_[0.0,p,np.nextafter(1.,2.)])
    def key(t):
        pred=p>=t
        fn=int(((y==1)&~pred).sum()); fp=int(((y==0)&pred).sum())
        return (FALSE_NEGATIVE_COST*fn+FALSE_POSITIVE_COST*fp,fn,float(t))
    return float(min(thresholds,key=key))

def metrics(y,p,threshold):
    import numpy as np
    from sklearn.metrics import (average_precision_score,roc_auc_score,brier_score_loss,
        precision_score,recall_score,f1_score,confusion_matrix,accuracy_score)
    y=np.asarray(y,dtype=int); pred=p>=threshold
    tn,fp,fn,tp=confusion_matrix(y,pred,labels=[0,1]).ravel()
    return {"average_precision":float(average_precision_score(y,p)),"roc_auc":float(roc_auc_score(y,p)),
        "brier":float(brier_score_loss(y,p)),"precision":float(precision_score(y,pred,zero_division=0)),
        "recall":float(recall_score(y,pred,zero_division=0)),"f1":float(f1_score(y,pred,zero_division=0)),
        "accuracy":float(accuracy_score(y,pred)),"tn":int(tn),"fp":int(fp),"fn":int(fn),"tp":int(tp),
        "policy_cost":int(FALSE_NEGATIVE_COST*fn+FALSE_POSITIVE_COST*fp),"rows":len(y),
        "alert_all_cost":int(FALSE_POSITIVE_COST*(tn+fp)),
        "alert_none_cost":int(FALSE_NEGATIVE_COST*(tp+fn)),
        "alert_rate":float(pred.mean()),
        "positive_prevalence":float(y.mean()),"threshold":float(threshold)}

def select_models(train,cal,select,models=None):
    # Deliberately no test argument. Model ranking uses only selection AP;
    # lower Brier breaks ties, then stable name. The policy threshold is selected separately.
    fitted={}
    for name,est in (models if models is not None else candidate_models()).items():
        model=fit_calibrated(est,train,cal)
        p=probability(model,select)
        threshold=choose_threshold(select.risk_label,p)
        fitted[name]=(model,threshold,metrics(select.risk_label,p,threshold))
    champion=min(fitted,key=lambda n:(-fitted[n][2]["average_precision"],fitted[n][2]["brier"],n))
    return champion,fitted

# COMMAND ----------
def run(spark,dbutils):
    import mlflow
    # Serverless rejects implicit Spark registry configuration lookup.
    mlflow.set_tracking_uri("databricks")
    mlflow.set_registry_uri("databricks-uc")
    import mlflow.sklearn
    import numpy as np
    from mlflow.models import infer_signature
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog","workspace")
    dbutils.widgets.text("experiment_path","")
    catalog=dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Invalid catalog")
    spark.conf.set("spark.sql.session.timeZone","UTC")
    gold=f"{catalog}.enterprise_gold"
    table=f"{gold}.supplier_risk_dataset"
    version=int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])
    source=spark.sql(f"SELECT * FROM {table} VERSION AS OF {version}")
    if source.count()>100000:
        raise ValueError("Local driver model-training limit exceeded; use distributed training")
    data=source.select("prediction_at","supplier_id","split","risk_label",*FEATURES).toPandas()
    train,cal,select,test,score=partition_data(data)
    exp=dbutils.widgets.get("experiment_path").strip()
    if not exp:
        user=spark.sql("SELECT current_user() AS u").first()["u"]
        exp=f"/Users/{user}/supplier-risk-enterprise-ml"
    mlflow.set_experiment(exp)
    # Explicit logging only; disable notebook auto-logging to avoid duplicate runs.
    mlflow.autolog(disable=True)
    with mlflow.start_run(run_name="supplier-risk-tournament") as root:
        run_id=root.info.run_id
        mlflow.log_params({"dataset_table":table,"delta_version":version,"seed":SEED,
            "train_rows":len(train),"calibration_rows":len(cal),"selection_rows":len(select),
            "test_rows":len(test),"score_rows":len(score),"feature_count":len(FEATURES),
            "fn_cost":FALSE_NEGATIVE_COST,"fp_cost":FALSE_POSITIVE_COST,
            "model_selection_metric":"average_precision","calibration":"sigmoid"})
        mlflow.log_dict({"features":FEATURES,"target":"20% or more known due lines fail complete on-time delivery",
                         "train_end":str(train.prediction_at.max()),"cal_end":str(cal.prediction_at.max()),
                         "selection_end":str(select.prediction_at.max()),"test_start":str(test.prediction_at.min())},
                        "data_contract.json")
        champion,fitted=select_models(train,cal,select)
        rows=[]
        for name,(model,threshold,m) in fitted.items():
            with mlflow.start_run(run_name=name,nested=True):
                mlflow.log_param("candidate",name)
                mlflow.log_metrics({"validation_"+k:float(v) for k,v in m.items()})
            rows.append((name,m["average_precision"],m["roc_auc"],m["brier"],m["precision"],m["recall"],m["policy_cost"],threshold,name==champion))
        model,threshold,vm=fitted[champion]
        test_metrics=metrics(test.risk_label,probability(model,test),threshold)
        mlflow.log_param("champion",champion)
        mlflow.log_metrics({"test_"+k:float(v) for k,v in test_metrics.items()})
        # Frozen prior baseline is evaluated for comparison; it is never used to reselect champion.
        baseline,bth,_=fitted["prior_baseline"]
        bm=metrics(test.risk_label,probability(baseline,test),bth)
        mlflow.log_metrics({"test_prior_"+k:float(v) for k,v in bm.items()})
        example=train[FEATURES].head(5)
        kwargs=dict(signature=infer_signature(example,model.predict_proba(example)),input_example=example,
                    pyfunc_predict_fn="predict_proba",serialization_format="cloudpickle")
        # MLflow 2 uses artifact_path; MLflow 3 prefers name.
        if int(mlflow.__version__.split(".")[0])>=3:
            kwargs["name"]="champion"
        else:
            kwargs["artifact_path"]="champion"
        info=mlflow.sklearn.log_model(model,**kwargs)
        mlflow.log_dict({"threshold":threshold,"positive_class":1,"model_uri":info.model_uri,
                         "synthetic_only":True,"decision":"alert if probability >= threshold"},"decision_policy.json")
        # Reload model and compare output before publishing batch predictions.
        loaded=mlflow.sklearn.load_model(info.model_uri)
        p=probability(loaded,score)
        if not np.allclose(p,probability(model,score),atol=1e-10,rtol=1e-10):
            raise ValueError("Reloaded model output changed")
        records=[(str(s.supplier_id),s.prediction_at.to_pydatetime(),float(prob),float(threshold),
                  bool(prob>=threshold),champion,run_id,info.model_uri,version)
                 for s,prob in zip(score.itertuples(index=False),p)]
        predictions=spark.createDataFrame(records, """supplier_id STRING,prediction_at TIMESTAMP,
            risk_probability DOUBLE, decision_threshold DOUBLE, alert BOOLEAN, model_name STRING,
            mlflow_run_id STRING, model_uri STRING, feature_delta_version LONG""").withColumn("scored_at",F.current_timestamp())
        if predictions.count()!=len(score):
            raise ValueError("Prediction reconciliation failed")
        target=f"{gold}.supplier_risk_predictions"
        predictions.write.format("delta").mode("overwrite").saveAsTable(target)
        if spark.table(target).count()!=len(score):
            raise ValueError("Persisted scoring count mismatch")
        print(f"ML complete | champion {champion} | test PR-AUC {test_metrics['average_precision']:.4f} | ROC-AUC {test_metrics['roc_auc']:.4f} | scored {len(score)} | MLflow run {run_id}")
        print("XGBoost included" if "xgboost" in fitted else "XGBoost unavailable; histogram gradient boosting included")
        display(spark.createDataFrame(rows,"""model STRING, validation_pr_auc DOUBLE, validation_roc_auc DOUBLE,
            validation_brier DOUBLE, validation_precision DOUBLE, validation_recall DOUBLE, validation_cost LONG,
            threshold DOUBLE, champion BOOLEAN""").orderBy(F.desc("validation_pr_auc")))
        display(spark.createDataFrame([(k,float(v)) for k,v in test_metrics.items()],"metric STRING,value DOUBLE"))
        display(spark.table(target).orderBy(F.desc("risk_probability")))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark,dbutils)
