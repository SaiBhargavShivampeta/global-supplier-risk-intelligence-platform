# Databricks notebook source
# MAGIC %md
# MAGIC # 04 / Forecast next-month supplier risk
# MAGIC Compare Logistic Regression and Random Forest using a chronological validation split.
# MAGIC Evaluate the selected champion on an untouched, later holdout; labels are synthetic.

# COMMAND ----------
import re
import numpy as np
import pandas as pd
from sklearn.base import clone
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (accuracy_score, average_precision_score, f1_score,
                             precision_score, recall_score, roc_auc_score)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

FEATURES = ["defect_rate", "late_rate", "avg_delay_days", "exposure_index", "order_count", "total_spend_usd"]

def prepare_monthly(monthly):
    d = monthly.copy()
    d["month"] = pd.to_datetime(d["month"]).dt.to_period("M").dt.to_timestamp()
    if d.duplicated(["supplier_id", "month"]).any():
        raise ValueError("Expected one record per supplier and calendar month")
    d[FEATURES] = d[FEATURES].astype(float)
    if not np.isfinite(d[FEATURES].to_numpy()).all():
        raise ValueError("Non-finite model features")
    d["target_month"] = d["month"] + pd.offsets.MonthBegin(1)
    future = d[["supplier_id", "month", "risk_score"]].rename(columns={"month":"target_month", "risk_score":"future_risk_score"})
    labeled = d.merge(future, on=["supplier_id", "target_month"], how="inner", validate="one_to_one")
    labeled["label"] = (labeled["future_risk_score"] >= 70).astype(int)
    return d, labeled

def chronological_split(labeled):
    months = sorted(labeled["month"].unique())
    if len(months) < 8:
        raise ValueError("Need at least eight distinct labeled months")
    val_start = months[int(len(months) * .65)]
    test_start = months[int(len(months) * .80)]
    # Purge labels that occur in the next partition's feature window.
    train = labeled[labeled["target_month"] < val_start]
    val = labeled[(labeled["month"] >= val_start) & (labeled["target_month"] < test_start)]
    test = labeled[labeled["month"] >= test_start]
    if min(len(train), len(val), len(test)) == 0 or train["label"].nunique() < 2:
        raise ValueError("Insufficient temporal split data or only one training class")
    return train, val, test

def evaluate(model, data):
    y = data["label"]
    prob = model.predict_proba(data[FEATURES])[:, list(model.classes_).index(1)]
    pred = (prob >= .5).astype(int)
    out = {"accuracy": float(accuracy_score(y, pred)),
           "precision": float(precision_score(y, pred, zero_division=0)),
           "recall": float(recall_score(y, pred, zero_division=0)),
           "f1": float(f1_score(y, pred, zero_division=0)),
           "positive_fraction": float(y.mean()), "rows": int(len(y))}
    if y.nunique() == 2:
        out["pr_auc"] = float(average_precision_score(y, prob))
        out["roc_auc"] = float(roc_auc_score(y, prob))
    return out

def train_candidates(labeled):
    train, val, test = chronological_split(labeled)
    candidates = {
        "logistic_regression": Pipeline([("scale", StandardScaler()),
                    ("classifier", LogisticRegression(class_weight="balanced", max_iter=1000, random_state=42))]),
        "random_forest": RandomForestClassifier(n_estimators=150, max_depth=8, min_samples_leaf=5,
                                                class_weight="balanced", random_state=42, n_jobs=1)}
    stats = {}
    metric = "pr_auc" if val["label"].nunique() == 2 else "f1"
    for name, estimator in candidates.items():
        estimator.fit(train[FEATURES], train["label"])
        stats[name] = evaluate(estimator, val)
    champion_name = max(candidates, key=lambda n: stats[n][metric])
    champion = clone(candidates[champion_name])
    # Refit using all eligible feature/label records before the first holdout month.
    fitting = labeled[labeled["target_month"] < test["month"].min()]
    champion.fit(fitting[FEATURES], fitting["label"])
    test_metrics = evaluate(champion, test)
    split = {"train_rows": len(train), "validation_rows": len(val), "test_rows": len(test),
             "train_last_label": str(train["target_month"].max().date()),
             "validation_first_feature": str(val["month"].min().date()),
             "validation_last_label": str(val["target_month"].max().date()),
             "test_first_feature": str(test["month"].min().date()),
             "refit_rows": len(fitting), "selection_metric": metric}
    return champion_name, champion, stats, test_metrics, split

# COMMAND ----------
def run(spark, dbutils):
    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog", "workspace")
    catalog = dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog identifier")
    monthly = spark.table(f"{catalog}.gold.supplier_monthly")
    if monthly.count() > 100_000:
        raise ValueError("Portfolio training cap exceeded; use a scalable training approach")
    d, labeled = prepare_monthly(monthly.select("supplier_id", "month", "risk_score", *FEATURES).toPandas())
    name, champion, candidates, test_metrics, split = train_candidates(labeled)
    latest = d.sort_values("month").drop_duplicates("supplier_id", keep="last").copy()
    with mlflow.start_run(run_name=f"supplier-risk-{name}") as active:
        mlflow.log_params({"champion": name, "selection_metric": split["selection_metric"],
                           "label": "next_calendar_month_risk_score_ge_70", "threshold": .5, "seed": 42})
        mlflow.log_dict({"validation": candidates, "test": test_metrics, "split": split},
                        "evaluation.json")
        mlflow.log_metrics({f"test_{key}": value for key, value in test_metrics.items()})
        for model_name, metrics in candidates.items():
            mlflow.log_metrics({f"validation_{model_name}_{key}": value for key, value in metrics.items()})
        signature = infer_signature(latest[FEATURES], champion.predict(latest[FEATURES]))
        mlflow.sklearn.log_model(champion, artifact_path="model", signature=signature)
        run_id = active.info.run_id
    p = champion.predict_proba(latest[FEATURES])[:, list(champion.classes_).index(1)]
    rows = [(int(sid), str(month.date()), str(target.date()), float(prob), bool(prob >= .5), name, run_id)
            for sid, month, target, prob in zip(latest["supplier_id"], latest["month"], latest["target_month"], p)]
    predictions = spark.createDataFrame(rows, """supplier_id LONG, feature_month STRING, forecast_month STRING,
        high_risk_probability DOUBLE, predicted_high_risk BOOLEAN, model_name STRING, mlflow_run_id STRING""") \
        .withColumn("feature_month", F.to_date("feature_month")).withColumn("forecast_month", F.to_date("forecast_month")) \
        .withColumn("predicted_at", F.current_timestamp())
    predictions.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.risk_predictions")
    print("Selected model:", name, "| Untouched holdout:", test_metrics, "| MLflow run:", run_id)
    display(predictions.orderBy(F.col("high_risk_probability").desc()).limit(20))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
