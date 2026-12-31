"""Offline decision audit using the frozen, previously examined synthetic panel."""
from pathlib import Path
import runpy
import numpy as np
import pandas as pd
from scipy.stats import betabinom
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from scipy.special import logit

ROOT = Path(__file__).resolve().parents[1]
risk = runpy.run_path(str(ROOT / "notebooks/06_train_supplier_risk_models.py"))


def history_probability(frame):
    # Weak prior of one miss in four lines. Integrate uncertainty over the
    # remaining orders. A complete receipt cannot become a late delivery.
    if not ((frame.missed.between(0, frame.past)) &
            (frame.unresolved.between(0, frame.due)) &
            (frame.due == frame.known_due_next_30d)).all():
        raise ValueError("Invalid order counts")
    return betabinom.sf((frame.due.to_numpy()-1)//5, frame.unresolved.to_numpy(),
                        1+frame.missed.to_numpy(), 3+(frame.past-frame.missed).to_numpy()).clip(0, 1)


def rank_at_capacity(frame, probabilities):
    # Illustrative capacity of one quarter per monthly cohort, rounded up.
    tmp = frame.assign(prob=probabilities).sort_values(
        ["prediction_at","prob","supplier_id"], ascending=[True,False,True])
    group = tmp.groupby("prediction_at")
    selected = group.cumcount() < (group.prob.transform("size")+3)//4
    return selected.reindex(frame.index).to_numpy()


def evaluate(frame):
    train, cal, select, test, score = risk["partition_data"](frame)
    for name, data in zip(["train","calibrate","select","test","score"],[train,cal,select,test,score]):
        print(name,len(data),data.risk_label.sum(min_count=1))
    # Use only early training months for the initial fit. Advance by month,
    # omitting any label whose outcome window has not closed.
    history = pd.concat([train, cal, select, test])
    results = []
    for date, batch in history.groupby("prediction_at"):
        past = history[history.prediction_at + pd.Timedelta(days=44) <= date]
        if len(past) < 100:
            continue
        model = risk["candidate_models"]()["logistic_regression"]
        model.fit(past[risk["FEATURES"]],past.risk_label)
        results.append(batch.assign(logistic=risk["probability"](model,batch),
                                    prior=past.risk_label.mean(),history=history_probability(batch)))
    panel = pd.concat(results)
    dev = panel[panel.split!="TEST"]
    print("rolling months",dev.prediction_at.nunique(),len(dev))
    print("training feature AUC", {f:round(roc_auc_score(train.risk_label,train[f].fillna(train[f].median())),3)
                                    for f in risk["FEATURES"] if train[f].nunique()>1})
    # Fit the sigmoid on earlier out-of-time predictions. Keep the entire
    # historical test block out of the final fit and calibration.
    def logits(p):
        return logit(np.clip(np.asarray(p),.001,.999)).reshape(-1,1)
    final = pd.concat([train,cal,select])
    base = risk["candidate_models"]()["logistic_regression"]
    base.fit(final[risk["FEATURES"]],final.risk_label)
    for data, scores in [(dev, {k:dev[k].to_numpy() for k in ("prior","logistic","history")}),
                         (test, {"prior":np.full(len(test),final.risk_label.mean()),
                                 "logistic":risk["probability"](base,test),
                                 "history":history_probability(test)})]:
        y=data.risk_label.astype(int).to_numpy()
        if data is test:
            for k in ("history","logistic"):
                sigmoid=LogisticRegression().fit(logits(dev[k]),dev.risk_label)
                scores[k+"_cal"]=sigmoid.predict_proba(logits(scores[k]))[:,1]
        print("cohort",len(y),"positives",sum(y),"review all",len(y)-sum(y),"none",3*sum(y))
        rule=data.late_rate_90d.fillna(0).to_numpy()>=.2
        print("90d rule cost",sum(rule & (y==0))+3*sum(~rule & (y==1)))
        for k,p in scores.items():
            m=risk["metrics"](y,p,.25)  # FP cost / (FP + FN)
            queue=rank_at_capacity(data,p)
            print(k, {a:round(m[a],4) for a in ("average_precision","roc_auc","brier","policy_cost","fp","fn")},
                  "mean",round(p.mean(),4),"capacity hits",sum(y[queue]),"/",sum(queue))
    print("score review count at 0.25",sum(history_probability(score)>=.25))


def load_panel(warehouse=None):
    keys=["supplier_id","prediction_at"]
    if warehouse:
        from verify_workspace import query
        from io import StringIO
        import csv
        def read(statement):
            rows,_=query(warehouse,statement)
            stream=StringIO()
            writer=csv.DictWriter(stream,fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
            stream.seek(0)
            return pd.read_csv(stream)
        source=read("SELECT * FROM workspace.enterprise_gold.supplier_risk_dataset VERSION AS OF 1")
        counts=read((ROOT/"src/decision_history.sql").read_text())
    else:
        source=pd.read_csv(ROOT/"data/evaluation_v1.csv")
        counts=pd.read_csv(ROOT/"data/history.csv")
    panel=source.merge(counts,on=keys,validate="one_to_one")
    if len(panel)!=len(source) or len(panel)!=len(counts):
        raise ValueError("Incomplete panel")
    return panel


if __name__ == "__main__":
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument("--warehouse")
    evaluate(load_panel(parser.parse_args().warehouse))
