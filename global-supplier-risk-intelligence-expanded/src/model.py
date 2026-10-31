"""Chronological next-period risk classification using synthetic outcomes."""
import json
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.impute import SimpleImputer
import joblib
from .config import PROCESSED
FEATURES=['defect_rate','late_rate','avg_delay_days','exposure_index','order_count','total_spend_usd']

def prepare(monthly):
    d=monthly.sort_values(['supplier_id','month']).copy()
    d['next_risk_score']=d.groupby('supplier_id')['risk_score'].shift(-1)
    d=d.dropna(subset=['next_risk_score']).copy()
    d['target_next_high_risk']=(d.next_risk_score>=70).astype(int)
    return d

def train():
    d=prepare(pd.read_csv(PROCESSED/'supplier_monthly.csv'))
    months=sorted(d.month.unique());split=max(1,int(len(months)*.75))
    train_months=set(months[:split]);test_months=set(months[split:])
    train_df=d[d.month.isin(train_months)];test_df=d[d.month.isin(test_months)]
    if len(test_df)<5 or train_df.target_next_high_risk.nunique()<2:
        raise ValueError('Need enough periods and both target classes for model training')
    model=Pipeline([('imputer',SimpleImputer(strategy='median')),
         ('classifier',RandomForestClassifier(n_estimators=120,min_samples_leaf=3,
             random_state=42,class_weight='balanced'))])
    model.fit(train_df[FEATURES],train_df.target_next_high_risk)
    y=test_df.target_next_high_risk;pred=model.predict(test_df[FEATURES])
    prob=model.predict_proba(test_df[FEATURES])[:,1]
    report=classification_report(y,pred,output_dict=True,zero_division=0)
    metrics={'train_rows':len(train_df),'test_rows':len(test_df),
      'train_period_end':max(train_months),'test_period_start':min(test_months),
      'confusion_matrix':confusion_matrix(y,pred,labels=[0,1]).tolist(),
      'roc_auc':float(roc_auc_score(y,prob)) if y.nunique()==2 else None,
      'classification_report':report,
      'disclaimer':'Synthetic outcomes and retrospective evaluation only; no real-world validation'}
    (PROCESSED/'model_metrics.json').write_text(json.dumps(metrics,indent=2))
    joblib.dump(model,PROCESSED/'risk_model.joblib')
    scored=test_df[['supplier_id','supplier_name','month','risk_score','risk_level','target_next_high_risk']].copy()
    scored['predicted_next_high_risk']=pred;scored['probability_next_high_risk']=np.round(prob,4)
    scored.to_csv(PROCESSED/'predictions.csv',index=False)
    print('Model test AUC:',metrics['roc_auc'],'test rows:',len(test_df))
    return metrics
if __name__=='__main__': train()
