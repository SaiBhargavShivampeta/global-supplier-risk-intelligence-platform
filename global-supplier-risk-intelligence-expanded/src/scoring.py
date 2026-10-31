"""Explainable supplier risk components, all on a 0–100 scale."""
import numpy as np
import pandas as pd

def score_suppliers(df):
    d=df.copy()
    d['quality_component']=np.clip(d['defect_rate'] / .15 *100,0,100)
    d['delivery_component']=np.clip(d['late_rate'] / .50 *100,0,100)
    d['delay_component']=np.clip(d['avg_delay_days'] / 12 *100,0,100)
    d['exposure_component']=np.clip(d['exposure_index']*100,0,100)
    d['risk_score']=(.40*d['quality_component']+.30*d['delivery_component']+
                     .15*d['delay_component']+.15*d['exposure_component']).round(2)
    d['risk_level']=pd.cut(d['risk_score'],[-.001,39.999,69.999,100.001],labels=['Low','Medium','High'],include_lowest=True).astype(str)
    return d
