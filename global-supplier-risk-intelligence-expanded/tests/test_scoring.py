import pandas as pd
from src.scoring import score_suppliers

def test_risk_score_bounds_and_labels():
 df=pd.DataFrame({'defect_rate':[0,.2], 'late_rate':[0,.8],
 'avg_delay_days':[0,20],'exposure_index':[0,1]})
 r=score_suppliers(df)
 assert r.risk_score.tolist()==[0,100]
 assert r.risk_level.tolist()==['Low','High']

def test_weights():
 df=pd.DataFrame({'defect_rate':[.15], 'late_rate':[0],
 'avg_delay_days':[0],'exposure_index':[0]})
 assert score_suppliers(df).risk_score.iloc[0]==40
