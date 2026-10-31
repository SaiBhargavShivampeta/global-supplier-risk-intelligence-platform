"""Reusable quality checks with rejected-record reporting."""
import pandas as pd
REQUIRED = {'order_id','supplier_id','order_date','units_ordered','defective_units','late_flag','delay_days','order_value_usd'}

def validate_orders(orders):
    missing=REQUIRED-set(orders.columns)
    if missing: raise ValueError(f'Missing columns: {sorted(missing)}')
    d=orders.copy(); d['order_date']=pd.to_datetime(d['order_date'],errors='coerce')
    for c in ['supplier_id','units_ordered','defective_units','late_flag','delay_days','order_value_usd']:
        d[c]=pd.to_numeric(d[c],errors='coerce')
    bad=(d['order_id'].isna() | d['supplier_id'].isna() | d['order_date'].isna() | (d['units_ordered']<=0)
       | (d['defective_units']<0) | (d['defective_units']>d['units_ordered'])
       | (~d['late_flag'].isin([0,1])) | (d['delay_days']<0)
       | ((d['late_flag']==0) & (d['delay_days']>0))
       | ((d['late_flag']==1) & (d['delay_days']==0)) | (d['order_value_usd']<0))
    bad=bad.fillna(True)
    duplicates=d['order_id'].duplicated(keep='first')
    rejected=d.loc[bad|duplicates].copy();valid=d.loc[~(bad|duplicates)].copy()
    return valid,rejected
