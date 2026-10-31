"""Reproducible fake operational data for demos; no real vendor information."""
import argparse
import numpy as np
import pandas as pd
from .config import RAW

REGIONS = ['North America', 'Europe', 'APAC', 'LATAM', 'Middle East']
CATEGORIES = ['Electronic Components', 'Mechanical', 'Packaging', 'Raw Materials', 'Logistics']

def build(rows=50000, suppliers=125, seed=42):
    if rows < suppliers or suppliers < 2: raise ValueError('rows must be >= suppliers >= 2')
    rng = np.random.default_rng(seed)
    RAW.mkdir(parents=True,exist_ok=True)
    sid = np.arange(1,suppliers+1)
    region = rng.choice(REGIONS, suppliers)
    base_defect = rng.uniform(.003,.12,suppliers)
    base_delay = rng.uniform(.02,.42,suppliers)
    exposure = rng.uniform(.08,.92,suppliers)
    supplier_df = pd.DataFrame({'supplier_id':sid,'supplier_name':[f'Supplier {s:03d}' for s in sid],
        'region':region,'category':rng.choice(CATEGORIES,suppliers),'exposure_index':exposure.round(3)})
    ids = rng.choice(sid,rows)
    order_dates = pd.Timestamp('2024-01-01') + pd.to_timedelta(rng.integers(0,730,rows),unit='D')
    units = rng.integers(25,1500,rows)
    month_shift = ((pd.DatetimeIndex(order_dates).month.to_numpy()-1)/11) * .02
    dprob = np.clip(base_defect[ids-1] + month_shift + rng.normal(0,.008,rows),.001,.40)
    defective = rng.binomial(units,dprob)
    late = rng.binomial(1,np.clip(base_delay[ids-1]+ month_shift,.01,.85))
    delay_days = np.where(late==1,rng.integers(1,19,rows),0)
    orders = pd.DataFrame({'order_id':[f'PO{i:07d}' for i in range(1,rows+1)],
        'supplier_id':ids,'order_date':order_dates.strftime('%Y-%m-%d'),
        'units_ordered':units,'defective_units':defective,'late_flag':late,
        'delay_days':delay_days,'order_value_usd':np.round(units*rng.uniform(4,120,rows),2)})
    orders.to_csv(RAW/'orders.csv',index=False)
    supplier_df.to_csv(RAW/'suppliers.csv',index=False)
    return orders,supplier_df

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--rows',type=int,default=50000)
    p.add_argument('--suppliers',type=int,default=125);args=p.parse_args()
    o,s=build(args.rows,args.suppliers)
    print(f'Wrote {len(o):,} orders and {len(s)} synthetic suppliers to data/raw/')
