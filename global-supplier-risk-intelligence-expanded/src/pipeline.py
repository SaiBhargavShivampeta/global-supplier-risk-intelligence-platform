"""Local ETL equivalent of the intended cloud bronze/silver/gold pipeline."""
import json
import logging
import pandas as pd
from .config import RAW,PROCESSED
from .quality import validate_orders
from .scoring import score_suppliers
logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
LOG=logging.getLogger('supplier-pipeline')

def run():
    PROCESSED.mkdir(parents=True,exist_ok=True)
    orders=pd.read_csv(RAW/'orders.csv');suppliers=pd.read_csv(RAW/'suppliers.csv')
    valid,rejected=validate_orders(orders)
    valid=valid[valid.supplier_id.isin(suppliers.supplier_id)]
    valid['month']=valid['order_date'].dt.to_period('M').astype(str)
    monthly=valid.groupby(['supplier_id','month'],as_index=False).agg(
        order_count=('order_id','count'),total_units=('units_ordered','sum'),
        defective_units=('defective_units','sum'),late_orders=('late_flag','sum'),
        total_delay_days=('delay_days','sum'),total_spend_usd=('order_value_usd','sum'))
    monthly=monthly.merge(suppliers,on='supplier_id',validate='many_to_one')
    monthly['defect_rate']=monthly.defective_units/monthly.total_units
    monthly['late_rate']=monthly.late_orders/monthly.order_count
    monthly['avg_delay_days']=monthly.total_delay_days/monthly.order_count
    monthly=score_suppliers(monthly).sort_values(['supplier_id','month'])
    latest=monthly.sort_values('month').groupby('supplier_id',as_index=False).tail(1)
    monthly.to_csv(PROCESSED/'supplier_monthly.csv',index=False)
    latest.to_csv(PROCESSED/'supplier_risk.csv',index=False)
    rejected.to_csv(PROCESSED/'rejected_orders.csv',index=False)
    (PROCESSED/'quality_summary.json').write_text(json.dumps({'raw_rows':len(orders),
       'valid_rows':len(valid),'rejected_rows':len(rejected),
       'supplier_month_rows':len(monthly)},indent=2))
    LOG.info('processed=%s rejected=%s supplier-months=%s',len(valid),len(rejected),len(monthly))
    return monthly,latest
if __name__=='__main__': run()
