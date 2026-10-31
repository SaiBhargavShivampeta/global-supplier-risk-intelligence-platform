import pandas as pd
from src.quality import validate_orders

def test_rejects_invalid_duplicate_and_zero_units():
 d=pd.DataFrame({'order_id':['A','A','B'],'supplier_id':[1,1,1],
 'order_date':['2025-01-01']*3,'units_ordered':[10,10,0],
 'defective_units':[1,1,0],'late_flag':[0,0,0],
 'delay_days':[0,0,0],'order_value_usd':[12,12,2]})
 valid,bad=validate_orders(d)
 assert len(valid)==1 and len(bad)==2
