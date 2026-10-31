"""Export a star-schema-friendly set of CSV tables for Power BI Desktop."""
import pandas as pd
from .config import RAW,PROCESSED,REPORT

def export():
 REPORT.mkdir(parents=True,exist_ok=True)
 sup=pd.read_csv(RAW/'suppliers.csv')
 orders=pd.read_csv(RAW/'orders.csv')
 monthly=pd.read_csv(PROCESSED/'supplier_monthly.csv')
 sup.to_csv(REPORT/'DimSupplier.csv',index=False)
 orders.to_csv(REPORT/'FactOrders.csv',index=False)
 monthly.to_csv(REPORT/'FactSupplierMonthly.csv',index=False)
 dates=pd.DataFrame({'Date':pd.date_range('2024-01-01','2026-01-01',freq='D')})
 dates['Year']=dates.Date.dt.year;dates['MonthNumber']=dates.Date.dt.month
 dates['YearMonth']=dates.Date.dt.strftime('%Y-%m')
 dates.to_csv(REPORT/'DimDate.csv',index=False,date_format='%Y-%m-%d')
 print('Power BI tables exported to',REPORT)
if __name__=='__main__':export()
