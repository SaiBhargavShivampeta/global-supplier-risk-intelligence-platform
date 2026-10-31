"""Optional local dashboard; the Power BI reporting instructions are in powerbi/."""
from pathlib import Path
import pandas as pd
import plotly.express as px
import streamlit as st
ROOT=Path(__file__).resolve().parents[1]
st.set_page_config(page_title='Supplier Risk Intelligence',page_icon='📦',layout='wide')
st.title('Global Supplier Risk Intelligence')
st.caption('Synthetic demonstration data; not production supplier assessments')
path=ROOT/'data/processed/supplier_risk.csv'
if not path.exists():
 st.error('Generate and process the data first: python -m src.generate_data && python -m src.pipeline')
 st.stop()
df=pd.read_csv(path)
region=st.sidebar.multiselect('Region',sorted(df.region.unique()),default=sorted(df.region.unique()))
level=st.sidebar.multiselect('Risk level',['Low','Medium','High'],default=['Low','Medium','High'])
f=df[df.region.isin(region)&df.risk_level.isin(level)].copy()
a,b,c,d=st.columns(4)
a.metric('Suppliers',len(f));b.metric('High risk',int((f.risk_level=='High').sum()))
c.metric('Average risk score',f'{f.risk_score.mean():.1f}' if len(f) else '—')
d.metric('Avg defect rate',f'{f.defect_rate.mean():.1%}' if len(f) else '—')
left,right=st.columns(2)
with left:
 st.plotly_chart(px.histogram(f,x='risk_score',color='risk_level',title='Risk score distribution'),use_container_width=True)
with right:
 st.plotly_chart(px.bar(f.nlargest(15,'risk_score'),x='supplier_name',y='risk_score',color='risk_level',title='Top risk suppliers'),use_container_width=True)
st.subheader('Supplier explorer')
st.dataframe(f[['supplier_name','region','category','risk_score','risk_level','defect_rate','late_rate','avg_delay_days']].sort_values('risk_score',ascending=False),use_container_width=True,hide_index=True)
st.download_button('Export filtered suppliers',f.to_csv(index=False),'filtered_suppliers.csv','text/csv')
