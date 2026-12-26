"""Generate the Databricks AI/BI dashboard source (synthetic business reporting)."""
import json
import re
from pathlib import Path

def dashboard(catalog="workspace"):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog):
        raise ValueError("Invalid catalog")
    g=f"{catalog}.enterprise_gold"
    ds={
        "operations":Path(__file__).with_name("monitor.sql").read_text().replace("workspace.",catalog+"."),
        "overview":f"SELECT * FROM {g}.control_tower_overview",
        "monthly":f"SELECT * FROM {g}.control_tower_monthly ORDER BY order_month",
        "suppliers":f"""SELECT *, CASE
          WHEN overdue_open_lines>0 THEN 'Confirm receipt and recovery date'
          WHEN defect_pct>=10 THEN 'Review inspection samples'
          WHEN outstanding_invoice_usd>0 THEN 'Verify invoice terms with finance'
          ELSE 'Monitor next delivery' END AS next_action
          FROM {g}.control_tower_suppliers
          ORDER BY overdue_open_lines DESC, outstanding_invoice_usd DESC, supplier_id""",
        "risk_top":f"SELECT supplier_id,risk_probability_pct FROM {g}.control_tower_suppliers WHERE risk_probability IS NOT NULL ORDER BY risk_probability DESC LIMIT 12",
        "regional":f"SELECT region, SUM(committed_usd) AS committed_usd, SUM(outstanding_invoice_usd) AS outstanding_invoice_usd, SUM(undelivered_commitment_usd) AS undelivered_commitment_usd FROM {g}.region_monthly_kpis GROUP BY region",
        "quality":f"SELECT * FROM {g}.control_tower_pipeline_quality ORDER BY source_system",
        "governance":f"SELECT * FROM {g}.model_governance",
        "drift":f"SELECT * FROM {g}.model_feature_monitoring ORDER BY psi DESC NULLS LAST",
        "overdue":f"SELECT order_line_id,supplier_id,facility_id,promised_at,remaining_units,undelivered_commitment_usd FROM {g}.overdue_order_lines ORDER BY undelivered_commitment_usd DESC LIMIT 100"
    }
    datasets=[{"name":k,"displayName":k.replace("_"," ").title(),"queryLines":v.splitlines(keepends=True)} for k,v in ds.items()]
    def widget(name,dataset,fields,spec,position,raw=True):
        return {"widget":{"name":name,"queries":[{"name":"main_query","query":{"datasetName":dataset,"fields":[{"name":k,"expression":v} for k,v in fields],"disaggregated":raw}}],"spec":spec},
                "position":dict(zip(["x","y","width","height"],position))}
    def frame(title): return {"showTitle":True,"title":title}
    def counter(field,title,x,y,fmt=None):
        enc={"fieldName":field,"displayName":title}
        if fmt: enc["format"]=fmt
        return widget("kpi_"+field,"overview",[(field,f"MAX(`{field}`)")],
          {"version":2,"widgetType":"counter","encodings":{"value":enc},"frame":frame(title)},(x,y,3,2),False)
    def chart(name,dataset,x,y,title,pos,kind="bar",xtype="categorical"):
        return widget(name,dataset,[(x,f"`{x}`"),(y,f"`{y}`")],
          {"version":3,"widgetType":kind,"frame":frame(title),"encodings":{
          "x":{"fieldName":x,"scale":{"type":xtype}},"y":{"fieldName":y,"scale":{"type":"quantitative"}}}},pos)
    def table(name,dataset,cols,title,pos):
        return widget(name,dataset,[(f,f"`{f}`") for f,_ in cols],
           {"version":2,"widgetType":"table","frame":frame(title),
            "encodings":{"columns":[{"fieldName":f,"displayName":label} for f,label in cols]}},pos)
    def page(name,title,layout): return {"name":name,"displayName":title,"layout":layout,"pageType":"PAGE_TYPE_CANVAS","layoutVersion":"GRID_V1"}
    money={"type":"number-currency","currencyCode":"USD","abbreviation":"compact","decimalPlaces":{"type":"max","places":2}}
    pages=[
      page("executive","Executive overview",[
        counter("order_lines","Purchase order lines",0,0),counter("committed_usd","Committed USD",3,0,money),
        counter("fill_pct","Fill rate (%)",6,0),counter("on_time_complete_pct","On-time complete (%)",9,0),
        counter("outstanding_invoice_usd","Outstanding USD",0,2,money),counter("overdue_open_lines","Overdue open lines",3,2),
        counter("defect_pct","Defective units (%)",6,2),counter("review_alerts","Supplier review alerts",9,2),
        chart("monthly_delivery","monthly","order_month","on_time_complete_pct","Monthly on-time completion (%)",(0,4,6,5),"line"),
        chart("monthly_quality","monthly","order_month","defect_pct","Monthly defect rate (%)",(6,4,6,5),"line"),
        chart("region_commitment","regional","region","committed_usd","Procurement commitment by region (USD)",(0,9,6,5)),
        chart("region_exposure","regional","region","outstanding_invoice_usd","Outstanding invoice value by region (USD)",(6,9,6,5))]),
      page("risk","Supplier risk review",[
        counter("suppliers","Total suppliers",0,0),counter("scored_suppliers","Eligible and scored",3,0),
        counter("not_scored","Not scored",6,0),counter("review_alerts","Review alerts",9,0),
        chart("risk_probability","risk_top","supplier_id","risk_probability_pct","Top estimated risk probabilities (%)",(0,2,12,5)),
        table("supplier_queue","suppliers",[("supplier_id","Supplier"),("region","Region"),("risk_probability_pct","Risk %"),("on_time_complete_pct","On time %"),("defect_pct","Defect %"),("overdue_open_lines","Overdue lines"),("outstanding_invoice_usd","Outstanding USD"),("next_action","Suggested review")],"Review queue • blank risk means unscored",(0,7,12,7)),
        table("overdue_lines","overdue",[("order_line_id","Order line"),("supplier_id","Supplier"),("facility_id","Facility"),("promised_at","Promised"),("remaining_units","Remaining units"),("undelivered_commitment_usd","Unreceived commitment USD")],"Top overdue purchase orders",(0,14,12,7))]),
      page("engineering","Model and pipeline health",[
        table("operations","operations",[("needs_review","Review (1 = yes)"),("registry_status","Registry at review"),("review_features","Features to review"),("scored_at","Last scoring"),("stream_checked_at","Stream check"),("replay_ok","Replay passed")],"Synthetic monitoring and refresh times",(0,16,12,4)),
        table("model_review","governance",[("model_name","Champion"),("test_rows","Test rows"),("test_average_precision","Test AP"),("baseline_average_precision","Baseline AP"),("test_roc_auc","ROC-AUC"),("benchmark_status","Benchmark"),("release_status","Release status")],"Model evaluation and release decision",(0,0,12,4)),
        table("source_quality","quality",[("source_system","Source"),("physical_records","Physical"),("accepted","Accepted"),("duplicates","Duplicate"),("quarantined","Quarantine")],"Source reconciliation",(0,4,12,5)),
        table("drift_review","drift",[("feature","Feature"),("psi","PSI"),("reference_rows","Reference rows"),("score_rows","Score rows"),("status","Status"),("score_missing_rate","Missing rate")],"Exploratory distribution monitoring",(0,9,12,7))])
    ]
    # Widget names must be globally unique; duplicated KPI in two pages gets a suffix.
    for page_ in pages:
        for item in page_["layout"]: item["widget"]["name"]=page_["name"]+"_"+item["widget"]["name"]
    return {"datasets":datasets,"pages":pages}

if __name__=="__main__":
    path=Path(__file__).resolve().parents[1]/"dashboards"/"supplier_control_tower.lvdash.json"
    path.write_text(json.dumps(dashboard(),indent=2)+"\n")
