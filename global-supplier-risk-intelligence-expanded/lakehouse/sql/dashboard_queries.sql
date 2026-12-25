-- Supply risk dashboard: run in Databricks SQL after Gold completes.
-- These examples use the existing workspace catalog.
-- Executive KPI overview.
SELECT count(*) AS suppliers,
       count_if(risk_level = 'High') AS high_risk_suppliers,
       count_if(risk_level = 'Medium') AS medium_risk_suppliers,
       count_if(risk_level = 'Low') AS low_risk_suppliers,
       round(sum(late_orders) / nullif(sum(order_count), 0) * 100, 2) AS late_order_pct,
       round(sum(defective_units) / nullif(sum(total_units), 0) * 100, 2) AS defect_pct
FROM workspace.gold.supplier_risk;

-- Top suppliers requiring attention; latest available month per supplier.
SELECT supplier_name, region, category, month, risk_score, risk_level,
       total_spend_usd, defect_rate, late_rate, avg_delay_days
FROM workspace.gold.supplier_risk
ORDER BY risk_score DESC, total_spend_usd DESC
LIMIT 25;

-- Regional monthly trend; weighted rates use aggregated numerators and denominators.
SELECT month, region,
       sum(order_count) AS order_count,
       round(sum(defective_units) / nullif(sum(total_units), 0) * 100, 2) AS defect_pct,
       round(sum(late_orders) / nullif(sum(order_count), 0) * 100, 2) AS late_pct,
       round(avg(risk_score), 2) AS avg_supplier_risk,
       sum(total_spend_usd) AS spend_usd
FROM workspace.gold.supplier_monthly
GROUP BY month, region
ORDER BY month, region;

-- Forward-looking predictions; join by supplier, keep feature and forecast months visible.
SELECT r.supplier_name, r.region, p.feature_month, p.forecast_month,
       r.risk_score AS observed_risk_score, p.high_risk_probability,
       p.predicted_high_risk, p.model_name, p.mlflow_run_id
FROM workspace.gold.risk_predictions p
JOIN workspace.gold.supplier_risk r
  ON p.supplier_id = r.supplier_id AND p.feature_month = r.month
ORDER BY p.high_risk_probability DESC;

-- Data engineering observability.
SELECT dataset, input_rows, accepted_rows, rejected_rows,
       round(rejected_rows / nullif(input_rows, 0) * 100, 2) AS rejection_pct, checked_at
FROM workspace.silver.quality_audit
ORDER BY checked_at DESC;
