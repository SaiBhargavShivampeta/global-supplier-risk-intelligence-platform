-- Counts available at each decision. Keep a 14-day reporting buffer on prior orders.
WITH cohorts AS (
  SELECT prediction_at,supplier_id,horizon_end
  FROM workspace.enterprise_gold.supplier_risk_dataset VERSION AS OF 1
), observed AS (
  SELECT c.prediction_at,c.supplier_id,o.order_line_id,o.quantity,o.promised_at,
         coalesce(sum(d.quantity),0) AS received
  FROM cohorts c JOIN workspace.enterprise_silver.erp_orders o
    ON c.supplier_id=o.supplier_id AND o.event_at<c.prediction_at
   AND o.arrived_at<c.prediction_at AND o.promised_at<c.horizon_end
   AND (o.promised_at<c.prediction_at - INTERVAL 14 DAYS OR o.promised_at>=c.prediction_at)
  LEFT JOIN workspace.enterprise_silver.logistics_events d
    ON o.order_line_id=d.order_line_id AND d.event_type='DELIVERED'
   AND d.event_at<=o.promised_at AND d.event_at<c.prediction_at AND d.arrived_at<c.prediction_at
  GROUP BY c.prediction_at,c.supplier_id,o.order_line_id,o.quantity,o.promised_at
)
SELECT prediction_at,supplier_id,count_if(promised_at<prediction_at) AS past,
       count_if(promised_at<prediction_at AND received<quantity) AS missed,
       count_if(promised_at>=prediction_at) AS due,
       count_if(promised_at>=prediction_at AND received<quantity) AS unresolved
FROM observed GROUP BY prediction_at,supplier_id
