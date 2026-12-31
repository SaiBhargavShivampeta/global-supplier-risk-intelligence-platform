WITH raw AS (
  SELECT count(*) AS physical, count(DISTINCT file_id) AS files,
         count(DISTINCT source_system) AS systems, count(DISTINCT row_id) AS identities
  FROM workspace.enterprise_bronze.raw_events
), disposition AS (
  SELECT count(*) AS outcomes, count_if(disposition='ACCEPTED') AS accepted,
         count_if(disposition='QUARANTINED') AS quarantined,
         count_if(disposition='DUPLICATE') AS duplicates,
         count(DISTINCT row_id) AS classified
  FROM workspace.enterprise_silver.event_dispositions
), missing AS (
  SELECT count(*) AS missing_rows FROM workspace.enterprise_bronze.raw_events b
  LEFT ANTI JOIN workspace.enterprise_silver.event_dispositions d
    ON b.row_id=d.row_id AND b.source_system=d.source_system
), history AS (
  SELECT *, lead(effective_from) OVER (PARTITION BY supplier_id ORDER BY supplier_version) AS next_start,
         row_number() OVER (PARTITION BY supplier_id ORDER BY supplier_version) AS sequence_number
  FROM workspace.enterprise_silver.supplier_history
), intervals AS (
  SELECT count_if(is_current) AS current_suppliers, count(DISTINCT supplier_id) AS suppliers,
    count_if(NOT (next_start <=> effective_to) OR NOT (is_current <=> (next_start IS NULL))
        OR effective_from IS NULL OR effective_to <= effective_from
        OR NOT (supplier_version <=> sequence_number)) AS interval_errors
  FROM history
), orders AS (
  SELECT count(*) AS lines, count(DISTINCT order_line_id) AS unique_lines,
         sum(ordered_units) AS ordered, sum(delivered_units) AS delivered
  FROM workspace.enterprise_gold.fact_order_line
), expected AS (
  SELECT shipment_id, sum(if(event_type='DISPATCHED',quantity,0)) AS sent,
         sum(if(event_type='DELIVERED',quantity,0)) AS received,
         min(if(event_type='DISPATCHED',arrived_at,NULL)) AS dispatched_at,
         min(if(event_type='DELIVERED',arrived_at,NULL)) AS delivered_at
  FROM workspace.enterprise_silver.logistics_events GROUP BY shipment_id
), shipments AS (
  SELECT count(*) AS shipment_keys, count_if(e.shipment_id IS NULL OR g.shipment_id IS NULL
    OR NOT (sent <=> dispatched_units) OR NOT (received <=> delivered_units)
    OR NOT (coalesce(dispatched_at > delivered_at,false) <=> out_of_order_receipt)) AS shipment_errors
  FROM expected e FULL JOIN workspace.enterprise_streaming.gold_shipments g USING (shipment_id)
), scores AS (
  SELECT count(*) AS predictions, count(DISTINCT p.supplier_id) AS scored_suppliers,
     count_if(m.mlflow_run_id IS NULL OR NOT (p.feature_delta_version <=> m.feature_delta_version)
        OR NOT (p.model_uri <=> m.model_uri) OR p.risk_probability IS NULL
        OR p.risk_probability NOT BETWEEN 0 AND 1 OR p.alert IS NULL
        OR NOT (p.alert <=> (p.risk_probability >= p.decision_threshold))
        OR NOT (m.release_status <=> 'SYNTHETIC_HUMAN_REVIEW_ONLY')) AS scoring_errors
  FROM workspace.enterprise_gold.supplier_risk_predictions p
  LEFT JOIN workspace.enterprise_gold.model_governance m USING (mlflow_run_id)
)
SELECT * FROM raw CROSS JOIN disposition CROSS JOIN missing CROSS JOIN intervals
CROSS JOIN orders CROSS JOIN shipments CROSS JOIN scores
