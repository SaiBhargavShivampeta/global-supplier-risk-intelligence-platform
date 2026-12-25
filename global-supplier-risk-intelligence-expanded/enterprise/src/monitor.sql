WITH coverage AS (
  SELECT count(*) AS scored, count_if(alert) AS alerts, max(scored_at) AS scored_at
  FROM workspace.enterprise_gold.supplier_risk_predictions
), drift AS (
  SELECT count_if(coalesce(status,'UNKNOWN') <> 'STABLE') AS review_features,
         count(DISTINCT feature) AS monitored
  FROM workspace.enterprise_gold.model_feature_monitoring
), replay AS (
  SELECT max(completed_at) AS stream_checked_at,
    count(*) = 1 AND max(stream_new_rows) = 0 AND max(cdf_new_rows) = 0 AS replay_ok
  FROM workspace.enterprise_streaming.stream_run_report WHERE stage = 'replay_no_new_data'
), model AS (
  SELECT CASE WHEN count(*) = 1 THEN max(registry_status) ELSE 'CHECK_GOVERNANCE' END AS registry_status
  FROM workspace.enterprise_gold.model_governance
)
SELECT CASE WHEN scored = 0 OR alerts = scored OR review_features > 0 OR monitored <> 11
                 OR NOT coalesce(replay_ok,false)
                 OR coalesce(registry_status,'UNKNOWN') NOT IN ('REGISTERED','REUSED')
            THEN 1 ELSE 0 END AS needs_review,
       scored, alerts, review_features, registry_status, scored_at, stream_checked_at, replay_ok
FROM coverage CROSS JOIN drift CROSS JOIN replay CROSS JOIN model
