-- Bounded read-only workload. Set the range to 1, 10 or 100 logical portfolios.
WITH lines AS (
  SELECT id AS portfolio, order_line_id, supplier_id, order_month, ordered_units,
         delivered_units, committed_usd, outstanding_invoice_usd
  FROM workspace.enterprise_gold.fact_order_line CROSS JOIN range(1)
), receipts AS (
  SELECT id AS portfolio, order_line_id, sum(quantity) AS received
  FROM workspace.enterprise_silver.logistics_events CROSS JOIN range(1)
  WHERE event_type = 'DELIVERED' AND event_at < '2026-01-01T00:00:00Z'
  GROUP BY id, order_line_id
), monthly AS (
  SELECT portfolio, supplier_id, order_month, count(*) AS line_count,
         sum(ordered_units) AS ordered, sum(coalesce(received, 0)) AS units,
         count_if(delivered_units <> coalesce(received, 0)) AS errors,
         sum(committed_usd) AS spend, sum(outstanding_invoice_usd) AS balance
  FROM lines LEFT JOIN receipts USING (portfolio, order_line_id)
  GROUP BY portfolio, supplier_id, order_month
), ranked AS (
  SELECT *, row_number() OVER (PARTITION BY portfolio, order_month
            ORDER BY balance DESC, supplier_id) AS exposure_rank
  FROM monthly
)
SELECT current_timestamp() AS measured_at, count(*) AS groups_processed,
       sum(line_count) AS total_lines, sum(ordered) AS ordered, sum(units) AS units,
       sum(errors) AS errors, sum(spend) AS spend,
       sum(if(exposure_rank <= 10, balance, 0)) AS top_ten_balance
FROM ranked
