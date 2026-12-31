# Gold data dictionary

All four imports contain synthetic data from workspace.enterprise_gold. Fields below use the Power Query source names. The enterprise export and read-only SQL path share the same allowlist. Report columns use shorter display names defined by the TMDL sourceColumn mappings.

| Import and view | Grain | Data and units |
|---|---|---|
| Supplier / control_tower_suppliers | 125 current suppliers, supplier_id unique | supplier_name, region, country_code and category describe today's classification, including historical spending. |
| Supplier | Same snapshot | order_lines and overdue_open_lines count lines. committed_usd, undelivered_commitment_usd and outstanding_invoice_usd are distinct USD balances. |
| Supplier | Same snapshot | on_time_complete_pct and defect_pct are percentage points. Denominators are due lines and inspected units respectively. No supplier averages are used to construct the portfolio totals. |
| Supplier | Same snapshot | prediction_at is UTC text. risk_probability is nullable in [0, 1]. risk_status distinguishes REVIEW_ALERT from NOT_SCORED for this cohort. top_sensitivity is an exploratory feature name. next_action follows enterprise dashboard rules. |
| Overdue / overdue_order_lines | 28 open overdue lines, order_line_id unique | supplier_id is the foreign key, facility_id identifies destination, promised_at is UTC text, remaining_units is a count, undelivered_commitment_usd is the remaining amount for this line only. |
| Cohort / control_tower_monthly | 24 order months, order_month in YYYY-MM | order_lines, overdue_open_lines, committed_usd, on_time_complete_pct and defect_pct use order creation month. Monthly percentages are already rounded by Gold. |
| Portfolio / control_tower_overview | One record for the release | fill_pct uses delivered over ordered units. on_time_complete_pct uses complete due lines on time over due lines. defect_pct uses defective over inspected units. Other overview fields are used for reconciliation only. |

## Filter behavior

Supplier is the one side of a single-direction relationship to Overdue. Supplier attributes and its single snapshot share one key. There is no join between order months and current suppliers. Joining those aggregates would multiply balances without creating valid supplier-month data. A facility filters overdue facts only. The logistics cards all use that fact. Portfolio and Cohort are deliberately independent. Executive delivery cards and overall trend therefore stay portfolio-wide during a region selection.

The operational view shows order cohorts from January 2024 through December 2025. The score snapshot is 1 January 2026 UTC. Suppliers need at least three eligible lines in the next 30 days. The target is at least 20% missing complete delivery by promise. The model card explains label maturity and the historical evaluation. Missing means unscored, never zero risk.

The existing dashboard query caps overdue records at 100. The release check requires exactly 28, matches counts to every supplier and rejects scope changes. This guards against truncated data. For a new snapshot, review row limits and denominator changes before updating controls.
