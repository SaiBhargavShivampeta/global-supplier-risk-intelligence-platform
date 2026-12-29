# 04 — Gold procurement analytics

Notebook 04 publishes one row per order line in `enterprise_gold.fact_order_line`, using accepted six-source data plus historical supplier attributes from notebook 03. Separate shipment, inspection and invoice pre-aggregations prevent join fan-out. The notebook reconciles physical fact grain, order quantities, delivered quantities, inspection counts, invoice counts and money to Silver before publication. One logical snapshot, no concurrent writers; successfully run 02 and 03 first.

Default cutoff: 2026-01-01T00:00:00Z, exclusive. This is revised business-time history: event_at < cutoff, even when arrival occurred later. It is NOT an as-known ML training dataset. Feature builders must additionally restrict receipt time and supplier changes known at each prediction time. A cutoff before prior source history can yield no orders and fails explicitly. The fact refresh replaces the current published reporting cutoff; it does not retain multiple snapshots.

Metric definitions:
* Committed USD = ordered quantity × unit price × order-date FX.
* Undelivered commitment USD = remaining units × order unit price × order-date FX; not expected loss.
* Outstanding invoice USD = issued amounts less paid amounts, both valued with issue-date FX, not cash FX or accounting mark-to-market.
* Due line = promised timestamp before cutoff; on-time complete = entire ordered quantity delivered by promised time among due lines. Partial shipments count units once at delivery.
* Defect rate = sum defective / sum inspected, not mean of per-line rates; null when no inspection. Fill rate = delivered / ordered. Rates range 0–1.
* Order-cohort month and historical region are dimensions, not shipment/invoice posting-month financial accounting.
* Supplier/region/facility KPI views and an overdue-order exception view derive from the same single fact. Supplier KPIs are grouped by historical supplier name/region and may have multiple rows per supplier if those attributes change.

Tests execute the shared SQL in SQLite on the seeded fixture, with floating-point tolerance for money. They verify source total reconciliation, cutoff behavior, grain and rates. The [native batch](batch_integration.md) passed Gold reconciliation and matched the previous 10,000-row fact table.
