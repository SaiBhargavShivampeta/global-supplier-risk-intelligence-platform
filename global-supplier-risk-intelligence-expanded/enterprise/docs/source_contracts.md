# Source data contracts

Each run emits immutable source arrival partitions:

```
<output>/<source>/arrival_month=YYYY-MM/events.csv|events.jsonl
<output>/manifest.json
```

Rows contain synthetic identifiers. `event_at` is the business timestamp; `arrived_at` is when the event became available. ISO 8601 UTC times use second precision. `event_id` is the idempotency key within each source. System names are logical simulations.

| Source | Format | Grain | Business keys |
|---|---|---|---|
| erp_orders | CSV | Purchase order line created | order_line_id, order_id |
| supplier_cdc | JSONL | Supplier insert or update | supplier_id, supplier_version |
| logistics_events | JSONL | Shipment lifecycle event | shipment_id, order_line_id |
| quality_inspections | CSV | Inspection on delivered shipment | inspection_id, shipment_id |
| finance_events | JSONL | Invoice issued/paid event | invoice_id, shipment_id |
| fx_rates | CSV | Daily synthetic rate to USD | rate_date, currency |

## Fields and constraints

All sources include `event_id STRING`, `event_at TIMESTAMP`, `arrived_at TIMESTAMP`. Arrival must not precede event time. Event IDs are stable across retries.

- **ERP:** order_line_id, order_id, supplier_id, product_id, facility_id (STRING); quantity (INT >0), unit_price (DECIMAL(18,2) >0), currency (USD/EUR/INR); promised_at (TIMESTAMP after creation). Some purchase orders have multiple lines.
- **Supplier CDC:** supplier_id (STRING), supplier_version (INT >=1), operation (I/U), supplier_name, country_code, region, category, payment_terms_days (INT >0), exposure_index (DECIMAL(5,4) in [0,1]), active (BOOLEAN). event_at is the effective time. Upsert events carry full after-image, not change-only columns.
- **Logistics:** shipment_id, order_line_id, carrier_id (STRING); event_type (DISPATCHED/DELIVERED), quantity (INT >0). Split shipments are allowed; count quantity only once at delivered state to avoid double counting. Some events may not have arrived as of the simulation cutoff.
- **Quality:** inspection_id, shipment_id, order_line_id (STRING); inspected_units (INT >0), defective_units (INT >=0 and <= inspected_units). Inspection event after a delivered shipment.
- **Finance:** invoice_id, shipment_id, order_line_id (STRING); event_type (ISSUED/PAID), amount (DECIMAL(18,2)), currency. Issued amount per shipment = quantity × order unit price; payment events repeat the amount, not additional invoiced spend.
- **FX:** rate_date (DATE), currency (USD/EUR/INR), usd_per_unit (DECIMAL(18,6) >0). Synthetic—not historical market rates.

## Arrival behavior & injected anomalies

- Multiple order lines, partial/split deliveries, delayed shipments, incomplete shipment and invoice histories.
- Retries: extra rows with identical event_id and business payload, different arrival timestamps.
- Invalid ERP extras: negative quantity and unknown supplier; these have unique IDs and no related shipments.
- Invalid quality extras: defective count exceeds inspected count.
- Some dispatched events arrive after subsequent delivery events; consumers must handle out-of-order arrivals using event time.
- Files are partitioned by arrival month, so delayed events can be in a later partition.
- The manifest records expected intentional anomaly counts and per-file row counts/hashes; these are generator-side test controls and must not become ML features. Complete source history describes events through the cutoff, but a few arrivals may be later; filter arrived_at for point-in-time analyses.

## Contract evolution

v1.0 is the explicit generator schema. Breaking changes require a new schema version and consumer compatibility tests, not silent inference. Optional additive fields must be documented and handled by the ingest schema. Service-level arrival thresholds are design targets until live benchmark evidence exists.
