# Enterprise track — requirements and design (v0.2)

## Business case and users

An illustrative manufacturer purchases components across regions and suppliers. Procurement needs daily risk triage, logistics needs shipment exceptions, quality engineers need defect visibility, finance needs invoice exposure, and data engineers need reliable replay and lineage. All generated records are synthetic.

### Questions the platform must answer

| Persona | Decision | Required information |
|---|---|---|
| Procurement director | Escalate suppliers with worsening operational reliability | On-time delivery rate, defect rate, score trends, spend at risk |
| Logistics analyst | Which order lines are overdue or partially delivered? | Ordered quantity, delivered quantity, promised timestamp, shipment event timeline |
| Quality manager | Which shipments have high defect rates? | Inspected units, defective units, supplier and facility dimensions |
| Finance analyst | Which invoices remain unpaid? | Invoice event history, payment status, amounts and currency-normalized spend |
| Engineering operator | Did each source arrive and process correctly? | Source batch counts, content hashes, late events, duplicates, quarantine and lineage |

## Target topology

```mermaid
flowchart LR
  ERP[ERP orders] --> LAND[Immutable arrival partitions]
  SCM[Supplier change feed] --> LAND
  WMS[Logistics events] --> LAND
  QMS[Quality inspections] --> LAND
  FIN[Invoice events] --> LAND
  REF[FX reference rates] --> LAND
  LAND --> B[Bronze append + source metadata]
  B --> S[Silver contracts + MERGE + SCD2]
  S --> Q[Quarantine / reconciliation]
  S --> G[Gold star schema / point-in-time KPIs]
  G --> M[Feature store / MLflow]
  G --> BI[Executive and operational dashboard]
  M --> BI
  OPS[Lakeflow Jobs / monitoring / CI / governance] -.-> B
  OPS -.-> S
  OPS -.-> G
```

## Engineering decisions

* Purchase order grain is order **line**, not header; multiple shipments may satisfy one line.
* Business event timestamps and ingestion timestamps differ. All simulated timestamps are UTC. The partition key is the **arrival month**, not event month.
* Supplier master is a change-event feed: use SCD Type 2 effective intervals, not latest attributes joined retroactively into historical facts.
* Shipment and invoice event identifiers are immutable. Retries retain event IDs and business payloads; arrival metadata can differ.
* Accepted Silver writes must be idempotent (MERGE by business/event key, deduplicate inside source batch, never overwrite historical facts indiscriminately).
* Gold point-in-time reports and model training must exclude information received after the report cutoff. In business-time analytical reports, clearly label revised history as distinct from as-known reports.
* Monetary facts use decimal source representations (not binary floating-point storage); convert using an applicable event-date FX rate, with missing rates quarantined.
* Malformed data stays in Bronze, gets an explicit quarantine reason in Silver, and never disappears silently.
* Lakeflow jobs should support bounded retries, backfill parameters, failure alerts and no overlapping writers. One writer per table until transactional publish and concurrency controls are designed.
* Separate isolated environments via distinct catalogs or explicitly namespaced schemas; no promotion to production without review and permissions.
* Free Edition is the initial execution environment. ERP/WMS/QMS/AP/FX feeds are simulations, not actual enterprise or network integrations. Real Azure, Snowflake, Kafka/Event Hubs require credentials/resources and separate verification.

## Acceptance gates (not claims of completed deployment)

| Gate | Acceptance criterion / target |
|---|---|
| Source reliability | Deterministic generator, documented keys/types, per-file counts and SHA-256 manifest, no accidental overwrite |
| Ingestion | Replay the same manifest twice: accepted business event counts unchanged; record lineage and source arrival time |
| Silver quality | Every incoming event reconciles to accepted, deduplicated or quarantined; invalid quantities and unknown keys flagged |
| SCD2 | One current supplier row, non-overlapping effective intervals, correct as-of join before and after change |
| Time correctness | Late-arriving/out-of-order events reconcile correctly; no feature leakage from future event or receipt time |
| Gold reconciliation | Per-line delivered qty, quality counts and invoice amounts reconcile to accepted events; weighted rates and explicit zero-denominator semantics |
| Scale | Benchmark 100k order lines first, then 1M when infrastructure allows; record duration, row counts, memory and compute usage; no invented SLA |
| MLOps | Time-split eval, class imbalance baseline, precision/recall tradeoff, drift checks, model registry when permitted |
| Deployment | Local unit tests, live integration tests and CI; versioned bundle and documented rollback/replay |
| Reporting | Actual Gold data powering dashboards with filterable date, supplier and region; freshness and run-status indicators |

## Release boundary

v0.1 is the earlier small lakehouse prototype. v0.2 starts the source system and replay design. Its feeds, manifest and tests are implemented locally; Bronze/Silver streaming and CDC consumers, SCD2, revised Gold, point-in-time forecasting and dashboard integration are separate future gates. No claim that this is a real production system or that the performance objectives are achieved before testing.
