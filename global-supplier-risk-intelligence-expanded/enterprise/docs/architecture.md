# Enterprise architecture and acceptance criteria

## Business case and users

An illustrative manufacturer purchases components across regions and suppliers. Procurement needs daily risk triage, logistics needs shipment exceptions, quality engineers need defect visibility, finance needs invoice exposure, and data engineers need reliable replay and lineage. All generated records are synthetic.

### Power BI Import architecture

The [Power BI project](../../powerbi/control-tower/README.md) consumes four existing enterprise Gold views through the dashboard query definitions. The authenticated CLI can request those views when warehouse compute is available. The verified local path reads the prior enterprise dashboard export. Both paths enforce the release controls before writing a local JSON file. Power Query imports four tables and 37 explicit measures serve six PBIR pages. The Desktop project and PBIX with cached rows stay local.

Supplier filters open overdue lines by supplier ID in one direction. Monthly aggregates and the portfolio overview retain their original grains as independent tables. Supplier percentages are never added or averaged to derive overall performance. See the [data dictionary](../../powerbi/control-tower/DICTIONARY.md) for the filter and denominator rules.

### Questions the platform must answer

| Persona | Decision | Required information |
|---|---|---|
| Procurement director | Escalate suppliers with worsening operational reliability | On-time delivery rate, defect rate, score trends, spend at risk |
| Logistics analyst | Which order lines are overdue or partially delivered? | Ordered quantity, delivered quantity, promised timestamp, shipment event timeline |
| Quality manager | Which shipments have high defect rates? | Inspected units, defective units, supplier and facility dimensions |
| Finance analyst | Which invoices remain unpaid? | Invoice event history, payment status, amounts and currency-normalized spend |
| Engineering operator | Did each source arrive and process correctly? | Source batch counts, content hashes, late events, duplicates, quarantine and lineage |

## Current topology

```mermaid
flowchart TD
  ERP[Orders and suppliers] --> LAND[Six feeds and manifest]
  OPS[Shipments and inspections] --> LAND
  FIN[Invoices and FX] --> LAND
  LAND --> B[01 Bronze]
  B --> S[02 Silver quality]
  S --> Q[Quarantine and duplicates]
  S --> H[03 Integrity and supplier history]
  H --> G[04 Gold order lines]
  H --> F[05 Time-aware features]
  F --> M[06 Training and predictions]
  F --> A[Offline challenger]
  M --> V[07 Governance]
  V --> U[11 Registry verification]
  V --> BI[08 Control tower]
  G --> BI
```

### Incremental logistics and isolated verification

```mermaid
flowchart TD
  B[Bronze logistics events] --> A[09 Arrival feed]
  A -->|AvailableNow and checkpoint| L[Delta ledger]
  L -->|Change data feed| E[Event merge]
  E --> H[Shipment merge]
  H --> R[Reconciliation and replay report]
  S[Silver logistics] --> R
  R --> D[Dashboard operations panel]
  G[Gold order lines] -.-> X[12 and 14 Isolated scale tests]
  T[13 Recovery drill] --> Z[Separate tables and checkpoints]
```

The batch job runs 01 through 08 in order. The logistics job runs 09 separately. Notebooks 11 through 14 were one-time checks. The two manual jobs do not share a concurrency lock.

## Engineering decisions

* Purchase order grain is order **line**, not header; multiple shipments may satisfy one line.
* Business event timestamps and ingestion timestamps differ. All simulated timestamps are UTC. The partition key is the **arrival month**, not event month.
* Supplier master is a change-event feed: use SCD Type 2 effective intervals, not latest attributes joined retroactively into historical facts.
* Shipment and invoice event identifiers are immutable. Retries retain event IDs and business payloads; arrival metadata can differ.
* Batch Silver replaces the validated snapshot. The logistics stream merges affected event keys and recomputes each affected shipment.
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

See the [current acceptance record](acceptance.md) for implemented components, observed results and open acceptance gates. The stream is isolated from Gold procurement facts. Its shipment updates do not automatically refresh the batch dashboard or model.
