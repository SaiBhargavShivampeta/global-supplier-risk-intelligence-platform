# Global Supplier Risk Intelligence — enterprise lakehouse

A synthetic enterprise procurement analytics and predictive-risk portfolio platform for Databricks. It retains the original prototype separately and implements the workflow below on the feature/lakehouse-engineering branch.

## Quick start (existing workspace)

Start with the [native batch, hosted CI and benchmark results](docs/batch_integration.md), [business findings and interview guide](docs/verification.md) and [architecture diagram](docs/architecture.md). The [private dashboard draft](https://dbc-50ae020a-8523.cloud.databricks.com/dashboardsv3/01f2009df2ce16328d4ff636886d407d) uses existing tables. Use the read-only checks first. Notebook 99 can replace governance tables.

## Architecture and implementation

| Notebook | Purpose |
|---|---|
| 00 | Six deterministic synthetic source systems, arrival partitions, immutable SHA-256 manifest |
| 01 | Bronze replay-safe Delta ingestion and audit |
| 02 | Typed Silver data quality, quarantine, duplicate classification |
| 03 | 18 cross-system checks, supplier SCD Type 2 effective history |
| 04 | Gold order-grain fact, financial reconciliation, supplier/region/facility analytics |
| 05 | Point-in-time 90-day features, matured labels, purged temporal splits |
| 06 | Calibrated model tournament, MLflow, frozen test evaluation and batch risk scoring |
| 07 | Governance, optional Unity Catalog registry, exploratory PSI and probability sensitivity |
| 08 | Executive semantic views and supplier-review queue |
| 09 | Bounded logistics stream, change feed and checkpoint replay |
| 10 | Create or compare manual native jobs |
| 99 | Resume-only completion workflow |

Versioned deliverables: three-page Databricks AI/BI dashboard, repeatable serverless Lakeflow bundle, CI dependencies and automated tests. Source systems are simulated, not actual external systems. Silver and Gold are full-refresh deterministic processing; Bronze is incremental/replay-safe. The project does not claim production SLAs or real-world model generalization.

## Documentation

- [Requirements and architecture](docs/architecture.md)
- [Source contracts](docs/source_contracts.md)
- [Bronze ingestion](docs/bronze_ingestion.md)
- [Silver quality](docs/silver_quality_gate.md)
- [Integrity and SCD2](docs/integrity_and_scd2.md)
- [Gold analytics](docs/gold_analytics.md)
- [Point-in-time features](docs/point_in_time_features.md)
- [Risk model training](docs/risk_model_training.md)
- [Release and operations runbook](docs/release_runbook.md)

## Local verification

From enterprise/ using Python 3.12:

```bash
python -m pip install -r requirements-ci.txt
python -m unittest discover -s tests -v
python src/build_dashboard.py
```

Generate data in a fresh local directory only when needed:

```bash
python src/generate_sources.py --output data/demo --order-lines 10000 --suppliers 125
```

Generated source data must not be committed. It is never overwritten by the generator. For scaling, the local 100,000-order / 500-supplier benchmark generated 620,396 physical rows across 128 files (127,278,335 bytes) in 20.437 seconds with peak process RSS 16,032 KiB. These are source generator results, not Spark ingestion performance or an SLA. The one-million-order target remains untested.

## Verified live dataset (December 25, 2026)

64,213 Bronze records, 64,070 accepted, 86 duplicates, 57 quarantined and 10,000 Gold order lines. Native streaming replay and the full eight-task batch run passed. Model registration and alert quality remain open. See the [release runbook](docs/release_runbook.md).
