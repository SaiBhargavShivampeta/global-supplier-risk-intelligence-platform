# Global Supplier Risk Intelligence — enterprise lakehouse

A synthetic enterprise procurement analytics and predictive-risk portfolio platform for Databricks. It retains the original prototype separately and implements the workflow below on the feature/lakehouse-engineering branch.

## Quick start (existing workspace)

Read the [latest acceptance record and operations guide](docs/acceptance.md), [model card](docs/model_card.md) and [case study](docs/case_study.md) first. The integration records below document earlier revisions.

[Portfolio overview](../../README.md) · [Architecture](docs/architecture.md) · [Dashboard preview](docs/dashboard-preview.png) · [Native integration evidence](docs/batch_integration.md)

The enterprise suite has 47 tests. Its registered model scored ROC AUC 0.544678. The [prototype](../lakehouse/README.md) had seven tests and ROC AUC 0.938851 on a different target. The private AI/BI draft requires workspace access. Notebook 99 can replace governance tables.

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
| 11 | Verify the scored MLflow run and register or reuse its Unity Catalog artifact |
| 12 | Physically materialize and reconcile two Delta workloads |
| 13 | Exercise interruption, checkpoint recovery, rollback and unavailable change history |
| 14 | Generate isolated benchmark files and measure JSON ingestion into Delta |
| 99 | Resume-only completion workflow |

Versioned deliverables: three-page Databricks AI/BI dashboard, validated serverless Lakeflow bundle with deployment withheld to avoid duplicate jobs, CI dependencies and automated tests. Source systems are simulated, not actual external systems. Silver and Gold are full-refresh deterministic processing; Bronze is incremental/replay-safe. The project does not claim production SLAs or real-world model generalization.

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

Generated source data stays outside Git. The earlier local source generator produced 620,396 records for 100,000 lines in 20.437 seconds. See [physical ingestion evidence](docs/acceptance.md) for the separate million-line JSON benchmark.

## Verified live dataset (December 25, 2026)

64,213 Bronze records, 64,070 accepted, 86 duplicates, 57 quarantined and 10,000 Gold order lines. Native replay and batch passed. Unity Catalog version 2 is ready for human review. Automated decisions remain on hold.
