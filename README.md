# Global Supplier Risk Intelligence

**Which suppliers should a buyer call first?** Across 10,000 synthetic order lines, suppliers delivered **98.16% of units** but completed only **76.66% of due lines on time**. The supplier with the most overdue lines was outside the model's scoring cohort. The review queue puts confirmed exceptions first and shows predictions alongside delivery, quality and invoice data.

[Case study](global-supplier-risk-intelligence-expanded/enterprise/docs/case_study.md) · [Execution evidence](global-supplier-risk-intelligence-expanded/enterprise/docs/acceptance.md) · [Model card](global-supplier-risk-intelligence-expanded/enterprise/docs/model_card.md) · [Enterprise code](global-supplier-risk-intelligence-expanded/enterprise/) · [CI history](https://github.com/SaiBhargavShivampeta/global-supplier-risk-intelligence-platform/actions/workflows/enterprise-source-ci.yml)

## Power BI control tower

![Executive Power BI page with completion trends, invoice exposure and the supplier call queue](global-supplier-risk-intelligence-expanded/powerbi/control-tower/screens/executive.png)

**26 of the 28 overdue lines belong to unscored suppliers.** Explore six native Power BI pages, drill into supplier exceptions and compare overdue commitments with invoice balances. The [report guide and screenshots](global-supplier-risk-intelligence-expanded/powerbi/control-tower/README.md) cover the PBIP source, 37 [DAX measures](global-supplier-risk-intelligence-expanded/powerbi/control-tower/MEASURES.md) and verified Desktop interactions. Desktop refreshed in Import mode from the prior enterprise Gold export. Live warehouse refresh remains unverified. Local PBIX and data files stay out of Git.

### Companion dashboards

![Supplier dashboard with delivery trends, invoice balances and an overdue review queue](global-supplier-risk-intelligence-expanded/enterprise/docs/dashboard-preview.png)

*Interactive HTML report, captured in Edge using synthetic data.* Select a region, switch between monthly delivery and defect rates, then drill into a supplier's overdue lines. The [report template](global-supplier-risk-intelligence-expanded/enterprise/dashboards/review.template.html) needs an export to populate it. The separate [Databricks AI/BI definition](global-supplier-risk-intelligence-expanded/enterprise/dashboards/supplier_control_tower.lvdash.json) has three pages, ten tested queries and 23 widgets. Its private draft still needs browser and viewer access checks.

## What ran on Databricks Free Edition

| Scope | Measured result |
|---|---|
| Ingestion and quality | Six systems, 128 files and 64,213 rows. Silver accepted 64,070, identified 86 duplicates and quarantined 57. |
| Procurement | 125 suppliers, $416.29M committed, $48.89M outstanding and 28 overdue open lines. Defects affected 8.19% of inspected units. |
| [Native batch](global-supplier-risk-intelligence-expanded/enterprise/docs/batch_integration.md) | Eight tasks succeeded in 210.859 s. Bronze skipped the existing snapshot. Four refreshed datasets matched their prior versions row for row. |
| [Streaming replay](global-supplier-risk-intelligence-expanded/enterprise/docs/verification.md) | 89.2 s, zero additional rows. 21,792 logistics records reconciled to 21,756 canonical events and 10,975 shipments. |
| Model governance | Registered logistic regression in Unity Catalog version 2. Reloading the artifact reproduced all 22 stored probabilities with zero absolute error. |
| [Recovery drill](global-supplier-risk-intelligence-expanded/enterprise/docs/acceptance.md) | In 79.045 s, replay preserved 100 rows, checkpoint resume reached 140, rollback removed one invalid append and an isolated rebuild recovered all 140. |
| [Enterprise CI](https://github.com/SaiBhargavShivampeta/global-supplier-risk-intelligence-platform/actions/runs/51891346028) | 47 tests passed. Local statement coverage was 38% at the audited revision. Remote Spark execution is outside that measurement. |

## Architecture and stack

```mermaid
flowchart TD
  A["Orders, suppliers, logistics, inspections, invoices and FX"] --> B["Manifest and Bronze Delta"]
  B --> C["Silver quality gates and supplier history"]
  C --> D["Gold order lines and business KPIs"]
  C --> E["Features available at decision time"]
  E --> F["MLflow training and batch scores"]
  F --> G["Unity Catalog model verification"]
  D --> H["Executive review"]
  F --> H
  B --> I["Logistics stream and checkpoint"]
  I --> J["Delta change feed and shipment updates"]
  J -.-> K["Reconcile shipments with Silver"]
  C -.-> K
```

Python, PySpark and SQL handle transformation. Delta Lake retains versions and change history. Lakeflow Jobs orchestrates the batch and bounded logistics stream. Scikit-learn and MLflow support model comparison and tracking. GitHub Actions runs both test suites. See the [detailed architecture](global-supplier-risk-intelligence-expanded/enterprise/docs/architecture.md) and [operations guide](global-supplier-risk-intelligence-expanded/enterprise/docs/release_runbook.md).

## What the model can tell a buyer

| Experiment | Target and evaluation set | ROC AUC | Tests |
|---|---|---:|---:|
| **Enterprise** | At least 20% of known lines due in 30 days miss complete on-time delivery. 72 historical supplier observations. | **0.544678** | **47** |
| [Earlier lakehouse prototype](global-supplier-risk-intelligence-expanded/lakehouse/README.md) | High composite risk score next calendar month. 625 supplier-months from 50,000 synthetic orders. | **0.938851** | [7](https://github.com/SaiBhargavShivampeta/global-supplier-risk-intelligence-platform/actions/runs/51891346148) |

The targets and cohorts differ. Comparing the two AUCs as an improvement or regression would be misleading.

The enterprise model missed one positive and flagged all 33 negatives. With a missed case costing three times a false alarm, its loss was **36** versus **33** for reviewing everyone. An offline challenger scored **32** on the previously examined cases. That one-point advantage needs independent validation. All 22 currently scored suppliers were flagged and 103 were unscored. Keep supplier decisions under human review.

## Physical file ingestion benchmark

| Synthetic JSON order lines | Input bytes | JSON to Delta | Rows per second |
|---:|---:|---:|---:|
| 100,000 | 24,338,946 | 4.907 s | 20,380 |
| 1,000,000 | 243,385,125 | 7.118 s | 140,488 |

Each size ran once with distinct line keys. The timer includes parsing and Delta creation, excluding generation and validation. The larger trial benefited from warmed compute and more partitions. [Full measurements](global-supplier-risk-intelligence-expanded/enterprise/docs/acceptance.md) cover one order schema. Sustained throughput, six-feed performance at this scale, concurrency and production costs remain unmeasured.

## Reproduce the local checks

Start at the repository root on the branch containing this README. Use Python 3.12 in a fresh virtual environment. PowerShell commands below use the environment's interpreter directly. The tests run on local fixtures without Databricks credentials.

```powershell
Set-Location global-supplier-risk-intelligence-expanded/enterprise
python -m venv .venv
$python = (Resolve-Path .venv/Scripts/python.exe).Path
& $python -m pip install -r requirements-ci.txt
& $python -m coverage run --source=src,notebooks -m unittest discover -s tests -v
& $python -m coverage report
& $python src/build_dashboard.py
git diff --exit-code -- dashboards
Set-Location ../lakehouse
& $python -m unittest discover -s tests -v
```

For a configured workspace, the [acceptance guide](global-supplier-risk-intelligence-expanded/enterprise/docs/acceptance.md) explains the private identifiers, verification commands and HTML export. The [original local project](global-supplier-risk-intelligence-expanded/README.md) includes Azure Data Factory, Snowflake and Power BI reference material.

## Release scope

This portfolio uses synthetic data. The two manual jobs passed on recorded revisions. The bundle preview would create duplicate jobs, so automated deployment is on hold. The recovery drill used a deliberately unavailable change range. Actual retention expiry, coordinated multi-table restore and production access controls remain unverified. No real supplier outcomes or savings are claimed.
