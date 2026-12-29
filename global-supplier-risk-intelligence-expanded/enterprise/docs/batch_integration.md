# Historical batch integration and SQL benchmark

This record covers the refresh before the registry repair. [Current acceptance](acceptance.md) documents version 2, physical benchmarks and isolated recovery.

25 December 2026 · Databricks Free Edition · Synthetic data · All times UTC

## Deployment controls

Pushed 5b47902 by fast-forward from ef2a6af on feature/lakehouse-engineering. [Hosted Actions run 51841516460](https://github.com/SaiBhargavShivampeta/global-supplier-risk-intelligence-platform/actions/runs/51841516460) succeeded. Job 160273157171 passed dependency installation, compilation, tests and dashboard regeneration. The workflow uses Python 3.12. The same 41 local tests passed in 78.088 seconds on Python 3.13.

The existing Git folder was addressable by its path even though the repos list returned no entries. A normal pull stopped on notebook 09. A source comparison showed only the environment version 6 header and blank lines differed from the old commit. Saved that file locally under ignored data/pre_sync_ef2a6af, aligned only that file with the base, pulled without force, restored its environment setting and verified the executable lines. Checked all 25 changed files. No job settings changed. The folder retains workspace-specific notebook metadata.

### Safeguards and recovery

Obtained approval for one batch invocation. Checked the existing job against notebook 10, the feature revision, absence of active runs, and the pinned immutable manifest against Bronze. The manifest validated at 128 files and 64,213 rows. Saved 19 view definitions, 8 table IDs, Delta versions and row counts to the local ignored file `data/recovery/5b47902/preflight.json`. Verified every version was readable with time travel and checked versions and object IDs again before launch.

| Pre-run managed table | Delta version | Rows |
|---|---:|---:|
| Silver event_dispositions | 0 | 64,213 |
| Silver supplier_history | 0 | 150 |
| Gold fact_order_line | 0 | 10,000 |
| Gold supplier_risk_dataset | 0 | 426 |
| Gold supplier_risk_predictions | 0 | 22 |
| Gold model_feature_monitoring | 0 | 11 |
| Gold supplier_risk_explanations | 0 | 66 |
| Gold model_governance | 0 | 1 |

A version inventory is not an independent copy. If a check fails, stop writers and hold dashboard distribution. Verify table IDs and inspect Delta history before choosing recovery. Prefer a forward repair of failed tasks when earlier outputs are valid. Otherwise seek separate approval to restore only changed tables to the recorded versions in dependency order, then reapply any changed view definitions. Check supplier history, predictions, MLflow run and feature version together before reopening reporting. Delta restore creates another version and depends on retained files. If prior files expire, approved recomputation from the pinned snapshot is the fallback. It cannot guarantee the same training run ID. Preserve Bronze audit events, registry history and the streaming checkpoint. The job has no cross-table transaction. No restore or failure injection was performed.

## One approved native refresh

The existing native batch job succeeded in 210.859 seconds. Used one idempotent submission at revision 5b47902. All eight task result states were SUCCESS. Task execution seconds exclude setup and orchestration.

| Bronze | Silver | Integrity | Gold | Features | ML | Governance | Control tower |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 32 | 25 | 30 | 27 | 18 | 29 | 16 | 11 |

The run's Bronze audit recorded 128 skipped files and 64,213 skipped rows with zero inserts. All 8 derived tables retained their IDs and advanced to version 1. All 19 view definitions matched the preflight copies. Bidirectional EXCEPT ALL comparisons of event_dispositions, supplier_history, fact_order_line and supplier_risk_dataset against version 0 returned zero rows. Source snapshots and the stream checkpoint were untouched.

The verifier checked one in-window Bronze audit, the eight task states, 22 fresh scores and a matching governance review. Reconciliation passed in 1.582 seconds. All 10 dashboard datasets executed again after refresh in 0.774–1.294 seconds each. The latest stream report still matched [the earlier replay](verification.md). See [private verification instructions](acceptance.md).

The logistic regression champion retrained on feature version 1. On 72 holdout cases, average precision was 0.59569 versus 0.54167 for the prior, ROC AUC 0.54468 and Brier loss 0.24975. The threshold moved from 0.354034 to 0.354350. All 22 supplier/date keys matched and no alert decisions changed. The maximum absolute probability change was 0.001319 and mean 0.000222. Exact numerical reproducibility across environments is unproven. All 22 scored suppliers still triggered review. Holdout loss remained 36 versus 33 for alerting everyone and 117 for alerting nobody. Keep human review and reject automated promotion.

## Bounded SQL benchmark

Before the batch run, executed [benchmark.sql](../src/benchmark.sql) on the existing 2X-Small serverless SQL warehouse. The query aggregates accepted deliveries, joins them to order lines, rolls up supplier months and ranks monthly invoice exposure. Each portfolio has its own grouping and join keys. The fixed UTC cutoff matches notebook 04. No persisted benchmark tables, new warehouse, source generation or concurrent jobs.

Replace both occurrences of `range(1)` with the same range size. The serial order was 1, 10, 100, 10, 100, 1, 100, 1, 10. All nine statements finished between 20:14:42 and 20:14:54. Each result included the query clock. SQL history confirmed zero final-result cache hits and zero spill.

| Logical lines | Supplier-month groups | Three client observations (seconds) | Median client | Median warehouse duration | Median execution |
|---:|---:|---|---:|---:|---:|
| 10,000 | 2,434 | 1.530, 1.127, 1.083 | 1.127 s | 663 ms | 360 ms |
| 100,000 | 24,340 | 1.204, 1.101, 1.088 | 1.101 s | 659 ms | 403 ms |
| 1,000,000 | 243,400 | 1.469, 1.462, 1.444 | 1.462 s | 996 ms | 730 ms |

Client timings include CLI startup and network. Each query read 20,781 physical input rows and 927,946 cached bytes with zero remote bytes. All sizes had zero quantity mismatches. Ordered units, delivered units, group count, spend and top-ten balances scaled exactly. In the base portfolio 7,420,427 units were delivered against 7,559,730 ordered. The million-line case measures additional join, grouping and ranking work on repeated keys in isolated portfolios. It cannot establish ingestion speed for a million unique orders, storage I/O, concurrency, cost or an SLA.

## Dashboard and registry before refresh

The private AI/BI draft matched Git. All ten queries executed. Checked references between returned columns, widget expressions and visual encodings, grid boundaries and overlap across 12 executive, 7 risk and 4 engineering widgets. No authenticated browser or screenshot capability was available for this workspace. Rendering, clipping and click behavior remain unverified. The draft was neither published nor shared.

The existing MLflow run was FINISHED. The source path matched that run's champion directory, containing a 2,676-byte model.pkl, MLmodel, dependencies and an input example. The authenticated user owned the registered model. Both the CLI and Unity Catalog REST API reported version 1 PENDING_REGISTRATION with no update since creation and no alias. A visible source artifact does not prove the registry copy completed. [Databricks describes readiness as requiring upload and finalization](https://docs.databricks.com/api/uc-registered-models/v1/model-version). No prior upload error was available to establish a specific cause. Do not delete the pending version, repeat registration for that run or assign a production alias.

## Registry investigation after refresh

The successful governance task is a best-effort registration step. Its exported output reported AttributeError and the saved review recorded REGISTRY_UNAVAILABLE_OR_DENIED. The refresh produced an MLflow logged model marked LOGGED_MODEL_READY whose source matched the new training run. No Unity Catalog version matched that run. Version 1 remained PENDING_REGISTRATION for the original run.

Three short, read-only one-time submissions used a single private diagnostic notebook in the user's folder. No saved job or schedule was added. The diagnostic remains available there. No diagnostic invoked registration, loaded executable model code, or wrote to any data table.

| Diagnostic run | Evidence |
|---|---|
| Probe 1 | Default environment MLflow 2.11.4 read the registry but failed parsing the newer logged-model URI. |
| Probe 2 | Environment 6 with MLflow 3.12.2 resolved the new model and signature, then reproduced AttributeError on the old registry lookup's get call. |
| Probe 3 | Same environment returned version.tags as a method. The corrected lookup used the existing version's immutable run ID, correctly rejecting the new run and matching the original. |

The revised lookup checks run identity before legacy tags. A later verification registered version 2 and matched all 22 scores. The original pending version remains unresolved. See [current acceptance](acceptance.md) for operational limits and the [model card](model_card.md) for the decision policy.
