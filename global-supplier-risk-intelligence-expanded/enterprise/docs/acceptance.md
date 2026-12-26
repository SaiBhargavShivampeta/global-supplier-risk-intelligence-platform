# Acceptance and operations | Synthetic enterprise workspace

Evidence collected on 25 December 2026 Eastern time, including early 26 December UTC. Read this update alongside the [original native integration evidence](batch_integration.md) and [architecture](architecture.md). Use the supplier-risk OAuth profile and workspace catalog. All results concern simulated procurement.

## Acceptance checklist

- [x] Existing batch 799862856712727 and streaming replay 435603220833748 verified again from their run records. Current reconciliation took 2.492 seconds. No new refresh was submitted.
- [x] Audited class balance, temporal separation, calibration, decision costs and capacity using 426 frozen cases. See [model card](model_card.md).
- [x] Verified the actual scored model as Unity Catalog version 2. Version 1 for an earlier run remains pending.
- [x] Updated the existing private AI/BI draft and verified 23 widget definitions and ten queries. Post-change query times ranged from 0.88 to 1.336 seconds on the last verifier pass.
- [x] Tested the companion interactive report with headless Edge. Desktop screenshot inspected at 1440 by 1000. A 390-pixel viewport had no page overflow. Exercised region, scored and overdue filters, sorting, trend selection, month navigation, supplier detail, empty search and reset.
- [x] Verified physical order-line writes, file ingestion, isolated Delta restore, retry, checkpoint resume and a separate rebuild after unavailable change history.
- [x] Dev bundle validated. Plan would add two jobs, so deployment was withheld. Native jobs remain the active deployment mechanism.
- [ ] Production approval remains open. Obtain representative outcomes, verify native AI/BI rendering and role access, rehearse coordinated recovery and actual retention expiry, and agree operating budgets and alert recipients.

## Model registry

Run 463694862679080 stopped before registration on a pagination guard. Notebook 11 uses the SDK's full iterator. Notebook 07 also handles callable pagination tokens. Run 1090778968349232 used MLflow's SDK artifact path and found no existing version for the current scoring run. It registered workspace.enterprise_gold.supplier_delivery_risk version 2 and loaded the registered artifact. All 22 probabilities matched with maximum absolute error 0.0. The CLI subsequently returned READY for version 2 and PENDING_REGISTRATION for version 1. The original upload cause remains unknown. Leave the old entry for investigation. No production alias was assigned.

The historical governance table preserves the batch-time registration failure. Its value on the engineering page reflects that earlier review. Use the current registry check below for present readiness. A READY artifact can still be a poor decision policy.

## Measured physical scale

One serial trial per size on existing Free Edition serverless compute. No generator snapshots were republished. The separate lab uses unique names and physical Delta files. Each larger test ran only after the smaller test passed its checks and size and elapsed time limits.

| Workload | Rows | Input bytes | Delta bytes | Write seconds | Rows/sec | Verification seconds |
|---|---:|---:|---:|---:|---:|---:|
| Gold projection | 100,000 | Existing Delta | 311,507 | 7.761 | 12,885 | 0.894 |
| Gold projection | 1,000,000 | Existing Delta | 1,429,246 | 3.586 | 278,886 | 0.919 |
| JSON ingestion | 100,000 | 24,338,946 | 4,496,282 | 4.907 | 20,380 | 3.366 |
| JSON ingestion | 1,000,000 | 243,385,125 | 44,692,874 | 7.118 | 140,488 | 2.681 |

Notebook 12 run 202597867296229 materialized distinct keys over replicated Gold attributes and verified units and spend. These repeated values compressed heavily. Notebook 14's first attempt 387306930030560 hit unsupported errorifexists mode. Run 667240429796052 used a checked empty UUID folder, append for file creation and create-only Delta SQL. The benchmark generated separate JSON order fixtures with varied quantities and timestamps in 5.230 and 4.440 seconds. Ingestion timing covers schema-bound parsing and Delta creation. Counts, distinct IDs, units, null checks and quantity × price control totals passed separately. The total is a consistency check across source currencies. It is not a USD measure.

The larger workloads benefited from warmed compute and different partition counts. No repeated cold runs, cost, concurrency, memory high-water mark, full six-feed scale or latency guarantee was established.

## Recovery drill and runbook

Notebook 13 run 318556502661724 finished in 79.045 seconds. It injected an interruption after a merge before saving the simulated cursor. Retrying the same range preserved 100 rows. A further 40 arrived through the same checkpoint and empty replay held at 140. Appending an invalid row raised the state count to 141. Delta RESTORE returned it to 140. Reading from before change capture was enabled raised an unavailable-range error. A new target and checkpoint rebuilt all 140 records and replayed cleanly. Both directions of row comparison passed. This tested an actual unavailable range without deleting logs, simulating the recovery path for retention expiry. The cursor was held in drill memory. A process crash, actual time expiry and multi-table rollback remain untested.

1. Check both job histories and exclude concurrent writers. Capture the last successful report, cursor, source snapshot and Delta versions. Suspend downstream distribution on mismatch.
2. For an interrupted consumer with retained history, resume the same checkpoint and reapply outstanding changes. Advance the cursor only after both merges. Compare keys and delivered units with the accepted batch reference.
3. On missing history or lost checkpoint, stop the incremental consumer. Retain all old objects. Build a fresh generation from complete retained input and verify both directions of row comparison plus an empty replay. Require approval before switching working tables.
4. For a bad derived write, check table identity and retained versions. Use the approved recovery procedure in [batch integration](batch_integration.md). Restore only in dependency order and reconcile scores, feature version, views and audit records before reopening.
5. Scratch assets remain under workspace.enterprise_lab including lines suffix 72a6269f88, ingest key bee293ea8845, drill key c34105ce21ad43498c66f971add14078 and volumes drills and benchmarks. Private one-time notebooks remain in the user's folder. Inventory and approve cleanup separately. No recurring schedule was enabled.

## Verification commands

Local Python 3.13 ran 47 tests in 212.558 seconds with coverage instrumentation. All passed. Statement coverage was 645 of 1,704 (38%) across src and notebooks, including serverless entry points. The dashboard builder measured 90%, source generator 89% and decision review 27%. The coverage report does not capture remote Spark execution. Remaining test gaps include platform error paths, multi-writer conflicts and end-to-end restoration. NumPy warned about future handling of pandas time arithmetic. Hosted CI runs the same suite on Python 3.12.

From enterprise after installing requirements-ci.txt with Python 3.12 or 3.13, use these commands for the current evidence. SQL checks can wake the existing warehouse. The export writes a local report containing synthetic records under ignored data/. Reopen the HTML after each export.

```powershell
python -m coverage run --source=src,notebooks -m unittest discover -s tests -v
python -m coverage report
python src/verify_workspace.py --warehouse de916a4eff062023 --batch-run 799862856712727 --replay-run 435603220833748 --require-ready
python src/decision_review.py --warehouse de916a4eff062023
python src/export_review.py
databricks bundle validate -t dev -p supplier-risk
databricks bundle plan -q -t dev -p supplier-risk
```

The verifier checks task states, report timestamps, lineage and counts. Treat needs_review = 1 as an operator action even after successful technical validation. Inspect coverage, alert saturation and low-sample feature comparisons. Native visual verification needs an authenticated viewer. Test interaction, clipping and permission denial before any sharing. Keep schedules, production aliases and publication subject to separate approval.
