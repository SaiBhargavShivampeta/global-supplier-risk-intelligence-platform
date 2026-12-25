# Initial synthetic deployment review · 25 December 2026

This records the streaming-only approval window before the full batch trial. See [native integration and benchmarks](batch_integration.md) for subsequent authorization, hosted CI and current results.

**Decision — suitable for a supervised portfolio demo. Hold production release and automated supplier decisions.** [Architecture](architecture.md) · [Plan](implementation_plan.md) · [Recovery](release_runbook.md)

## What ran

The starting commit was ef2a6af on feature/lakehouse-engineering. CLI 1.33.0 returned two existing jobs and no job runs in the initial listing. Notebook exports 01–09 matched the baseline except environment comments and whitespace. The workspace already contained streaming results. No source files were republished, no job was edited and no batch refresh was run.

| Check | Observed evidence |
|---|---|
| Original report before replay | 19:35:32.717 UTC. Stream and Delta change feed each added 10,632 then 11,160 then 0 rows. Canonical events grew from 10,616 to 21,756. Shipment keys grew from 5,401 to 10,975. |
| [Native logistics run](https://dbc-50ae020a-8523.cloud.databricks.com/#job/576994140254504/run/435603220833748) | Job 576994140254504, run 435603220833748, task run 188645600177447. SUCCESS, 89.2 seconds total, 85 seconds task execution. All three stages at 20:00:53.680 UTC had zero new stream and change rows, 21,792 physical, 21,756 canonical and 10,975 shipment keys. |
| Delta history | Change feed from version 0 contained 21,792 distinct row IDs, all inserts in versions 1 and 2. Pre-run cursor was 3. A table version can advance without adding events. No checkpoint reset. |
| Batch reconciliation | 6 systems, 128 files, 64,213 unique rows. 64,070 accepted + 86 duplicate + 57 quarantine. Zero missing source/row pairs. 10,000 unique order lines, 7,559,730 ordered and 7,420,427 delivered units. |
| Late data | 150 history rows for 125 suppliers, 125 current and no interval or sequence errors. 21 updates arrived more than a day after taking effect. 217 delivered shipments had delivery received before dispatch, 10,564 delivered in receipt order and 194 in transit. No discrepancies in shipment membership, dispatched or delivered units or receipt-order flags. |
| Native batch job 493361735029289 | Inspected eight tasks and dependencies. Approval covered streaming only. Existing outputs and a finished MLflow run cannot establish a successful end-to-end job run. |
| Local QA | Windows Python 3.13.14, 41 tests passed in 68.388 seconds. Compile check passed. NumPy emitted deprecation warnings for pandas time arithmetic in notebook 06. CI targets Python 3.12. Hosted CI execution remains unverified. |
| Bundle | Dev validation passed twice. Plan proposes two creates and zero changes or deletes. Deployment would duplicate the native jobs. No deploy, binding, schedule or merge. |

The successful job used the existing workspace code. Branch changes to notebooks 06, 07 and 09 add policy metrics, check model readiness and reject unexpected change types before cursor advancement. They have not been synchronized to the workspace. Local SQL tests cover delivery before dispatch, replay after partial processing, payload conflict, and rebuilding history after a late supplier update. An in-place ledger mutation, expired change feed recovery and a fresh two-cohort native run remain untested live. Supplier CDC uses a batch history rebuild. There is no continuous upstream connection.

## Business interpretation

Across 24 synthetic months, procurement committed $416.29M and outstanding invoices totaled $48.89M. Europe accounted for $19.13M of outstanding balances. Review invoice terms there before treating balances as late. North America had 9 of the 28 overdue open order lines. Prioritize those lines by unreceived value and confirm promised dates. The dashboard's 98.16% unit fill and 76.66% on-time completion measure different things. A late shipment can improve fill while missing its promise. Defective units were 8.19% of inspected units.

[Private AI/BI draft](https://dbc-50ae020a-8523.cloud.databricks.com/dashboardsv3/01f2009df2ce16328d4ff636886d407d) returned ACTIVE and matched the generated JSON. All ten datasets executed on the existing 2X-Small serverless warehouse. Row counts were overview 1, monthly 24, suppliers 125, top risks 12, regional 5, quality 6, governance 1, drift 11, overdue 28 and operations 1. Browser rendering, interactive cross-filtering, viewer permissions and publication remain unverified. The dashboard is a draft. The operations indicator returned **needs_review = 1**. Alerts V2 creation requires a schedule in this CLI. No schedule or outbound notification was configured.

## Model review

MLflow reported FINISHED for the matching logistic regression run and Delta feature version 0. There were 238 training rows, 72 holdout observations and 22 unlabelled scores. All 22 scores triggered review. The other 103 suppliers are unscored. All 11 distribution checks returned LOW_SAMPLE, with maximum PSI 0.292. More observations are needed to assess drift reliably.

Average precision improved from 0.542 to 0.596 and Brier loss fell from 0.2535 to 0.2498. ROC AUC was 0.545. At threshold 0.3540, there were 38 true positives, 33 false positives, one missed positive and zero true negatives. Recall was 97.44% and precision 53.52%. Under the illustrative three-to-one missed-risk cost, the policy costs 36 points versus 33 for reviewing everyone and 117 for reviewing nobody. Ranking metrics alone would give a misleading impression. Revisit review capacity and cost on validation data, then use a new time holdout before promotion. Do not optimize on these 72 cases.

The governance row says REGISTRY_UNAVAILABLE_OR_DENIED. Direct Unity Catalog checks showed version 1 of workspace.enterprise_gold.supplier_delivery_risk associated with this run, still PENDING_REGISTRATION on recheck. The underlying upload or permission cause is unresolved. Check artifact availability and status before any retry. Avoid duplicate registration and keep production aliases unset.

## Reproduce the evidence

From enterprise with authenticated profile supplier-risk, the following checks do not submit jobs or modify tables. SQL may wake the existing warehouse. The replay option requires the latest report to belong to that run. Omit it after a newer run or substitute the latest approved replay ID.

```powershell
python -m unittest discover -s tests -v
databricks bundle validate -p supplier-risk -t dev
databricks bundle plan -p supplier-risk -t dev -q
python src/verify_workspace.py --warehouse de916a4eff062023 --samples 3 --replay-run 435603220833748
```

At 20:04 UTC the full reconciliation query took 1.510, 1.407 and 1.354 seconds end to end, median 1.407. Individual dashboard queries took 0.622–1.036 seconds. Measurements include CLI startup, network and SQL response on a warm warehouse with serial requests. The reconciliation includes the clock to discourage cached final results. Data caches can still help. No load, cold-start, memory, billing or SLA inference is justified. The earlier 100k-order local benchmark measured source generation only. Million-order distributed processing remains unverified.

## Operations and security

* Keep CLI authentication outside the repository. The verifier suppresses raw CLI errors and prints aggregate results. CI runs without workspace credentials and compares job task definitions and regenerated dashboard output.
* Check both jobs for active runs before a manual operation. Preserve the report and cursor first. On failure inspect the task, input versions and checkpoint. Resume with the same checkpoint only after resolving the cause. A missing change window requires a reviewed isolated rebuild.
* Dashboard ACL inspection returned two management entries. Schema effective grants returned empty responses, insufficient to certify least privilege. Validate separate reader, operator and model reviewer identities before sharing. Restrict dashboard users to approved reporting views, keep raw data and checkpoints writer-controlled and test denied access.
* The verifier fails on integrity or run mismatches. Monitoring findings are advisory and require human review even when verification exits successfully. Production gates include isolated deployment ownership, an approved full refresh trial, recovery tests, model readiness, intended viewer tests and an approved notification destination.

## Interview walkthrough

**Why two clocks?** An event can happen on Monday and reach the system on Thursday. Revised reports use Monday. A Tuesday prediction must exclude it. Supplier history stores effective periods, while predictive features also check receipt time.

**Why a checkpoint and a cursor?** The checkpoint tells Spark where reading stopped. The cursor records which ledger changes reached both downstream tables. Reapplying a window rebuilds affected keys from history, so a retry does not add quantities twice.

**How did you prove replay?** I captured the first report, ran the existing native job and checked its task state, report time, zero new rows and shipment totals against batch. A green job alone could have returned stale output.

**Would you deploy the model?** I would keep it in human review. The test policy costs more than flagging every case, coverage is limited and the registered artifact has yet to become ready.
