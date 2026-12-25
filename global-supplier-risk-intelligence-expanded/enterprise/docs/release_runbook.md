# Enterprise release runbook

## Resume the existing Databricks workspace

Start with [read-only verification](verification.md). For recovery after approval, notebook 99 uses existing Bronze, Silver, supplier history and Gold. It can run 05 if scoring data is missing and 06 if a finished matching batch is missing. It republishes governance and control tower outputs. It assumes a fixed snapshot and a single writer. Do not use it to refresh changed inputs.

The existing private draft is linked in the enterprise README. Its monitoring dataset also requires notebook 09 outputs. Keep publication and sharing separate from validation.

## Operate as a job

Consult [batch safeguards and recovery](batch_integration.md) before considering another run. A prior approval for a single invocation does not authorize a second refresh. Use the read-only verifier against the latest run ID to avoid rewriting data during troubleshooting.

The bundle declares two jobs. The current dev plan creates duplicates of the native workflows. Keep deployment disabled until job ownership, snapshot pinning and a reviewed migration are agreed. Run validation and plan only. Existing jobs have separate concurrency limits, so check both histories before running either one.

## Model review and failure handling

* Governed artifact and prediction version are tied to MLflow run, pinned Delta input version and threshold. Registry registration is best effort; an unavailable registry is explicit. No production alias or automatic approval.
* Report held-out AP and Brier against frozen prior baseline. If baseline not beaten, retain score as research only. Small samples produce exploratory drift status, not an SLA or production alert. Local sensitivities replace one feature at its training median: probability difference is not SHAP or causal attribution.
* Supplier dashboard includes unscored suppliers (null risk probability, NOT_SCORED) rather than pretending they are low risk. No automatic sanctions or supplier decisions.
* If later stage fails, previous validated Delta artifacts remain; no multi-table transaction. Do not expose partial updates as a successful refresh. Inspect Lakeflow/runner failure, rerun with a single writer and verify tables. To roll back use Git commit and separately select the appropriate Delta versions and model artifact with permission; never blindly restore shared data.
* Production requires tested access boundaries, recovery drills, real connectors, service targets and observed workloads. Logistics runs bounded Structured Streaming with simulated arrivals. The other feeds use batch processing.

## Verification

See [execution evidence](verification.md) for workspace commands, synthetic findings and open gates.
