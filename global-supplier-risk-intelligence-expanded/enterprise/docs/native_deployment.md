# Native Lakeflow Jobs deployment

Both native jobs already exist. Start with [the verification record](verification.md). Notebook 10 is the original bootstrap and comparison tool. It checks all nine workspace notebook paths and uses an existing immutable snapshot.

The deployer creates two serverless jobs with no recurring schedule, one concurrent run per job, one-hour task timeouts, success-only dependencies and limited retry on replay-safe tasks. The batch refresh DAG runs Bronze → Silver → integrity → Gold → features → ML → governance → control tower. A separate one-task incremental logistics job exercises the bounded streaming design. The streaming job depends on existing Bronze data and should not be run concurrently with the batch refresh (the separate jobs have independent concurrency limits). The deployer does not run either job, regenerate data, or alter existing lakehouse tables. Only use Run now when intentional.

API readback checks settings, task dependencies, source paths and catalog/snapshot parameters. A second deployment reuses matching jobs, and refuses mismatched or ambiguous names; it never resets or deletes jobs. If creation is interrupted, rerun to recover from a partial deployment. Run the deployer serially, not in parallel. Git folder source is a mutable feature checkout, so pull only reviewed changes and avoid switching branches during runs; immutable Git revisions or bundle CI deployment are recommended for a production release.

Local tests compare the native definitions to the bundle and exercise mock deployment. Both the native logistics replay and [full eight-task batch job](batch_integration.md) succeeded. Another refresh would replace derived tables and requires fresh approval.
