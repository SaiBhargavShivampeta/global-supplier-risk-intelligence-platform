# Enterprise Bronze — manifest-driven incremental loads

## Run
After `00_generate_enterprise_sources` has published a ready snapshot, open `notebooks/01_bronze_manifest_ingestion` and Run all on serverless. The default catalog is `workspace`. With exactly one ready snapshot the notebook automatically chooses it; if more than one is present, supply the exact snapshot directory name in the `snapshot_id` widget. Run the same notebook a second time against the same snapshot. Do not rerun the generator to test replay.

For the 10,000-line, 125-supplier, seed-42 snapshot, 128 files and 64,213 physical raw records were produced. Expected first ingest (if no file IDs exist): 128 new files, 64,213 inserted records. Expected replay: 0 new files and inserted records, 128 skipped files, 64,213 skipped records.

## Pattern and tradeoffs
* Ready marker: each immutable arrival snapshot is eligible only once manifest.json is published. Manifest validation rejects unknown sources/formats, unexpected schema versions, unsafe paths, duplicate paths, oversized files and inconsistent source totals.
* File identity = SHA-256(relative source path + delimiter + content SHA-256). Physical row identity = SHA-256(file identity + delimiter + one-based record ordinal). Exact same source file across snapshots is safely skipped; changed bytes form a new file version. Different occurrences of the same event_id are deliberately preserved in Bronze.
* Existing file IDs are discovered from committed Bronze records. For every previously ingested file, count and distinct row IDs must match the manifest before skipping. A separate audit table is observational, not an unsafe second source of transaction truth.
* New files are read by exact path with Spark binaryFile. SHA-256, file size, UTF-8/newline conventions, physical row count and CSV header are verified before writing. Content uses the simulator's one-record-per-line contract (no embedded CSV newlines).
* JSON key sets are flagged structurally; CSV headers are verified, not full value/field-count validation. Raw payloads remain unchanged in the landing file; decoded raw text and metadata are stored in Bronze. Typed parsing and quarantine belong in Silver.
* Delta insert-only MERGE on physical row identity; no deletion or update of historical records. A post-transaction check verifies per-file accepted count/unique ID count and actual inserted count for the run.
* Single writer only. The audit table is a separate commit; an interruption between the raw MERGE and audit append can leave a missing audit record, but subsequent replay does not duplicate raw rows. A failed snapshot has no success audit record. Transaction retries/recovery must be verified on Databricks.
* The binary-file reader loads each whole file into memory on a worker: use this bounded manifest-driven approach only for small immutable batches (32 MiB file guardrail). At enterprise scale, move to a governed Auto Loader/streaming pattern with checkpoints and a durable source manifest, rather than loading arbitrarily large source files into memory.
* No claim of cluster-level exactly-once semantics under concurrent writers or of streaming Auto Loader deployment. Test/integration/monitoring and orchestration gates remain open.

## Tables
- `workspace.enterprise_bronze.raw_events`: one row per physical record occurrence, immutable payload, source lineage and first-ingestion run ID.
- `workspace.enterprise_bronze.ingestion_runs`: successful attempt counts and timestamps. Multiple replay audit rows are expected, which is different from duplicate business events.

## Local reference evidence
Eleven suite tests passed, covering source contracts, publishing/corruption, manifest safety, physical identity, rollback simulation and replay. Independently regenerated the exact 10,000-line/125-supplier fixture. A SQLite reference insert-only transaction inserted 64,213 rows first, 0 on replay, and retained 64,213 rows. This verifies the key/replay algorithm, **not** live Databricks Spark/Delta integration. Run the two notebook executions to test the actual platform.

Silver will classify raw duplicates by source and immutable business event_id, perform strict parsing/type and business-rule validation, and keep accepted/duplicate/quarantine counts.
