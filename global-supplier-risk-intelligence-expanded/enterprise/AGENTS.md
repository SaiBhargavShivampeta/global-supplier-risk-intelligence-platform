# Enterprise maintenance
Work here on feature/lakehouse-engineering. Inspect Git status, CLI job settings, run history and table state before live work. Use supplier-risk and workspace. Keep credentials, identity exports, generated data and CLI state out of Git.
Preserve synthetic landing snapshots and existing job definitions. Ask before destructive operations, snapshot regeneration, job replacement, paid resources, recurring schedules or merging into main. Keep manual workflows serial. Never reset a checkpoint to fix replay.
Run python -m unittest discover -s tests -v, check dashboard regeneration and validate the dev bundle before release. Keep synthetic model outputs for human review. Record local, live and unverified results separately in docs.
