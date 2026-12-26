# Silver quality gate (02)

Run after Bronze ingests one logical synthetic snapshot. The notebook uses Spark built-ins, explicit types, strict v1 scalar CSV arity (quoted CSV is rejected), JSON key-set validation, UTC timestamps, decimal precision, source business rules, and supplier creation-time existence. It classifies each physical row exactly once:

* ACCEPTED: one valid canonical event for each (source_system, event_id), earliest arrival wins.
* DUPLICATE: same typed business content, different physical identity or arrival; canonical row ID retained.
* QUARANTINED: validation failures or conflicting valid business content with the same event ID. All valid variants of a conflicting key are quarantined. Raw payload remains in Bronze, accessible through row_id.

Published objects: enterprise_silver.event_dispositions (atomic Delta table); six typed accepted views; quarantine and duplicate_events views. It recomputes the whole dataset from one logical Bronze snapshot, with a single writer and no Bronze writes during execution. This intentionally favors a verifiable baseline over incremental complexity. No row-level history of rule revisions or CDC effective intervals yet. Subsequent gates implement child references, relationship/cardinality and shipment/invoice lifecycles, SCD2, incremental processing, and receipt-time point-in-time joins. A valid late arrival is not a defect. JSON scalar lexical type validation uses Spark string-map parsing; numeric strings matching the declared grammar are accepted.

For the original 10k order / 125 supplier / seed 42 snapshot, independent generator reference totals are 64,213 input; 64,070 accepted; 86 duplicate; 57 quarantine. These are test expectations rather than hardcoded pipeline rules. Verify live Spark/Delta outputs before claiming successful deployment. Re-run without regenerating; the persisted physical IDs, canonical IDs and disposition counts should be the same.
