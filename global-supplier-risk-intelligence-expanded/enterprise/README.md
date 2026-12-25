# Supplier Risk Intelligence — enterprise track (Phase 1)

**Start here:** [Architecture and acceptance gates](docs/architecture.md) · [Source data contracts](docs/source_contracts.md)

This is the next stage of the portfolio project, not a new finished system. The earlier `lakehouse/` prototype remains intact. Phase 1 establishes deterministic, independently testable, multi-system source feeds for the future Bronze append/replay and Silver CDC/SCD2 pipeline.

## Demo sources

- ERP: multiple lines per order, promises, quantity, unit price and currency.
- Supplier master: versioned inserts and updates with effective timestamps.
- Logistics: separate dispatch/delivery events, split shipments and out-of-order arrival.
- Quality: inspections with inspected/defective units and intentional invalid records.
- Finance: invoice issued/paid events, linked to shipment and order line.
- Reference: daily simulated FX rates.

The simulator writes arrival-month partitions in CSV and JSONL, plus an immutable manifest with row counts and SHA-256 hashes. Raw retries and business-rule violations let the next phase prove idempotence and quarantine instead of only handling clean data. Actual ERP, logistics and financial systems are not connected.

## Run locally (Python 3.10+, standard library only)

From this `enterprise/` directory:

```bash
python src/generate_sources.py --output data/demo --order-lines 10000 --suppliers 125
python -m unittest discover -s tests -v
```

For a bigger benchmark, use a fresh output directory:

```bash
python src/generate_sources.py --output data/benchmark --order-lines 100000 --suppliers 500
```

For one million lines, choose `--order-lines 1000000` and budget storage first; one order line produces several downstream events. Raw generated data should not be committed. Existing outputs are intentionally never overwritten.

## Next engineering milestone

1. Read arrival manifests, verify counts and hashes, and register batch/source lineage.
2. Bronze ingestion with append-only semantics and replay-controlled event identities.
3. Silver event deduplication, explicit quarantine reasons, SCD Type 2 supplier dimension, and incremental MERGE.
4. Gold star schema and point-in-time reports.

Each milestone must pass its documented acceptance tests before being marked complete. Azure/Snowflake services, Kafka/Event Hubs and performance SLAs remain deployment targets until verified; do not represent these simulated feeds as real external integrations.

## Measured local benchmark (2026-12-25)

Seed 42, 100,000 requested order lines, 500 suppliers. Ran successfully in a local Python environment. Independent validation recomputed each file's SHA-256 and parsed every row to verify its count.

| Source | Emitted rows |
|---|---:|
| ERP orders | 100,842 |
| Supplier change events | 600 |
| Logistics events | 217,528 |
| Quality inspections | 96,951 |
| Finance events | 202,282 |
| FX reference rates | 2,193 |
| **Total physical records** | **620,396** |

128 partition files; 127,278,335 bytes (~127 MB decimal); generator elapsed 20.437 seconds; peak process RSS 16,032 KiB (~15.7 MiB) on this local Linux environment. These numbers measure **source generation only**, not Databricks ingestion, distributed compute or an enterprise SLA. 5 source-contract tests passed using a separate 1,400-order fixture. One million order lines remains an untested scale target.
