# Databricks notebook source
# MAGIC %md
# MAGIC # 02 / Silver data quality gate
# MAGIC One disposition for every physical Bronze record. Typed canonical events, duplicates and quarantined rows share an atomic Delta publication.
# MAGIC This is a full-history reconciliation gate for one logical synthetic dataset, not yet CDC/SCD2 or an incremental streaming consumer.

# COMMAND ----------
import re

RULE_VERSION = "1.0"
BASE = {"event_id": "string", "event_at": "timestamp", "arrived_at": "timestamp"}
SOURCES = {
    "erp_orders": {"order_line_id": "string", "order_id": "string", "supplier_id": "string",
                   "product_id": "string", "facility_id": "string", "quantity": "int",
                   "unit_price": "decimal(18,2)", "currency": "string", "promised_at": "timestamp"},
    "supplier_cdc": {"supplier_id": "string", "supplier_version": "int", "operation": "string",
                     "supplier_name": "string", "country_code": "string", "region": "string",
                     "category": "string", "payment_terms_days": "int", "exposure_index": "decimal(5,4)", "active": "boolean"},
    "logistics_events": {"shipment_id": "string", "order_line_id": "string", "carrier_id": "string",
                         "event_type": "string", "quantity": "int"},
    "quality_inspections": {"inspection_id": "string", "shipment_id": "string", "order_line_id": "string",
                            "inspected_units": "int", "defective_units": "int"},
    "finance_events": {"invoice_id": "string", "shipment_id": "string", "order_line_id": "string",
                       "event_type": "string", "amount": "decimal(18,2)", "currency": "string"},
    "fx_rates": {"rate_date": "date", "currency": "string", "usd_per_unit": "decimal(18,6)"},
}
FIELDS = dict(BASE)
for spec in SOURCES.values():
    for key, dtype in spec.items():
        if key in FIELDS and FIELDS[key] != dtype:
            raise ValueError("Conflicting shared field type")
        FIELDS[key] = dtype
CSV = {"erp_orders", "quality_inspections", "fx_rates"}

# COMMAND ----------
def build_dispositions(raw):
    from pyspark.sql import functions as F, Window

    def source_is(source):
        return F.col("source_system") == source
    def add_reason(condition, reason):
        return F.when(F.coalesce(condition, F.lit(False)), F.lit(reason))
    def reasons(*conditions):
        return F.filter(F.array(*conditions), lambda item: item.isNotNull())
    def typed(field, dtype):
        value = F.col("_" + field)
        if dtype == "string":
            return F.when(F.length(F.trim(value)) > 0, value)
        if dtype == "int":
            pattern = r"^-?[0-9]+$"
        elif dtype == "boolean":
            pattern = r"^(true|false)$"
        elif dtype == "timestamp":
            pattern = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"
        elif dtype == "date":
            pattern = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
        else:
            scale = int(dtype.split(",")[1].rstrip(")"))
            pattern = r"^-?[0-9]+(\.[0-9]{1," + str(scale) + r"})?$"
        return F.when(value.rlike(pattern), F.expr(f"try_cast(`_{field}` AS {dtype})"))

    # The v1 synthetic CSV contract uses unquoted scalar fields only. Reject quote
    # characters and incorrect arity; do not silently truncate or infer a schema.
    parts = F.split("payload", ",", -1)
    jmap = F.from_json("payload", "MAP<STRING,STRING>")
    df = raw.withColumn("_parts", parts).withColumn("_json", jmap)
    structure = F.lit(False)
    for source, spec in SOURCES.items():
        keys = list(BASE) + list(spec)
        if source in CSV:
            ok = ((F.col("source_format") == "csv") &
                  (F.col("structural_status") == "CSV_HEADER_VALIDATED") &
                  (F.size("_parts") == len(keys)) & ~F.col("payload").contains('"'))
        else:
            ok = ((F.col("source_format") == "jsonl") &
                  (F.col("structural_status") == "JSON_KEYS_VALIDATED") &
                  (F.array_sort(F.map_keys("_json")) == F.array_sort(F.array(*[F.lit(k) for k in keys]))))
        structure = structure | (source_is(source) & F.coalesce(ok, F.lit(False)))
    strings = []
    for field in FIELDS:
        col = F.lit(None).cast("string")
        for source, spec in SOURCES.items():
            keys = list(BASE) + list(spec)
            if field not in keys:
                continue
            value = (F.expr(f"get(_parts, {keys.index(field)})") if source in CSV
                     else F.col("_json").getItem(field))
            col = F.when(source_is(source), value).otherwise(col)
        strings.append(col.alias("_" + field))
    df = df.select("*", structure.alias("_structure_ok"), *strings)
    df = df.select("*", *[typed(f, t).alias(f) for f, t in FIELDS.items()])
    checks = [
        add_reason(~F.col("_structure_ok"), "INVALID_STRUCTURE"),
        add_reason(~F.col("schema_version").eqNullSafe("1.0"), "UNSUPPORTED_SCHEMA_VERSION"),
        add_reason(F.col("arrived_at") < F.col("event_at"), "ARRIVAL_BEFORE_EVENT"),
        add_reason(F.date_format("arrived_at", "yyyy-MM") != F.col("arrival_month"), "ARRIVAL_PARTITION_MISMATCH"),
    ]
    for field in FIELDS:
        applicable = list(SOURCES) if field in BASE else [s for s, spec in SOURCES.items() if field in spec]
        checks.append(add_reason(F.col("source_system").isin(applicable) & F.col(field).isNull(),
                                 "MISSING_OR_INVALID_" + field.upper()))
    checks += [
        add_reason(F.col("source_system").isin("erp_orders", "logistics_events") & (F.col("quantity") <= 0), "NONPOSITIVE_QUANTITY"),
        add_reason(source_is("erp_orders") & (F.col("unit_price") <= 0), "NONPOSITIVE_UNIT_PRICE"),
        add_reason(source_is("erp_orders") & (F.col("promised_at") <= F.col("event_at")), "INVALID_PROMISED_DATE"),
        add_reason(F.col("source_system").isin("erp_orders", "finance_events", "fx_rates") & ~F.col("currency").isin("USD", "EUR", "INR"), "UNSUPPORTED_CURRENCY"),
        add_reason(source_is("supplier_cdc") & ((F.col("supplier_version") < 1) | (F.col("payment_terms_days") <= 0)), "INVALID_SUPPLIER_VERSION_OR_TERMS"),
        add_reason(source_is("supplier_cdc") & (~F.col("operation").isin("I", "U") | ((F.col("supplier_version") == 1) & (F.col("operation") != "I")) | ((F.col("supplier_version") > 1) & (F.col("operation") != "U"))), "INVALID_CDC_OPERATION"),
        add_reason(source_is("supplier_cdc") & ~F.col("exposure_index").between(0, 1), "INVALID_EXPOSURE_INDEX"),
        add_reason(source_is("logistics_events") & ~F.col("event_type").isin("DISPATCHED", "DELIVERED"), "INVALID_LOGISTICS_EVENT_TYPE"),
        add_reason(source_is("quality_inspections") & ((F.col("inspected_units") <= 0) | (F.col("defective_units") < 0) | (F.col("defective_units") > F.col("inspected_units"))), "INVALID_INSPECTION_COUNTS"),
        add_reason(source_is("finance_events") & ~F.col("event_type").isin("ISSUED", "PAID"), "INVALID_FINANCE_EVENT_TYPE"),
        add_reason(source_is("finance_events") & (F.col("amount") <= 0), "NONPOSITIVE_INVOICE_AMOUNT"),
        add_reason(source_is("fx_rates") & ((F.col("usd_per_unit") <= 0) | (F.col("rate_date") != F.to_date("event_at"))), "INVALID_FX_RATE"),
    ]
    df = df.withColumn("dq_reasons", reasons(*checks))
    # Fingerprint business content, excluding arrival and ingestion metadata.
    business = F.to_json(F.struct(*[F.col(f) for f in FIELDS if f != "arrived_at"]),
                         {"ignoreNullFields": "false"})
    df = df.withColumn("business_hash", F.sha2(business, 256))
    valid = F.size("dq_reasons") == 0
    key = Window.partitionBy("source_system", "event_id")
    df = (df.withColumn("_min_hash", F.min(F.when(valid, F.col("business_hash"))).over(key))
          .withColumn("_max_hash", F.max(F.when(valid, F.col("business_hash"))).over(key))
          .withColumn("dq_reasons", F.when(valid & (F.col("_min_hash") != F.col("_max_hash")),
                        F.array(F.lit("CONFLICTING_EVENT_ID"))).otherwise(F.col("dq_reasons"))))
    # A known supplier must have a valid creation event at or before order business time.
    # Supplier update sequencing and all other cross-source checks belong to the next gate.
    suppliers = (df.filter(source_is("supplier_cdc") & (F.size("dq_reasons") == 0) &
                           (F.col("operation") == "I"))
                 .groupBy("supplier_id").agg(F.min("event_at").alias("_supplier_created_at"))
                 .withColumnRenamed("supplier_id", "_known_supplier"))
    df = df.join(suppliers, df.supplier_id == suppliers._known_supplier, "left")
    df = df.withColumn("dq_reasons", F.concat("dq_reasons", reasons(
        add_reason(source_is("erp_orders") & F.col("supplier_id").isNotNull() &
                   (F.col("_supplier_created_at").isNull() | (F.col("event_at") < F.col("_supplier_created_at"))),
                   "UNKNOWN_SUPPLIER_AT_EVENT_TIME"))))
    valid = F.size("dq_reasons") == 0
    order = key.orderBy(F.when(valid, 0).otherwise(1), F.col("arrived_at").asc_nulls_last(), "row_id")
    df = (df.withColumn("_rank", F.row_number().over(order))
          .withColumn("disposition", F.when(~valid, "QUARANTINED").when(F.col("_rank") == 1, "ACCEPTED").otherwise("DUPLICATE")))
    # Stable canonical identity for accepted/duplicate records, null for invalid records.
    canonical = F.first("row_id").over(order.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))
    df = df.withColumn("canonical_row_id", F.when(valid, canonical))
    df = df.withColumn("dq_reasons", F.when(F.col("disposition") == "DUPLICATE",
                      F.array(F.lit("IDENTICAL_EVENT_RETRY"))).otherwise(F.col("dq_reasons")))
    lineage = ["row_id", "file_id", "source_system", "source_path", "source_file_sha256", "arrival_month",
               "source_format", "row_ordinal", "payload_sha256", "structural_status", "schema_version",
               "first_snapshot_id", "ingestion_run_id", "ingested_at"]
    return df.select(*lineage, *FIELDS, "business_hash", "canonical_row_id", "disposition", "dq_reasons",
                     F.lit(RULE_VERSION).alias("rule_version"))

# COMMAND ----------
def run(spark, dbutils):
    from pyspark.sql import functions as F
    dbutils.widgets.text("catalog", "workspace")
    catalog = dbutils.widgets.get("catalog")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    bronze = f"{catalog}.enterprise_bronze.raw_events"
    schema = f"{catalog}.enterprise_silver"
    target = f"{schema}.event_dispositions"
    raw = spark.table(bronze)
    counts = raw.agg(F.count("*").alias("n"), F.countDistinct("row_id").alias("u"),
                     F.countDistinct("first_snapshot_id").alias("snapshots")).first()
    if counts.n == 0 or counts.n != counts.u or counts.snapshots != 1:
        raise ValueError("Expected one nonempty logical snapshot with unique Bronze physical IDs")
    df = build_dispositions(raw)
    totals = df.agg(F.count("*").alias("n"), F.countDistinct("row_id").alias("u"),
                    F.countDistinct(F.when(F.col("disposition") == "ACCEPTED",
                                           F.struct("source_system", "event_id"))).alias("unique_accepted"),
                    F.count(F.when(F.col("disposition") == "ACCEPTED", 1)).alias("accepted")).first()
    if totals.n != counts.n or totals.u != counts.n or totals.unique_accepted != totals.accepted:
        raise ValueError("Silver pre-publication reconciliation failed")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    # One Delta table makes all three dispositions visible atomically. This is a
    # deterministic full recomputation, with one writer and no concurrent Bronze changes.
    df.write.format("delta").mode("overwrite").saveAsTable(target)
    saved = spark.table(target)
    report = saved.groupBy("source_system", "disposition").count().orderBy("source_system", "disposition")
    rows = report.collect()
    total = sum(r["count"] for r in rows)
    persisted_unique = saved.select("row_id").distinct().count()
    if total != counts.n or persisted_unique != counts.n:
        raise ValueError("Persisted Silver reconciliation failed")
    for source, spec in SOURCES.items():
        columns = ", ".join([*BASE.keys(), *spec.keys(), "row_id", "business_hash"])
        spark.sql(f"""CREATE OR REPLACE VIEW {schema}.{source} AS
            SELECT {columns} FROM {target} WHERE source_system = '{source}' AND disposition = 'ACCEPTED'""")
    spark.sql(f"""CREATE OR REPLACE VIEW {schema}.quarantine AS
        SELECT * FROM {target} WHERE disposition = 'QUARANTINED'""")
    spark.sql(f"""CREATE OR REPLACE VIEW {schema}.duplicate_events AS
        SELECT * FROM {target} WHERE disposition = 'DUPLICATE'""")
    status_counts = {label: sum(r["count"] for r in rows if r["disposition"] == label)
                     for label in ("ACCEPTED", "DUPLICATE", "QUARANTINED")}
    print(f"Silver complete | physical {total:,} | accepted {status_counts['ACCEPTED']:,} | duplicates {status_counts['DUPLICATE']:,} | quarantined {status_counts['QUARANTINED']:,}")
    display(report)
    display(saved.filter(F.col("disposition") != "ACCEPTED")
            .select("source_system", "disposition", F.explode("dq_reasons").alias("reason"))
            .groupBy("source_system", "disposition", "reason").count().orderBy("source_system", "reason"))

# COMMAND ----------
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
