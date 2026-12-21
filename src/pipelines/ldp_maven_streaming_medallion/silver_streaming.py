# Databricks notebook source
# Cell 1: Configuration & Bronze Table Registry

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, ArrayType
)

# ==============================================================================
# 0. CONFIGURATION & BRONZE TABLE MAPPING (MATCHES bronze_streaming.py - M-133)
# ==============================================================================
ENV = spark.conf.get("maven.env", "dev").strip().lower()
CATALOG = spark.conf.get("catalog", f"maven_{ENV}").strip()
BRONZE_SCHEMA = spark.conf.get("bronze_schema", "bronze").strip()
SILVER_SCHEMA = spark.conf.get("silver_schema", "silver").strip()

BRONZE_TABLES = {
    "online_orders": "brz_kafka_online_orders",
    "inventory_events": "brz_kafka_inventory",
}

WATERMARK_TOLERANCE = "10 minutes"  # Documented late-event tolerance (A-32)
VALID_ORDER_STATUSES = ("CONFIRMED", "SHIPPED", "CANCELLED")
VALID_PAYMENT_METHODS = ("CREDIT_CARD", "DEBIT_CARD", "APPLE_PAY", "PAYPAL", "UPI")
VALID_CURRENCIES = ("USD", "CAD", "MXN")
VALID_INVENTORY_TYPES = ("RESTOCK", "SALE_DEDUCTION", "DAMAGED_WRITEOFF", "AUDIT_ADJUSTMENT")


def bronze_ref(key: str) -> str:
    """Returns the fully qualified Unity Catalog Bronze table name."""
    return f"{CATALOG}.{BRONZE_SCHEMA}.{BRONZE_TABLES[key]}"

# COMMAND ----------

# Cell 2: Versioned Explicit JSON Schemas & Schema Registry (M-126)

# ==============================================================================
# 1. VERSIONED EXPLICIT JSON SCHEMAS + schema_of_json DERIVATION (M-126)
# ==============================================================================
SAMPLE_ORDER_JSON = (
    '{"event_id":"EVT-ORD-1001","event_type":"order_created","order_id":"ORD-1001",'
    '"event_time":"2026-12-04T06:00:00+00:00",'
    '"customer":{"id":101,"region":"USA"},'
    '"shipping":{"city":"Bellingham","country":"USA","method":"EXPRESS"},'
    '"store_id":2,"region_id":78,'
    '"items":[{"product_id":10,"quantity":2,"unit_price":2.85,"line_total":5.70},'
    '{"product_id":20,"quantity":1,"unit_price":1.50,"line_total":1.50}],'
    '"promotion_groups":[["WELCOME10"],["FESTIVE","LOYALTY"]],'
    '"payment":{"method":"CREDIT_CARD","currency":"USD"},'
    '"order_status":"CONFIRMED","order_total":7.20}'
)

ONLINE_ORDER_SCHEMA_V1 = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("customer", StructType([
        StructField("id", IntegerType(), True),
        StructField("region", StringType(), True),
    ]), True),
    StructField("shipping", StructType([
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("method", StringType(), True),
    ]), True),
    StructField("store_id", IntegerType(), True),
    StructField("region_id", IntegerType(), True),
    StructField("items", ArrayType(StructType([
        StructField("product_id", IntegerType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("qty", IntegerType(), True),         # Backward-compatible alias
        StructField("unit_price", DoubleType(), True),
        StructField("line_total", DoubleType(), True),
    ])), True),
    StructField("promotion_groups", ArrayType(ArrayType(StringType())), True),
    StructField("payment", StructType([
        StructField("method", StringType(), True),
        StructField("currency", StringType(), True),
    ]), True),
    StructField("order_status", StringType(), True),
    StructField("order_total", DoubleType(), True),
])

INVENTORY_EVENT_SCHEMA_V1 = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("store_id", IntegerType(), True),
    StructField("region_id", IntegerType(), True),
    StructField("region", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity_delta", IntegerType(), True),
    StructField("quantity_change", IntegerType(), True),  # Backward-compatible alias
    StructField("stock_on_hand", IntegerType(), True),
    StructField("warehouse_code", StringType(), True),
])


# Materialized View documenting Function #1: schema_of_json (M-126)
@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.silver_json_schema_registry",
    comment="Auditable candidate schema derived via schema_of_json for online_orders (M-126).",
    table_properties={"quality": "silver"},
)
def silver_json_schema_registry():
    return spark.range(1).select(
        F.lit("online_orders").alias("dataset_name"),
        F.lit("v1").alias("schema_version"),
        F.schema_of_json(F.lit(SAMPLE_ORDER_JSON)).alias("derived_candidate_schema"),
        F.lit(ONLINE_ORDER_SCHEMA_V1.simpleString()).alias("production_explicit_schema"),
        F.current_timestamp().alias("registered_at"),
    )

# COMMAND ----------

# Cell 3: Reusable Streaming, JSON & Quarantine Builders (M-28, M-29, A-32, A-40, M-127)

# ==============================================================================
# 2. REUSABLE STREAMING, JSON PARSING & QUARANTINE BUILDERS
# ==============================================================================
JSON_CORRUPT_OPTS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}
JSON_SYNTAX_PROBE_SCHEMA = StructType([
    StructField("__syntax_probe", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])


def detect_col(df: DataFrame, candidates: tuple, fallback: str) -> str:
    """Finds the first matching column name present in the Bronze DataFrame."""
    for name in candidates:
        if name in df.columns:
            return name
    return fallback


def parse_kafka_json_stream(
    bronze_key: str,
    schema: StructType,
    diag_paths: dict,
) -> DataFrame:
    """
    Reads a Kafka Bronze stream, extracts lightweight diagnostic fields via get_json_object (M-127),
    parses the full JSON payload via from_json (M-127), distinguishes malformed JSON syntax from
    schema type mismatches via _corrupt_record, and separates event_timestamp vs processing_time (M-29).
    Uses ANSI-safe try_to_timestamp so invalid timestamps route to quarantine instead of failing the stream.
    """
    df = spark.readStream.table(bronze_ref(bronze_key))
    raw_col = detect_col(df, ("raw_json_value", "raw_payload", "payload", "value"), "value")
    ingest_col = detect_col(df, ("_ingested_at", "_ingestion_timestamp", "kafka_timestamp"), "_ingested_at")

    raw_str = F.col(raw_col).cast("string")
    processing_ts = F.col(ingest_col) if ingest_col in df.columns else F.current_timestamp()
    schema_with_corrupt = StructType(
        list(schema.fields) + [StructField("_corrupt_record", StringType(), True)]
    )

    for col_name, json_path in diag_paths.items():
        df = df.withColumn(col_name, F.get_json_object(raw_str, json_path))

    syntax_corrupt = F.from_json(raw_str, JSON_SYNTAX_PROBE_SCHEMA, JSON_CORRUPT_OPTS).getField("_corrupt_record")
    schema_corrupt = F.from_json(raw_str, schema_with_corrupt, JSON_CORRUPT_OPTS).getField("_corrupt_record")

    return (
        df.withColumn("_is_malformed_json", raw_str.isNull() | (F.trim(raw_str) == "") | syntax_corrupt.isNotNull())
          .withColumn("_is_type_mismatch", (~F.col("_is_malformed_json")) & schema_corrupt.isNotNull())
          .withColumn("parsed", F.from_json(raw_str, schema, {"mode": "PERMISSIVE"}))
          .withColumn("dedup_event_id", F.coalesce(F.col("parsed.event_id"), F.col("diag_event_id")))
          .withColumn("event_timestamp", F.expr("try_to_timestamp(trim(cast(parsed.event_time AS STRING)))"))
          .withColumn("processing_time", processing_ts)
    )


def deduplicate_watermarked_stream(
    staged_view: str,
    valid_flag_col: str,
    dedup_cols: list,
    watermark_col: str = "event_timestamp",
    watermark_tolerance: str = WATERMARK_TOLERANCE,
) -> DataFrame:
    """
    Filters valid records, applies event-time watermarking (A-32), and deduplicates event IDs
    within the watermark window (M-28) so retries do not double-count business metrics.
    """
    return (
        spark.readStream.table(staged_view)
        .filter(F.col(valid_flag_col) == True)
        .withWatermark(watermark_col, watermark_tolerance)
        .dropDuplicatesWithinWatermark(dedup_cols)
    )


def build_quarantine_stream(
    staged_view: str,
    bronze_key: str,
    valid_flag_col: str,
    drop_cols: list = None,
) -> DataFrame:
    """Routes invalid streaming records to quarantine with audit metadata (M-30, M-130)."""
    df = (
        spark.readStream.table(staged_view)
        .filter(F.col(valid_flag_col) == False)
        .withColumn("quarantined_at", F.current_timestamp())
        .withColumn("source_table", F.lit(BRONZE_TABLES[bronze_key]))
    )
    if drop_cols:
        df = df.drop(*[c for c in drop_cols if c in df.columns])
    return df

# COMMAND ----------

# Cell 4: Online Orders — Staging & Validation View (All Seeded Order Garbage Modes)

# ==============================================================================
# 3. ONLINE ORDERS STAGING VIEW (get_json_object, from_json, flatten, validation)
# Catches: truncated_json, non_json_text, null_primary_keys, type_mismatch,
#          items_mode="null", and invalid_business_rules (M-30, M-129, M-130, M-131)
# ==============================================================================
@dp.temporary_view(name="v_online_orders_parsed")
def v_online_orders_parsed():
    df = parse_kafka_json_stream(
        bronze_key="online_orders",
        schema=ONLINE_ORDER_SCHEMA_V1,
        diag_paths={
            "diag_event_id": "$.event_id",
            "diag_event_type": "$.event_type",
        },
    )

    norm_status = F.upper(F.trim(F.col("parsed.order_status")))
    norm_pay_method = F.upper(F.trim(F.col("parsed.payment.method")))
    norm_currency = F.upper(F.trim(F.col("parsed.payment.currency")))

    valid_store_cond = F.col("parsed.store_id").isNotNull() & (F.col("parsed.store_id") > 0)
    valid_customer_cond = F.col("parsed.customer.id").isNotNull() & (F.col("parsed.customer.id") > 0)
    valid_region_cond = F.col("parsed.region_id").isNull() | (F.col("parsed.region_id") > 0)
    valid_status_cond = norm_status.isNull() | norm_status.isin(*VALID_ORDER_STATUSES)
    valid_payment_cond = (
        (norm_pay_method.isNull() | norm_pay_method.isin(*VALID_PAYMENT_METHODS))
        & (norm_currency.isNull() | norm_currency.isin(*VALID_CURRENCIES))
    )

    return (
        df
        # Function #5: flatten array<array<string>> -> array<string>, then deduplicate codes (M-129)
        .withColumn(
            "flattened_promo_codes",
            F.array_distinct(
                F.coalesce(F.flatten(F.col("parsed.promotion_groups")), F.array().cast("array<string>"))
            ),
        )
        # Filter to valid business-rule line items BEFORE summing so header & lines reconcile (M-30, M-131)
        .withColumn(
            "valid_items",
            F.expr(
                "filter(parsed.items, x -> "
                "x.product_id IS NOT NULL AND x.product_id > 0 "
                "AND coalesce(x.quantity, x.qty, 0) > 0 "
                "AND coalesce(x.unit_price, -1.0) >= 0)"
            ),
        )
        # Pre-explode gross order value & total qty across valid_items only (matches silver_order_lines)
        .withColumn(
            "pre_explode_gross_amount",
            F.round(
                F.coalesce(
                    F.expr(
                        "aggregate(valid_items, CAST(0.0 AS DOUBLE), "
                        "(acc, x) -> acc + round(coalesce(x.quantity, x.qty, 0) * x.unit_price, 2))"
                    ),
                    F.lit(0.0),
                ),
                2,
            ),
        )
        .withColumn(
            "pre_explode_total_qty",
            F.coalesce(
                F.expr("aggregate(valid_items, 0, (acc, x) -> acc + coalesce(x.quantity, x.qty, 0))"),
                F.lit(0),
            ),
        )
        # Null-safe validation covering all 5 kafka_producer.py garbage modes + null items edge case
        .withColumn(
            "is_valid_order",
            F.coalesce(
                (~F.col("_is_malformed_json"))
                & (~F.col("_is_type_mismatch"))
                & F.col("parsed").isNotNull()
                & F.col("parsed.event_id").isNotNull()
                & F.col("parsed.order_id").isNotNull()
                & F.col("event_timestamp").isNotNull()
                & valid_store_cond
                & valid_customer_cond
                & valid_region_cond
                & valid_status_cond
                & valid_payment_cond
                & F.col("valid_items").isNotNull()
                & (F.size(F.col("valid_items")) > 0),
                F.lit(False),
            ),
        )
        .withColumn(
            "quarantine_reason",
            F.when(F.col("_is_malformed_json"), F.lit("MALFORMED_JSON_SYNTAX"))
             .when(F.col("_is_type_mismatch"), F.lit("TYPE_MISMATCH_IN_JSON_PAYLOAD"))
             .when(
                 F.col("parsed.event_id").isNull() | F.col("parsed.order_id").isNull(),
                 F.lit("MISSING_EVENT_OR_ORDER_ID"),
             )
             .when(F.col("event_timestamp").isNull(), F.lit("INVALID_OR_NULL_EVENT_TIME"))
             .when(
                 ~valid_store_cond | ~valid_customer_cond | ~valid_region_cond,
                 F.lit("INVALID_ORDER_BUSINESS_RULES_IDS"),
             )
             .when(~valid_status_cond, F.lit("INVALID_ORDER_STATUS"))
             .when(~valid_payment_cond, F.lit("INVALID_PAYMENT_DETAILS"))
             .when(
                 F.col("parsed.items").isNull() | (F.size(F.col("parsed.items")) == 0),
                 F.lit("NULL_OR_EMPTY_ITEMS_ARRAY"),
             )
             .when(F.size(F.col("valid_items")) == 0, F.lit("INVALID_LINE_ITEM_BUSINESS_RULES"))
             .otherwise(F.lit(None)),
        )
    )

# COMMAND ----------

# Cell 5: Online Orders — Silver Headers, Lines & Quarantine Tables (M-128, M-131)

# ==============================================================================
# 4. SILVER ONLINE ORDERS (HEADERS, LINES & QUARANTINE)
# ==============================================================================
@dp.table(
    name=f"{SILVER_SCHEMA}.silver_order_headers",
    comment="Near-real-time Silver order headers (Grain: 1 row per event_id/order_id). "
            "Promo codes stored as flattened array to prevent revenue multiplication (M-129, M-131).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop(
    "valid_order_header",
    "event_id IS NOT NULL AND order_id IS NOT NULL AND event_time IS NOT NULL AND store_id > 0 AND customer_id > 0",
)
@dp.expect("positive_gross_amount", "order_gross_amount > 0")
@dp.expect(
    "header_total_reconciled",
    "source_order_total IS NULL OR ABS(order_gross_amount - source_order_total) < 0.01",
)
def silver_order_headers():
    deduped = deduplicate_watermarked_stream(
        staged_view="v_online_orders_parsed",
        valid_flag_col="is_valid_order",
        dedup_cols=["dedup_event_id"],
    )
    return deduped.select(
        F.col("parsed.event_id").alias("event_id"),
        F.col("parsed.event_type").alias("event_type"),
        F.col("parsed.order_id").alias("order_id"),
        F.col("parsed.store_id").alias("store_id"),
        F.col("parsed.region_id").alias("region_id"),
        F.col("parsed.customer.id").alias("customer_id"),
        F.col("parsed.customer.region").alias("customer_region"),
        F.col("parsed.shipping.city").alias("shipping_city"),
        F.col("parsed.shipping.country").alias("shipping_country"),
        F.col("parsed.shipping.method").alias("shipping_method"),
        F.upper(F.trim(F.col("parsed.payment.method"))).alias("payment_method"),
        F.upper(F.trim(F.col("parsed.payment.currency"))).alias("payment_currency"),
        F.upper(F.trim(F.col("parsed.order_status"))).alias("order_status"),
        F.col("flattened_promo_codes").alias("promotion_codes"),
        F.size(F.col("flattened_promo_codes")).alias("promo_code_count"),
        F.col("pre_explode_total_qty").alias("order_total_qty"),
        F.col("pre_explode_gross_amount").alias("order_gross_amount"),
        F.col("parsed.order_total").alias("source_order_total"),
        F.col("event_timestamp").alias("event_time"),
        F.col("processing_time"),
    )


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_order_lines",
    comment="Near-real-time Silver order line items (Grain: 1 row per event_id + item). "
            "Explodes valid_items via explode_outer so header and line totals reconcile with 0.00 variance (M-128, M-131).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_line_product", "product_id IS NOT NULL AND product_id > 0")
@dp.expect_or_drop("valid_line_qty", "quantity IS NOT NULL AND quantity > 0")
@dp.expect_or_drop("valid_line_price", "unit_price IS NOT NULL AND unit_price >= 0")
def silver_order_lines():
    deduped = deduplicate_watermarked_stream(
        staged_view="v_online_orders_parsed",
        valid_flag_col="is_valid_order",
        dedup_cols=["dedup_event_id"],
    )
    item_qty = F.coalesce(F.col("item.quantity"), F.col("item.qty"))
    return (
        deduped
        .withColumn("item", F.explode_outer(F.col("valid_items")))
        .select(
            F.col("parsed.event_id").alias("event_id"),
            F.col("parsed.order_id").alias("order_id"),
            F.col("parsed.store_id").alias("store_id"),
            F.col("parsed.region_id").alias("region_id"),
            F.col("parsed.customer.id").alias("customer_id"),
            F.col("parsed.customer.region").alias("customer_region"),
            F.col("item.product_id").alias("product_id"),
            item_qty.alias("quantity"),
            F.col("item.unit_price").alias("unit_price"),
            F.round(item_qty * F.col("item.unit_price"), 2).alias("line_gross_amount"),
            F.col("event_timestamp").alias("event_time"),
            F.col("processing_time"),
        )
    )


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_quarantine_streaming_orders",
    comment="Rejected/malformed Kafka online order payloads preserved with reason codes for reprocessing (M-30, M-130).",
    table_properties={"quality": "quarantine"},
)
def silver_quarantine_streaming_orders():
    return build_quarantine_stream(
        staged_view="v_online_orders_parsed",
        bronze_key="online_orders",
        valid_flag_col="is_valid_order",
        drop_cols=[
            "dedup_event_id",
            "valid_items",
            "flattened_promo_codes",
            "pre_explode_gross_amount",
            "pre_explode_total_qty",
            "_is_malformed_json",
            "_is_type_mismatch",
        ],
    )

# COMMAND ----------

# Cell 6: Inventory Events — Staging, Silver & Quarantine Tables (All Seeded Inventory Garbage Modes)

# ==============================================================================
# 5. SILVER INVENTORY / RESTOCK STREAMING EVENTS (M-28, M-29, M-30, M-31, A-32)
# Catches: truncated_json, non_json_text, null_keys, type_mismatch, invalid_event_type
# ==============================================================================
@dp.temporary_view(name="v_inventory_events_parsed")
def v_inventory_events_parsed():
    df = parse_kafka_json_stream(
        bronze_key="inventory_events",
        schema=INVENTORY_EVENT_SCHEMA_V1,
        diag_paths={"diag_event_id": "$.event_id"},
    )

    norm_inv_type = F.upper(F.trim(F.col("parsed.event_type")))
    qty_delta = F.coalesce(F.col("parsed.quantity_delta"), F.col("parsed.quantity_change"))

    valid_keys_cond = (
        F.col("parsed.event_id").isNotNull()
        & F.col("parsed.store_id").isNotNull()
        & F.col("parsed.product_id").isNotNull()
    )
    valid_ids_pos_cond = (F.col("parsed.store_id") > 0) & (F.col("parsed.product_id") > 0)
    valid_type_cond = norm_inv_type.isNotNull() & norm_inv_type.isin(*VALID_INVENTORY_TYPES)
    valid_qty_cond = qty_delta.isNotNull() & (qty_delta != 0)
    valid_stock_cond = F.col("parsed.stock_on_hand").isNull() | (F.col("parsed.stock_on_hand") >= 0)

    return (
        df.withColumn(
            "is_valid_inventory",
            F.coalesce(
                (~F.col("_is_malformed_json"))
                & (~F.col("_is_type_mismatch"))
                & F.col("parsed").isNotNull()
                & valid_keys_cond
                & F.col("event_timestamp").isNotNull()
                & valid_ids_pos_cond
                & valid_type_cond
                & valid_qty_cond
                & valid_stock_cond,
                F.lit(False),
            ),
        )
        .withColumn(
            "quarantine_reason",
            F.when(F.col("_is_malformed_json"), F.lit("MALFORMED_JSON_SYNTAX"))
             .when(F.col("_is_type_mismatch"), F.lit("TYPE_MISMATCH_IN_JSON_PAYLOAD"))
             .when(~valid_keys_cond, F.lit("MISSING_REQUIRED_INVENTORY_KEY"))
             .when(F.col("event_timestamp").isNull(), F.lit("INVALID_OR_NULL_EVENT_TIME"))
             .when(~valid_ids_pos_cond, F.lit("INVALID_NEGATIVE_STORE_OR_PRODUCT_ID"))
             .when(~valid_type_cond, F.lit("INVALID_INVENTORY_EVENT_TYPE"))
             .when(~valid_qty_cond, F.lit("INVALID_ZERO_OR_NULL_QUANTITY_DELTA"))
             .when(~valid_stock_cond, F.lit("NEGATIVE_STOCK_ON_HAND"))
             .otherwise(F.lit(None)),
        )
    )


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_inventory_events",
    comment="Deduplicated, watermarked store inventory & restock events (M-28, M-29, A-32).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop(
    "valid_inventory_event",
    "event_id IS NOT NULL AND store_id > 0 AND product_id > 0 AND event_time IS NOT NULL",
)
@dp.expect("non_zero_qty_change", "quantity_change IS NOT NULL AND quantity_change != 0")
@dp.expect("non_negative_stock", "stock_on_hand IS NULL OR stock_on_hand >= 0")
def silver_inventory_events():
    deduped = deduplicate_watermarked_stream(
        staged_view="v_inventory_events_parsed",
        valid_flag_col="is_valid_inventory",
        dedup_cols=["dedup_event_id"],
    )
    return deduped.select(
        F.col("parsed.event_id").alias("event_id"),
        F.upper(F.trim(F.col("parsed.event_type"))).alias("event_type"),
        F.col("parsed.store_id").alias("store_id"),
        F.col("parsed.region_id").alias("region_id"),
        F.col("parsed.region").alias("region"),
        F.col("parsed.product_id").alias("product_id"),
        F.coalesce(F.col("parsed.quantity_delta"), F.col("parsed.quantity_change")).alias("quantity_change"),
        F.col("parsed.stock_on_hand").alias("stock_on_hand"),
        F.col("parsed.warehouse_code").alias("warehouse_code"),
        F.col("event_timestamp").alias("event_time"),
        F.col("processing_time"),
    )


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_quarantine_inventory_events",
    comment="Malformed or invalid Kafka inventory events preserved with reason codes (M-30).",
    table_properties={"quality": "quarantine"},
)
def silver_quarantine_inventory_events():
    return build_quarantine_stream(
        staged_view="v_inventory_events_parsed",
        bronze_key="inventory_events",
        valid_flag_col="is_valid_inventory",
        drop_cols=["dedup_event_id", "_is_malformed_json", "_is_type_mismatch"],
    )

# COMMAND ----------

# Cell 7: Declarative Streaming Health Materialized View (A-33)

# ==============================================================================
# 6. STREAMING HEALTH METRICS MATERIALIZED VIEW (A-33)
# Exposes throughput, avg/p95 latency, freshness lag, recent event time & quarantine %
# ==============================================================================
@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.silver_streaming_health",
    comment="Declarative streaming health metrics for online_orders and inventory_events (A-33).",
    table_properties={"quality": "silver"},
)
def silver_streaming_health():
    def build_stream_metrics(stream_name: str, bronze_key: str, valid_tbl: str, quar_tbl: str):
        brz = spark.read.table(bronze_ref(bronze_key)).agg(
            F.count("*").alias("bronze_total_events")
        )
        quar = dp.read(f"{SILVER_SCHEMA}.{quar_tbl}").agg(
            F.count("*").alias("quarantined_events")
        )
        slv = (
            dp.read(f"{SILVER_SCHEMA}.{valid_tbl}")
            .withColumn("latency_sec", F.unix_timestamp("processing_time") - F.unix_timestamp("event_time"))
            .agg(
                F.count("*").alias("silver_valid_events"),
                F.round(
                    F.sum(
                        F.when(
                            F.col("processing_time") >= F.expr("current_timestamp() - INTERVAL 15 MINUTES"),
                            1,
                        ).otherwise(0)
                    ) / F.lit(15.0),
                    2,
                ).alias("events_per_min_last_15m"),
                F.round(F.avg("latency_sec"), 2).alias("avg_latency_sec"),
                F.round(F.expr("percentile_approx(latency_sec, 0.95)"), 2).alias("p95_latency_sec"),
                F.max("event_time").alias("latest_event_time"),
                F.max("processing_time").alias("latest_processing_time"),
            )
        )

        return (
            brz.crossJoin(slv).crossJoin(quar)
            .select(
                F.lit(ENV).alias("env"),
                F.lit(stream_name).alias("stream_name"),
                "bronze_total_events",
                "silver_valid_events",
                F.greatest(
                    F.lit(0),
                    F.col("bronze_total_events") - F.col("silver_valid_events") - F.col("quarantined_events"),
                ).alias("deduped_or_dropped_events"),
                "quarantined_events",
                F.when(
                    F.col("bronze_total_events") > 0,
                    F.round((F.col("quarantined_events") / F.col("bronze_total_events")) * 100.0, 2),
                ).otherwise(F.lit(0.0)).alias("quarantine_rate_pct"),
                "events_per_min_last_15m",
                "avg_latency_sec",
                "p95_latency_sec",
                "latest_event_time",
                "latest_processing_time",
                F.round(
                    (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("latest_event_time")) / 60.0,
                    2,
                ).alias("freshness_lag_min"),
                F.current_timestamp().alias("evaluated_at"),
            )
        )

    orders_health = build_stream_metrics(
        "online_orders", "online_orders", "silver_order_headers", "silver_quarantine_streaming_orders"
    )
    inventory_health = build_stream_metrics(
        "inventory_events", "inventory_events", "silver_inventory_events", "silver_quarantine_inventory_events"
    )
    return orders_health.unionByName(inventory_health)
