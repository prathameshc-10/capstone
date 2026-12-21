# Databricks notebook source
# Databricks notebook source
# Cell 1: Configuration & Table Registry (Aligned with bronze_streaming & silver_streaming)

from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# ==============================================================================
# 0. CONFIGURATION & TABLE REGISTRY
# ==============================================================================
ENV = spark.conf.get("maven.env", "dev").strip().lower()
CATALOG = spark.conf.get("catalog", f"maven_{ENV}").strip()
SILVER_SCHEMA = spark.conf.get("silver_schema", "silver").strip()
GOLD_SCHEMA = spark.conf.get("gold_schema", "gold").strip()

SILVER_TABLES = {
    "order_headers": "silver_order_headers",
    "order_lines": "silver_order_lines",
    "inventory_events": "silver_inventory_events",
    "streaming_health": "silver_streaming_health",
    "quarantine_orders": "silver_quarantine_streaming_orders",
    "quarantine_inventory": "silver_quarantine_inventory_events",
}


def silver_ref(key: str) -> str:
    """Returns the fully qualified Unity Catalog Silver streaming table name."""
    return f"{CATALOG}.{SILVER_SCHEMA}.{SILVER_TABLES[key]}"


def gold_ref(table_name: str) -> str:
    """Returns the pipeline-local Gold streaming table/MV name."""
    return f"{GOLD_SCHEMA}.{table_name}"


def gold_dim_ref(dim_name: str) -> str:
    """Returns the fully qualified Unity Catalog reference to conformed Gold batch dimensions."""
    return f"{CATALOG}.{GOLD_SCHEMA}.{dim_name}"

# COMMAND ----------

# COMMAND ----------
# Cell 2: Reusable Streaming, RLS & Quarantine Helpers (M-57)

# ==============================================================================
# 1. REUSABLE LOOKUPS, REGION RESOLUTION & MONITORING HELPERS
# ==============================================================================
def load_region_store_lookups():
    """Loads deduplicated static Gold batch dimension lookups for stream-static RLS enrichment."""
    regions = (
        spark.read.table(gold_dim_ref("dim_region"))
        .select("region_id", "sales_region")
        .dropDuplicates(["region_id"])
    )
    stores = (
        spark.read.table(gold_dim_ref("dim_store"))
        .select("store_id", "region_id", "sales_region")
        .dropDuplicates(["store_id"])
    )
    return regions, stores


def resolve_sales_region(
    reg_alias: str,
    store_alias: str,
    fallback_col: Column = None,
) -> Column:
    """Resolves conformed UPPERCASE sales_region for Unity Catalog Row-Level Security."""
    candidates = [F.col(f"{reg_alias}.sales_region"), F.col(f"{store_alias}.sales_region")]
    if fallback_col is not None:
        candidates.append(F.upper(F.trim(fallback_col)))
    candidates.append(F.lit("UNKNOWN"))
    return F.coalesce(*candidates)


def calc_latency_sec(processing_col: str, event_col: str) -> Column:
    """Computes end-to-end streaming ingestion latency in seconds (A-33)."""
    return F.unix_timestamp(F.col(processing_col)) - F.unix_timestamp(F.col(event_col))


def summarize_quarantine_tables(table_keys: list) -> DataFrame:
    """Unions Silver streaming quarantine audit columns (no raw JSON payloads) into daily failure counts."""
    dfs = [
        spark.read.table(silver_ref(key)).select(
            "source_table", "quarantine_reason", "quarantined_at"
        )
        for key in table_keys
    ]
    combined = dfs[0]
    for df in dfs[1:]:
        combined = combined.unionByName(df)

    return (
        combined.withColumn("quarantine_date", F.to_date(F.col("quarantined_at")))
        .groupBy("quarantine_date", "source_table", "quarantine_reason")
        .agg(
            F.count(F.lit(1)).alias("quarantined_row_count"),
            F.min("quarantined_at").alias("first_quarantined_at"),
            F.max("quarantined_at").alias("last_quarantined_at"),
        )
    )

# COMMAND ----------

# COMMAND ----------
# Cell 3: Streaming Fact Tables — Online Orders & Order Lines (M-53, M-55, M-57)

@dp.table(
    name=gold_ref("fact_online_orders"),
    comment=(
        "Near-real-time Gold Online Orders Fact (Header Grain). Grain: 1 row per event_id/order_id. "
        "BK: order_id, event_id. SK: online_order_key = SHA-256(event_id || order_id). "
        "Keeps promotion_codes as an array to prevent revenue multiplication; resolves UPPERCASE sales_region for UC RLS."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["event_time", "sales_region"],
)
@dp.expect("valid_online_order_key", "online_order_key IS NOT NULL AND order_id IS NOT NULL")
@dp.expect("matched_order_sales_region", "sales_region <> 'UNKNOWN'")
@dp.expect("non_negative_order_amount", "order_gross_amount >= 0")
def fact_online_orders():
    orders = spark.readStream.table(silver_ref("order_headers")).alias("o")
    regions, stores = load_region_store_lookups()
    r = regions.alias("r")
    s = stores.alias("s")

    return (
        orders.join(r, F.col("o.region_id") == F.col("r.region_id"), "left")
        .join(s, F.col("o.store_id") == F.col("s.store_id"), "left")
        .select(
            F.sha2(F.concat_ws("||", F.col("o.event_id"), F.col("o.order_id")), 256).alias("online_order_key"),
            F.col("o.event_id"),
            F.col("o.order_id"),
            F.col("o.event_type"),
            F.date_format(F.col("o.event_time"), "yyyyMMdd").cast("int").alias("date_key"),
            F.to_date(F.col("o.event_time")).alias("order_date"),
            F.col("o.customer_id"),
            F.col("o.store_id"),
            F.coalesce(F.col("o.region_id"), F.col("s.region_id")).alias("region_id"),
            resolve_sales_region("r", "s", F.col("o.customer_region")).alias("sales_region"),
            F.col("o.customer_region").alias("customer_country_region"),
            F.col("o.shipping_city"),
            F.col("o.shipping_country"),
            F.col("o.shipping_method"),
            F.coalesce(F.col("o.payment_method"), F.lit("UNKNOWN")).alias("payment_method"),
            F.coalesce(F.col("o.payment_currency"), F.lit("USD")).alias("payment_currency"),
            F.coalesce(F.col("o.order_status"), F.lit("CONFIRMED")).alias("order_status"),
            F.col("o.promotion_codes"),
            F.col("o.promo_code_count"),
            F.col("o.order_total_qty"),
            F.round(F.col("o.order_gross_amount"), 2).alias("order_gross_amount"),
            F.round(F.col("o.source_order_total"), 2).alias("source_order_total"),
            F.col("o.event_time"),
            F.col("o.processing_time"),
            calc_latency_sec("o.processing_time", "o.event_time").alias("ingestion_latency_sec"),
        )
    )


@dp.table(
    name=gold_ref("fact_online_order_lines"),
    comment=(
        "Near-real-time Gold Online Order Lines Fact (Line-Item Grain). Grain: 1 row per event_id + item line. "
        "BK: composite (event_id, order_id, product_id). SK: online_order_line_key (SHA-256). "
        "Resolves conformed UPPERCASE sales_region via dim_region/dim_store for UC RLS."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["event_time", "sales_region"],
)
@dp.expect("valid_online_order_line_key", "online_order_line_key IS NOT NULL AND product_id IS NOT NULL")
@dp.expect("matched_line_sales_region", "sales_region <> 'UNKNOWN'")
def fact_online_order_lines():
    lines = spark.readStream.table(silver_ref("order_lines")).alias("l")
    regions, stores = load_region_store_lookups()
    r = regions.alias("r")
    s = stores.alias("s")

    return (
        lines.join(r, F.col("l.region_id") == F.col("r.region_id"), "left")
        .join(s, F.col("l.store_id") == F.col("s.store_id"), "left")
        .select(
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("l.event_id"),
                    F.col("l.order_id"),
                    F.col("l.product_id").cast("string"),
                    F.col("l.quantity").cast("string"),
                    F.col("l.unit_price").cast("string"),
                ),
                256,
            ).alias("online_order_line_key"),
            F.col("l.event_id"),
            F.col("l.order_id"),
            F.date_format(F.col("l.event_time"), "yyyyMMdd").cast("int").alias("date_key"),
            F.to_date(F.col("l.event_time")).alias("order_date"),
            F.col("l.customer_id"),
            F.col("l.store_id"),
            F.coalesce(F.col("l.region_id"), F.col("s.region_id")).alias("region_id"),
            resolve_sales_region("r", "s", F.col("l.customer_region")).alias("sales_region"),
            F.col("l.product_id"),
            F.col("l.quantity"),
            F.round(F.col("l.unit_price"), 2).alias("unit_price"),
            F.round(F.col("l.line_gross_amount"), 2).alias("line_gross_amount"),
            F.col("l.event_time"),
            F.col("l.processing_time"),
        )
    )

# COMMAND ----------

# COMMAND ----------
# Cell 4: Real-Time Business Summary Materialized Views (M-56, M-57)

@dp.materialized_view(
    name=gold_ref("gold_realtime_order_metrics"),
    comment=(
        "1-minute windowed operational metrics for the Real-Time Orders AI/BI dashboard. "
        "Grain: 1 row per 1-minute window + sales_region + payment_method + payment_currency. "
        "Excludes CANCELLED orders from confirmed revenue and separates currencies (USD/CAD/MXN)."
    ),
    table_properties={"quality": "gold"},
)
def gold_realtime_order_metrics():
    orders = dp.read(gold_ref("fact_online_orders"))
    is_active = F.col("order_status") != "CANCELLED"

    return (
        orders.groupBy(
            F.window(F.col("event_time"), "1 minute").alias("time_window"),
            F.col("sales_region"),
            F.col("payment_method"),
            F.col("payment_currency"),
        )
        .agg(
            F.count("order_id").alias("orders_per_minute"),
            F.sum(F.when(is_active, F.lit(1)).otherwise(F.lit(0))).alias("active_orders_per_minute"),
            F.sum(F.when(~is_active, F.lit(1)).otherwise(F.lit(0))).alias("cancelled_orders_per_minute"),
            F.countDistinct("customer_id").alias("active_customers"),
            F.sum(F.when(is_active, F.col("order_total_qty")).otherwise(F.lit(0))).alias("units_ordered"),
            F.round(
                F.sum(F.when(is_active, F.col("order_gross_amount")).otherwise(F.lit(0.0))),
                2,
            ).alias("revenue_per_minute"),
            F.round(
                F.sum(F.when(~is_active, F.col("order_gross_amount")).otherwise(F.lit(0.0))),
                2,
            ).alias("cancelled_revenue_per_minute"),
            F.max("event_time").alias("latest_event_time"),
            F.round(F.avg("ingestion_latency_sec"), 2).alias("avg_latency_sec"),
        )
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "sales_region",
            "payment_method",
            "payment_currency",
            "orders_per_minute",
            "active_orders_per_minute",
            "cancelled_orders_per_minute",
            "active_customers",
            "units_ordered",
            "revenue_per_minute",
            "cancelled_revenue_per_minute",
            "latest_event_time",
            "avg_latency_sec",
        )
    )


@dp.materialized_view(
    name=gold_ref("gold_inventory_status"),
    comment=(
        "Near-real-time store inventory health and low-stock flags from Kafka inventory stream. "
        "Grain: 1 row per store_id + product_id. Enriched with conformed UPPERCASE sales_region for UC RLS."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("matched_inventory_region", "sales_region <> 'UNKNOWN'")
def gold_inventory_status():
    inv = spark.read.table(silver_ref("inventory_events"))
    regions, stores = load_region_store_lookups()

    # Aggregate strictly at (store_id, product_id) grain first so region lookups never split rows
    agg_inv = (
        inv.groupBy("store_id", "product_id")
        .agg(
            F.max_by("stock_on_hand", "event_time").alias("current_stock_on_hand"),
            F.max_by("event_type", "event_time").alias("latest_event_type"),
            F.max_by("warehouse_code", "event_time").alias("warehouse_code"),
            F.max_by("region_id", "event_time").alias("latest_region_id"),
            F.max_by("region", "event_time").alias("latest_raw_region"),
            F.sum("quantity_change").alias("net_quantity_change"),
            F.count("event_id").alias("inventory_event_count"),
            F.max("event_time").alias("last_updated_event_time"),
        )
        .alias("a")
    )

    return (
        agg_inv.join(regions.alias("r"), F.col("a.latest_region_id") == F.col("r.region_id"), "left")
        .join(stores.alias("s"), F.col("a.store_id") == F.col("s.store_id"), "left")
        .select(
            F.col("a.store_id"),
            F.coalesce(F.col("a.latest_region_id"), F.col("s.region_id")).alias("region_id"),
            resolve_sales_region("r", "s", F.col("a.latest_raw_region")).alias("sales_region"),
            F.col("a.product_id"),
            F.col("a.warehouse_code"),
            F.col("a.latest_event_type"),
            F.col("a.current_stock_on_hand"),
            F.col("a.net_quantity_change"),
            F.col("a.inventory_event_count"),
            F.col("a.last_updated_event_time"),
            F.when(F.col("a.current_stock_on_hand").isNull(), F.lit("UNKNOWN"))
             .when(F.col("a.current_stock_on_hand") <= 0, F.lit("OUT_OF_STOCK"))
             .when(F.col("a.current_stock_on_hand") <= 10, F.lit("LOW_STOCK"))
             .otherwise(F.lit("HEALTHY"))
             .alias("stock_status"),
        )
    )

# COMMAND ----------

# COMMAND ----------
# Cell 5: Streaming Operational Health & Quarantine Monitoring (A-33, M-56)

@dp.materialized_view(
    name=gold_ref("gold_streaming_health"),
    comment=(
        "Gold operational SLA view of Kafka streaming throughput, latency, freshness lag, and quarantine rate (A-33). "
        "Grain: 1 row per env + stream_name."
    ),
    table_properties={"quality": "gold"},
)
def gold_streaming_health():
    return (
        spark.read.table(silver_ref("streaming_health"))
        .withColumn(
            "health_status",
            F.when(F.col("silver_valid_events") == 0, F.lit("NO_EVENTS"))
             .when(F.col("quarantine_rate_pct") > 10.0, F.lit("DEGRADED_HIGH_QUARANTINE"))
             .when(F.col("freshness_lag_min") > 15.0, F.lit("DEGRADED_STALE_STREAM"))
             .otherwise(F.lit("HEALTHY")),
        )
    )


@dp.materialized_view(
    name=gold_ref("gold_streaming_data_quality_summary"),
    comment=(
        "Aggregated quarantine failure counts across Silver Kafka streaming pipelines (no raw JSON payloads). "
        "Grain: 1 row per quarantine_date + source_table + quarantine_reason."
    ),
    table_properties={"quality": "gold"},
)
def gold_streaming_data_quality_summary():
    return summarize_quarantine_tables([
        "quarantine_orders",
        "quarantine_inventory",
    ])