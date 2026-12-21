"""Pure Python and PySpark transformation helpers mirroring maven-market-lakehouse notebooks.

Zero Databricks Runtime (`dbutils`, `pyspark.pipelines`), ADLS, Key Vault, MongoDB, or Kafka
dependencies. All PySpark helpers operate strictly on in-memory DataFrames so local tests run
without `winutils.exe` / `HADOOP_HOME` on Windows.
"""

from __future__ import annotations
from pyspark.sql import Row, functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

import random
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable, Optional, Sequence

# ==============================================================================
# SHARED CONSTANTS (MATCHING src/ NOTEBOOKS)
# ==============================================================================
VALID_ORDER_STATUSES = ("CONFIRMED", "SHIPPED", "CANCELLED")
VALID_PAYMENT_METHODS = ("CREDIT_CARD", "DEBIT_CARD", "APPLE_PAY", "PAYPAL", "UPI")
VALID_CURRENCIES = ("USD", "CAD", "MXN")
VALID_INVENTORY_TYPES = (
    "RESTOCK",
    "SALE_DEDUCTION",
    "DAMAGED_WRITEOFF",
    "AUDIT_ADJUSTMENT",
)
VALID_AMENDMENT_TYPES = (
    "CANCEL_ORDER",
    "QTY_UPDATE",
    "ADD_ITEM",
    "APPLY_PROMO",
    "PRICE_ADJUSTMENT",
)
VALID_AMENDMENT_STATUSES = ("APPROVED", "PENDING", "REJECTED")
COUNTRY_CURRENCY = {"USA": "USD", "Canada": "CAD", "Mexico": "MXN"}

GROSS_RECON_TOLERANCE = 0.05
QTY_RECON_TOLERANCE = 0.0
ORDER_VARIANCE_THRESHOLD = 0.01
FINANCIAL_ROLLUP_TOLERANCE = 0.05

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

PROMO_CATALOG = [
    ("PROMO_001", "WELCOME10", "New Customer Welcome 10%", "PERCENTAGE", 10.0, 20.0, "ALL", "2024-01-01", "2026-12-31", True),
    ("PROMO_002", "FESTIVE", "Festive Season Special", "PERCENTAGE", 15.0, 50.0, "ALL", "2024-10-01", "2026-12-31", True),
    ("PROMO_003", "LOYALTY", "Gold & Silver Member Reward", "PERCENTAGE", 12.0, 30.0, "ALL", "2024-01-01", "2026-12-31", True),
    ("PROMO_004", "SUMMER15", "Summer Fresh Savings", "PERCENTAGE", 15.0, 40.0, "USA", "2024-05-01", "2026-08-31", True),
    ("PROMO_005", "BOGO50", "Buy One Get One 50% Off", "BOGO", 25.0, 15.0, "ALL", "2024-01-01", "2026-12-31", True),
    ("PROMO_006", "FLASH20", "24-Hour Flash Sale", "PERCENTAGE", 20.0, 60.0, "Canada", "2024-01-01", "2026-12-31", True),
    ("PROMO_007", "MEMBER5", "Member Flat 5% Off", "PERCENTAGE", 5.0, 10.0, "ALL", "2024-01-01", "2026-12-31", True),
    ("PROMO_008", "HOLIDAY25", "Holiday Mega Discount", "PERCENTAGE", 25.0, 100.0, "ALL", "2024-11-15", "2026-12-31", True),
    ("PROMO_009", "CLEARANCE30", "End of Season Clearance", "PERCENTAGE", 30.0, 25.0, "Mexico", "2024-01-01", "2025-12-31", False),
    ("PROMO_010", "WEEKEND12", "Weekend Basket Bonus", "PERCENTAGE", 12.0, 35.0, "ALL", "2024-01-01", "2026-12-31", True),
]

PRODUCT_TAXONOMY = [
    ("Drink", "Beverages", "Juices & Drinks", "Regular", True),
    ("Drink", "Beverages", "Soft Drinks", "Diet", False),
    ("Food", "Dairy", "Dairy Products", "Chilled", True),
    ("Food", "Baked Goods", "Bakery", "Fresh Baked", True),
    ("Food", "Snacks", "Snack Foods", "Packaged", False),
    ("Food", "Deli & Meat", "Meat & Seafood", "Fresh/Canned", True),
    ("Food", "Produce", "Fruits & Vegetables", "Fresh", True),
    ("Food", "Pantry", "Grocery Staples", "Dry Goods", False),
    ("Non-Consumable", "Health & Hygiene", "Personal Care", "Standard", False),
    ("Non-Consumable", "Household", "Cleaning & Supplies", "Standard", False),
]

TXN_VALID_CONDITION = (
    "_rescued_data IS NULL "
    "AND transaction_date IS NOT NULL "
    "AND stock_date IS NOT NULL "
    "AND stock_date <= transaction_date "
    "AND product_id IS NOT NULL AND product_id > 0 "
    "AND customer_id IS NOT NULL AND customer_id > 0 "
    "AND store_id IS NOT NULL AND store_id > 0 "
    "AND quantity IS NOT NULL AND quantity > 0 "
    "AND _valid_product = TRUE "
    "AND _valid_store = TRUE "
    "AND _valid_customer = TRUE"
)

RET_VALID_CONDITION = (
    "_rescued_data IS NULL "
    "AND return_date IS NOT NULL "
    "AND product_id IS NOT NULL AND product_id > 0 "
    "AND store_id IS NOT NULL AND store_id > 0 "
    "AND quantity IS NOT NULL AND quantity > 0 "
    "AND _valid_product = TRUE "
    "AND _valid_store = TRUE"
)

AMENDMENT_VALID_CONDITION = (
    "_rescued_data IS NULL "
    "AND amendment_id IS NOT NULL "
    "AND order_id IS NOT NULL "
    "AND event_timestamp IS NOT NULL "
    "AND customer_id IS NOT NULL AND customer_id > 0 "
    "AND store_id IS NOT NULL AND store_id > 0 "
    "AND region_id IS NOT NULL AND region_id > 0 "
    "AND amendment_type IN ('CANCEL_ORDER', 'QTY_UPDATE', 'ADD_ITEM', 'APPLY_PROMO', 'PRICE_ADJUSTMENT') "
    "AND status IN ('APPROVED', 'PENDING', 'REJECTED') "
    "AND currency IN ('USD', 'CAD', 'MXN') "
    "AND _has_valid_amended_items = TRUE"
)

FAIL_EXPECTATIONS = (
    "valid_region_id",
    "valid_store_id",
    "valid_calendar_date",
    "valid_promotion_id",
    "valid_product_family",
)

DROP_EXPECTATIONS = (
    "valid_region_fk",
    "valid_transaction_record",
    "valid_return_record",
    "valid_customer_pk",
    "valid_product_pk",
    "valid_amendment_json",
    "valid_order_header",
    "valid_line_product",
    "valid_line_qty",
    "valid_line_price",
    "valid_inventory_event",
)


# ==============================================================================
# 1. STREAMING SILVER HELPERS (mirrors silver_streaming.ipynb)
# ==============================================================================
def get_online_order_schema_v1():
    """Returns versioned explicit StructType for Kafka online_orders payloads."""
    from pyspark.sql.types import (
        ArrayType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    return StructType([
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
            StructField("qty", IntegerType(), True),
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


def get_inventory_event_schema_v1():
    """Returns versioned explicit StructType for Kafka inventory_events payloads."""
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    return StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("store_id", IntegerType(), True),
        StructField("region_id", IntegerType(), True),
        StructField("region", StringType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("quantity_delta", IntegerType(), True),
        StructField("quantity_change", IntegerType(), True),
        StructField("stock_on_hand", IntegerType(), True),
        StructField("warehouse_code", StringType(), True),
    ])


def detect_col(df, candidates: Sequence[str], fallback: str) -> str:
    """Returns the first matching column name present in df, else fallback."""
    for name in candidates:
        if name in df.columns:
            return name
    return fallback


def derive_order_json_schema(spark, sample_json: str = SAMPLE_ORDER_JSON) -> str:
    """Derives the candidate Spark DDL schema string using schema_of_json."""
    from pyspark.sql import functions as F

    return (
        spark.range(1)
        .select(F.schema_of_json(F.lit(sample_json)).alias("derived_schema"))
        .collect()[0]["derived_schema"]
    )


def _parse_kafka_json_df(df, schema, diag_paths: dict[str, str]):
    """Batch-friendly mirror of parse_kafka_json_stream (get_json_object, from_json, try_to_timestamp)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    raw_col = detect_col(df, ("raw_json_value", "raw_payload", "payload", "value"), "value")
    ingest_col = detect_col(
        df, ("_ingested_at", "_ingestion_timestamp", "kafka_timestamp"), "_ingested_at"
    )
    raw_str = F.col(raw_col).cast("string")
    processing_ts = F.col(ingest_col) if ingest_col in df.columns else F.current_timestamp()

    corrupt_opts = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}
    syntax_probe_schema = StructType([StructField("_corrupt_record", StringType(), True)])
    schema_with_corrupt = StructType(
        list(schema.fields) + [StructField("_corrupt_record", StringType(), True)]
    )

    for col_name, json_path in diag_paths.items():
        df = df.withColumn(col_name, F.get_json_object(raw_str, json_path))

    syntax_corrupt = F.from_json(raw_str, syntax_probe_schema, corrupt_opts).getField("_corrupt_record")
    schema_corrupt = F.from_json(raw_str, schema_with_corrupt, corrupt_opts).getField("_corrupt_record")

    return (
        df.withColumn(
            "_is_malformed_json",
            raw_str.isNull() | (F.trim(raw_str) == "") | syntax_corrupt.isNotNull(),
        )
        .withColumn(
            "_is_type_mismatch",
            (~F.col("_is_malformed_json")) & schema_corrupt.isNotNull(),
        )
        .withColumn("parsed", F.from_json(raw_str, schema, {"mode": "PERMISSIVE"}))
        .withColumn("dedup_event_id", F.coalesce(F.col("parsed.event_id"), F.col("diag_event_id")))
        .withColumn(
            "event_timestamp",
            F.expr("try_to_timestamp(trim(cast(parsed.event_time AS STRING)))"),
        )
        .withColumn("processing_time", processing_ts)
    )

def stage_online_orders(df):
    """Mirrors v_online_orders_parsed from silver_streaming.ipynb."""
    from pyspark.sql import functions as F

    parsed = _parse_kafka_json_df(
        df,
        schema=get_online_order_schema_v1(),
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
        parsed.withColumn(
            "flattened_promo_codes",
            F.array_distinct(
                F.coalesce(
                    F.flatten(F.col("parsed.promotion_groups")),
                    F.array().cast("array<string>"),
                )
            ),
        )
        .withColumn(
            "valid_items",
            F.expr(
                "filter(parsed.items, x -> "
                "x.product_id IS NOT NULL AND x.product_id > 0 "
                "AND coalesce(x.quantity, x.qty, 0) > 0 "
                "AND coalesce(x.unit_price, -1.0) >= 0)"
            ),
        )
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
        .withColumn(
            "is_valid_order",
            F.coalesce(
                ~F.col("_is_malformed_json")
                & ~F.col("_is_type_mismatch")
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
            .when(
                F.col("_is_type_mismatch")
                | (F.col("parsed").isNull() & F.col("diag_event_id").isNotNull()),
                F.lit("TYPE_MISMATCH_IN_JSON_PAYLOAD"),
            )
            .when(F.col("parsed").isNull(), F.lit("MALFORMED_JSON_SYNTAX"))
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


def build_silver_order_headers(staged_df, deduplicate: bool = True):
    """Mirrors silver_order_headers from silver_streaming.ipynb (batch-testable)."""
    from pyspark.sql import functions as F

    df = staged_df.filter(F.col("is_valid_order") == True)  # noqa: E712
    if deduplicate:
        df = df.dropDuplicates(["dedup_event_id"])

    return df.select(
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


def build_silver_order_lines(
    staged_df,
    deduplicate: bool = True,
    only_valid_orders: bool = True,
    explode_source_col: str = "valid_items",
):
    """Mirrors silver_order_lines from silver_streaming.ipynb using explode_outer."""
    from pyspark.sql import functions as F

    df = staged_df.filter(F.col("is_valid_order") == True) if only_valid_orders else staged_df  # noqa: E712
    if deduplicate:
        df = df.dropDuplicates(["dedup_event_id"])

    item_qty = F.coalesce(F.col("item.quantity"), F.col("item.qty"))
    return (
        df.withColumn("item", F.explode_outer(F.col(explode_source_col)))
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


def stage_inventory_events(df):
    """Mirrors v_inventory_events_parsed from silver_streaming.ipynb."""
    from pyspark.sql import functions as F

    parsed = _parse_kafka_json_df(
        df,
        schema=get_inventory_event_schema_v1(),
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
        parsed.withColumn(
            "is_valid_inventory",
            F.coalesce(
                ~F.col("_is_malformed_json")
                & ~F.col("_is_type_mismatch")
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
            .when(
                F.col("_is_type_mismatch")
                | (F.col("parsed").isNull() & F.col("diag_event_id").isNotNull()),
                F.lit("TYPE_MISMATCH_IN_JSON_PAYLOAD"),
            )
            .when(F.col("parsed").isNull(), F.lit("MALFORMED_JSON_SYNTAX"))
            .when(~valid_keys_cond, F.lit("MISSING_REQUIRED_INVENTORY_KEY"))
            .when(F.col("event_timestamp").isNull(), F.lit("INVALID_OR_NULL_EVENT_TIME"))
            .when(~valid_ids_pos_cond, F.lit("INVALID_NEGATIVE_STORE_OR_PRODUCT_ID"))
            .when(~valid_type_cond, F.lit("INVALID_INVENTORY_EVENT_TYPE"))
            .when(~valid_qty_cond, F.lit("INVALID_ZERO_OR_NULL_QUANTITY_DELTA"))
            .when(~valid_stock_cond, F.lit("NEGATIVE_STOCK_ON_HAND"))
            .otherwise(F.lit(None)),
        )
    )


def build_silver_inventory_events(staged_df, deduplicate: bool = True):
    """Mirrors silver_inventory_events from silver_streaming.ipynb (batch-testable)."""
    from pyspark.sql import functions as F

    df = staged_df.filter(F.col("is_valid_inventory") == True)  # noqa: E712
    if deduplicate:
        df = df.dropDuplicates(["dedup_event_id"])

    return df.select(
        F.col("parsed.event_id").alias("event_id"),
        F.upper(F.trim(F.col("parsed.event_type"))).alias("event_type"),
        F.col("parsed.store_id").alias("store_id"),
        F.col("parsed.region_id").alias("region_id"),
        F.col("parsed.region").alias("region"),
        F.col("parsed.product_id").alias("product_id"),
        F.coalesce(F.col("parsed.quantity_delta"), F.col("parsed.quantity_change")).alias(
            "quantity_change"
        ),
        F.col("parsed.stock_on_hand").alias("stock_on_hand"),
        F.col("parsed.warehouse_code").alias("warehouse_code"),
        F.col("event_timestamp").alias("event_time"),
        F.col("processing_time"),
    )


def filter_quarantine_records(
    staged_df,
    source_table: str,
    valid_flag_col: str = "is_valid_order",
    drop_cols: Optional[Sequence[str]] = None,
):
    """Batch-friendly mirror of build_quarantine_stream."""
    from pyspark.sql import functions as F

    df = (
        staged_df.filter(F.col(valid_flag_col) == False)  # noqa: E712
        .withColumn("quarantined_at", F.current_timestamp())
        .withColumn("source_table", F.lit(source_table))
    )
    if drop_cols:
        df = df.drop(*[c for c in drop_cols if c in df.columns])
    return df


# ==============================================================================
# 2. BATCH SILVER HELPERS (mirrors silver_batch.ipynb)
# ==============================================================================
def standardize_string_cols(df, upper_cols: Optional[Iterable[str]] = None, trim_all: bool = True):
    """Trims string columns (excluding _-prefixed metadata), converts '' to NULL, uppercases upper_cols."""
    from pyspark.sql import functions as F

    upper_set = set(upper_cols or [])
    for col_name, dtype in df.dtypes:
        if dtype == "string" and not col_name.startswith("_"):
            expr = F.trim(F.col(col_name)) if trim_all else F.col(col_name)
            if col_name in upper_set:
                expr = F.upper(expr)
            df = df.withColumn(col_name, F.when(expr == "", F.lit(None)).otherwise(expr))
    return df


def parse_flexible_date(col_name: str):
    """ANSI-safe parser for POS CSV date formats (yyyy-MM-dd, MM/dd/yyyy, M/d/yyyy, dd-MM-yyyy)."""
    from pyspark.sql import functions as F

    c = f"trim(cast(`{col_name}` AS STRING))"
    return F.coalesce(
        F.expr(f"try_to_date({c}, 'yyyy-MM-dd')"),
        F.expr(f"try_to_date({c}, 'MM/dd/yyyy')"),
        F.expr(f"try_to_date({c}, 'M/d/yyyy')"),
        F.expr(f"try_to_date({c}, 'dd-MM-yyyy')"),
    )


def parse_flexible_timestamp(col_name: str):
    """ANSI-safe timestamp parser via try_to_timestamp(trim(cast(`col` AS STRING)))."""
    from pyspark.sql import functions as F

    return F.expr(f"try_to_timestamp(trim(cast(`{col_name}` AS STRING)))")


def cast_columns(df, type_map: dict[str, str], only_if_present: bool = False):
    """ANSI-safe casting via try_cast so malformed strings become NULL for quarantine routing."""
    from pyspark.sql import functions as F

    for col_name, target_type in type_map.items():
        if not only_if_present or col_name in df.columns:
            df = df.withColumn(col_name, F.expr(f"try_cast(`{col_name}` AS {target_type})"))
    return df


def parse_date_columns(df, date_cols: Sequence[str], only_if_present: bool = False):
    """Applies parse_flexible_date across date_cols."""
    for col_name in date_cols:
        if not only_if_present or col_name in df.columns:
            df = df.withColumn(col_name, parse_flexible_date(col_name))
    return df


def deduplicate_latest(df, key_cols: Sequence[str], order_col: str = "_ingested_at"):
    """Keeps the most recent record per business key using a Window row_number."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def add_row_hash(df, hash_col_name: str, key_cols: Sequence[str]):
    """Adds a deterministic SHA-256 hash column built from key_cols joined by '||'."""
    from pyspark.sql import functions as F

    return df.withColumn(
        hash_col_name,
        F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in key_cols]), 256),
    )


def tag_validation_status(df, valid_condition_sql: str, reason_expr, flag_col: str = "is_valid_record"):
    """Tags each row with a null-safe boolean validity flag and quarantine_reason."""
    from pyspark.sql import functions as F

    return (
        df.withColumn(flag_col, F.coalesce(F.expr(valid_condition_sql), F.lit(False)))
        .withColumn("quarantine_reason", reason_expr)
    )


def find_orphan_fk_rows(fact_df, fact_key: str, dim_df, dim_key: str):
    """Detects orphan non-null foreign keys using a left_anti join (reconciliation.ipynb pattern)."""
    from pyspark.sql import functions as F

    dim_keys = dim_df.select(F.col(dim_key).alias("_dim_pk")).distinct()
    return (
        fact_df.filter(F.col(fact_key).isNotNull())
        .join(dim_keys, F.col(fact_key) == F.col("_dim_pk"), "left_anti")
    )


def stage_pos_transactions(df, valid_products_df, valid_stores_df, valid_customers_df):
    """Mirrors v_transactions_staged from silver_batch.ipynb."""
    from pyspark.sql import functions as F

    df = standardize_string_cols(df)
    df = parse_date_columns(df, ["transaction_date", "stock_date"])
    df = cast_columns(df, {
        "product_id": "int",
        "customer_id": "int",
        "store_id": "int",
        "quantity": "int",
    })
    df = add_row_hash(
        df,
        "transaction_hash_id",
        ["transaction_date", "stock_date", "product_id", "customer_id", "store_id", "quantity"],
    )

    valid_prods = (
        valid_products_df.select("product_id").distinct().withColumn("_valid_product", F.lit(True))
    )
    valid_stores = (
        valid_stores_df.select("store_id").distinct().withColumn("_valid_store", F.lit(True))
    )
    valid_custs = (
        valid_customers_df.select("customer_id").distinct().withColumn("_valid_customer", F.lit(True))
    )

    checked = (
        df.join(valid_prods, "product_id", "left")
        .join(valid_stores, "store_id", "left")
        .join(valid_custs, "customer_id", "left")
        .withColumn("_valid_product", F.coalesce(F.col("_valid_product"), F.lit(False)))
        .withColumn("_valid_store", F.coalesce(F.col("_valid_store"), F.lit(False)))
        .withColumn("_valid_customer", F.coalesce(F.col("_valid_customer"), F.lit(False)))
    )

    reason_expr = (
        F.when(F.col("_rescued_data").isNotNull(), F.lit("MALFORMED_CSV_RESCUED_DATA"))
        .when(F.col("transaction_date").isNull(), F.lit("INVALID_OR_NULL_DATE"))
        .when(
            F.col("stock_date").isNull() | (F.col("stock_date") > F.col("transaction_date")),
            F.lit("STOCK_DATE_AFTER_TRANSACTION_DATE"),
        )
        .when(
            F.col("quantity").isNull() | (F.col("quantity") <= 0),
            F.lit("INVALID_QUANTITY_LE_ZERO"),
        )
        .when(
            F.col("customer_id").isNull() | F.col("product_id").isNull() | F.col("store_id").isNull(),
            F.lit("MISSING_REQUIRED_BUSINESS_KEY"),
        )
        .when(
            (F.col("customer_id") <= 0) | (F.col("product_id") <= 0) | (F.col("store_id") <= 0),
            F.lit("INVALID_NEGATIVE_BUSINESS_KEY"),
        )
        .when(
            ~F.col("_valid_product") | ~F.col("_valid_store") | ~F.col("_valid_customer"),
            F.lit("ORPHAN_FOREIGN_KEY"),
        )
        .otherwise(F.lit(None))
    )
    return tag_validation_status(checked, TXN_VALID_CONDITION, reason_expr)


def stage_returns(df, valid_products_df, valid_stores_df):
    """Mirrors v_returns_staged from silver_batch.ipynb."""
    from pyspark.sql import functions as F

    df = standardize_string_cols(df)
    df = parse_date_columns(df, ["return_date"])
    df = cast_columns(df, {"product_id": "int", "store_id": "int", "quantity": "int"})
    df = add_row_hash(df, "return_hash_id", ["return_date", "product_id", "store_id", "quantity"])

    valid_prods = (
        valid_products_df.select("product_id").distinct().withColumn("_valid_product", F.lit(True))
    )
    valid_stores = (
        valid_stores_df.select("store_id").distinct().withColumn("_valid_store", F.lit(True))
    )

    checked = (
        df.join(valid_prods, "product_id", "left")
        .join(valid_stores, "store_id", "left")
        .withColumn("_valid_product", F.coalesce(F.col("_valid_product"), F.lit(False)))
        .withColumn("_valid_store", F.coalesce(F.col("_valid_store"), F.lit(False)))
    )

    reason_expr = (
        F.when(F.col("_rescued_data").isNotNull(), F.lit("MALFORMED_CSV_RESCUED_DATA"))
        .when(F.col("return_date").isNull(), F.lit("INVALID_OR_NULL_RETURN_DATE"))
        .when(
            F.col("product_id").isNull() | F.col("store_id").isNull() | F.col("quantity").isNull(),
            F.lit("MISSING_REQUIRED_KEY"),
        )
        .when(F.col("quantity") <= 0, F.lit("INVALID_RETURN_QTY_LE_ZERO"))
        .when(
            (F.col("product_id") <= 0) | (F.col("store_id") <= 0),
            F.lit("INVALID_NEGATIVE_BUSINESS_KEY"),
        )
        .when(~F.col("_valid_product") | ~F.col("_valid_store"), F.lit("ORPHAN_FOREIGN_KEY"))
        .otherwise(F.lit(None))
    )
    return tag_validation_status(checked, RET_VALID_CONDITION, reason_expr)


def stage_order_amendments(df):
    """Mirrors v_order_amendments_parsed from silver_batch.ipynb (with ANSI-safe cast)."""
    from pyspark.sql import functions as F

    df = standardize_string_cols(
        df,
        upper_cols=["amendment_type", "status", "currency", "region", "requested_by", "promo_code"],
    )
    if "event_id" in df.columns and "amendment_id" not in df.columns:
        df = df.withColumnRenamed("event_id", "amendment_id")

    ts_col = "event_timestamp" if "event_timestamp" in df.columns else "event_time"
    if ts_col in df.columns:
        df = df.withColumn("event_timestamp", parse_flexible_timestamp(ts_col))
    else:
        df = df.withColumn("event_timestamp", F.lit(None).cast("timestamp"))

    df = cast_columns(
        df,
        {
            "customer_id": "int",
            "store_id": "int",
            "region_id": "int",
            "total_adjustment_amount": "double",
        },
        only_if_present=True,
    )

    if "amended_items" in df.columns:
        df = df.withColumn(
            "_has_valid_amended_items",
            F.coalesce(
                F.expr(
                    "size(amended_items) > 0 AND forall(amended_items, x -> "
                    "x.product_id IS NOT NULL AND x.product_id > 0 "
                    "AND x.old_quantity IS NOT NULL AND x.old_quantity >= 0 "
                    "AND x.new_quantity IS NOT NULL AND x.new_quantity >= 0 "
                    "AND x.unit_price IS NOT NULL AND x.unit_price >= 0)"
                ),
                F.lit(False),
            ),
        )
    else:
        df = df.withColumn("_has_valid_amended_items", F.lit(True))

    reason_expr = (
        F.when(F.col("_rescued_data").isNotNull(), F.lit("MALFORMED_OR_TYPE_MISMATCH_JSON"))
        .when(
            F.col("amendment_id").isNull() | F.col("order_id").isNull(),
            F.lit("MISSING_REQUIRED_JSON_KEY"),
        )
        .when(F.col("event_timestamp").isNull(), F.lit("INVALID_OR_NULL_EVENT_TIMESTAMP"))
        .when(
            F.col("customer_id").isNull()
            | (F.col("customer_id") <= 0)
            | F.col("store_id").isNull()
            | (F.col("store_id") <= 0)
            | F.col("region_id").isNull()
            | (F.col("region_id") <= 0),
            F.lit("INVALID_BUSINESS_RULES_NEGATIVE_OR_NULL_IDS"),
        )
        .when(
            ~F.col("amendment_type").isin(*VALID_AMENDMENT_TYPES)
            | ~F.col("status").isin(*VALID_AMENDMENT_STATUSES)
            | ~F.col("currency").isin(*VALID_CURRENCIES),
            F.lit("INVALID_BUSINESS_RULES_DOMAIN_VALUE"),
        )
        .when(~F.col("_has_valid_amended_items"), F.lit("INVALID_AMENDED_ITEMS_ARRAY"))
        .otherwise(F.lit(None))
    )
    return tag_validation_status(df, AMENDMENT_VALID_CONDITION, reason_expr, flag_col="is_valid_json")


# ==============================================================================
# 3. GOLD BATCH & STREAMING HELPERS (mirrors gold_batch.ipynb & gold_streaming.ipynb)
# ==============================================================================
def kpi_gross_sales(qty, unit_price):
    from pyspark.sql import functions as F

    return F.round(qty * F.coalesce(unit_price, F.lit(0.0)), 2)


def kpi_total_cost(qty, unit_cost):
    from pyspark.sql import functions as F

    return F.round(qty * F.coalesce(unit_cost, F.lit(0.0)), 2)


def kpi_net_sales(gross_sales, discount_amount):
    from pyspark.sql import functions as F

    return F.round(gross_sales - F.coalesce(discount_amount, F.lit(0.0)), 2)


def kpi_profit(net_sales, total_cost):
    from pyspark.sql import functions as F

    return F.round(net_sales - total_cost, 2)


def kpi_profit_margin_pct(profit, net_sales):
    from pyspark.sql import functions as F

    return F.when(net_sales > 0, F.round((profit / net_sales) * 100.0, 2)).otherwise(F.lit(0.0))


def kpi_return_rate_pct(units_returned, units_sold):
    from pyspark.sql import functions as F

    return F.when(units_sold > 0, F.round((units_returned / units_sold) * 100.0, 2)).otherwise(
        F.lit(0.0)
    )


def resolve_sales_region(reg_alias: str, store_alias: str, fallback_col=None):
    """Resolves conformed UPPERCASE sales_region for Unity Catalog Row-Level Security."""
    from pyspark.sql import functions as F

    candidates = [F.col(f"{reg_alias}.sales_region"), F.col(f"{store_alias}.sales_region")]
    if fallback_col is not None:
        candidates.append(F.upper(F.trim(fallback_col)))
    candidates.append(F.lit("UNKNOWN"))
    return F.coalesce(*candidates)


def build_returns_by_month(fact_sales_df, fact_returns_df, dim_calendar_df):
    """Mirrors gold_returns_by_month from gold_batch.ipynb."""
    from pyspark.sql import functions as F

    sales_agg = (
        fact_sales_df.alias("f")
        .join(dim_calendar_df.alias("d"), F.col("f.date_key") == F.col("d.date_key"), "left")
        .groupBy("d.year", "d.month", "f.sales_region")
        .agg(
            F.sum("f.quantity").alias("units_sold"),
            F.round(F.sum("f.net_sales"), 2).alias("net_sales"),
        )
    )
    ret_agg = (
        fact_returns_df.alias("r")
        .join(dim_calendar_df.alias("d"), F.col("r.date_key") == F.col("d.date_key"), "left")
        .groupBy("d.year", "d.month", "r.sales_region")
        .agg(
            F.sum("r.return_quantity").alias("units_returned"),
            F.round(F.sum("r.return_value"), 2).alias("return_value"),
        )
    )
    return (
        sales_agg.join(ret_agg, ["year", "month", "sales_region"], "full_outer")
        .na.fill(0, ["units_sold", "net_sales", "units_returned", "return_value"])
        .withColumn("return_rate_pct", kpi_return_rate_pct(F.col("units_returned"), F.col("units_sold")))
    )


def build_amendments_summary(fact_amendments_df, dim_calendar_df):
    """Mirrors gold_amendments_summary from gold_batch.ipynb with currency isolation."""
    from pyspark.sql import functions as F

    return (
        fact_amendments_df.alias("a")
        .join(dim_calendar_df.alias("d"), F.col("a.date_key") == F.col("d.date_key"), "left")
        .groupBy(
            "d.year",
            "d.month",
            "a.sales_region",
            "a.amendment_type",
            "a.status",
            "a.currency",
        )
        .agg(
            F.count("a.amendment_id").alias("amendment_count"),
            F.sum("a.amended_item_count").alias("total_amended_items"),
            F.round(F.sum("a.total_adjustment_amount"), 2).alias("total_adjustment_amount"),
            F.round(
                F.sum(
                    F.when(F.col("a.status") == "APPROVED", F.col("a.total_adjustment_amount"))
                    .otherwise(F.lit(0.0))
                ),
                2,
            ).alias("approved_adjustment_amount"),
        )
    )


def calc_latency_sec(processing_col: str, event_col: str):
    """Mirrors calc_latency_sec from gold_streaming.ipynb."""
    from pyspark.sql import functions as F

    return F.unix_timestamp(F.col(processing_col)) - F.unix_timestamp(F.col(event_col))


def build_realtime_order_metrics(orders_df):
    """Mirrors gold_realtime_order_metrics from gold_streaming.ipynb."""
    from pyspark.sql import functions as F

    is_active = F.col("order_status") != "CANCELLED"
    return (
        orders_df.groupBy(
            F.window(F.col("event_time"), "1 minute").alias("time_window"),
            F.col("sales_region"),
            F.col("payment_method"),
            F.col("payment_currency"),
        )
        .agg(
            F.count("order_id").alias("orders_per_minute"),
            F.sum(F.when(is_active, F.lit(1)).otherwise(F.lit(0))).alias("active_orders_per_minute"),
            F.sum(F.when(~is_active, F.lit(1)).otherwise(F.lit(0))).alias(
                "cancelled_orders_per_minute"
            ),
            F.countDistinct("customer_id").alias("active_customers"),
            F.sum(F.when(is_active, F.col("order_total_qty")).otherwise(F.lit(0))).alias(
                "units_ordered"
            ),
            F.round(
                F.sum(F.when(is_active, F.col("order_gross_amount")).otherwise(F.lit(0.0))), 2
            ).alias("revenue_per_minute"),
            F.round(
                F.sum(F.when(~is_active, F.col("order_gross_amount")).otherwise(F.lit(0.0))), 2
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


def build_inventory_status(inv_df, regions_df, stores_df):
    """Mirrors gold_inventory_status from gold_streaming.ipynb."""
    from pyspark.sql import functions as F

    regions = regions_df.select("region_id", "sales_region").dropDuplicates(["region_id"])
    stores = stores_df.select("store_id", "region_id", "sales_region").dropDuplicates(["store_id"])

    agg_inv = (
        inv_df.groupBy("store_id", "product_id")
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


def classify_streaming_health(streaming_health_df):
    """Mirrors gold_streaming_health from gold_streaming.ipynb."""
    from pyspark.sql import functions as F

    return streaming_health_df.withColumn(
        "health_status",
        F.when(F.col("silver_valid_events") == 0, F.lit("NO_EVENTS"))
        .when(F.col("quarantine_rate_pct") > 10.0, F.lit("DEGRADED_HIGH_QUARANTINE"))
        .when(F.col("freshness_lag_min") > 15.0, F.lit("DEGRADED_STALE_STREAM"))
        .otherwise(F.lit("HEALTHY")),
    )


# ==============================================================================
# 4. INGESTION & SEED HELPERS (mongodb_ingest, generate_synthetic_data, kafka_producer)
# ==============================================================================
def format_wm_iso(value: datetime | str, lookback_minutes: int = 0) -> str:
    """Formats a watermark value as ISO-8601 UTC string preserving the '+00:00' suffix.

    Handles timezone-naive datetimes (attaches UTC), timezone-aware datetimes (normalizes
    to UTC), and space-separated timestamp strings (converts space separator to 'T').
    """
    if isinstance(value, str):
        normalized = value.strip().replace(" ", "T")
        if normalized.endswith("Z"):
            normalized = normalized[:-1] + "+00:00"
        dt = datetime.fromisoformat(normalized)
    elif isinstance(value, datetime):
        dt = value
    else:
        raise TypeError(f"Unsupported watermark type: {type(value).__name__}")

    dt_utc = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    if lookback_minutes > 0:
        dt_utc = dt_utc - timedelta(minutes=lookback_minutes)
    return dt_utc.isoformat()


def fmt_mdy(d: date) -> str:
    """Formats dates as M/D/YYYY (no leading zeros) matching generate_synthetic_data.ipynb."""
    return f"{d.month}/{d.day}/{d.year}"


def classify_product(product_id: int) -> dict[str, Any]:
    """Maps product_id to taxonomy attributes matching generate_synthetic_data.ipynb."""
    family, dept, cat, subcat, is_perishable = PRODUCT_TAXONOMY[product_id % len(PRODUCT_TAXONOMY)]
    return {
        "product_id": product_id,
        "product_family": family,
        "product_department": dept,
        "product_category": cat,
        "product_subcategory": subcat,
        "is_perishable": is_perishable,
    }


def build_promo_groups(
    region: str,
    promos: Sequence[dict[str, str]],
    allow_null: bool = False,
    idx: int = 1,
    rng: Optional[random.Random] = None,
) -> Optional[list[list[str]]]:
    """Mirrors build_promo_groups from kafka_producer.ipynb with injectable promos and RNG."""
    if allow_null and idx % 10 == 0:
        return None
    chooser = rng or random
    eligible = [p["promo_code"] for p in promos if p["region"] in ("ALL", region)]
    if len(eligible) >= 3:
        picks = chooser.sample(eligible, 3)
        return [[picks[0]], [picks[1], picks[2]]]
    return [eligible] if eligible else []


def build_order_payload(
    order_id: str,
    customer_id: int,
    store: dict[str, Any],
    event_ts_iso: str,
    idx: int,
    products: Sequence[dict[str, Any]],
    promos: Sequence[dict[str, str]],
    items_mode: str = "normal",
    allow_null_promos: bool = False,
    rng: Optional[random.Random] = None,
    event_id: Optional[str] = None,
) -> dict[str, Any]:
    """Mirrors build_order_payload from kafka_producer.ipynb with injectable inputs and RNG."""
    chooser = rng or random
    if items_mode == "null":
        final_items: Optional[list[dict[str, Any]]] = None
        final_total = 0.0
    elif items_mode == "empty":
        final_items = []
        final_total = 0.0
    else:
        sampled_prods = chooser.sample(products, k=min(chooser.randint(1, 3), len(products)))
        final_items = []
        order_total = 0.0
        for p in sampled_prods:
            qty = chooser.randint(1, 4)
            line_total = round(qty * p["unit_price"], 2)
            order_total += line_total
            final_items.append({
                "product_id": p["product_id"],
                "quantity": qty,
                "unit_price": p["unit_price"],
                "line_total": line_total,
            })
        final_total = round(order_total, 2)

    return {
        "event_id": event_id or f"EVT-ORD-{uuid.uuid4().hex[:10].upper()}",
        "event_type": "order_created",
        "order_id": order_id,
        "event_time": event_ts_iso,
        "customer": {"id": customer_id, "region": store["region"]},
        "store_id": store["store_id"],
        "region_id": store["region_id"],
        "items": final_items,
        "promotion_groups": build_promo_groups(
            store["region"], promos=promos, allow_null=allow_null_promos, idx=idx, rng=chooser
        ),
        "payment": {
            "method": chooser.choice(VALID_PAYMENT_METHODS),
            "currency": COUNTRY_CURRENCY.get(store["region"], "USD"),
        },
        "order_status": chooser.choices(VALID_ORDER_STATUSES, weights=[75, 20, 5])[0],
        "order_total": final_total,
    }


# ==============================================================================
# 5. OPERATIONS RECONCILIATION & TELEMETRY HELPERS
# ==============================================================================
def record_check(
    run_id: str,
    checked_at: datetime,
    env: str,
    category: str,
    name: str,
    src_obj: str,
    tgt_obj: str,
    src_val: Optional[float],
    tgt_val: Optional[float],
    tolerance: float = 0.0,
    status_override: Optional[str] = None,
    details: str = "",
) -> dict[str, Any]:
    """Mirrors record_check from reconciliation.ipynb."""
    s_val = float(src_val) if src_val is not None else None
    t_val = float(tgt_val) if tgt_val is not None else None
    variance = round(s_val - t_val, 4) if (s_val is not None and t_val is not None) else None

    if status_override:
        status = status_override
    elif variance is None:
        status = "SKIPPED"
    else:
        status = "PASS" if abs(variance) <= tolerance else "FAIL"

    return {
        "run_id": run_id,
        "checked_at": checked_at,
        "env": env,
        "check_category": category,
        "check_name": name,
        "source_object": src_obj,
        "target_object": tgt_obj,
        "source_metric": s_val,
        "target_metric": t_val,
        "variance": variance,
        "tolerance": float(tolerance),
        "status": status,
        "details": details,
    }


def evaluate_row_conservation(brz_cnt: int, slv_cnt: int, quar_cnt: int) -> dict[str, Any]:
    """Mirrors row conservation status logic from reconciliation.ipynb."""
    accounted = slv_cnt + quar_cnt
    dedup_removed = brz_cnt - accounted
    status = "PASS" if accounted <= brz_cnt and slv_cnt > 0 else "FAIL"
    return {
        "status": status,
        "accounted": accounted,
        "dedup_removed": dedup_removed,
    }


def count_order_level_mismatches(
    headers_df, lines_df, threshold: float = ORDER_VARIANCE_THRESHOLD
) -> int:
    """Mirrors order_level_header_vs_lines_mismatch_count from reconciliation.ipynb."""
    from pyspark.sql import functions as F

    hdr_df = headers_df.select("event_id", "order_id", "order_gross_amount")
    line_agg = lines_df.groupBy("event_id").agg(
        F.round(F.sum("line_gross_amount"), 2).alias("sum_line_gross")
    )
    return (
        hdr_df.join(line_agg, "event_id", "left")
        .filter(
            F.abs(F.col("order_gross_amount") - F.coalesce(F.col("sum_line_gross"), F.lit(0.0)))
            >= threshold
        )
        .count()
    )


def evaluate_pos_waterfall(
    raw_pos_gross: float,
    gold_gross_sales: float,
    gold_discounts: float,
    gold_net_sales: float,
    gold_returns_val: float,
    tolerance: float = FINANCIAL_ROLLUP_TOLERANCE,
) -> dict[str, Any]:
    """Mirrors M-46 POS source-to-Gold waterfall math from reconciliation.ipynb."""
    raw_gross = round(float(raw_pos_gross), 2)
    gross = round(float(gold_gross_sales), 2)
    discounts = round(float(gold_discounts), 2)
    net = round(float(gold_net_sales), 2)
    returns = round(float(gold_returns_val), 2)

    quar_dedup_delta = round(raw_gross - gross, 2)
    expected_gold_net = round(raw_gross - quar_dedup_delta - discounts, 2)
    variance = round(expected_gold_net - net, 4)
    net_after_returns = round(net - returns, 2)
    status = "PASS" if abs(variance) <= tolerance else "FAIL"
    return {
        "quar_dedup_delta": quar_dedup_delta,
        "expected_gold_net": expected_gold_net,
        "variance": variance,
        "net_after_returns": net_after_returns,
        "status": status,
    }


def evaluate_kafka_waterfall(
    brz_kaf_gross: float,
    gold_all_orders_gross: float,
    gold_cancelled_rev: float,
    gold_active_rev: float,
    tolerance: float = FINANCIAL_ROLLUP_TOLERANCE,
) -> dict[str, Any]:
    """Mirrors M-46 Kafka orders-to-Gold revenue waterfall math from reconciliation.ipynb."""
    brz_gross = round(float(brz_kaf_gross), 2)
    all_orders_gross = round(float(gold_all_orders_gross), 2)
    cancelled_rev = round(float(gold_cancelled_rev), 2)
    active_rev = round(float(gold_active_rev), 2)

    quar_and_dup_delta = round(brz_gross - all_orders_gross, 2)
    expected_active_rev = round(all_orders_gross - cancelled_rev, 2)
    variance = round(expected_active_rev - active_rev, 4)
    status = "PASS" if abs(variance) <= tolerance else "FAIL"
    return {
        "quar_and_dup_delta": quar_and_dup_delta,
        "expected_active_rev": expected_active_rev,
        "variance": variance,
        "status": status,
    }


def enforce_fail_on_error(results: Sequence[dict[str, Any]], fail_on_error: bool = False) -> list[dict[str, Any]]:
    """Mirrors fail_on_error circuit-breaker behavior from reconciliation.ipynb."""
    failed = [r for r in results if r["status"] == "FAIL"]
    if failed:
        summary = ", ".join(f"{r['check_name']} (var={r['variance']})" for r in failed)
        msg = f"Reconciliation detected {len(failed)} FAIL check(s): {summary}"
        if fail_on_error:
            raise RuntimeError(msg)
    return failed


def classify_dq_expectation_metrics(raw_dq_df):
    """Mirrors DQ severity, source_system, pass_rate_pct, and status logic from collect_telemetry.ipynb."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    ds_win = Window.partitionBy("env", "pipeline_name", "update_id", "dataset_name")
    return (
        raw_dq_df.withColumn("total_records", F.col("passed_records") + F.col("failed_records"))
        .withColumn("checked_evaluations", F.col("total_records"))
        .withColumn("distinct_dataset_records", F.max("total_records").over(ds_win))
        .withColumn(
            "severity",
            F.when(F.col("expectation_name").isin(*FAIL_EXPECTATIONS), F.lit("CRITICAL_FAIL"))
            .when(F.col("expectation_name").isin(*DROP_EXPECTATIONS), F.lit("DROP_QUARANTINE"))
            .otherwise(F.lit("WARN")),
        )
        .withColumn(
            "source_system",
            F.when(
                F.col("dataset_name").rlike("customer|product")
                & ~F.col("dataset_name").rlike("family"),
                F.lit("mongodb_atlas"),
            )
            .when(
                F.col("dataset_name").rlike("online|inventory|order_headers|order_lines"),
                F.lit("confluent_kafka"),
            )
            .when(F.col("dataset_name").rlike("amendment"), F.lit("adls_json"))
            .when(F.col("dataset_name").rlike(r"^gold\.|dim_|fact_"), F.lit("gold_star_schema"))
            .otherwise(F.lit("adls_csv")),
        )
        .withColumn(
            "pass_rate_pct",
            F.when(
                F.col("total_records") > 0,
                F.round((F.col("passed_records") / F.col("total_records")) * 100.0, 2),
            ).otherwise(F.lit(100.0)),
        )
        .withColumn(
            "failure_rate_pct",
            F.when(
                F.col("total_records") > 0,
                F.round((F.col("failed_records") / F.col("total_records")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "status",
            F.when(F.col("total_records") == 0, F.lit("NO_DATA"))
            .when(F.col("failed_records") == 0, F.lit("PASS"))
            .when(F.col("severity") == "WARN", F.lit("WARN"))
            .otherwise(F.lit("FAIL")),
        )
    )


def evaluate_freshness_slo(
    exists: bool,
    row_count: Optional[int],
    max_ts: Optional[datetime],
    collected_at: datetime,
    slo_min: int,
    has_ts_col: bool = True,
) -> dict[str, Any]:
    """Mirrors freshness SLO status classification from collect_telemetry.ipynb."""
    if not exists:
        return {"minutes_since_update": None, "slo_status": "MISSING"}
    if not row_count or row_count == 0 or not has_ts_col or max_ts is None:
        return {"minutes_since_update": None, "slo_status": "EMPTY"}

    max_ts_utc = max_ts.replace(tzinfo=timezone.utc) if max_ts.tzinfo is None else max_ts.astimezone(timezone.utc)
    collected_utc = (
        collected_at.replace(tzinfo=timezone.utc)
        if collected_at.tzinfo is None
        else collected_at.astimezone(timezone.utc)
    )
    mins_ago = round((collected_utc - max_ts_utc).total_seconds() / 60.0, 2)
    slo_status = "HEALTHY" if mins_ago <= slo_min else "BREACHED"
    return {"minutes_since_update": mins_ago, "slo_status": slo_status}
