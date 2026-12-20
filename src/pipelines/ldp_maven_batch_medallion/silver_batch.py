# Databricks notebook source
# Databricks notebook source
# Cell 1: Configuration & Table Registry

# Databricks notebook source
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, Column
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==============================================================================
# 0. CONFIGURATION & BRONZE TABLE REGISTRY (M-133)
# ==============================================================================
ENV = spark.conf.get("maven.env", "dev").strip().lower()
CATALOG = spark.conf.get("catalog", f"maven_{ENV}").strip()
BRONZE_SCHEMA = spark.conf.get("bronze_schema", "bronze").strip()
SILVER_SCHEMA = spark.conf.get("silver_schema", "silver").strip()

BRONZE_TABLES = {
    "transactions": "brz_pos_transactions",
    "returns": "brz_returns",
    "stores": "brz_stores",
    "regions": "brz_regions",
    "calendar": "brz_calendar",
    "promotions": "brz_promotions",
    "products_family_map": "brz_products_family_map",
    "order_amendments": "brz_order_amendments",
    "customers_mongo": "brz_mongo_customers",
    "products_mongo": "brz_mongo_products",
}

VALID_AMENDMENT_TYPES = ("CANCEL_ORDER", "QTY_UPDATE", "ADD_ITEM", "APPLY_PROMO", "PRICE_ADJUSTMENT")
VALID_AMENDMENT_STATUSES = ("APPROVED", "PENDING", "REJECTED")
VALID_CURRENCIES = ("USD", "CAD", "MXN")


def bronze_ref(key: str) -> str:
    """Returns the fully qualified Unity Catalog Bronze table name."""
    return f"{CATALOG}.{BRONZE_SCHEMA}.{BRONZE_TABLES[key]}"

# COMMAND ----------

# Cell 2: Pure Transformation Helpers (ANSI-Safe, SRP & OCP - M-36, A-40)

# COMMAND ----------
# ==============================================================================
# 1. REUSABLE TRANSFORMATION HELPERS
# ==============================================================================
def standardize_string_cols(df: DataFrame, upper_cols=None, trim_all: bool = True) -> DataFrame:
    """Trims all string columns, converts empty strings to NULL, and uppercases specified columns."""
    upper_cols = set(upper_cols or [])
    for col_name, dtype in df.dtypes:
        if dtype == "string" and not col_name.startswith("_"):
            expr = F.trim(F.col(col_name)) if trim_all else F.col(col_name)
            if col_name in upper_cols:
                expr = F.upper(expr)
            df = df.withColumn(col_name, F.when(expr == "", F.lit(None)).otherwise(expr))
    return df


def parse_flexible_date(col_name: str) -> Column:
    """ANSI-safe parser for POS CSV date formats (yyyy-MM-dd, MM/dd/yyyy, M/d/yyyy, dd-MM-yyyy)."""
    c = f"trim(cast(`{col_name}` AS STRING))"
    return F.coalesce(
        F.expr(f"try_to_date({c}, 'yyyy-MM-dd')"),
        F.expr(f"try_to_date({c}, 'MM/dd/yyyy')"),
        F.expr(f"try_to_date({c}, 'M/d/yyyy')"),
        F.expr(f"try_to_date({c}, 'dd-MM-yyyy')"),
    )


def cast_columns(df: DataFrame, type_map: dict, only_if_present: bool = False) -> DataFrame:
    """ANSI-safe casting via try_cast so malformed strings become NULL for quarantine routing."""
    for col_name, target_type in type_map.items():
        if not only_if_present or col_name in df.columns:
            df = df.withColumn(col_name, F.expr(f"try_cast(`{col_name}` AS {target_type})"))
    return df


def parse_date_columns(df: DataFrame, date_cols: list, only_if_present: bool = False) -> DataFrame:
    """Applies parse_flexible_date across a list of date columns."""
    for col_name in date_cols:
        if not only_if_present or col_name in df.columns:
            df = df.withColumn(col_name, parse_flexible_date(col_name))
    return df


def deduplicate_latest(df: DataFrame, key_cols: list, order_col: str = "_ingested_at") -> DataFrame:
    """Keeps the most recent record per business key (for batch Materialized Views)."""
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

# COMMAND ----------

#Cell 3: Shared Quarantine & CDC Builders (DRY / OCP)

# COMMAND ----------
# ==============================================================================
# 2. SHARED PIPELINE BUILDERS (HASHING, QUARANTINE ROUTING, CDC PREP)
# ==============================================================================
def add_row_hash(df: DataFrame, hash_col_name: str, key_cols: list) -> DataFrame:
    """Adds a deterministic SHA-256 hash column from the specified business key columns."""
    return df.withColumn(
        hash_col_name,
        F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in key_cols]), 256),
    )


def tag_validation_status(
    df: DataFrame,
    valid_condition_sql: str,
    reason_expr: Column,
    flag_col: str = "is_valid_record",
) -> DataFrame:
    """Tags each row with a null-safe boolean validity flag and quarantine reason."""
    return (
        df.withColumn(flag_col, F.coalesce(F.expr(valid_condition_sql), F.lit(False)))
          .withColumn("quarantine_reason", reason_expr)
    )


def build_quarantine_stream(
    staged_view: str,
    bronze_key: str,
    flag_col: str = "is_valid_record",
) -> DataFrame:
    """Filters invalid records from a staged view and appends quarantine audit metadata."""
    return (
        spark.readStream.table(staged_view)
        .filter(F.col(flag_col) == False)
        .withColumn("quarantined_at", F.current_timestamp())
        .withColumn("source_table", F.lit(BRONZE_TABLES[bronze_key]))
    )


def prepare_cdc_source(bronze_key: str, pk_col: str) -> DataFrame:
    """Standardizes a MongoDB Bronze stream and derives a consistent updated_at sequence column."""
    df = standardize_string_cols(spark.readStream.table(bronze_ref(bronze_key)))
    updated_expr = (
        F.coalesce(F.expr("try_to_timestamp(updated_at)"), F.col("_ingested_at"))
        if "updated_at" in df.columns
        else F.col("_ingested_at")
    )
    return (
        df.withColumn(pk_col, F.expr(f"try_cast(`{pk_col}` AS INT)"))
          .withColumn("updated_at", updated_expr)
    )

# COMMAND ----------

# Cell 4: Master & Reference Dimensions (Materialized Views + Consistency Rules M-41)

# COMMAND ----------
# ==============================================================================
# 3. MASTER & REFERENCE DIMENSIONS (Materialized Views)
# ==============================================================================
@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.silver_regions",
    comment="Cleansed and deduplicated Region master data.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_region_id", "region_id IS NOT NULL AND region_id > 0")
@dp.expect("valid_sales_region", "sales_region IS NOT NULL")
def silver_regions():
    df = spark.read.table(bronze_ref("regions"))
    df = standardize_string_cols(df, upper_cols=["sales_region", "sales_district"])
    df = cast_columns(df, {"region_id": "int"})
    return deduplicate_latest(df, ["region_id"])


@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.silver_stores",
    comment="Cleansed and deduplicated Store master data with area/date consistency checks.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_store_id", "store_id IS NOT NULL AND store_id > 0")
@dp.expect_or_drop("valid_region_fk", "region_id IS NOT NULL AND region_id > 0")
@dp.expect("consistent_store_sqft", "total_sqft IS NULL OR grocery_sqft IS NULL OR total_sqft >= grocery_sqft")
@dp.expect(
    "consistent_remodel_date",
    "last_remodel_date IS NULL OR first_opened_date IS NULL OR last_remodel_date >= first_opened_date",
)
def silver_stores():
    df = spark.read.table(bronze_ref("stores"))
    df = standardize_string_cols(df, upper_cols=["store_country", "store_state", "store_type"])
    df = cast_columns(df, {
        "store_id": "int",
        "region_id": "int",
        "total_sqft": "double",
        "grocery_sqft": "double",
    })
    df = parse_date_columns(df, ["first_opened_date", "last_remodel_date"])
    return deduplicate_latest(df, ["store_id"])


@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.silver_calendar",
    comment="Standardized Calendar dimension with derived date attributes.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_calendar_date", "calendar_date IS NOT NULL")
def silver_calendar():
    df = spark.read.table(bronze_ref("calendar"))
    date_col = "date" if "date" in df.columns else "calendar_date"
    df = (
        df.withColumn("calendar_date", parse_flexible_date(date_col))
          .withColumn("date_key", F.date_format(F.col("calendar_date"), "yyyyMMdd").cast("int"))
          .withColumn("year", F.year("calendar_date"))
          .withColumn("quarter", F.quarter("calendar_date"))
          .withColumn("month", F.month("calendar_date"))
          .withColumn("month_name", F.date_format("calendar_date", "MMMM"))
          .withColumn("day_of_week", F.date_format("calendar_date", "EEEE"))
          .withColumn("is_weekend", F.dayofweek("calendar_date").isin([1, 7]))
    )
    return deduplicate_latest(df, ["calendar_date"])


@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.silver_promotions",
    comment="Cleansed Promotions reference data with discount and date-range consistency.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_promotion_id", "promotion_id IS NOT NULL")
@dp.expect("valid_discount_pct", "discount_pct >= 0 AND discount_pct <= 100")
@dp.expect("consistent_promo_dates", "start_date IS NULL OR end_date IS NULL OR end_date >= start_date")
def silver_promotions():
    df = spark.read.table(bronze_ref("promotions"))
    if "promo_id" in df.columns and "promotion_id" not in df.columns:
        df = df.withColumnRenamed("promo_id", "promotion_id")
    if "promo_code" in df.columns and "promotion_code" not in df.columns:
        df = df.withColumnRenamed("promo_code", "promotion_code")

    df = standardize_string_cols(df, upper_cols=["promotion_code", "promo_type"])
    df = parse_date_columns(df, ["start_date", "end_date"], only_if_present=True)
    df = cast_columns(
        df,
        {"discount_pct": "double", "min_order_amount": "double", "is_active": "boolean"},
        only_if_present=True,
    )
    return deduplicate_latest(df, ["promotion_id"])


@dp.materialized_view(
    name=f"{SILVER_SCHEMA}.silver_products_family_map",
    comment="Product taxonomy and family lookup mapping at product_id grain.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("valid_product_family", "product_family IS NOT NULL")
def silver_products_family_map():
    df = spark.read.table(bronze_ref("products_family_map"))
    df = standardize_string_cols(df)
    df = cast_columns(df, {"product_id": "int", "is_perishable": "boolean"}, only_if_present=True)
    df = parse_date_columns(df, ["effective_date"], only_if_present=True)

    key_col = "product_id" if "product_id" in df.columns else "product_category"
    return deduplicate_latest(df, [key_col])

# COMMAND ----------

# Cell 5: Transactional Facts & Quarantine Routing (Catches All Seeded POS & Return Garbage)

# COMMAND ----------
# ==============================================================================
# 4. TRANSACTIONAL FACTS + QUARANTINE ROUTING (M-41, M-42, M-43, M-44)
# Catches all 7 seeded transaction garbage modes + all 6 seeded return garbage modes
# ==============================================================================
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


@dp.temporary_view(name="v_transactions_staged")
def v_transactions_staged():
    """Shared staging view with ANSI-safe parsing, date consistency, and stream-static FK checks."""
    df = standardize_string_cols(spark.readStream.table(bronze_ref("transactions")))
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

    valid_prods = dp.read(f"{SILVER_SCHEMA}.silver_products").select("product_id").distinct().withColumn("_valid_product", F.lit(True))
    valid_stores = dp.read(f"{SILVER_SCHEMA}.silver_stores").select("store_id").distinct().withColumn("_valid_store", F.lit(True))
    valid_custs = dp.read(f"{SILVER_SCHEMA}.silver_customers_scd2").select("customer_id").distinct().withColumn("_valid_customer", F.lit(True))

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
         .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("INVALID_QUANTITY_LE_ZERO"))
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


@dp.temporary_view(name="v_transactions_valid")
@dp.expect_or_drop("valid_transaction_record", TXN_VALID_CONDITION)
def v_transactions_valid():
    return spark.readStream.table("v_transactions_staged")


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_transactions",
    comment="Validated, deduplicated POS sales transactions.",
    table_properties={"quality": "silver"},
)
@dp.expect("reasonable_quantity_warn", "quantity <= 100")
def silver_transactions():
    return (
        spark.readStream.table("v_transactions_valid")
        .dropDuplicates(["transaction_hash_id"])
        .drop("is_valid_record", "quarantine_reason", "_valid_product", "_valid_store", "_valid_customer")
    )


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_quarantine_transactions",
    comment="Quarantined POS transactions with failure reason codes (all 7 seeded garbage modes).",
    table_properties={"quality": "quarantine"},
)
def silver_quarantine_transactions():
    return (
        build_quarantine_stream("v_transactions_staged", "transactions")
        .drop("_valid_product", "_valid_store", "_valid_customer")
    )


# --- Returns + Quarantine ---
RET_VALID_CONDITION = (
    "_rescued_data IS NULL "
    "AND return_date IS NOT NULL "
    "AND product_id IS NOT NULL AND product_id > 0 "
    "AND store_id IS NOT NULL AND store_id > 0 "
    "AND quantity IS NOT NULL AND quantity > 0 "
    "AND _valid_product = TRUE "
    "AND _valid_store = TRUE"
)


@dp.temporary_view(name="v_returns_staged")
def v_returns_staged():
    df = standardize_string_cols(spark.readStream.table(bronze_ref("returns")))
    df = parse_date_columns(df, ["return_date"])
    df = cast_columns(df, {"product_id": "int", "store_id": "int", "quantity": "int"})
    df = add_row_hash(df, "return_hash_id", ["return_date", "product_id", "store_id", "quantity"])

    valid_prods = dp.read(f"{SILVER_SCHEMA}.silver_products").select("product_id").distinct().withColumn("_valid_product", F.lit(True))
    valid_stores = dp.read(f"{SILVER_SCHEMA}.silver_stores").select("store_id").distinct().withColumn("_valid_store", F.lit(True))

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


@dp.temporary_view(name="v_returns_valid")
@dp.expect_or_drop("valid_return_record", RET_VALID_CONDITION)
def v_returns_valid():
    return spark.readStream.table("v_returns_staged")


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_returns",
    comment="Validated, deduplicated product returns.",
    table_properties={"quality": "silver"},
)
def silver_returns():
    return (
        spark.readStream.table("v_returns_valid")
        .dropDuplicates(["return_hash_id"])
        .drop("is_valid_record", "quarantine_reason", "_valid_product", "_valid_store")
    )


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_quarantine_returns",
    comment="Quarantined returns records with failure reason codes (all 6 seeded garbage modes).",
    table_properties={"quality": "quarantine"},
)
def silver_quarantine_returns():
    return (
        build_quarantine_stream("v_returns_staged", "returns")
        .drop("_valid_product", "_valid_store")
    )

# COMMAND ----------

# Cell 6: MongoDB Master Data — Auto CDC (SCD Type 2 Repeat-Safe & Type 1 - M-48, M-50, A-51)

# COMMAND ----------
# ==============================================================================
# 5. MONGODB MASTER DATA — AUTO CDC (SCD TYPE 2 & TYPE 1)
# ==============================================================================
@dp.temporary_view(name="v_customers_cdc_source")
@dp.expect_or_drop("valid_customer_pk", "customer_id IS NOT NULL AND customer_id > 0")
def v_customers_cdc_source():
    return prepare_cdc_source("customers_mongo", "customer_id")


dp.create_streaming_table(
    name=f"{SILVER_SCHEMA}.silver_customers_scd2",
    comment="Customer master dimension with repeat-safe SCD Type 2 history via declarative AUTO CDC (M-48, M-50, A-51).",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target=f"{SILVER_SCHEMA}.silver_customers_scd2",
    source="v_customers_cdc_source",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=2,
    except_column_list=["_id", "_source_file", "_rescued_data"],
    # Prevent metadata-only changes on repeat extracts from creating duplicate SCD2 versions (M-50)
    track_history_except_column_list=["updated_at", "_ingested_at", "_batch_id", "_source_system"],
)


@dp.temporary_view(name="v_products_cdc_source")
@dp.expect_or_drop("valid_product_pk", "product_id IS NOT NULL AND product_id > 0")
@dp.expect("valid_product_prices", "product_retail_price > 0 AND product_cost > 0")
@dp.expect("consistent_price_vs_cost", "product_retail_price >= product_cost")
def v_products_cdc_source():
    df = prepare_cdc_source("products_mongo", "product_id")
    df = cast_columns(df, {"product_retail_price": "double", "product_cost": "double"})
    if "recyclable" in df.columns:
        df = df.withColumn("recyclable", F.coalesce(F.expr("try_cast(recyclable AS INT)"), F.lit(0)))
    if "low_fat" in df.columns:
        df = df.withColumn("low_fat", F.coalesce(F.expr("try_cast(low_fat AS INT)"), F.lit(0)))
    return df


dp.create_streaming_table(
    name=f"{SILVER_SCHEMA}.silver_products",
    comment="Product master dimension maintained via AUTO CDC (SCD Type 1).",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target=f"{SILVER_SCHEMA}.silver_products",
    source="v_products_cdc_source",
    keys=["product_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1,
    except_column_list=["_id", "_source_file", "_rescued_data"],
)

# COMMAND ----------

# Cell 7: Batch JSON Order Amendments Validation & Quarantine (All 5 Seeded Garbage Modes)

# COMMAND ----------
# ==============================================================================
# 6. BATCH JSON ORDER AMENDMENTS VALIDATION & QUARANTINE (M-36, M-42, M-44, M-130)
# ==============================================================================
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


@dp.temporary_view(name="v_order_amendments_parsed")
def v_order_amendments_parsed():
    df = standardize_string_cols(
        spark.readStream.table(bronze_ref("order_amendments")),
        upper_cols=["amendment_type", "status", "currency", "region", "requested_by", "promo_code"],
    )
    if "event_id" in df.columns and "amendment_id" not in df.columns:
        df = df.withColumnRenamed("event_id", "amendment_id")

    ts_col = "event_timestamp" if "event_timestamp" in df.columns else "event_time"
    if ts_col in df.columns:
        df = df.withColumn("event_timestamp", F.expr(f"try_to_timestamp(`{ts_col}`)"))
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
         .when(F.col("amendment_id").isNull() | F.col("order_id").isNull(), F.lit("MISSING_REQUIRED_JSON_KEY"))
         .when(F.col("event_timestamp").isNull(), F.lit("INVALID_OR_NULL_EVENT_TIMESTAMP"))
         .when(
             F.col("customer_id").isNull() | (F.col("customer_id") <= 0)
             | F.col("store_id").isNull() | (F.col("store_id") <= 0)
             | F.col("region_id").isNull() | (F.col("region_id") <= 0),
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


@dp.temporary_view(name="v_order_amendments_valid")
@dp.expect_or_drop("valid_amendment_json", AMENDMENT_VALID_CONDITION)
def v_order_amendments_valid():
    return spark.readStream.table("v_order_amendments_parsed")


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_order_amendments",
    comment="Validated, deduplicated batch order amendments from ADLS JSON feed.",
    table_properties={"quality": "silver"},
)
def silver_order_amendments():
    return (
        spark.readStream.table("v_order_amendments_valid")
        .dropDuplicates(["amendment_id"])
        .drop("is_valid_json", "quarantine_reason", "_has_valid_amended_items")
    )


@dp.table(
    name=f"{SILVER_SCHEMA}.silver_quarantine_order_amendments",
    comment="Rejected/malformed JSON order amendments preserved with reason codes (all 5 seeded garbage modes).",
    table_properties={"quality": "quarantine"},
)
def silver_quarantine_order_amendments():
    return (
        build_quarantine_stream("v_order_amendments_parsed", "order_amendments", flag_col="is_valid_json")
        .drop("_has_valid_amended_items")
    )