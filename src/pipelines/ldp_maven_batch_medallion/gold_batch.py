# Databricks notebook source
# Cell 1: Configuration & Silver Table Registry (Aligned with bronze_batch & silver_batch)

from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==============================================================================
# 0. CONFIGURATION & TABLE REGISTRY
# ==============================================================================
ENV = spark.conf.get("maven.env", "dev").strip().lower()
CATALOG = spark.conf.get("catalog", f"maven_{ENV}").strip()
SILVER_SCHEMA = spark.conf.get("silver_schema", "silver").strip()
GOLD_SCHEMA = spark.conf.get("gold_schema", "gold").strip()

SILVER_TABLES = {
    "transactions": "silver_transactions",
    "returns": "silver_returns",
    "stores": "silver_stores",
    "regions": "silver_regions",
    "calendar": "silver_calendar",
    "promotions": "silver_promotions",
    "products_family_map": "silver_products_family_map",
    "customers_scd2": "silver_customers_scd2",
    "products": "silver_products",
    "order_amendments": "silver_order_amendments",
    "quarantine_transactions": "silver_quarantine_transactions",
    "quarantine_returns": "silver_quarantine_returns",
    "quarantine_order_amendments": "silver_quarantine_order_amendments",
}


def silver_ref(key: str) -> str:
    """Returns the fully qualified Unity Catalog Silver batch table name."""
    return f"{CATALOG}.{SILVER_SCHEMA}.{SILVER_TABLES[key]}"


def gold_ref(table_name: str) -> str:
    """Returns the pipeline-local Gold table/MV name."""
    return f"{GOLD_SCHEMA}.{table_name}"

# COMMAND ----------



# COMMAND ----------

# Cell 2: Standardized Business Measure Formulas & Reusable Helpers (M-57)

# ==============================================================================
# 1. STANDARDIZED FINANCIAL & OPERATIONAL KPI FORMULAS (Single Source of Truth)
# ==============================================================================
def kpi_gross_sales(qty: Column, unit_price: Column) -> Column:
    return F.round(qty * F.coalesce(unit_price, F.lit(0.0)), 2)


def kpi_total_cost(qty: Column, unit_cost: Column) -> Column:
    return F.round(qty * F.coalesce(unit_cost, F.lit(0.0)), 2)


def kpi_net_sales(gross_sales: Column, discount_amount: Column) -> Column:
    return F.round(gross_sales - F.coalesce(discount_amount, F.lit(0.0)), 2)


def kpi_profit(net_sales: Column, total_cost: Column) -> Column:
    return F.round(net_sales - total_cost, 2)


def kpi_profit_margin_pct(profit: Column, net_sales: Column) -> Column:
    return F.when(
        net_sales > 0, F.round((profit / net_sales) * 100.0, 2)
    ).otherwise(F.lit(0.0))


def kpi_return_rate_pct(units_returned: Column, units_sold: Column) -> Column:
    return F.when(
        units_sold > 0, F.round((units_returned / units_sold) * 100.0, 2)
    ).otherwise(F.lit(0.0))


# ==============================================================================
# 2. REUSABLE DIMENSION, RLS & QUARANTINE HELPERS
# ==============================================================================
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


def prepare_customer_scd2_lookup(cust_df: DataFrame) -> DataFrame:
    """Marks each customer's earliest SCD2 version so pre-snapshot historical facts resolve cleanly."""
    w = Window.partitionBy("customer_id").orderBy(F.col("__START_AT").asc_nulls_last())
    return cust_df.select("customer_id", "customer_sk", "__START_AT", "__END_AT").withColumn(
        "_is_first_version", F.row_number().over(w) == 1
    )


def scd2_date_join_condition(fact_alias: str, cust_alias: str, date_col: str) -> Column:
    """Point-in-time SCD2 join for date-grain facts with earliest-version fallback."""
    return (
        (F.col(f"{fact_alias}.customer_id") == F.col(f"{cust_alias}.customer_id"))
        & (
            (F.col(f"{fact_alias}.{date_col}") >= F.to_date(F.col(f"{cust_alias}.__START_AT")))
            | F.col(f"{cust_alias}._is_first_version")
        )
        & (
            F.col(f"{cust_alias}.__END_AT").isNull()
            | (F.col(f"{fact_alias}.{date_col}") < F.to_date(F.col(f"{cust_alias}.__END_AT")))
        )
    )


def scd2_ts_join_condition(fact_alias: str, cust_alias: str, ts_col: str) -> Column:
    """Point-in-time SCD2 join for timestamp-grain facts with earliest-version fallback."""
    return (
        (F.col(f"{fact_alias}.customer_id") == F.col(f"{cust_alias}.customer_id"))
        & (
            (F.col(f"{fact_alias}.{ts_col}") >= F.col(f"{cust_alias}.__START_AT"))
            | F.col(f"{cust_alias}._is_first_version")
        )
        & (
            F.col(f"{cust_alias}.__END_AT").isNull()
            | (F.col(f"{fact_alias}.{ts_col}") < F.col(f"{cust_alias}.__END_AT"))
        )
    )


def summarize_quarantine_tables(table_keys: list) -> DataFrame:
    """Unions Silver quarantine audit columns (no raw PII) and aggregates counts by day & reason."""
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

# Cell 3: Conformed Dimensions — Master & Reference (M-54, M-55)

@dp.materialized_view(
    name=gold_ref("dim_region"),
    comment=(
        "Gold Region Dimension. Grain: 1 row per region_id. "
        "BK/SK: natural integer key region_id. sales_region is UPPERCASE for Unity Catalog RLS."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("valid_region_pk", "region_id IS NOT NULL AND sales_region IS NOT NULL")
def dim_region():
    df = spark.read.table(silver_ref("regions"))
    return df.select(
        F.col("region_id"),
        F.col("sales_region"),
        F.col("sales_district"),
    ).dropDuplicates(["region_id"])


@dp.materialized_view(
    name=gold_ref("dim_store"),
    comment=(
        "Gold Store Dimension enriched with Region attributes for RLS (M-54, M-67). "
        "Grain: 1 row per store_id. BK/SK: natural integer key store_id."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("valid_store_pk", "store_id IS NOT NULL")
@dp.expect("matched_store_region", "sales_region IS NOT NULL")
def dim_store():
    stores = spark.read.table(silver_ref("stores")).alias("s")
    regions = dp.read(gold_ref("dim_region")).alias("r")

    return (
        stores.join(regions, F.col("s.region_id") == F.col("r.region_id"), "left")
        .select(
            F.col("s.store_id"),
            F.col("s.region_id"),
            F.col("r.sales_region"),
            F.col("r.sales_district"),
            F.col("s.store_type"),
            F.col("s.store_name"),
            F.col("s.store_city"),
            F.col("s.store_state"),
            F.col("s.store_country"),
            F.col("s.total_sqft"),
            F.col("s.grocery_sqft"),
            F.col("s.first_opened_date"),
            F.col("s.last_remodel_date"),
        )
    )


@dp.materialized_view(
    name=gold_ref("dim_calendar"),
    comment=(
        "Gold Calendar Dimension. Grain: 1 row per calendar_date. "
        "BK: calendar_date. SK: smart integer key date_key (yyyyMMdd)."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("valid_date_key", "date_key IS NOT NULL AND calendar_date IS NOT NULL")
def dim_calendar():
    return spark.read.table(silver_ref("calendar")).select(
        "date_key",
        "calendar_date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day_of_week",
        "is_weekend",
    )


@dp.materialized_view(
    name=gold_ref("dim_promotion"),
    comment=(
        "Gold Promotion Dimension. Grain: 1 row per promotion_id. "
        "BK/SK: natural key promotion_id (normalized from promo_id in Silver)."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("valid_promotion_pk", "promotion_id IS NOT NULL")
def dim_promotion():
    df = spark.read.table(silver_ref("promotions"))
    cols = [c for c in df.columns if not c.startswith("_")]
    return df.select(*cols)

# COMMAND ----------



# COMMAND ----------

# Cell 4: Conformed Dimensions — Product (SCD1) & Customer (SCD2) (M-48, M-54, M-55)

@dp.materialized_view(
    name=gold_ref("dim_product"),
    comment=(
        "Gold Product Dimension (SCD Type 1) enriched with product family mapping at product_id grain. "
        "Grain: 1 row per product_id. BK/SK: natural integer key product_id."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("valid_product_pk", "product_id IS NOT NULL")
@dp.expect("valid_product_pricing", "product_retail_price >= 0 AND product_cost >= 0")
def dim_product():
    prods_df = spark.read.table(silver_ref("products"))
    fam_df = spark.read.table(silver_ref("products_family_map"))

    prod_cols = set(prods_df.columns)
    fam_cols = set(fam_df.columns)
    prods = prods_df.alias("p")

    # Join on product_id first to match silver_products_family_map grain and prevent fan-out
    if "product_id" in prod_cols and "product_id" in fam_cols:
        fam = fam_df.dropDuplicates(["product_id"]).alias("f")
        joined = prods.join(fam, F.col("p.product_id") == F.col("f.product_id"), "left")
        has_fam_join = True
    elif "product_category" in prod_cols and "product_category" in fam_cols:
        fam = fam_df.dropDuplicates(["product_category"]).alias("f")
        joined = prods.join(fam, F.col("p.product_category") == F.col("f.product_category"), "left")
        has_fam_join = True
    else:
        joined = prods
        has_fam_join = False

    select_exprs = [
        F.col("p.product_id"),
        F.col("p.product_brand"),
        F.col("p.product_name"),
        F.col("p.product_sku"),
        F.col("p.product_retail_price"),
        F.col("p.product_cost"),
    ]

    # Safely retain product_category from products and/or family map
    if "product_category" in prod_cols and has_fam_join and "product_category" in fam_cols:
        select_exprs.append(
            F.coalesce(F.col("p.product_category"), F.col("f.product_category")).alias("product_category")
        )
    elif "product_category" in prod_cols:
        select_exprs.append(F.col("p.product_category"))
    elif has_fam_join and "product_category" in fam_cols:
        select_exprs.append(F.col("f.product_category"))

    # Always expose product_family
    if has_fam_join and "product_family" in fam_cols:
        select_exprs.append(
            F.coalesce(F.col("f.product_family"), F.lit("General")).alias("product_family")
        )
    else:
        select_exprs.append(F.lit("General").alias("product_family"))

    # Carry optional product attributes cast in silver_products
    for col_name in ("product_weight", "recyclable", "low_fat"):
        if col_name in prod_cols:
            select_exprs.append(F.col(f"p.{col_name}"))

    # Carry optional taxonomy metadata from silver_products_family_map
    if has_fam_join:
        for col_name in ("product_department", "product_subcategory", "is_perishable", "effective_date"):
            if col_name in fam_cols and col_name not in prod_cols:
                select_exprs.append(F.col(f"f.{col_name}"))

    return joined.select(*select_exprs)


@dp.materialized_view(
    name=gold_ref("dim_customer"),
    comment=(
        "Gold Customer Dimension (SCD Type 2). Grain: 1 row per customer_id + __START_AT. "
        "BK: customer_id. SK: customer_sk = SHA-256(customer_id || __START_AT). "
        "Retains PII columns for Unity Catalog dynamic column masking & tags (M-48, M-68)."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("valid_customer_sk", "customer_sk IS NOT NULL AND customer_id IS NOT NULL")
def dim_customer():
    df = spark.read.table(silver_ref("customers_scd2"))
    business_cols = [
        c for c in df.columns if not c.startswith("_") or c in ("__START_AT", "__END_AT")
    ]

    return (
        df.select(*business_cols)
        .withColumn(
            "customer_sk",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("customer_id").cast("string"),
                    F.col("__START_AT").cast("string"),
                ),
                256,
            ),
        )
        .withColumn("is_current", F.col("__END_AT").isNull())
    )

# COMMAND ----------



# COMMAND ----------

# Cell 5: Enterprise Fact Tables — POS Sales & Returns (M-53, M-55, M-57)

@dp.materialized_view(
    name=gold_ref("fact_sales"),
    comment=(
        "Gold POS Sales Fact Table. Grain: 1 row per POS transaction line. "
        "BK: composite (transaction_date, stock_date, product_id, customer_id, store_id, quantity). "
        "SK: sales_key (SHA-256 transaction_hash_id). Point-in-time SCD2 join to dim_customer; includes sales_region for RLS."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["transaction_date", "sales_region"],
)
@dp.expect("valid_sales_key", "sales_key IS NOT NULL")
@dp.expect("matched_customer_sk", "customer_sk IS NOT NULL")
@dp.expect("matched_sales_region", "sales_region <> 'UNKNOWN'")
@dp.expect("non_negative_net_sales", "net_sales >= 0")
def fact_sales():
    txn_df = spark.read.table(silver_ref("transactions"))
    has_stock_date = "stock_date" in txn_df.columns
    txn = txn_df.alias("t")

    prod = dp.read(gold_ref("dim_product")).alias("p")
    store = dp.read(gold_ref("dim_store")).alias("s")
    cal = dp.read(gold_ref("dim_calendar")).alias("d")
    cust = prepare_customer_scd2_lookup(dp.read(gold_ref("dim_customer"))).alias("c")

    joined = (
        txn.join(prod, F.col("t.product_id") == F.col("p.product_id"), "left")
        .join(store, F.col("t.store_id") == F.col("s.store_id"), "left")
        .join(cal, F.col("t.transaction_date") == F.col("d.calendar_date"), "left")
        .join(cust, scd2_date_join_condition("t", "c", "transaction_date"), "left")
    )

    gross_sales = kpi_gross_sales(F.col("t.quantity"), F.col("p.product_retail_price"))
    discount_amount = F.lit(0.0)
    net_sales = kpi_net_sales(gross_sales, discount_amount)
    total_cost = kpi_total_cost(F.col("t.quantity"), F.col("p.product_cost"))
    profit = kpi_profit(net_sales, total_cost)
    profit_margin_pct = kpi_profit_margin_pct(profit, net_sales)

    select_cols = [
        F.col("t.transaction_hash_id").alias("sales_key"),
        F.col("d.date_key"),
        F.col("t.transaction_date"),
        F.col("t.customer_id"),
        F.col("c.customer_sk"),
        F.col("t.product_id"),
        F.col("t.store_id"),
        F.col("s.region_id"),
        F.coalesce(F.col("s.sales_region"), F.lit("UNKNOWN")).alias("sales_region"),
        F.col("t.quantity"),
        F.col("p.product_retail_price").alias("unit_retail_price"),
        F.col("p.product_cost").alias("unit_cost"),
        gross_sales.alias("gross_sales"),
        discount_amount.alias("discount_amount"),
        net_sales.alias("net_sales"),
        total_cost.alias("total_cost"),
        profit.alias("profit"),
        profit_margin_pct.alias("profit_margin_pct"),
    ]

    if has_stock_date:
        select_cols.extend([
            F.col("t.stock_date"),
            F.datediff(F.col("t.transaction_date"), F.col("t.stock_date")).alias("days_in_stock"),
        ])

    return joined.select(*select_cols)


@dp.materialized_view(
    name=gold_ref("fact_returns"),
    comment=(
        "Gold Product Returns Fact Table. Grain: 1 row per return line event. "
        "BK: composite (return_date, product_id, store_id, quantity). "
        "SK: return_key (SHA-256 return_hash_id). Includes sales_region for RLS."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["return_date", "sales_region"],
)
@dp.expect("valid_return_key", "return_key IS NOT NULL")
@dp.expect("matched_return_region", "sales_region <> 'UNKNOWN'")
def fact_returns():
    ret = spark.read.table(silver_ref("returns")).alias("r")
    prod = dp.read(gold_ref("dim_product")).alias("p")
    store = dp.read(gold_ref("dim_store")).alias("s")
    cal = dp.read(gold_ref("dim_calendar")).alias("d")

    return (
        ret.join(prod, F.col("r.product_id") == F.col("p.product_id"), "left")
        .join(store, F.col("r.store_id") == F.col("s.store_id"), "left")
        .join(cal, F.col("r.return_date") == F.col("d.calendar_date"), "left")
        .select(
            F.col("r.return_hash_id").alias("return_key"),
            F.col("d.date_key"),
            F.col("r.return_date"),
            F.col("r.product_id"),
            F.col("r.store_id"),
            F.col("s.region_id"),
            F.coalesce(F.col("s.sales_region"), F.lit("UNKNOWN")).alias("sales_region"),
            F.col("r.quantity").alias("return_quantity"),
            kpi_gross_sales(F.col("r.quantity"), F.col("p.product_retail_price")).alias("return_value"),
        )
    )

# COMMAND ----------



# COMMAND ----------

# Cell 6: Enterprise Fact Tables — Batch JSON Order Amendments (M-53, M-55)

@dp.materialized_view(
    name=gold_ref("fact_order_amendments"),
    comment=(
        "Gold Order Amendments Header Fact Table. Grain: 1 row per amendment_id. "
        "BK/SK: natural unique amendment_id (links to order_id & dim_customer via customer_sk). "
        "Preserves currency (USD/CAD/MXN) and includes conformed UPPERCASE sales_region for RLS."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["amendment_date", "sales_region"],
)
@dp.expect("valid_amendment_id", "amendment_id IS NOT NULL AND order_id IS NOT NULL")
@dp.expect("matched_amendment_region", "sales_region <> 'UNKNOWN'")
def fact_order_amendments():
    amend_df = spark.read.table(silver_ref("order_amendments"))
    amend_cols = set(amend_df.columns)
    amend = amend_df.withColumn("amendment_date", F.to_date(F.col("event_timestamp"))).alias("a")

    reg = dp.read(gold_ref("dim_region")).alias("r")
    store = dp.read(gold_ref("dim_store")).alias("s")
    cal = dp.read(gold_ref("dim_calendar")).alias("d")
    cust = prepare_customer_scd2_lookup(dp.read(gold_ref("dim_customer"))).alias("c")

    promo_df = dp.read(gold_ref("dim_promotion"))
    can_join_promo = "promo_code" in amend_cols and "promotion_code" in promo_df.columns

    joined = (
        amend.join(reg, F.col("a.region_id") == F.col("r.region_id"), "left")
        .join(store, F.col("a.store_id") == F.col("s.store_id"), "left")
        .join(cal, F.col("a.amendment_date") == F.col("d.calendar_date"), "left")
        .join(cust, scd2_ts_join_condition("a", "c", "event_timestamp"), "left")
    )

    if can_join_promo:
        promo = (
            promo_df.filter(F.col("promotion_code").isNotNull())
            .dropDuplicates(["promotion_code"])
            .alias("pm")
        )
        joined = joined.join(promo, F.col("a.promo_code") == F.col("pm.promotion_code"), "left")

    region_fallback = F.col("a.region") if "region" in amend_cols else None

    return joined.select(
        F.col("a.amendment_id"),
        F.col("a.order_id"),
        F.col("d.date_key"),
        F.col("a.amendment_date"),
        F.col("a.event_timestamp"),
        F.col("a.customer_id"),
        F.col("c.customer_sk"),
        F.col("a.store_id"),
        F.col("a.region_id"),
        resolve_sales_region("r", "s", region_fallback).alias("sales_region"),
        F.col("a.amendment_type"),
        F.col("a.status"),
        F.col("a.currency"),
        (
            F.round(F.col("a.total_adjustment_amount"), 2)
            if "total_adjustment_amount" in amend_cols
            else F.lit(0.0)
        ).alias("total_adjustment_amount"),
        (
            F.size(F.col("a.amended_items"))
            if "amended_items" in amend_cols
            else F.lit(0)
        ).alias("amended_item_count"),
        (
            F.col("a.requested_by")
            if "requested_by" in amend_cols
            else F.lit(None).cast("string")
        ).alias("requested_by"),
        (
            F.col("a.promo_code")
            if "promo_code" in amend_cols
            else F.lit(None).cast("string")
        ).alias("promo_code"),
        (
            F.col("pm.promotion_id")
            if can_join_promo
            else F.lit(None).cast("string")
        ).alias("promotion_id"),
    )


@dp.materialized_view(
    name=gold_ref("fact_order_amendment_items"),
    comment=(
        "Gold Order Amendment Line Items Fact Table. Grain: 1 row per amendment_id + item_seq. "
        "BK: composite (amendment_id, item_seq). SK: amendment_item_key = SHA-256(amendment_id || item_seq). "
        "Includes conformed UPPERCASE sales_region for UC RLS."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["amendment_date", "sales_region"],
)
@dp.expect("valid_amendment_item_key", "amendment_item_key IS NOT NULL AND product_id IS NOT NULL")
def fact_order_amendment_items():
    amend_df = spark.read.table(silver_ref("order_amendments"))
    amend_cols = set(amend_df.columns)

    reg = dp.read(gold_ref("dim_region")).alias("r")
    store = dp.read(gold_ref("dim_store")).alias("s")
    cal = dp.read(gold_ref("dim_calendar")).alias("d")

    base = amend_df.withColumn("amendment_date", F.to_date(F.col("event_timestamp")))
    exploded = (
        base.select(
            "amendment_id",
            "order_id",
            "amendment_date",
            "event_timestamp",
            "customer_id",
            "store_id",
            "region_id",
            *(["region"] if "region" in amend_cols else []),
            "amendment_type",
            "status",
            "currency",
            F.posexplode_outer("amended_items").alias("item_seq", "item"),
        )
        .alias("a")
    )

    region_fallback = F.col("a.region") if "region" in amend_cols else None
    qty_delta = F.col("a.item.new_quantity") - F.col("a.item.old_quantity")
    line_adj = F.coalesce(
        F.col("a.item.line_adjustment_amount"),
        F.round(qty_delta * F.col("a.item.unit_price"), 2),
    )

    return (
        exploded.join(reg, F.col("a.region_id") == F.col("r.region_id"), "left")
        .join(store, F.col("a.store_id") == F.col("s.store_id"), "left")
        .join(cal, F.col("a.amendment_date") == F.col("d.calendar_date"), "left")
        .select(
            F.sha2(
                F.concat_ws("||", F.col("a.amendment_id"), F.col("a.item_seq").cast("string")),
                256,
            ).alias("amendment_item_key"),
            F.col("a.amendment_id"),
            F.col("a.item_seq"),
            F.col("a.order_id"),
            F.col("d.date_key"),
            F.col("a.amendment_date"),
            F.col("a.customer_id"),
            F.col("a.store_id"),
            F.col("a.region_id"),
            resolve_sales_region("r", "s", region_fallback).alias("sales_region"),
            F.col("a.item.product_id").alias("product_id"),
            F.col("a.amendment_type"),
            F.col("a.status"),
            F.col("a.currency"),
            F.col("a.item.old_quantity").alias("old_quantity"),
            F.col("a.item.new_quantity").alias("new_quantity"),
            qty_delta.alias("quantity_delta"),
            F.round(F.col("a.item.unit_price"), 2).alias("unit_price"),
            F.round(line_adj, 2).alias("line_adjustment_amount"),
        )
    )

# COMMAND ----------



# COMMAND ----------

# Cell 7: Business Summary & Operational Quality Materialized Views (M-56, M-57)

@dp.materialized_view(
    name=gold_ref("gold_revenue_by_region"),
    comment=(
        "Executive & Regional Manager summary: Revenue, Cost, Profit, and Margin by Region & Month. "
        "Grain: 1 row per sales_region + year + month."
    ),
    table_properties={"quality": "gold"},
)
def gold_revenue_by_region():
    fs = dp.read(gold_ref("fact_sales")).alias("f")
    cal = dp.read(gold_ref("dim_calendar")).alias("d")

    return (
        fs.join(cal, F.col("f.date_key") == F.col("d.date_key"), "left")
        .groupBy("f.sales_region", "d.year", "d.month", "d.month_name")
        .agg(
            F.count("f.sales_key").alias("transaction_count"),
            F.sum("f.quantity").alias("total_units_sold"),
            F.round(F.sum("f.gross_sales"), 2).alias("total_gross_sales"),
            F.round(F.sum("f.net_sales"), 2).alias("total_net_sales"),
            F.round(F.sum("f.total_cost"), 2).alias("total_cost"),
            F.round(F.sum("f.profit"), 2).alias("total_profit"),
        )
        .withColumn(
            "profit_margin_pct",
            kpi_profit_margin_pct(F.col("total_profit"), F.col("total_net_sales")),
        )
    )


@dp.materialized_view(
    name=gold_ref("gold_profit_by_category"),
    comment=(
        "Product & Category profitability summary for Sales & Profit Dashboard. "
        "Grain: 1 row per year + month + product_brand + product_family (+ product_category if present)."
    ),
    table_properties={"quality": "gold"},
)
def gold_profit_by_category():
    fs = dp.read(gold_ref("fact_sales")).alias("f")
    prod_df = dp.read(gold_ref("dim_product"))
    prod = prod_df.alias("p")
    cal = dp.read(gold_ref("dim_calendar")).alias("d")

    group_cols = ["d.year", "d.month", "p.product_brand"]
    if "product_family" in prod_df.columns:
        group_cols.append("p.product_family")
    if "product_category" in prod_df.columns:
        group_cols.append("p.product_category")

    return (
        fs.join(prod, F.col("f.product_id") == F.col("p.product_id"), "left")
        .join(cal, F.col("f.date_key") == F.col("d.date_key"), "left")
        .groupBy(*group_cols)
        .agg(
            F.sum("f.quantity").alias("units_sold"),
            F.round(F.sum("f.gross_sales"), 2).alias("gross_sales"),
            F.round(F.sum("f.net_sales"), 2).alias("net_sales"),
            F.round(F.sum("f.total_cost"), 2).alias("total_cost"),
            F.round(F.sum("f.profit"), 2).alias("total_profit"),
        )
        .withColumn(
            "profit_margin_pct",
            kpi_profit_margin_pct(F.col("total_profit"), F.col("net_sales")),
        )
    )


@dp.materialized_view(
    name=gold_ref("gold_returns_by_month"),
    comment=(
        "Returns Analysis summary: Units Sold vs Returned, Return Rate %, and Return Value by Month & Region. "
        "Grain: 1 row per year + month + sales_region."
    ),
    table_properties={"quality": "gold"},
)
def gold_returns_by_month():
    cal = dp.read(gold_ref("dim_calendar"))

    sales_agg = (
        dp.read(gold_ref("fact_sales")).alias("f")
        .join(cal.alias("d"), F.col("f.date_key") == F.col("d.date_key"), "left")
        .groupBy("d.year", "d.month", "f.sales_region")
        .agg(
            F.sum("f.quantity").alias("units_sold"),
            F.round(F.sum("f.net_sales"), 2).alias("net_sales"),
        )
    )

    ret_agg = (
        dp.read(gold_ref("fact_returns")).alias("r")
        .join(cal.alias("d"), F.col("r.date_key") == F.col("d.date_key"), "left")
        .groupBy("d.year", "d.month", "r.sales_region")
        .agg(
            F.sum("r.return_quantity").alias("units_returned"),
            F.round(F.sum("r.return_value"), 2).alias("return_value"),
        )
    )

    return (
        sales_agg.join(ret_agg, ["year", "month", "sales_region"], "full_outer")
        .na.fill(0, ["units_sold", "net_sales", "units_returned", "return_value"])
        .withColumn(
            "return_rate_pct",
            kpi_return_rate_pct(F.col("units_returned"), F.col("units_sold")),
        )
    )

@dp.materialized_view(
    name=gold_ref("gold_customer_analytics"),
    comment=(
        "Customer Analytics summary: LTV, Transactions, Units Bought, "
        "Avg Basket, Acquisition Cohort, and Behavioral Loyalty Score & Tier. "
        "Grain: 1 row per customer_id + sales_region."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["sales_region", "loyalty_tier"],
)
def gold_customer_analytics():

    fs = dp.read(gold_ref("fact_sales"))

    # Step 1: Calculate basket-level sales
    # One basket per customer, transaction date and store within a region

    baskets = (
        fs.filter(
            F.col("customer_id").isNotNull()
            & F.col("transaction_date").isNotNull()
        )
        .groupBy(
            "customer_id",
            "sales_region",
            "transaction_date",
            "store_id"
        )
        .agg(
            F.sum("net_sales").alias("basket_sales"),
            F.sum("quantity").alias("basket_units"),
        )
    )

    # Step 2: Identify customers purchasing on different days

    repeat_buyer = (
        F.col("last_purchase_date") > F.col("first_purchase_date")
    )

    # Step 3: Calculate customer-level business measures

    base = (
        baskets.groupBy("customer_id", "sales_region")
        .agg(
            F.count("*").alias("total_transactions"),

            F.sum("basket_units").alias("total_units_purchased"),

            F.round(
                F.sum("basket_sales"), 2
            ).alias("lifetime_value"),

            F.round(
                F.sum("basket_sales") / F.count("*"), 2
            ).alias("avg_basket_value"),

            F.min("transaction_date").alias("first_purchase_date"),

            F.max("transaction_date").alias("last_purchase_date"),
        )
        .withColumn(
            "cohort_month",
            F.date_trunc("MONTH", F.col("first_purchase_date"))
        )
        .withColumn(
            "customer_tenure_days",
            F.datediff(
                F.col("last_purchase_date"),
                F.col("first_purchase_date")
            ),
        )
        .withColumn(
            "is_repeat_customer",
            F.when(repeat_buyer, F.lit(1.0))
             .otherwise(F.lit(0.0)),
        )
        .withColumn(
            "repeat_status",
            F.when(repeat_buyer, F.lit("Repeat Buyer"))
             .otherwise(F.lit("One-Time Buyer")),
        )
        .withColumn(
            "freq_pct",
            F.percent_rank().over(Window.orderBy("total_transactions"))
        )
        .withColumn(
            "ltv_pct",
            F.percent_rank().over(Window.orderBy("lifetime_value"))
        )
        .withColumn(
            "units_pct",
            F.percent_rank().over(Window.orderBy("total_units_purchased"))
        )
        .withColumn(
            "recency_pct",
            F.percent_rank().over(Window.orderBy("last_purchase_date"))
        )
    )

    # Step 4: Calculate behavioral loyalty score

    scored = base.withColumn(
        "loyalty_score",
        F.round(
            (
                F.lit(0.35) * F.col("freq_pct")
                + F.lit(0.35) * F.col("ltv_pct")
                + F.lit(0.15) * F.col("units_pct")
                + F.lit(0.15) * F.col("recency_pct")
            ) * F.lit(100.0),
            1,
        ),
    )

    # Step 5: Assign loyalty tiers and customer segments

    return (
        scored.withColumn(
            "loyalty_tier",
            F.when(
                F.col("is_repeat_customer") == 0,
                F.lit("4. One-Time Buyer")
            )
            .when(
                F.col("loyalty_score") >= 75.0,
                F.lit("1. Champion Loyal")
            )
            .when(
                F.col("loyalty_score") >= 50.0,
                F.lit("2. Core Loyal")
            )
            .otherwise(F.lit("3. Developing Repeat")),
        )
        .withColumn(
            "customer_segment",
            F.col("loyalty_tier")
        )
        .withColumn(
            "ltv_spend_bucket",
            F.when(F.col("lifetime_value") < 10, F.lit("1. Under $10"))
             .when(F.col("lifetime_value") < 25, F.lit("2. $10 - $25"))
             .when(F.col("lifetime_value") < 50, F.lit("3. $25 - $50"))
             .when(F.col("lifetime_value") < 100, F.lit("4. $50 - $100"))
             .otherwise(F.lit("5. $100+")),
        )
        .withColumn(
            "units_purchased_bucket",
            F.when(F.col("total_units_purchased") <= 5, F.lit("1. 1-5 Units"))
             .when(F.col("total_units_purchased") <= 15, F.lit("2. 6-15 Units"))
             .when(F.col("total_units_purchased") <= 30, F.lit("3. 16-30 Units"))
             .when(F.col("total_units_purchased") <= 60, F.lit("4. 31-60 Units"))
             .otherwise(F.lit("5. 60+ Units")),
        )
        .drop("freq_pct", "ltv_pct", "units_pct", "recency_pct")
    )


@dp.materialized_view(
    name=gold_ref("gold_amendments_summary"),
    comment=(
        "Order Amendments summary separated by currency (USD/CAD/MXN) to avoid cross-currency mixing. "
        "Grain: 1 row per year + month + sales_region + amendment_type + status + currency."
    ),
    table_properties={"quality": "gold"},
)
def gold_amendments_summary():
    fa = dp.read(gold_ref("fact_order_amendments")).alias("a")
    cal = dp.read(gold_ref("dim_calendar")).alias("d")

    return (
        fa.join(cal, F.col("a.date_key") == F.col("d.date_key"), "left")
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


@dp.materialized_view(
    name=gold_ref("gold_batch_data_quality_summary"),
    comment=(
        "Aggregated quarantine failure counts across Silver batch pipelines (no raw PII rows). "
        "Grain: 1 row per quarantine_date + source_table + quarantine_reason."
    ),
    table_properties={"quality": "gold"},
)
def gold_batch_data_quality_summary():
    return summarize_quarantine_tables([
        "quarantine_transactions",
        "quarantine_returns",
        "quarantine_order_amendments",
    ])
