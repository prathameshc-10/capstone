# Databricks notebook source
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def get_spark() -> SparkSession:
    return (
        SparkSession.getActiveSession()
        or SparkSession.builder.master("local[2]").appName("maven_unit_tests").getOrCreate()
    )


TEST_ORDER_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("items", ArrayType(StructType([
        StructField("product_id", IntegerType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
    ])), True),
    StructField("promotion_groups", ArrayType(ArrayType(StringType())), True),
    StructField("order_total", DoubleType(), True),
])


def test_json_flatten_explode_and_reconciliation():
    spark = get_spark()
    sample_valid = (
        '{"event_id":"EVT-1","order_id":"ORD-1",'
        '"items":[{"product_id":10,"quantity":2,"unit_price":3.50},{"product_id":20,"quantity":1,"unit_price":5.00}],'
        '"promotion_groups":[["WELCOME10"],["FESTIVE","WELCOME10"]],"order_total":12.00}'
    )
    sample_bad = '{"event_id":"EVT-BAD","order_id":"ORD-BAD","items":'

    df = spark.createDataFrame([(sample_valid,), (sample_bad,)], ["raw_json"])
    parsed = (
        df.withColumn("diag_id", F.get_json_object("raw_json", "$.event_id"))
          .withColumn("cand_schema", F.schema_of_json(F.lit(sample_valid)))
          .withColumn("p", F.from_json("raw_json", TEST_ORDER_SCHEMA))
          .withColumn("promos", F.array_distinct(F.coalesce(F.flatten("p.promotion_groups"), F.array().cast("array<string>"))))
    )

    assert parsed.filter(F.col("p.event_id").isNotNull()).count() == 1
    assert parsed.filter(F.col("p.event_id").isNull()).count() == 1

    promos = parsed.filter(F.col("p.event_id").isNotNull()).select("promos").collect()[0][0]

    promos = parsed.filter(F.col("p").isNotNull()).select("promos").collect()[0][0]
    assert set(promos) == {"WELCOME10", "FESTIVE"}

    header_sum = parsed.filter(F.col("p").isNotNull()).select(F.col("p.order_total")).collect()[0][0]
    lines_sum = (
        parsed.filter(F.col("p").isNotNull())
              .withColumn("item", F.explode_outer("p.items"))
              .agg(F.round(F.sum(F.col("item.quantity") * F.col("item.unit_price")), 2))
              .collect()[0][0]
    )
    assert abs(header_sum - lines_sum) < 0.01


def test_ansi_safe_flexible_date_and_kpi_math():
    spark = get_spark()
    df = spark.createDataFrame(
        [("2025-04-15", 4, 10.0, 6.0), ("4/15/2025", 2, 5.0, 3.0), ("99/99/2025", -1, 10.0, 5.0)],
        ["raw_dt", "qty", "price", "cost"],
    )
    out = (
        df.withColumn(
            "parsed_dt",
            F.coalesce(
                F.expr("try_to_date(raw_dt, 'yyyy-MM-dd')"),
                F.expr("try_to_date(raw_dt, 'M/d/yyyy')"),
            ),
        )
        .withColumn("net_sales", F.round(F.col("qty") * F.col("price"), 2))
        .withColumn("total_cost", F.round(F.col("qty") * F.col("cost"), 2))
        .withColumn("profit", F.round(F.col("net_sales") - F.col("total_cost"), 2))
    )
    rows = out.collect()
    assert str(rows[0]["parsed_dt"]) == "2025-04-15" and rows[0]["profit"] == 16.0
    assert str(rows[1]["parsed_dt"]) == "2025-04-15" and rows[1]["profit"] == 4.0
    assert rows[2]["parsed_dt"] is None


def run_databricks_gold_smoke_checks(catalog: str):
    spark = get_spark()
    required_objects = [
        f"{catalog}.gold.dim_customer",
        f"{catalog}.gold.dim_product",
        f"{catalog}.gold.dim_store",
        f"{catalog}.gold.fact_sales",
        f"{catalog}.gold.fact_returns",
        f"{catalog}.gold.vw_secure_customer_sales",
        f"{catalog}.semantic.sales_transactions",
    ]
    for obj in required_objects:
        assert spark.catalog.tableExists(obj), f"Smoke test FAILED: Missing `{obj}`"

    sales_cnt = spark.table(f"{catalog}.gold.fact_sales").count()
    assert sales_cnt > 0, f"Smoke test FAILED: `{catalog}.gold.fact_sales` has 0 rows!"

    masks_cnt = (
        spark.table(f"{catalog}.information_schema.column_masks")
        .filter(F.col("table_schema") == "gold")
        .count()
    )
    rls_cnt = (
        spark.table(f"{catalog}.information_schema.row_filters")
        .filter(F.col("table_schema") == "gold")
        .count()
    )
    assert masks_cnt >= 10 and rls_cnt >= 8, (
        f"Smoke test FAILED: Expected UC masks/RLS on `{catalog}.gold`, found masks={masks_cnt}, rls={rls_cnt}"
    )
    print(f"Post-deploy smoke checks PASSED on `{catalog}` (fact_sales={sales_cnt:,}, masks={masks_cnt}, rls={rls_cnt}).")


if "DATABRICKS_RUNTIME_VERSION" in os.environ:
    test_json_flatten_explode_and_reconciliation()
    test_ansi_safe_flexible_date_and_kpi_math()
    try:
        target_cat = dbutils.widgets.get("catalog").strip()
    except Exception:
        target_cat = "maven_dev"
    run_databricks_gold_smoke_checks(target_cat)