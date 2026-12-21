"""Unit tests for gold_batch KPI, return, rounding, and currency-isolation helpers."""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from src.helpers.transformations import (
    FINANCIAL_ROLLUP_TOLERANCE,
    build_amendments_summary,
    build_returns_by_month,
    kpi_gross_sales,
    kpi_net_sales,
    kpi_profit,
    kpi_profit_margin_pct,
    kpi_return_rate_pct,
    kpi_total_cost,
)


def test_gold_financial_kpis_and_return_value_math(spark):
    df = spark.createDataFrame(
        [(4, 12.50, 6.25, 5.00, 1)],
        ["qty", "unit_price", "unit_cost", "discount", "return_qty"],
    )
    row = (
        df.withColumn("gross_sales", kpi_gross_sales(F.col("qty"), F.col("unit_price")))
        .withColumn("total_cost", kpi_total_cost(F.col("qty"), F.col("unit_cost")))
        .withColumn("net_sales", kpi_net_sales(F.col("gross_sales"), F.col("discount")))
        .withColumn("profit", kpi_profit(F.col("net_sales"), F.col("total_cost")))
        .withColumn("profit_margin_pct", kpi_profit_margin_pct(F.col("profit"), F.col("net_sales")))
        .withColumn("return_value", kpi_gross_sales(F.col("return_qty"), F.col("unit_price")))
        .withColumn("return_rate_pct", kpi_return_rate_pct(F.col("return_qty"), F.col("qty")))
        .collect()[0]
    )
    assert row["gross_sales"] == pytest.approx(50.00, abs=0.01)
    assert row["total_cost"] == pytest.approx(25.00, abs=0.01)
    assert row["net_sales"] == pytest.approx(45.00, abs=0.01)
    assert row["profit"] == pytest.approx(20.00, abs=0.01)
    assert row["profit_margin_pct"] == pytest.approx(44.44, abs=0.01)
    assert row["return_value"] == pytest.approx(12.50, abs=0.01)
    assert row["return_rate_pct"] == pytest.approx(25.00, abs=0.01)


def test_gold_kpis_zero_null_denominators_and_negative_adjustments(spark):
    schema = StructType([
        StructField("case_id", StringType(), False),
        StructField("profit", DoubleType(), True),
        StructField("net_sales", DoubleType(), True),
        StructField("units_returned", IntegerType(), True),
        StructField("units_sold", IntegerType(), True),
        StructField("gross_sales", DoubleType(), True),
        StructField("discount", DoubleType(), True),
    ])
    df = spark.createDataFrame(
        [
            ("zero_denoms", 10.0, 0.0, 2, 0, 10.0, None),
            ("null_denoms", 10.0, None, 1, None, 10.0, 0.0),
            ("neg_net_sales", -15.0, -5.0, 3, 10, 5.0, 10.0),
            ("loss_pos_net", -10.0, 50.0, 0, 5, 50.0, 0.0),
        ],
        schema=schema,
    )
    rows = {
        r["case_id"]: r
        for r in df.withColumn("adj_net", kpi_net_sales(F.col("gross_sales"), F.col("discount")))
        .withColumn("margin", kpi_profit_margin_pct(F.col("profit"), F.col("net_sales")))
        .withColumn("ret_rate", kpi_return_rate_pct(F.col("units_returned"), F.col("units_sold")))
        .collect()
    }
    assert rows["zero_denoms"]["adj_net"] == pytest.approx(10.0, abs=0.01)
    assert rows["zero_denoms"]["margin"] == 0.0
    assert rows["zero_denoms"]["ret_rate"] == 0.0

    assert rows["null_denoms"]["margin"] == 0.0
    assert rows["null_denoms"]["ret_rate"] == 0.0

    assert rows["neg_net_sales"]["adj_net"] == pytest.approx(-5.0, abs=0.01)
    assert rows["neg_net_sales"]["margin"] == 0.0
    assert rows["neg_net_sales"]["ret_rate"] == pytest.approx(30.0, abs=0.01)

    assert rows["loss_pos_net"]["margin"] == pytest.approx(-20.0, abs=0.01)


def test_gold_returns_by_month_handles_returns_without_sales(spark):
    cal = spark.createDataFrame(
        [(20261201, 2026, 12), (20261101, 2026, 11)], ["date_key", "year", "month"]
    )
    sales = spark.createDataFrame(
        [(20261201, "USA", 10, 100.0)], ["date_key", "sales_region", "quantity", "net_sales"]
    )
    returns = spark.createDataFrame(
        [(20261201, "USA", 2, 20.0), (20261101, "USA", 3, 30.0)],
        ["date_key", "sales_region", "return_quantity", "return_value"],
    )
    rows = {
        r["month"]: r for r in build_returns_by_month(sales, returns, cal).collect()
    }
    assert rows[12]["return_rate_pct"] == pytest.approx(20.0, abs=0.01)
    assert rows[11]["units_sold"] == 0
    assert rows[11]["return_rate_pct"] == 0.0
    assert rows[11]["return_value"] == pytest.approx(30.0, abs=0.01)


def test_gold_amendments_summary_isolates_currencies_and_approved_totals(spark):
    cal = spark.createDataFrame([(20261204, 2026, 12)], ["date_key", "year", "month"])
    amendments = spark.createDataFrame(
        [
            ("A1", 20261204, "USA", "QTY_UPDATE", "APPROVED", "USD", 2, 10.0),
            ("A2", 20261204, "USA", "QTY_UPDATE", "PENDING", "USD", 1, -4.0),
            ("A3", 20261204, "CANADA", "QTY_UPDATE", "APPROVED", "CAD", 1, 15.0),
            ("A4", 20261204, "MEXICO", "QTY_UPDATE", "APPROVED", "MXN", 3, 250.0),
        ],
        [
            "amendment_id",
            "date_key",
            "sales_region",
            "amendment_type",
            "status",
            "currency",
            "amended_item_count",
            "total_adjustment_amount",
        ],
    )
    rows = build_amendments_summary(amendments, cal).collect()
    assert len(rows) == 4
    by_curr_status = {(r["currency"], r["status"]): r for r in rows}
    assert by_curr_status[("USD", "APPROVED")]["approved_adjustment_amount"] == pytest.approx(10.0)
    assert by_curr_status[("USD", "PENDING")]["approved_adjustment_amount"] == 0.0
    assert by_curr_status[("CAD", "APPROVED")]["total_adjustment_amount"] == pytest.approx(15.0)
    assert by_curr_status[("MXN", "APPROVED")]["total_adjustment_amount"] == pytest.approx(250.0)


def test_gold_multi_line_rounding_tolerance(spark):
    df = spark.createDataFrame([(1, 0.3333), (1, 0.3333), (1, 0.3334)], ["qty", "unit_price"])
    summed = (
        df.withColumn("line_gross", kpi_gross_sales(F.col("qty"), F.col("unit_price")))
        .agg(F.round(F.sum("line_gross"), 2).alias("total"))
        .collect()[0]["total"]
    )
    exact_unrounded = 0.3333 + 0.3333 + 0.3334
    assert abs(summed - exact_unrounded) <= FINANCIAL_ROLLUP_TOLERANCE
