"""Unit tests for silver_batch pure transformation, parsing, hashing, and quarantine helpers."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pyspark.sql import Row, functions as F

import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from src.helpers.transformations import (
    add_row_hash,
    cast_columns,
    deduplicate_latest,
    find_orphan_fk_rows,
    parse_flexible_date,
    parse_flexible_timestamp,
    stage_order_amendments,
    stage_pos_transactions,
    stage_returns,
    standardize_string_cols,
)


def test_standardize_string_cols_trim_case_empty_to_null_and_skip_metadata(spark):
    df = spark.createDataFrame(
        [("  west  ", "   ", "  keep case  ", "  _meta_raw  ")],
        ["sales_region", "city", "notes", "_source_file"],
    )
    result = standardize_string_cols(df, upper_cols=["sales_region"]).collect()[0]

    assert result["sales_region"] == "WEST"
    assert result["city"] is None
    assert result["notes"] == "keep case"
    assert result["_source_file"] == "  _meta_raw  "


@pytest.mark.parametrize(
    ("raw_date", "expected"),
    [
        ("2026-12-04", date(2026, 12, 4)),
        ("12/04/2026", date(2026, 12, 4)),
        ("1/5/2026", date(2026, 1, 5)),
        ("04-12-2026", date(2026, 12, 4)),
        ("  2026-07-09  ", date(2026, 7, 9)),
        ("99/99/2025", None),
        ("2025-13-45", None),
        ("NOT_A_DATE", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_flexible_date_ansi_safe(spark, raw_date, expected):
    schema = StructType([StructField("raw_date", StringType(), True)])
    df = spark.createDataFrame([(raw_date,)], schema=schema).withColumn(
        "parsed", parse_flexible_date("raw_date")
    )
    assert df.collect()[0]["parsed"] == expected


def test_try_to_timestamp_handles_strings_native_timestamps_and_invalid_values(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        native_ts = datetime(2026, 12, 4, 8, 30, 0, tzinfo=timezone.utc)
        str_schema = StructType([StructField("ts_val", StringType(), True)])
        str_df = (
            spark.createDataFrame(
                [
                    ("2026-12-04T08:30:00+00:00",),
                    ("2026-12-04 08:30:00",),
                    ("NOT_A_TIMESTAMP",),
                    (None,),
                ],
                schema=str_schema,
            )
            .withColumn("parsed", parse_flexible_timestamp("ts_val"))
            .withColumn("parsed_utc", F.date_format(F.col("parsed"), "yyyy-MM-dd HH:mm:ss"))
        )
        str_rows = str_df.collect()
        assert isinstance(str_rows[0]["parsed"], datetime)
        assert str_rows[0]["parsed_utc"] == "2026-12-04 08:30:00"
        assert str_rows[1]["parsed_utc"] == "2026-12-04 08:30:00"
        assert str_rows[2]["parsed"] is None
        assert str_rows[3]["parsed"] is None

        native_schema = StructType([StructField("ts_val", TimestampType(), True)])
        native_df = (
            spark.createDataFrame([(native_ts,), (None,)], schema=native_schema)
            .withColumn("parsed", parse_flexible_timestamp("ts_val"))
            .withColumn("parsed_utc", F.date_format(F.col("parsed"), "yyyy-MM-dd HH:mm:ss"))
        )
        native_rows = native_df.collect()
        assert isinstance(native_rows[0]["parsed"], datetime)
        assert native_rows[0]["parsed_utc"] == "2026-12-04 08:30:00"
        assert native_rows[1]["parsed"] is None
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_cast_columns_ansi_safe_try_cast(spark):
    df = spark.createDataFrame(
        [("42", "3.5"), ("BAD_INT", "NaN_PRICE")],
        ["qty", "price"],
    )
    rows = cast_columns(df, {"qty": "int", "price": "double"}).collect()
    assert rows[0]["qty"] == 42 and rows[0]["price"] == pytest.approx(3.5)
    assert rows[1]["qty"] is None and rows[1]["price"] is None


def test_deduplicate_latest_and_exact_hash_dedup(spark):
    t1 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc)
    df_latest = spark.createDataFrame(
        [(1, "OLD", t1), (1, "NEW", t2), (2, "ONLY", None)],
        ["store_id", "store_name", "_ingested_at"],
    )
    latest = {r["store_id"]: r["store_name"] for r in deduplicate_latest(df_latest, ["store_id"]).collect()}
    assert latest == {1: "NEW", 2: "ONLY"}

    df_hash = spark.createDataFrame(
        [
            ("2026-12-01", "2026-11-30", 10, 20, 1, 2),
            ("2026-12-01", "2026-11-30", 10, 20, 1, 2),
            ("2026-12-01", "2026-11-30", 10, 20, 1, 3),
        ],
        ["transaction_date", "stock_date", "product_id", "customer_id", "store_id", "quantity"],
    )
    hashed = add_row_hash(
        df_hash,
        "transaction_hash_id",
        ["transaction_date", "stock_date", "product_id", "customer_id", "store_id", "quantity"],
    )
    assert hashed.dropDuplicates(["transaction_hash_id"]).count() == 2


def test_stage_pos_transactions_all_quarantine_reasons(spark):
    schema = StructType([
        StructField("row_id", StringType(), False),
        StructField("transaction_date", StringType(), True),
        StructField("stock_date", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("_rescued_data", StringType(), True),
    ])
    txns = spark.createDataFrame(
        [
            ("valid", "12/4/2026", "12/1/2026", "10", "100", "1", "2", None),
            ("rescued", "12/4/2026", "12/1/2026", "10", "100", "1", "2", '{"extra":"bad"}'),
            ("bad_date", "99/99/2026", "12/1/2026", "10", "100", "1", "2", None),
            ("stock_after", "12/1/2026", "12/5/2026", "10", "100", "1", "2", None),
            ("bad_qty", "12/4/2026", "12/1/2026", "10", "100", "1", "0", None),
            ("non_num_qty", "12/4/2026", "12/1/2026", "10", "100", "1", "THREE", None),
            ("missing_key", "12/4/2026", "12/1/2026", "", "100", "1", "2", None),
            ("neg_key", "12/4/2026", "12/1/2026", "-10", "100", "1", "2", None),
            ("orphan_fk", "12/4/2026", "12/1/2026", "999", "100", "1", "2", None),
        ],
        schema=schema,
    )
    prods = spark.createDataFrame([(10,)], ["product_id"])
    stores = spark.createDataFrame([(1,)], ["store_id"])
    custs = spark.createDataFrame([(100,)], ["customer_id"])

    rows = {
        r["row_id"]: (r["is_valid_record"], r["quarantine_reason"])
        for r in stage_pos_transactions(txns, prods, stores, custs).collect()
    }
    assert rows == {
        "valid": (True, None),
        "rescued": (False, "MALFORMED_CSV_RESCUED_DATA"),
        "bad_date": (False, "INVALID_OR_NULL_DATE"),
        "stock_after": (False, "STOCK_DATE_AFTER_TRANSACTION_DATE"),
        "bad_qty": (False, "INVALID_QUANTITY_LE_ZERO"),
        "non_num_qty": (False, "INVALID_QUANTITY_LE_ZERO"),
        "missing_key": (False, "MISSING_REQUIRED_BUSINESS_KEY"),
        "neg_key": (False, "INVALID_NEGATIVE_BUSINESS_KEY"),
        "orphan_fk": (False, "ORPHAN_FOREIGN_KEY"),
    }


def test_stage_returns_and_left_anti_orphan_fk_detection(spark):
    schema = StructType([
        StructField("row_id", StringType(), False),
        StructField("return_date", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("_rescued_data", StringType(), True),
    ])
    returns_df = spark.createDataFrame(
        [
            ("valid", "2026-12-04", "10", "1", "1", None),
            ("bad_date", "BAD", "10", "1", "1", None),
            ("missing_key", "2026-12-04", "", "1", "1", None),
            ("zero_qty", "2026-12-04", "10", "1", "0", None),
            ("neg_key", "2026-12-04", "-5", "1", "1", None),
            ("orphan", "2026-12-04", "999", "1", "1", None),
        ],
        schema=schema,
    )
    prods = spark.createDataFrame([(10,)], ["product_id"])
    stores = spark.createDataFrame([(1,)], ["store_id"])

    rows = {
        r["row_id"]: (r["is_valid_record"], r["quarantine_reason"])
        for r in stage_returns(returns_df, prods, stores).collect()
    }
    assert rows == {
        "valid": (True, None),
        "bad_date": (False, "INVALID_OR_NULL_RETURN_DATE"),
        "missing_key": (False, "MISSING_REQUIRED_KEY"),
        "zero_qty": (False, "INVALID_RETURN_QTY_LE_ZERO"),
        "neg_key": (False, "INVALID_NEGATIVE_BUSINESS_KEY"),
        "orphan": (False, "ORPHAN_FOREIGN_KEY"),
    }

    # Explicit left_anti orphan FK check
    fk_schema = StructType([StructField("product_id", IntegerType(), True)])
    facts = spark.createDataFrame([(10,), (999,), (None,)], schema=fk_schema)
    orphans = [r["product_id"] for r in find_orphan_fk_rows(facts, "product_id", prods, "product_id").collect()]
    assert orphans == [999]


def test_stage_order_amendments_validation_and_quarantine(spark):
    valid_item = [Row(product_id=10, old_quantity=2, new_quantity=3, unit_price=5.0)]
    bad_item = [Row(product_id=-5, old_quantity=2, new_quantity=3, unit_price=5.0)]

    df = spark.createDataFrame(
        [
            ("A1", "O1", "2026-12-04T06:00:00+00:00", "10", "1", "2", "qty_update", "approved", "usd", valid_item, None),
            ("A2", "O2", "NOT_A_TS", "10", "1", "2", "QTY_UPDATE", "APPROVED", "USD", valid_item, None),
            ("A3", "O3", "2026-12-04T06:00:00+00:00", "-1", "1", "2", "QTY_UPDATE", "APPROVED", "USD", valid_item, None),
            ("A4", "O4", "2026-12-04T06:00:00+00:00", "10", "1", "2", "BAD_TYPE", "APPROVED", "USD", valid_item, None),
            ("A5", "O5", "2026-12-04T06:00:00+00:00", "10", "1", "2", "QTY_UPDATE", "APPROVED", "USD", bad_item, None),
            ("A6", "O6", "2026-12-04T06:00:00+00:00", "10", "1", "2", "QTY_UPDATE", "APPROVED", "USD", valid_item, "corrupt"),
        ],
        [
            "amendment_id",
            "order_id",
            "event_timestamp",
            "customer_id",
            "store_id",
            "region_id",
            "amendment_type",
            "status",
            "currency",
            "amended_items",
            "_rescued_data",
        ],
    )
    rows = {
        r["amendment_id"]: (r["is_valid_json"], r["quarantine_reason"])
        for r in stage_order_amendments(df).collect()
    }
    assert rows == {
        "A1": (True, None),
        "A2": (False, "INVALID_OR_NULL_EVENT_TIMESTAMP"),
        "A3": (False, "INVALID_BUSINESS_RULES_NEGATIVE_OR_NULL_IDS"),
        "A4": (False, "INVALID_BUSINESS_RULES_DOMAIN_VALUE"),
        "A5": (False, "INVALID_AMENDED_ITEMS_ARRAY"),
        "A6": (False, "MALFORMED_OR_TYPE_MISMATCH_JSON"),
    }
