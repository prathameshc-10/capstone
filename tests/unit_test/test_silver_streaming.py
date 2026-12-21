"""Unit tests for silver_streaming and gold_streaming pure helpers."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from src.helpers.transformations import (
    SAMPLE_ORDER_JSON,
    build_inventory_status,
    build_realtime_order_metrics,
    build_silver_inventory_events,
    build_silver_order_headers,
    build_silver_order_lines,
    calc_latency_sec,
    classify_streaming_health,
    count_order_level_mismatches,
    derive_order_json_schema,
    filter_quarantine_records,
    stage_inventory_events,
    stage_online_orders,
)

INGESTED_AT = datetime(2026, 12, 4, 6, 0, 10, tzinfo=timezone.utc)


def _valid_order(event_id: str = "EVT-1", **overrides) -> str:
    base = {
        "event_id": event_id,
        "event_type": "order_created",
        "order_id": f"ORD-{event_id}",
        "event_time": "2026-12-04T06:00:00+00:00",
        "customer": {"id": 101, "region": "USA"},
        "shipping": {"city": "Bellingham", "country": "USA", "method": "EXPRESS"},
        "store_id": 2,
        "region_id": 78,
        "items": [
            {"product_id": 10, "quantity": 2, "unit_price": 2.85, "line_total": 5.70},
            {"product_id": 20, "quantity": 1, "unit_price": 1.50, "line_total": 1.50},
        ],
        "promotion_groups": [["WELCOME10"], ["FESTIVE", "WELCOME10", "LOYALTY"]],
        "payment": {"method": "CREDIT_CARD", "currency": "USD"},
        "order_status": "CONFIRMED",
        "order_total": 7.20,
    }
    base.update(overrides)
    return json.dumps(base)


def test_five_spark_json_functions_end_to_end(spark):
    # 1. schema_of_json
    derived_schema = derive_order_json_schema(spark, SAMPLE_ORDER_JSON)
    assert "event_id" in derived_schema
    assert "promotion_groups" in derived_schema
    assert "array<array<string>>" in derived_schema.lower()

    # 2. get_json_object, 3. from_json, 4. explode_outer, 5. flatten (+ array_distinct)
    df = spark.createDataFrame(
        [(_valid_order("EVT-JSON"), INGESTED_AT)], ["raw_json_value", "_ingested_at"]
    )
    staged = stage_online_orders(df)
    row = staged.collect()[0]

    assert row["diag_event_id"] == "EVT-JSON"
    assert row["diag_event_type"] == "order_created"
    assert row["parsed"]["order_id"] == "ORD-EVT-JSON"
    assert row["parsed"]["customer"]["id"] == 101
    assert set(row["flattened_promo_codes"]) == {"WELCOME10", "FESTIVE", "LOYALTY"}
    assert len(row["flattened_promo_codes"]) == 3

    lines = build_silver_order_lines(staged).collect()
    assert len(lines) == 2


def test_explode_outer_preserves_null_row_for_null_and_empty_items(spark):
    df = spark.createDataFrame(
        [
            (_valid_order("EVT-NULL-ITEMS", items=None, order_total=0.0), INGESTED_AT),
            (_valid_order("EVT-EMPTY-ITEMS", items=[], order_total=0.0), INGESTED_AT),
        ],
        ["raw_json_value", "_ingested_at"],
    )
    staged = stage_online_orders(df)
    rows = sorted(
        build_silver_order_lines(
            staged,
            only_valid_orders=False,
            explode_source_col="parsed.items",
        ).collect(),
        key=lambda r: r["event_id"],
    )
    assert len(rows) == 2
    assert all(r["product_id"] is None and r["quantity"] is None for r in rows)


def test_pre_vs_post_explode_reconciliation_with_mixed_valid_and_invalid_items(spark):
    df = spark.createDataFrame(
        [
            (_valid_order("EVT-OK"), INGESTED_AT),
            (
                _valid_order(
                    "EVT-MIXED",
                    items=[
                        {"product_id": 30, "quantity": 2, "unit_price": 10.50, "line_total": 21.00},
                        {"product_id": 31, "quantity": -1, "unit_price": 5.00, "line_total": -5.00},
                        {"product_id": 32, "quantity": 1, "unit_price": -3.00, "line_total": -3.00},
                    ],
                    promotion_groups=[["A", "B"], ["B", "C"], ["C", "D"]],
                    order_total=21.00,
                ),
                INGESTED_AT,
            ),
            (
                _valid_order(
                    "EVT-QTY-ALIAS",
                    items=[{"product_id": 40, "qty": 3, "unit_price": 4.25, "line_total": 12.75}],
                    promotion_groups=None,
                    order_total=12.75,
                ),
                INGESTED_AT,
            ),
        ],
        ["raw_json_value", "_ingested_at"],
    )
    staged = stage_online_orders(df)
    headers = build_silver_order_headers(staged)
    lines = build_silver_order_lines(staged)

    hdr_by_id = {r["event_id"]: r for r in headers.collect()}
    assert hdr_by_id["EVT-OK"]["order_gross_amount"] == pytest.approx(7.20, abs=0.01)
    assert hdr_by_id["EVT-OK"]["order_total_qty"] == 3
    assert hdr_by_id["EVT-MIXED"]["order_gross_amount"] == pytest.approx(21.00, abs=0.01)
    assert hdr_by_id["EVT-MIXED"]["order_total_qty"] == 2
    assert hdr_by_id["EVT-MIXED"]["promo_code_count"] == 4
    assert hdr_by_id["EVT-QTY-ALIAS"]["order_gross_amount"] == pytest.approx(12.75, abs=0.01)
    assert hdr_by_id["EVT-QTY-ALIAS"]["promotion_codes"] == []

    hdr_gross_sum = sum(r["order_gross_amount"] for r in hdr_by_id.values())
    line_gross_sum = sum(r["line_gross_amount"] for r in lines.collect())
    hdr_qty_sum = sum(r["order_total_qty"] for r in hdr_by_id.values())
    line_qty_sum = sum(r["quantity"] for r in lines.collect())

    assert hdr_gross_sum == pytest.approx(line_gross_sum, abs=0.01)
    assert hdr_qty_sum == line_qty_sum
    assert count_order_level_mismatches(headers, lines) == 0


@pytest.mark.parametrize(
    ("raw_json", "expected_reason"),
    [
        ('{"event_id": "EVT-TRUNC", "order_id": "ORD-1"', "MALFORMED_JSON_SYNTAX"),
        ("NOT_VALID_JSON_PAYLOAD", "MALFORMED_JSON_SYNTAX"),
        (_valid_order("EVT-NO-ORD", order_id=None), "MISSING_EVENT_OR_ORDER_ID"),
        (_valid_order("EVT-BAD-TS", event_time="NOT_A_TIMESTAMP"), "INVALID_OR_NULL_EVENT_TIME"),
        (_valid_order("EVT-BAD-STORE", store_id=-1), "INVALID_ORDER_BUSINESS_RULES_IDS"),
        (_valid_order("EVT-BAD-STATUS", order_status="UNKNOWN_STATUS"), "INVALID_ORDER_STATUS"),
        (
            _valid_order("EVT-BAD-PAY", payment={"method": "BARTER", "currency": "USD"}),
            "INVALID_PAYMENT_DETAILS",
        ),
        (
            _valid_order("EVT-BAD-CURR", payment={"method": "UPI", "currency": "ZZZ"}),
            "INVALID_PAYMENT_DETAILS",
        ),
        (_valid_order("EVT-NULL-ITEMS", items=None, order_total=0.0), "NULL_OR_EMPTY_ITEMS_ARRAY"),
        (_valid_order("EVT-EMPTY-ITEMS", items=[], order_total=0.0), "NULL_OR_EMPTY_ITEMS_ARRAY"),
        (
            _valid_order(
                "EVT-ALL-BAD-LINES",
                items=[
                    {"product_id": 10, "quantity": -2, "unit_price": 5.0},
                    {"product_id": 11, "quantity": 1, "unit_price": -1.0},
                ],
            ),
            "INVALID_LINE_ITEM_BUSINESS_RULES",
        ),
    ],
)
def test_order_quarantine_classification(spark, raw_json, expected_reason):
    df = spark.createDataFrame([(raw_json, INGESTED_AT)], ["raw_json_value", "_ingested_at"])
    staged = stage_online_orders(df)
    quar = filter_quarantine_records(staged, source_table="brz_kafka_online_orders").collect()

    assert len(quar) == 1
    assert quar[0]["is_valid_order"] is False
    assert quar[0]["quarantine_reason"] == expected_reason
    assert quar[0]["source_table"] == "brz_kafka_online_orders"
    assert quar[0]["quarantined_at"] is not None


def test_order_type_mismatch_payload_is_quarantined_without_crashing(spark):
    type_mismatch = json.dumps({
        "event_id": "EVT-TYPE-ERR",
        "order_id": "ORD-TYPE-ERR",
        "event_time": "2026-12-04T06:00:00+00:00",
        "customer": {"id": "CUST_STR", "region": "USA"},
        "store_id": "STORE_STR",
        "items": "SHOULD_BE_ARRAY",
        "order_total": "FREE",
    })
    df = spark.createDataFrame([(type_mismatch, INGESTED_AT)], ["raw_json_value", "_ingested_at"])
    row = stage_online_orders(df).collect()[0]

    assert row["is_valid_order"] is False
    assert row["quarantine_reason"] in {
        "TYPE_MISMATCH_IN_JSON_PAYLOAD",
        "INVALID_ORDER_BUSINESS_RULES_IDS",
        "NULL_OR_EMPTY_ITEMS_ARRAY",
    }


def test_duplicate_event_id_deduplication_headers_and_lines(spark):
    dup = _valid_order("EVT-DUP")
    uniq = _valid_order("EVT-UNIQ")
    df = spark.createDataFrame(
        [(dup, INGESTED_AT), (dup, INGESTED_AT), (uniq, INGESTED_AT)],
        ["raw_json_value", "_ingested_at"],
    )
    staged = stage_online_orders(df)
    headers = build_silver_order_headers(staged, deduplicate=True)
    lines = build_silver_order_lines(staged, deduplicate=True)

    assert headers.count() == 2
    assert lines.count() == 4
    assert count_order_level_mismatches(headers, lines) == 0


def test_inventory_events_validation_alias_and_quarantine(spark):
    valid_1 = json.dumps({
        "event_id": "INV-1",
        "event_type": "restock",
        "event_time": "2026-12-04T06:00:00+00:00",
        "store_id": 1,
        "region_id": 10,
        "region": "USA",
        "product_id": 100,
        "quantity_change": 25,
        "stock_on_hand": 50,
        "warehouse_code": "WH-USA-1",
    })
    bad_zero_qty = json.dumps({
        "event_id": "INV-ZERO",
        "event_type": "RESTOCK",
        "event_time": "2026-12-04T06:00:00+00:00",
        "store_id": 1,
        "product_id": 100,
        "quantity_delta": 0,
    })
    bad_neg_stock = json.dumps({
        "event_id": "INV-NEG-STOCK",
        "event_type": "SALE_DEDUCTION",
        "event_time": "2026-12-04T06:00:00+00:00",
        "store_id": 1,
        "product_id": 100,
        "quantity_delta": -5,
        "stock_on_hand": -2,
    })
    bad_type = json.dumps({
        "event_id": "INV-BAD-TYPE",
        "event_type": "BOGUS",
        "event_time": "2026-12-04T06:00:00+00:00",
        "store_id": 1,
        "product_id": 100,
        "quantity_delta": 10,
    })
    bad_ts = json.dumps({
        "event_id": "INV-BAD-TS",
        "event_type": "RESTOCK",
        "event_time": "2026-99-99T99:99:99Z",
        "store_id": 1,
        "product_id": 100,
        "quantity_delta": 10,
    })
    bad_neg_id = json.dumps({
        "event_id": "INV-NEG-ID",
        "event_type": "RESTOCK",
        "event_time": "2026-12-04T06:00:00+00:00",
        "store_id": -1,
        "product_id": 100,
        "quantity_delta": 10,
    })
    missing_key = json.dumps({
        "event_id": "INV-MISS",
        "event_type": "RESTOCK",
        "event_time": "2026-12-04T06:00:00+00:00",
        "store_id": None,
        "product_id": 100,
        "quantity_delta": 10,
    })

    df = spark.createDataFrame(
        [
            (valid_1, INGESTED_AT),
            (valid_1, INGESTED_AT),
            (bad_zero_qty, INGESTED_AT),
            (bad_neg_stock, INGESTED_AT),
            (bad_type, INGESTED_AT),
            (bad_ts, INGESTED_AT),
            (bad_neg_id, INGESTED_AT),
            (missing_key, INGESTED_AT),
            ("NOT_JSON", INGESTED_AT),
        ],
        ["raw_json_value", "_ingested_at"],
    )
    staged = stage_inventory_events(df)
    valid_rows = build_silver_inventory_events(staged, deduplicate=True).collect()
    assert len(valid_rows) == 1
    assert valid_rows[0]["event_type"] == "RESTOCK"
    assert valid_rows[0]["quantity_change"] == 25

    quar_reasons = {
        r["diag_event_id"]: r["quarantine_reason"]
        for r in filter_quarantine_records(
            staged,
            source_table="brz_kafka_inventory",
            valid_flag_col="is_valid_inventory",
        ).collect()
    }
    assert quar_reasons == {
        "INV-ZERO": "INVALID_ZERO_OR_NULL_QUANTITY_DELTA",
        "INV-NEG-STOCK": "NEGATIVE_STOCK_ON_HAND",
        "INV-BAD-TYPE": "INVALID_INVENTORY_EVENT_TYPE",
        "INV-BAD-TS": "INVALID_OR_NULL_EVENT_TIME",
        "INV-NEG-ID": "INVALID_NEGATIVE_STORE_OR_PRODUCT_ID",
        "INV-MISS": "MISSING_REQUIRED_INVENTORY_KEY",
        None: "MALFORMED_JSON_SYNTAX",
    }


def test_gold_streaming_latency_realtime_metrics_inventory_and_health(spark):
    t0 = datetime(2026, 12, 4, 6, 0, 10, tzinfo=timezone.utc)
    t0_proc = datetime(2026, 12, 4, 6, 0, 22, tzinfo=timezone.utc)

    # calc_latency_sec
    lat_df = spark.createDataFrame([(t0, t0_proc)], ["event_time", "processing_time"]).withColumn(
        "ingestion_latency_sec", calc_latency_sec("processing_time", "event_time")
    )
    assert lat_df.collect()[0]["ingestion_latency_sec"] == 12

    # build_realtime_order_metrics: CANCELLED exclusion + currency isolation
    orders_df = spark.createDataFrame(
        [
            ("O1", t0, "USA", "UPI", "USD", "CONFIRMED", 10, 2, 100.0, 12),
            ("O2", t0, "USA", "UPI", "USD", "CANCELLED", 10, 1, 50.0, 10),
            ("O3", t0, "CANADA", "UPI", "CAD", "SHIPPED", 11, 3, 75.0, 8),
        ],
        [
            "order_id",
            "event_time",
            "sales_region",
            "payment_method",
            "payment_currency",
            "order_status",
            "customer_id",
            "order_total_qty",
            "order_gross_amount",
            "ingestion_latency_sec",
        ],
    )
    metrics = {
        r["payment_currency"]: r for r in build_realtime_order_metrics(orders_df).collect()
    }
    assert set(metrics.keys()) == {"USD", "CAD"}
    assert metrics["USD"]["orders_per_minute"] == 2
    assert metrics["USD"]["active_orders_per_minute"] == 1
    assert metrics["USD"]["cancelled_orders_per_minute"] == 1
    assert metrics["USD"]["units_ordered"] == 2
    assert metrics["USD"]["revenue_per_minute"] == pytest.approx(100.0, abs=0.01)
    assert metrics["USD"]["cancelled_revenue_per_minute"] == pytest.approx(50.0, abs=0.01)
    assert metrics["USD"]["avg_latency_sec"] == pytest.approx(11.0, abs=0.01)
    assert metrics["CAD"]["revenue_per_minute"] == pytest.approx(75.0, abs=0.01)

    # build_inventory_status: OUT_OF_STOCK / LOW_STOCK / HEALTHY / UNKNOWN
    t1 = datetime(2026, 12, 4, 6, 1, 0, tzinfo=timezone.utc)
    inv_df = spark.createDataFrame(
        [
            ("E1", 1, 100, 10, "USA", "WH-1", "SALE_DEDUCTION", -5, 0, t1),
            ("E2", 1, 101, 10, "USA", "WH-1", "SALE_DEDUCTION", -2, 8, t1),
            ("E3", 1, 102, 10, "USA", "WH-1", "RESTOCK", 20, 40, t1),
            ("E4", 1, 103, 10, "USA", "WH-1", "AUDIT_ADJUSTMENT", 1, None, t1),
        ],
        [
            "event_id",
            "store_id",
            "product_id",
            "region_id",
            "region",
            "warehouse_code",
            "event_type",
            "quantity_change",
            "stock_on_hand",
            "event_time",
        ],
    )
    regions_df = spark.createDataFrame([(10, "NORTH_AMERICA")], ["region_id", "sales_region"])
    stores_df = spark.createDataFrame([(1, 10, "NORTH_AMERICA")], ["store_id", "region_id", "sales_region"])
    statuses = {
        r["product_id"]: r["stock_status"]
        for r in build_inventory_status(inv_df, regions_df, stores_df).collect()
    }
    assert statuses == {
        100: "OUT_OF_STOCK",
        101: "LOW_STOCK",
        102: "HEALTHY",
        103: "UNKNOWN",
    }

    # classify_streaming_health: all 4 statuses
    health_df = spark.createDataFrame(
        [
            ("s_empty", 0, 0.0, 2.0),
            ("s_quar", 10, 15.0, 2.0),
            ("s_stale", 10, 5.0, 20.0),
            ("s_ok", 10, 5.0, 5.0),
        ],
        ["stream_name", "silver_valid_events", "quarantine_rate_pct", "freshness_lag_min"],
    )
    health_map = {
        r["stream_name"]: r["health_status"]
        for r in classify_streaming_health(health_df).collect()
    }
    assert health_map == {
        "s_empty": "NO_EVENTS",
        "s_quar": "DEGRADED_HIGH_QUARANTINE",
        "s_stale": "DEGRADED_STALE_STREAM",
        "s_ok": "HEALTHY",
    }
