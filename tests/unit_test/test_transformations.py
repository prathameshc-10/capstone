"""Section T acceptance tests (E1001) for maven-market-lakehouse."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from src.helpers.transformations import (
    build_silver_order_headers,
    build_silver_order_lines,
    count_order_level_mismatches,
    stage_online_orders,
)


def _e1001_envelope(event_id: str = "E1001") -> tuple[str, datetime]:
    payload = {
        "event_id": event_id,
        "event_type": "order_created",
        "order_id": "ORD-E1001",
        "event_time": "2026-12-04T10:15:00+00:00",
        "customer": {"id": 501, "region": "USA"},
        "shipping": {"city": "Seattle", "country": "USA", "method": "EXPRESS"},
        "store_id": 2,
        "region_id": 78,
        "items": [
            {"product_id": 10, "quantity": 2, "unit_price": 100.0, "line_total": 200.0},
            {"product_id": 20, "quantity": 3, "unit_price": 40.0, "line_total": 120.0},
        ],
        "promotion_groups": [["WELCOME10"], ["FESTIVE", "WELCOME10", "LOYALTY"]],
        "payment": {"method": " upi ", "currency": "USD"},
        "order_status": "confirmed",
        "order_total": 320.0,
    }
    ingested_at = datetime(2026, 12, 4, 10, 15, 5, tzinfo=timezone.utc)
    return json.dumps(payload), ingested_at


def test_section_t_e1001_acceptance_header_lines_and_promos(spark):
    raw_json, ingested_at = _e1001_envelope("E1001")
    bronze_df = spark.createDataFrame(
        [(raw_json, ingested_at)], ["raw_json_value", "_ingested_at"]
    )

    staged = stage_online_orders(bronze_df)
    headers = build_silver_order_headers(staged)
    lines = build_silver_order_lines(staged)

    hdr_rows = headers.collect()
    line_rows = sorted(lines.collect(), key=lambda r: r["product_id"])

    assert len(hdr_rows) == 1
    hdr = hdr_rows[0]
    assert hdr["event_id"] == "E1001"
    assert hdr["order_id"] == "ORD-E1001"
    assert hdr["payment_method"] == "UPI"
    assert hdr["payment_currency"] == "USD"
    assert hdr["order_status"] == "CONFIRMED"
    assert hdr["order_gross_amount"] == pytest.approx(320.0, abs=0.01)
    assert hdr["order_total_qty"] == 5
    assert set(hdr["promotion_codes"]) == {"WELCOME10", "FESTIVE", "LOYALTY"}
    assert hdr["promo_code_count"] == 3

    assert len(line_rows) == 2
    assert [r["product_id"] for r in line_rows] == [10, 20]
    assert sum(r["line_gross_amount"] for r in line_rows) == pytest.approx(320.0, abs=0.01)
    assert sum(r["quantity"] for r in line_rows) == 5
    assert count_order_level_mismatches(headers, lines) == 0


def test_section_t_e1001_duplicate_retry_does_not_multiply_revenue(spark):
    raw_json, ingested_at = _e1001_envelope("E1001")
    bronze_df = spark.createDataFrame(
        [(raw_json, ingested_at), (raw_json, ingested_at)],
        ["raw_json_value", "_ingested_at"],
    )

    staged = stage_online_orders(bronze_df)
    headers = build_silver_order_headers(staged, deduplicate=True)
    lines = build_silver_order_lines(staged, deduplicate=True)

    hdr_rows = headers.collect()
    line_rows = lines.collect()

    assert len(hdr_rows) == 1
    assert len(line_rows) == 2
    assert hdr_rows[0]["order_gross_amount"] == pytest.approx(320.0, abs=0.01)
    assert sum(r["line_gross_amount"] for r in line_rows) == pytest.approx(320.0, abs=0.01)
    assert count_order_level_mismatches(headers, lines) == 0
