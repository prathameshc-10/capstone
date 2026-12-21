"""Unit tests for mongodb_ingest, generate_synthetic_data, and kafka_producer helpers."""

from __future__ import annotations

import random
from datetime import date, datetime, timedelta, timezone

import pytest

from src.helpers.transformations import (
    PRODUCT_TAXONOMY,
    build_order_payload,
    build_promo_groups,
    classify_product,
    fmt_mdy,
    format_wm_iso,
)

SAMPLE_PROMOS = [
    {"promo_code": "WELCOME10", "region": "ALL"},
    {"promo_code": "FESTIVE", "region": "ALL"},
    {"promo_code": "LOYALTY", "region": "ALL"},
    {"promo_code": "SUMMER15", "region": "USA"},
    {"promo_code": "FLASH20", "region": "Canada"},
]
SAMPLE_PRODUCTS = [
    {"product_id": 10, "unit_price": 2.85},
    {"product_id": 20, "unit_price": 4.50},
    {"product_id": 30, "unit_price": 9.99},
]
USA_STORE = {"store_id": 2, "region_id": 78, "region": "USA"}


def test_format_wm_iso_naive_aware_and_space_separated():
    naive_dt = datetime(2026, 12, 4, 6, 30, 15)
    assert format_wm_iso(naive_dt) == "2026-12-04T06:30:15+00:00"

    utc_dt = datetime(2026, 12, 4, 6, 30, 15, tzinfo=timezone.utc)
    assert format_wm_iso(utc_dt) == "2026-12-04T06:30:15+00:00"

    ist_dt = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    assert format_wm_iso(ist_dt) == "2026-12-04T06:30:00+00:00"

    assert format_wm_iso("2026-12-04 06:30:15") == "2026-12-04T06:30:15+00:00"
    assert format_wm_iso("2026-12-04T06:30:15Z") == "2026-12-04T06:30:15+00:00"
    assert format_wm_iso(utc_dt, lookback_minutes=15) == "2026-12-04T06:15:15+00:00"
    assert format_wm_iso(utc_dt, lookback_minutes=0) == "2026-12-04T06:30:15+00:00"

    with pytest.raises(TypeError):
        format_wm_iso(12345)  # type: ignore[arg-type]


def test_fmt_mdy_matches_csv_convention():
    assert fmt_mdy(date(2026, 1, 5)) == "1/5/2026"
    assert fmt_mdy(date(2026, 12, 25)) == "12/25/2026"


def test_classify_product_covers_drink_food_and_non_consumable():
    drink = classify_product(0)
    food = classify_product(2)
    non_cons = classify_product(8)
    wrap_around = classify_product(len(PRODUCT_TAXONOMY) + 0)

    assert drink["product_family"] == "Drink"
    assert drink["is_perishable"] is True
    assert food["product_family"] == "Food"
    assert food["product_department"] == "Dairy"
    assert non_cons["product_family"] == "Non-Consumable"
    assert non_cons["is_perishable"] is False
    assert wrap_around["product_family"] == drink["product_family"]
    assert wrap_around["product_category"] == drink["product_category"]

    all_families = {classify_product(pid)["product_family"] for pid in range(len(PRODUCT_TAXONOMY))}
    assert all_families == {"Drink", "Food", "Non-Consumable"}


def test_build_promo_groups_modes():
    rng = random.Random(42)
    nested = build_promo_groups("USA", promos=SAMPLE_PROMOS, allow_null=False, idx=1, rng=rng)
    assert isinstance(nested, list) and len(nested) == 2
    assert len(nested[0]) == 1 and len(nested[1]) == 2
    assert "FLASH20" not in {c for grp in nested for c in grp}

    assert build_promo_groups("USA", promos=SAMPLE_PROMOS, allow_null=True, idx=10, rng=rng) is None
    assert build_promo_groups("USA", promos=SAMPLE_PROMOS, allow_null=True, idx=11, rng=rng) is not None

    short_promos = [{"promo_code": "A", "region": "ALL"}, {"promo_code": "B", "region": "USA"}]
    assert build_promo_groups("USA", promos=short_promos, rng=rng) == [["A", "B"]]
    assert build_promo_groups("Mexico", promos=[{"promo_code": "US", "region": "USA"}], rng=rng) == []


def test_build_order_payload_normal_empty_and_null_modes():
    ts = "2026-12-04T06:00:00+00:00"
    normal = build_order_payload(
        order_id="ORD-1",
        customer_id=101,
        store=USA_STORE,
        event_ts_iso=ts,
        idx=1,
        products=SAMPLE_PRODUCTS,
        promos=SAMPLE_PROMOS,
        items_mode="normal",
        allow_null_promos=False,
        rng=random.Random(7),
        event_id="EVT-FIXED-1",
    )
    assert normal["event_id"] == "EVT-FIXED-1"
    assert normal["payment"]["currency"] == "USD"
    assert 1 <= len(normal["items"]) <= 3
    assert normal["order_total"] == pytest.approx(
        round(sum(i["line_total"] for i in normal["items"]), 2), abs=0.01
    )
    assert normal["promotion_groups"] is not None

    empty = build_order_payload(
        order_id="ORD-EMPTY",
        customer_id=101,
        store=USA_STORE,
        event_ts_iso=ts,
        idx=10,
        products=SAMPLE_PRODUCTS,
        promos=SAMPLE_PROMOS,
        items_mode="empty",
        allow_null_promos=True,
        rng=random.Random(7),
    )
    assert empty["items"] == []
    assert empty["order_total"] == 0.0
    assert empty["promotion_groups"] is None

    null_items = build_order_payload(
        order_id="ORD-NULL",
        customer_id=101,
        store={"store_id": 9, "region_id": 99, "region": "Mexico"},
        event_ts_iso=ts,
        idx=20,
        products=SAMPLE_PRODUCTS,
        promos=SAMPLE_PROMOS,
        items_mode="null",
        allow_null_promos=True,
        rng=random.Random(7),
    )
    assert null_items["items"] is None
    assert null_items["order_total"] == 0.0
    assert null_items["payment"]["currency"] == "MXN"
    assert null_items["promotion_groups"] is None
