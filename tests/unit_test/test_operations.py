"""Unit tests for reconciliation (incl. M-46 waterfall) and collect_telemetry evaluators."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from src.helpers.transformations import (
    GROSS_RECON_TOLERANCE,
    QTY_RECON_TOLERANCE,
    classify_dq_expectation_metrics,
    count_order_level_mismatches,
    enforce_fail_on_error,
    evaluate_freshness_slo,
    evaluate_kafka_waterfall,
    evaluate_pos_waterfall,
    evaluate_row_conservation,
    record_check,
)

NOW = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)


def test_record_check_tolerances_and_overrides():
    gross_pass = record_check(
        "r1", NOW, "dev", "EXPLODE_RECONCILIATION", "gross", "hdr", "lines", 100.05, 100.00,
        tolerance=GROSS_RECON_TOLERANCE,
    )
    assert gross_pass["status"] == "PASS"
    assert gross_pass["variance"] == pytest.approx(0.05)

    gross_fail = record_check(
        "r1", NOW, "dev", "EXPLODE_RECONCILIATION", "gross", "hdr", "lines", 100.06, 100.00,
        tolerance=GROSS_RECON_TOLERANCE,
    )
    assert gross_fail["status"] == "FAIL"

    qty_fail = record_check(
        "r1", NOW, "dev", "EXPLODE_RECONCILIATION", "qty", "hdr", "lines", 11.0, 10.0,
        tolerance=QTY_RECON_TOLERANCE,
    )
    assert qty_fail["status"] == "FAIL"

    skipped = record_check(
        "r1", NOW, "dev", "ROW_CONSERVATION", "missing", "src", "tgt", None, 10.0, tolerance=0.0
    )
    assert skipped["status"] == "SKIPPED"
    assert skipped["variance"] is None

    overridden = record_check(
        "r1", NOW, "dev", "REFERENTIAL_INTEGRITY", "fk", "fact", "dim", 2.0, 0.0,
        tolerance=0.0, status_override="WARN",
    )
    assert overridden["status"] == "WARN"


def test_row_conservation_evaluator():
    assert evaluate_row_conservation(100, 90, 10) == {
        "status": "PASS",
        "accounted": 100,
        "dedup_removed": 0,
    }
    assert evaluate_row_conservation(100, 85, 10) == {
        "status": "PASS",
        "accounted": 95,
        "dedup_removed": 5,
    }
    assert evaluate_row_conservation(100, 95, 10)["status"] == "FAIL"
    assert evaluate_row_conservation(100, 0, 100)["status"] == "FAIL"


def test_order_level_header_vs_lines_variance_threshold(spark):
    headers = spark.createDataFrame(
        [
            ("E_OK", "O1", 100.00),
            ("E_WITHIN", "O2", 100.005),
            ("E_AT_THRESH", "O3", 100.01),
            ("E_MISSING_LINES", "O4", 25.00),
        ],
        ["event_id", "order_id", "order_gross_amount"],
    )
    lines = spark.createDataFrame(
        [
            ("E_OK", 60.00),
            ("E_OK", 40.00),
            ("E_WITHIN", 100.00),
            ("E_AT_THRESH", 100.00),
        ],
        ["event_id", "line_gross_amount"],
    )
    assert count_order_level_mismatches(headers, lines, threshold=0.01) == 2


def test_m46_pos_and_kafka_waterfalls():
    pos_ok = evaluate_pos_waterfall(
        raw_pos_gross=1000.00,
        gold_gross_sales=920.00,
        gold_discounts=20.00,
        gold_net_sales=900.00,
        gold_returns_val=50.00,
    )
    assert pos_ok == {
        "quar_dedup_delta": 80.00,
        "expected_gold_net": 900.00,
        "variance": 0.0,
        "net_after_returns": 850.00,
        "status": "PASS",
    }

    pos_fail = evaluate_pos_waterfall(
        raw_pos_gross=1000.00,
        gold_gross_sales=920.00,
        gold_discounts=20.00,
        gold_net_sales=899.50,
        gold_returns_val=50.00,
    )
    assert pos_fail["status"] == "FAIL"
    assert pos_fail["variance"] == pytest.approx(0.50)

    kaf_ok = evaluate_kafka_waterfall(
        brz_kaf_gross=500.00,
        gold_all_orders_gross=450.00,
        gold_cancelled_rev=75.00,
        gold_active_rev=375.00,
    )
    assert kaf_ok == {
        "quar_and_dup_delta": 50.00,
        "expected_active_rev": 375.00,
        "variance": 0.0,
        "status": "PASS",
    }

    kaf_fail = evaluate_kafka_waterfall(
        brz_kaf_gross=500.00,
        gold_all_orders_gross=450.00,
        gold_cancelled_rev=75.00,
        gold_active_rev=374.90,
    )
    assert kaf_fail["status"] == "FAIL"
    assert kaf_fail["variance"] == pytest.approx(0.10)


def test_dq_pass_rate_pct_zero_denominator_and_classification(spark):
    raw_dq = spark.createDataFrame(
        [
            ("dev", "batch", "u1", "silver_regions", "valid_region_id", 0, 0),
            ("dev", "batch", "u1", "silver_transactions", "valid_transaction_record", 95, 5),
            ("dev", "batch", "u1", "silver_products_family_map", "valid_product_family", 10, 0),
            ("dev", "stream", "u2", "silver_order_headers", "positive_gross_amount", 8, 2),
            ("dev", "batch", "u1", "silver_order_amendments", "valid_amendment_json", 9, 1),
            ("dev", "batch", "u1", "silver_customers_scd2", "valid_customer_pk", 4, 1),
            ("dev", "batch", "u1", "gold.fact_sales", "non_negative_net_sales", 10, 0),
        ],
        [
            "env",
            "pipeline_name",
            "update_id",
            "dataset_name",
            "expectation_name",
            "passed_records",
            "failed_records",
        ],
    )
    rows = {
        r["expectation_name"]: r for r in classify_dq_expectation_metrics(raw_dq).collect()
    }

    zero = rows["valid_region_id"]
    assert zero["total_records"] == 0
    assert zero["pass_rate_pct"] == 100.0
    assert zero["failure_rate_pct"] == 0.0
    assert zero["status"] == "NO_DATA"
    assert zero["severity"] == "CRITICAL_FAIL"

    txn = rows["valid_transaction_record"]
    assert txn["pass_rate_pct"] == pytest.approx(95.0)
    assert txn["failure_rate_pct"] == pytest.approx(5.0)
    assert txn["severity"] == "DROP_QUARANTINE"
    assert txn["status"] == "FAIL"
    assert txn["source_system"] == "adls_csv"

    assert rows["valid_product_family"]["source_system"] == "adls_csv"
    assert rows["valid_customer_pk"]["source_system"] == "mongodb_atlas"
    assert rows["positive_gross_amount"]["source_system"] == "confluent_kafka"
    assert rows["positive_gross_amount"]["status"] == "WARN"
    assert rows["valid_amendment_json"]["source_system"] == "adls_json"
    assert rows["non_negative_net_sales"]["source_system"] == "gold_star_schema"


def test_freshness_slo_statuses():
    assert evaluate_freshness_slo(False, None, None, NOW, 15)["slo_status"] == "MISSING"
    assert evaluate_freshness_slo(True, 0, None, NOW, 15)["slo_status"] == "EMPTY"
    assert evaluate_freshness_slo(True, 5, None, NOW, 15)["slo_status"] == "EMPTY"
    assert evaluate_freshness_slo(True, 5, NOW, NOW, 15, has_ts_col=False)["slo_status"] == "EMPTY"

    healthy = evaluate_freshness_slo(True, 10, NOW - timedelta(minutes=15), NOW, 15)
    assert healthy == {"minutes_since_update": 15.0, "slo_status": "HEALTHY"}

    breached = evaluate_freshness_slo(True, 10, NOW - timedelta(minutes=15, seconds=1), NOW, 15)
    assert breached["slo_status"] == "BREACHED"
    assert breached["minutes_since_update"] > 15.0


def test_fail_on_error_circuit_breaker():
    checks = [
        record_check("r1", NOW, "dev", "ROW_CONSERVATION", "ok_chk", "a", "b", 10, 10, 0.0),
        record_check("r1", NOW, "dev", "ROW_CONSERVATION", "warn_chk", "a", "b", 10, 9, 0.0, status_override="WARN"),
    ]
    assert enforce_fail_on_error(checks, fail_on_error=True) == []

    failing = checks + [
        record_check("r1", NOW, "dev", "FINANCIAL_RECONCILIATION", "bad_chk", "a", "b", 100.0, 90.0, 0.05)
    ]
    returned = enforce_fail_on_error(failing, fail_on_error=False)
    assert len(returned) == 1 and returned[0]["check_name"] == "bad_chk"

    with pytest.raises(RuntimeError, match="bad_chk"):
        enforce_fail_on_error(failing, fail_on_error=True)
