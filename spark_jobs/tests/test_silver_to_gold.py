"""Transform tests for silver_to_gold."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

chispa = pytest.importorskip("chispa")
pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

import silver_to_gold as s2g  # noqa: E402


def _silver_row(token, event_time, event_hour, amount=100.0, status="SUCCESS",
                city="Mumbai", payee="merchA", category="grocery"):
    return {
        "transaction_id": f"T-{token}-{event_time}",
        "payer_vpa_token": token,
        "payee_vpa_token": payee,
        "amount": float(amount),
        "currency": "INR",
        "status": status,
        "event_time": event_time,
        "event_date": event_time[:10],
        "event_hour": event_hour,
        "merchant_category": category,
        "merchant_id": "M1",
        "city": city,
        "state": "MH",
    }


# --- Hourly aggregates ------------------------------------------------------

def test_hourly_aggregates_group_correctly(spark):
    df = spark.createDataFrame([
        _silver_row("tok_a", "2026-06-20T09:15:00Z", 9, amount=100),
        _silver_row("tok_b", "2026-06-20T09:45:00Z", 9, amount=200),
        _silver_row("tok_a", "2026-06-20T10:05:00Z", 10, amount=50),
    ])
    result = {(r["event_hour"]): r for r in s2g.hourly_aggregates(df).collect()}

    assert result[9]["txn_count"] == 2
    assert result[9]["distinct_payers"] == 2
    assert result[10]["txn_count"] == 1


def test_failure_rate_is_computed(spark):
    df = spark.createDataFrame([
        _silver_row("tok_a", "2026-06-20T09:15:00Z", 9, status="SUCCESS"),
        _silver_row("tok_b", "2026-06-20T09:20:00Z", 9, status="SUCCESS"),
        _silver_row("tok_c", "2026-06-20T09:25:00Z", 9, status="FAILED"),
        _silver_row("tok_d", "2026-06-20T09:30:00Z", 9, status="FAILED"),
    ])
    row = s2g.hourly_aggregates(df).collect()[0]
    assert row["txn_count"] == 4
    assert row["failed_count"] == 2
    assert row["failure_rate"] == 0.5


def test_success_amount_excludes_failed(spark):
    """A failed transaction moved no money; summing it into success_amount would
    overstate revenue by the failure rate."""
    df = spark.createDataFrame([
        _silver_row("tok_a", "2026-06-20T09:15:00Z", 9, amount=100, status="SUCCESS"),
        _silver_row("tok_b", "2026-06-20T09:20:00Z", 9, amount=999, status="FAILED"),
    ])
    row = s2g.hourly_aggregates(df).collect()[0]
    assert float(row["success_amount"]) == 100.0


# --- Velocity features ------------------------------------------------------

def test_velocity_counts_transactions_per_token_per_window(spark):
    df = spark.createDataFrame([
        _silver_row("tok_fraud", f"2026-06-20T09:0{i}:00Z", 9, amount=10)
        for i in range(9)
    ])
    result = s2g.velocity_features(df, window_minutes=10).collect()

    # All 9 fall in one 10-minute window.
    assert len(result) == 1
    assert result[0]["txn_count"] == 9


def test_small_value_burst_is_flagged(spark):
    """The exact pattern the labelled fraud accounts emit: many small transactions."""
    df = spark.createDataFrame([
        _silver_row("tok_fraud", f"2026-06-20T09:0{i}:00Z", 9, amount=10)
        for i in range(9)
    ])
    row = s2g.velocity_features(df).collect()[0]
    assert row["is_small_value_burst"] is True
    assert row["is_high_velocity"] is False  # 9 < 10 threshold


def test_normal_activity_is_not_flagged(spark):
    df = spark.createDataFrame([
        _silver_row("tok_normal", "2026-06-20T09:05:00Z", 9, amount=500),
        _silver_row("tok_normal", "2026-06-20T09:25:00Z", 9, amount=600),
    ])
    for row in s2g.velocity_features(df).collect():
        assert row["is_small_value_burst"] is False
        assert row["is_high_velocity"] is False


def test_velocity_window_is_tumbling_not_sliding(spark):
    """Overlapping windows would make one transaction contribute to several rows,
    multiplying DynamoDB writes and making the served count ambiguous."""
    df = spark.createDataFrame([
        _silver_row("tok_a", "2026-06-20T09:05:00Z", 9),
        _silver_row("tok_a", "2026-06-20T09:15:00Z", 9),  # next window
    ])
    result = s2g.velocity_features(df, window_minutes=10).collect()
    # Two separate windows, one transaction each — not overlapping windows.
    assert len(result) == 2
    assert all(r["txn_count"] == 1 for r in result)


def test_velocity_has_ttl_for_dynamodb(spark):
    df = spark.createDataFrame([_silver_row("tok_a", "2026-06-20T09:05:00Z", 9)])
    row = s2g.velocity_features(df).collect()[0]
    # expires_at is 7 days after window_start.
    assert row["expires_at"] == int(row["window_start"].timestamp()) + 7 * 24 * 3600


# --- Daily rollup -----------------------------------------------------------

def test_daily_summary_reconciles_with_hourly(spark):
    """Daily is derived from hourly, not recomputed from silver — so the two must
    reconcile by construction. This asserts the derivation preserves the totals."""
    df = spark.createDataFrame([
        _silver_row("tok_a", "2026-06-20T09:15:00Z", 9, amount=100),
        _silver_row("tok_b", "2026-06-20T10:15:00Z", 10, amount=200),
        _silver_row("tok_c", "2026-06-20T11:15:00Z", 11, amount=300),
    ])
    hourly = s2g.hourly_aggregates(df)
    daily = s2g.daily_risk_summary(hourly).collect()[0]

    assert daily["daily_txn_count"] == 3
    assert float(daily["daily_success_amount"]) == 600.0


def test_idempotent_aggregation(spark):
    rows = [
        _silver_row("tok_a", "2026-06-20T09:15:00Z", 9, amount=100),
        _silver_row("tok_b", "2026-06-20T09:45:00Z", 9, amount=200, status="FAILED"),
    ]
    first = s2g.hourly_aggregates(spark.createDataFrame(rows)).drop("computed_at")
    second = s2g.hourly_aggregates(spark.createDataFrame(rows)).drop("computed_at")
    chispa.assert_df_equality(first, second, ignore_row_order=True, ignore_nullable=True)
