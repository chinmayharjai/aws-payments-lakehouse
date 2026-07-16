"""Transform tests for bronze_to_silver, on hand-built DataFrames.

The pure-function split in bronze_to_silver.py is what makes these possible: each
test builds a tiny DataFrame, runs one transformation, and asserts on the result,
with no S3 and no 5M-row dataset. chispa's assert_df_equality gives readable diffs
when a schema or a row is wrong.

Run:  pytest spark_jobs/tests -v   (needs Java 8/11/17 + pyspark)
"""

from __future__ import annotations

import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

chispa = pytest.importorskip("chispa")
pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

import bronze_to_silver as b2s  # noqa: E402

TEST_SALT = "test-salt-do-not-use-in-prod"


def _raw_row(txn_id, ingest_time, event_time="2026-06-20T09:00:00Z", rrn="000000000001",
             vpa="user1@okaxis", amount=100.0, source="f1"):
    return {
        "transaction_id": txn_id,
        "rrn": rrn,
        "payer_vpa": vpa,
        "payee_vpa": "merch1@ybl",
        "payer_phone": "+919876543210",
        "amount": amount,
        "currency": "INR",
        "event_time": event_time,
        "ingest_time": ingest_time,
        "status": "SUCCESS",
        "merchant_category": "grocery",
        "merchant_id": "M1",
        "city": "Mumbai",
        "state": "MH",
        "_source_file": source,
    }


# --- Dedup ------------------------------------------------------------------

def test_dedup_keeps_latest_by_ingest_time(spark):
    df = b2s.parse_timestamps(spark.createDataFrame([
        _raw_row("TXN1", "2026-06-20T09:00:05Z", amount=100.0),
        _raw_row("TXN1", "2026-06-20T09:03:00Z", amount=100.0),  # a retry, later
        _raw_row("TXN2", "2026-06-20T09:00:06Z", amount=200.0),
    ]))

    result = b2s.deduplicate(df)
    assert result.count() == 2

    # ingest_time is a real timestamp after parse_timestamps; compare on the value,
    # not its string rendering, so the test does not depend on Spark's display format.
    kept = {r["transaction_id"]: r["ingest_time"] for r in result.collect()}
    assert kept["TXN1"] == datetime(2026, 6, 20, 9, 3, 0)  # the later one survived


def test_dedup_is_deterministic_on_ingest_time_ties(spark):
    """The tiebreak is what keeps the job idempotent. Without it, two rows with the
    same ingest_time make the survivor depend on Spark partitioning — so the job
    produces different output on reruns, in the way hardest to notice."""
    df = b2s.parse_timestamps(spark.createDataFrame([
        _raw_row("TXN1", "2026-06-20T09:00:05Z", rrn="000000000002", source="fA"),
        _raw_row("TXN1", "2026-06-20T09:00:05Z", rrn="000000000001", source="fB"),
    ]))

    first = b2s.deduplicate(df).collect()
    second = b2s.deduplicate(df).collect()
    assert first == second
    # The higher rrn wins by the secondary sort.
    assert first[0]["rrn"] == "000000000002"


def test_dedup_does_not_remove_distinct_transactions(spark):
    df = b2s.parse_timestamps(spark.createDataFrame([
        _raw_row(f"TXN{i}", "2026-06-20T09:00:05Z") for i in range(20)
    ]))
    assert b2s.deduplicate(df).count() == 20


# --- Late arrivals ----------------------------------------------------------

def test_event_date_comes_from_event_time_not_partition(spark):
    """A late event ingested on the 22nd but with an event_time on the 20th must be
    dated to the 20th, or the gold aggregation attributes it to the wrong day."""
    df = b2s.parse_timestamps(spark.createDataFrame([
        _raw_row("TXN1", ingest_time="2026-06-22T03:00:00Z",
                 event_time="2026-06-20T21:30:00Z"),
    ]))

    result = b2s.resolve_event_time(df).collect()[0]
    assert str(result["event_date"]) == "2026-06-20"
    assert result["is_late_arrival"] is True
    assert result["ingest_lag_seconds"] > 2 * 3600


def test_normal_latency_is_not_flagged_late(spark):
    df = b2s.parse_timestamps(spark.createDataFrame([
        _raw_row("TXN1", ingest_time="2026-06-20T09:00:20Z",
                 event_time="2026-06-20T09:00:00Z"),
    ]))
    assert b2s.resolve_event_time(df).collect()[0]["is_late_arrival"] is False


# --- Tokenization -----------------------------------------------------------

def test_pii_columns_are_removed_from_silver(spark):
    df = spark.createDataFrame([_raw_row("TXN1", "2026-06-20T09:00:05Z")])
    silver, _ = b2s.tokenize_pii(b2s.conform(b2s.parse_timestamps(df)), TEST_SALT)

    for col in b2s.PII_COLUMNS:
        assert col not in silver.columns, f"{col} leaked into silver"
    for col in b2s.PII_COLUMNS:
        assert f"{col}_token" in silver.columns


def test_tokenization_is_deterministic(spark):
    """The same VPA must hash to the same token every run, or a customer scatters
    across tokens and every velocity count undercounts them."""
    df = spark.createDataFrame([
        _raw_row("TXN1", "2026-06-20T09:00:05Z", vpa="user1@okaxis"),
        _raw_row("TXN2", "2026-06-20T09:00:06Z", vpa="user1@okaxis"),
    ])
    silver, _ = b2s.tokenize_pii(b2s.conform(b2s.parse_timestamps(df)), TEST_SALT)

    tokens = {r["payer_vpa_token"] for r in silver.collect()}
    assert len(tokens) == 1, "the same VPA produced two different tokens"


def test_different_salts_produce_different_tokens(spark):
    """A token leaked from dev must not be matchable against prod."""
    df = spark.createDataFrame([_raw_row("TXN1", "2026-06-20T09:00:05Z")])

    t1 = b2s.tokenize_pii(b2s.conform(b2s.parse_timestamps(df)), "salt-a")[0].collect()[0]["payer_vpa_token"]
    t2 = b2s.tokenize_pii(b2s.conform(b2s.parse_timestamps(df)), "salt-b")[0].collect()[0]["payer_vpa_token"]
    assert t1 != t2


def test_tokens_are_not_reversible_without_the_mapping(spark):
    """The token must not contain the raw value. Trivially true for a hash, but the
    test pins it so a future 'optimisation' that prefixes the token with the handle
    fails loudly."""
    df = spark.createDataFrame([_raw_row("TXN1", "2026-06-20T09:00:05Z", vpa="user1@okaxis")])
    token = b2s.tokenize_pii(b2s.conform(b2s.parse_timestamps(df)), TEST_SALT)[0].collect()[0]["payer_vpa_token"]

    assert "user1" not in token
    assert "okaxis" not in token
    assert token.startswith("tok_")


def test_mapping_is_distinct_pairs_not_transaction_grain(spark):
    """5M transactions map to ~220K identifiers. A transaction-grain mapping stores
    each pair 20+ times and leaks per-identifier transaction volume."""
    df = spark.createDataFrame([
        _raw_row("TXN1", "2026-06-20T09:00:05Z", vpa="user1@okaxis"),
        _raw_row("TXN2", "2026-06-20T09:00:06Z", vpa="user1@okaxis"),
        _raw_row("TXN3", "2026-06-20T09:00:07Z", vpa="user2@okaxis"),
    ])
    _, mapping = b2s.tokenize_pii(b2s.conform(b2s.parse_timestamps(df)), TEST_SALT)

    payer_pairs = mapping.filter(F.col("pii_type") == "payer_vpa")
    # 2 distinct payer VPAs, not 3 transactions.
    assert payer_pairs.count() == 2


def test_mapping_covers_every_pii_column(spark):
    df = spark.createDataFrame([_raw_row("TXN1", "2026-06-20T09:00:05Z")])
    _, mapping = b2s.tokenize_pii(b2s.conform(b2s.parse_timestamps(df)), TEST_SALT)

    types = {r["pii_type"] for r in mapping.collect()}
    assert types == set(b2s.PII_COLUMNS)


# --- End to end + idempotency ----------------------------------------------

def test_full_transform_is_idempotent(spark):
    """The property the whole job is built around: same input -> byte-identical
    output. This is what makes the recovery procedure 'rerun it' and what M6's
    chaos test proves at scale."""
    rows = [
        _raw_row("TXN1", "2026-06-20T09:00:05Z"),
        _raw_row("TXN1", "2026-06-20T09:03:00Z"),  # dup
        _raw_row("TXN2", "2026-06-20T21:30:00Z", ingest_time="2026-06-22T03:00:00Z"),  # late
        _raw_row("TXN3", "2026-06-20T12:00:00Z"),
    ]
    df = spark.createDataFrame(rows)

    first, _ = b2s.bronze_to_silver(df, TEST_SALT)
    second, _ = b2s.bronze_to_silver(spark.createDataFrame(rows), TEST_SALT)

    chispa.assert_df_equality(first, second, ignore_row_order=True, ignore_nullable=True)


def test_full_transform_dedups_and_dates_correctly(spark):
    rows = [
        _raw_row("TXN1", "2026-06-20T09:00:05Z", amount=100.0),
        _raw_row("TXN1", "2026-06-20T09:03:00Z", amount=100.0),  # dup
        _raw_row("TXN2", "2026-06-20T21:30:00Z", ingest_time="2026-06-22T03:00:00Z"),  # late
    ]
    silver, _ = b2s.bronze_to_silver(spark.createDataFrame(rows), TEST_SALT)

    assert silver.count() == 2  # dedup removed one
    late = silver.filter(F.col("transaction_id") == "TXN2").collect()[0]
    assert str(late["event_date"]) == "2026-06-20"
    assert late["is_late_arrival"] is True


def test_amount_is_decimal_in_silver(spark):
    df = spark.createDataFrame([_raw_row("TXN1", "2026-06-20T09:00:05Z", amount=249.5)])
    silver, _ = b2s.bronze_to_silver(df, TEST_SALT)
    amount = silver.collect()[0]["amount"]
    assert isinstance(amount, Decimal)
