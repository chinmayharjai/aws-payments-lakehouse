"""Tests for the DynamoDB velocity writer, against moto.

moto gives a real in-memory DynamoDB, so these exercise the actual TTL filtering,
the Query key conditions, and the Decimal conversion — not a stub of them. The TTL
test in particular could not be written against a stub, because the bug it guards
(returning an item that is past expires_at but not yet physically deleted) is
specifically about DynamoDB's asynchronous-delete behaviour.

Run:  pytest serving/tests -v
"""

from __future__ import annotations

import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

TABLE = "test-velocity"
REGION = "ap-south-1"


@pytest.fixture(autouse=True)
def aws_env(monkeypatch):
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(k, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)


@pytest.fixture
def table():
    with mock_aws():
        ddb = boto3.resource("dynamodb", region_name=REGION)
        ddb.create_table(
            TableName=TABLE,
            KeySchema=[
                {"AttributeName": "payer_token", "KeyType": "HASH"},
                {"AttributeName": "window_start", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "payer_token", "AttributeType": "S"},
                {"AttributeName": "window_start", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        yield ddb.Table(TABLE)


def _iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()


def _window(token, window_start_epoch, txn_count=5, avg=100.0, expires_delta=7 * 24 * 3600,
            **flags):
    return {
        "payer_vpa_token": token,
        "window_start": _iso(window_start_epoch),
        "window_end": _iso(window_start_epoch + 600),
        "txn_count": txn_count,
        "total_amount": txn_count * avg,
        "avg_amount": avg,
        "distinct_payees": 2,
        "distinct_cities": 1,
        "odd_hour_count": flags.get("odd_hour_count", 0),
        "is_high_velocity": flags.get("is_high_velocity", False),
        "is_small_value_burst": flags.get("is_small_value_burst", False),
        "expires_at": window_start_epoch + expires_delta,
    }


# --- Write path -------------------------------------------------------------

def test_write_batch_persists_all_windows(table):
    from dynamodb_velocity_writer import VelocityWriter

    now = int(time.time())
    windows = [_window(f"tok_{i}", now - i * 600) for i in range(30)]

    writer = VelocityWriter(TABLE, REGION)
    written = writer.write_batch(windows)

    assert written == 30
    assert table.scan()["Count"] == 30


def test_float_amounts_become_decimal(table):
    """DynamoDB rejects float outright. Passing money through str()->Decimal avoids
    inheriting the binary-float error the validator worked to keep out."""
    from dynamodb_velocity_writer import VelocityWriter

    now = int(time.time())
    VelocityWriter(TABLE, REGION).write_batch([_window("tok_a", now, avg=249.50)])

    item = table.scan()["Items"][0]
    assert isinstance(item["total_amount"], Decimal)
    assert item["avg_amount"] == Decimal("249.5")


def test_expires_at_is_an_integer_epoch_second(table):
    """TTL requires epoch seconds. A millisecond value means the item lives 1000x
    too long and the table never shrinks."""
    from dynamodb_velocity_writer import VelocityWriter

    now = int(time.time())
    VelocityWriter(TABLE, REGION).write_batch([_window("tok_a", now)])

    item = table.scan()["Items"][0]
    assert isinstance(item["expires_at"], Decimal)
    assert item["expires_at"] == now + 7 * 24 * 3600
    # Plausibly an epoch second (10 digits), not milliseconds (13).
    assert 1_000_000_000 < int(item["expires_at"]) < 10_000_000_000


# --- Read path: the TTL correctness subtlety --------------------------------

def test_reader_excludes_expired_items_still_physically_present(table):
    """The single most important test here.

    DynamoDB TTL deletes asynchronously, up to 48h late. moto does not auto-delete
    at all, which perfectly simulates the worst case: the item is past expires_at
    but still in the table. A reader that trusts absence would return it and count
    an hours-old transaction toward 'the last 10 minutes'. The FilterExpression on
    expires_at is what makes the read correct regardless of the delete lag."""
    from dynamodb_velocity_writer import VelocityChecker

    now = int(time.time())
    # An item that expired an hour ago but was never physically deleted.
    expired = _window("tok_a", now - 600, expires_delta=-3600)
    live = _window("tok_a", now - 300, expires_delta=7 * 24 * 3600)

    with table.batch_writer() as batch:
        from dynamodb_velocity_writer import VelocityWriter
        for w in (expired, live):
            batch.put_item(Item=VelocityWriter._to_item(w))

    windows = VelocityChecker(TABLE, REGION).recent_windows("tok_a", lookback_seconds=3600)

    starts = {w["window_start"] for w in windows}
    assert live["window_start"] in starts
    assert expired["window_start"] not in starts, "expired-but-present item leaked into the read"


def test_reader_respects_the_lookback_window(table):
    from dynamodb_velocity_writer import VelocityWriter, VelocityChecker

    now = int(time.time())
    recent = _window("tok_a", now - 300)
    old = _window("tok_a", now - 7200)  # 2h ago, outside a 1h lookback

    writer = VelocityWriter(TABLE, REGION)
    writer.write_batch([recent, old])

    windows = VelocityChecker(TABLE, REGION).recent_windows("tok_a", lookback_seconds=3600)
    starts = {w["window_start"] for w in windows}
    assert recent["window_start"] in starts
    assert old["window_start"] not in starts


def test_query_isolates_one_token(table):
    """Query on the partition key returns one user's windows, not everyone's. A Scan
    would read the whole table — the difference between a lookup and a timeout."""
    from dynamodb_velocity_writer import VelocityWriter, VelocityChecker

    now = int(time.time())
    writer = VelocityWriter(TABLE, REGION)
    writer.write_batch([_window("tok_a", now - 60), _window("tok_b", now - 60)])

    windows = VelocityChecker(TABLE, REGION).recent_windows("tok_a")
    assert len(windows) == 1


# --- Scoring ----------------------------------------------------------------

def test_velocity_score_sums_windowed_counts(table):
    from dynamodb_velocity_writer import VelocityWriter, VelocityChecker

    now = int(time.time())
    writer = VelocityWriter(TABLE, REGION)
    writer.write_batch([
        _window("tok_a", now - 60, txn_count=4, avg=10),
        _window("tok_a", now - 30, txn_count=5, avg=10),
    ])

    score = VelocityChecker(TABLE, REGION).velocity_score("tok_a", lookback_seconds=600)
    assert score["total_transactions"] == 9
    assert score["window_count"] == 2


def test_velocity_score_flags_a_small_value_burst(table):
    from dynamodb_velocity_writer import VelocityWriter, VelocityChecker

    now = int(time.time())
    VelocityWriter(TABLE, REGION).write_batch([
        _window("tok_fraud", now - 60, txn_count=9, avg=10, is_small_value_burst=True),
    ])
    score = VelocityChecker(TABLE, REGION).velocity_score("tok_fraud")
    assert score["flagged_small_value_burst"] is True
    assert score["risk_flag"] is True


def test_velocity_score_of_unknown_token_is_empty_not_error(table):
    from dynamodb_velocity_writer import VelocityChecker

    score = VelocityChecker(TABLE, REGION).velocity_score("tok_never_seen")
    assert score["window_count"] == 0
    assert score["total_transactions"] == 0
    assert score["risk_flag"] is False
    assert score["avg_transaction"] == Decimal(0)  # no divide-by-zero
