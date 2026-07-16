"""Tests for the validator Lambda.

S3 and CloudWatch are mocked with moto rather than stubbed, so the handler runs
its real boto3 calls against a real (in-memory) S3 implementation — including the
gzip streaming, the key derivation and the tagging. A hand-rolled stub would test
that the code calls the functions the test expects it to call, which is a
tautology.

Run:  pytest lambdas/schema_validator/tests -v
"""

from __future__ import annotations

import gzip
import io
import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

HANDLER_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HANDLER_DIR))

RAW_BUCKET = "test-raw"
QUARANTINE_BUCKET = "test-quarantine"
REGION = "ap-south-1"


@pytest.fixture(autouse=True)
def aws_env(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("QUARANTINE_BUCKET", QUARANTINE_BUCKET)
    monkeypatch.setenv("METRIC_NAMESPACE", "TestNamespace")
    monkeypatch.setenv("ENVIRONMENT", "test")


def valid_event(**overrides) -> dict:
    base = {
        "transaction_id": "TXN0123456789abcdef",
        "rrn": "123456789012",
        "payer_vpa": "user000001@okhdfcbank",
        "payee_vpa": "merchant000001@ybl",
        "payer_phone": "+919876543210",
        "amount": 249.50,
        "currency": "INR",
        "event_time": "2026-06-20T09:15:00Z",
        "ingest_time": "2026-06-20T09:15:07Z",
        "status": "SUCCESS",
        "payment_mode": "UPI_QR",
        "merchant_category": "grocery",
        "merchant_id": "MERCH-000001",
        "city": "Mumbai",
        "state": "MH",
        "device_id": "DEV-abc123def456",
        "device_os": "Android",
        "psp_app": "PhonePe",
    }
    base.update(overrides)
    return base


def put_batch(s3, events: list[dict], key: str = "dt=2026-06-20/hour=09/batch-0000.json.gz") -> str:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for e in events:
            payload = e if isinstance(e, str) else json.dumps(e)
            gz.write((payload + "\n").encode("utf-8"))
    s3.put_object(Bucket=RAW_BUCKET, Key=key, Body=buf.getvalue())
    return key


def s3_event(key: str) -> dict:
    return {
        "Records": [{
            "s3": {
                "bucket": {"name": RAW_BUCKET},
                "object": {"key": key},
            }
        }]
    }


@pytest.fixture
def aws(aws_env):
    with mock_aws():
        s3 = boto3.client("s3", region_name=REGION)
        for bucket in (RAW_BUCKET, QUARANTINE_BUCKET):
            s3.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": REGION},
            )
        yield s3


# --- The happy path ---------------------------------------------------------

def test_all_valid_batch_quarantines_nothing(aws):
    import handler

    key = put_batch(aws, [valid_event(transaction_id=f"TXN{i:016d}") for i in range(50)])
    result = handler.lambda_handler(s3_event(key), None)

    batch = result["batches"][0]
    assert batch["total"] == 50
    assert batch["valid"] == 50
    assert batch["quarantined"] == 0
    assert batch["quarantine_key"] is None

    # No quarantine object written at all — not an empty one. An empty object per
    # clean batch would be 336 pointless objects per run.
    objects = aws.list_objects_v2(Bucket=QUARANTINE_BUCKET)
    assert objects.get("KeyCount", 0) == 0


# --- Every malformed kind the simulator injects -----------------------------

@pytest.mark.parametrize("mutation,expected_reason", [
    ({"amount": -100.0}, "invalid_amount"),
    ({"amount": 0}, "invalid_amount"),
    ({"amount": "249.50"}, "invalid_amount"),
    ({"amount": 500000.0}, "amount_exceeds_limit"),
    ({"payer_vpa": "notavpa"}, "invalid_vpa"),
    ({"payer_vpa": "@okaxis"}, "invalid_vpa"),
    ({"payer_vpa": "user@"}, "invalid_vpa"),
    ({"payer_vpa": "user@@okaxis"}, "invalid_vpa"),
    ({"payer_vpa": ""}, "invalid_vpa"),
    ({"event_time": "not-a-date"}, "invalid_timestamp"),
    ({"event_time": "2026-13-45T99:99:99Z"}, "invalid_timestamp"),
    ({"status": "REVERSED"}, "unknown_status"),
    ({"status": "success"}, "unknown_status"),
    ({"currency": "USD"}, "schema_violation"),
])
def test_malformed_event_is_quarantined_with_the_right_reason(aws, mutation, expected_reason):
    """Each of these is a shape the simulator actually injects. The reason has to be
    specific: 'schema_violation' on everything is true and useless, because the
    runbook's first question is what KIND of bad."""
    import handler

    key = put_batch(aws, [valid_event(**mutation)])
    result = handler.lambda_handler(s3_event(key), None)

    batch = result["batches"][0]
    assert batch["quarantined"] == 1, f"{mutation} was accepted"
    assert expected_reason in batch["reasons"], \
        f"{mutation} -> {batch['reasons']}, expected {expected_reason}"


@pytest.mark.parametrize("missing", ["transaction_id", "amount", "payer_vpa", "event_time"])
def test_missing_required_field_is_a_schema_violation(aws, missing):
    import handler

    event = valid_event()
    del event[missing]
    key = put_batch(aws, [event])

    result = handler.lambda_handler(s3_event(key), None)
    assert result["batches"][0]["quarantined"] == 1
    assert "schema_violation" in result["batches"][0]["reasons"]


def test_stringified_amount_is_rejected_not_coerced(aws):
    """The single most important assertion in this file.

    Pydantic's default lax mode would coerce "249.50" to 249.5 and accept it. That
    is helpful in an API and wrong here: a source that starts stringifying amounts
    has changed its contract, and silently accepting it means the change surfaces
    months later as an analyst wondering why a total is off. strict=True is what
    turns a contract change into a quarantined event with a reason.
    """
    import handler

    key = put_batch(aws, [valid_event(amount="249.50")])
    result = handler.lambda_handler(s3_event(key), None)

    assert result["batches"][0]["quarantined"] == 1
    assert result["batches"][0]["valid"] == 0


def test_boolean_amount_is_rejected(aws):
    """In lax mode, True coerces to 1.0 — a valid-looking one-rupee payment."""
    import handler

    key = put_batch(aws, [valid_event(amount=True)])
    result = handler.lambda_handler(s3_event(key), None)
    assert result["batches"][0]["quarantined"] == 1


def test_malformed_json_line_is_quarantined_without_killing_the_batch(aws):
    import handler

    key = put_batch(aws, [
        json.dumps(valid_event(transaction_id="TXN0000000000000001")),
        "{not valid json at all",
        json.dumps(valid_event(transaction_id="TXN0000000000000002")),
    ])
    result = handler.lambda_handler(s3_event(key), None)

    batch = result["batches"][0]
    assert batch["valid"] == 2
    assert batch["quarantined"] == 1
    assert "malformed_json" in batch["reasons"]
    # One bad line must not cost the other 24,999 events in a real batch.


def test_json_array_line_is_rejected(aws):
    import handler

    key = put_batch(aws, ['["not", "an", "object"]'])
    result = handler.lambda_handler(s3_event(key), None)
    assert result["batches"][0]["reasons"] == {"malformed_json": 1}


# --- Quarantine output ------------------------------------------------------

def test_quarantine_object_preserves_the_raw_line_verbatim(aws):
    """The value of quarantine is answering 'what exactly did they send?'. Storing a
    re-serialized parse answers a different question — and for a malformed event,
    the parse is the thing that failed."""
    import handler

    raw_line = '{"transaction_id": "TXN0000000000000001", "amount": -5, "payer_vpa": "user@okaxis", "payee_vpa": "m@ybl", "currency": "INR", "event_time": "2026-06-20T09:00:00Z", "status": "SUCCESS"}'
    key = put_batch(aws, [raw_line])
    handler.lambda_handler(s3_event(key), None)

    q_key = handler.quarantine_key_for(key)
    obj = aws.get_object(Bucket=QUARANTINE_BUCKET, Key=q_key)
    with gzip.GzipFile(fileobj=io.BytesIO(obj["Body"].read())) as gz:
        rows = [json.loads(line) for line in gz.read().decode().splitlines()]

    assert len(rows) == 1
    assert rows[0]["raw_event"] == raw_line
    assert rows[0]["quarantine_reason"] == "invalid_amount"
    assert rows[0]["source_key"] == key
    assert rows[0]["line_number"] == 1
    assert "validation_detail" in rows[0]


def test_quarantine_object_is_tagged_with_reasons(aws):
    """One tag per reason with its count, so 'everything rejected for a bad VPA last
    week' is an exact tag filter rather than a Spark job over the bucket.

    A comma-joined list would be rejected by S3 outright: tag values must match
    [a-zA-Z0-9 _.:/=+@-] and a comma is not in it. This test is the reason that is
    known."""
    import handler

    key = put_batch(aws, [
        valid_event(payer_vpa="notavpa"),
        valid_event(amount=-1),
        valid_event(amount=-2),
    ])
    handler.lambda_handler(s3_event(key), None)

    tagging = aws.get_object_tagging(
        Bucket=QUARANTINE_BUCKET, Key=handler.quarantine_key_for(key)
    )
    tags = {t["Key"]: t["Value"] for t in tagging["TagSet"]}

    assert tags["reject_count"] == "3"
    assert tags["reason_invalid_vpa"] == "1"
    assert tags["reason_invalid_amount"] == "2"


def test_quarantine_tags_stay_within_the_s3_limit(aws):
    """S3 allows 10 tags. QuarantineReason is a closed enum of 8, +reject_count = 9.
    A free-text reason would blow this limit and the CloudWatch dimension
    cardinality on the same day — which is why it is an enum."""
    from schema import QuarantineReason

    assert len(QuarantineReason) + 1 <= 10, \
        f"{len(QuarantineReason)} reasons + reject_count exceeds S3's 10-tag limit"


def test_quarantine_key_preserves_partitioning(aws):
    import handler

    key = "dt=2026-06-20/hour=09/batch-0000.json.gz"
    assert handler.quarantine_key_for(key) == "quarantine/dt=2026-06-20/hour=09/batch-0000.rejects.json.gz"
    # Same dt=/hour= partitioning as raw, so quarantine is queryable by the same
    # Athena partitions.


# --- Idempotency ------------------------------------------------------------

def test_reprocessing_a_batch_is_idempotent(aws):
    """Lambda retries S3 events twice, asynchronously, before the DLQ. If a retry
    wrote a NEW quarantine object, two retries would triple-count the rejects and
    the quarantine rate would become a function of how often Lambda retried."""
    import handler

    key = put_batch(aws, [valid_event(amount=-1), valid_event(), valid_event(payer_vpa="bad")])

    first = handler.lambda_handler(s3_event(key), None)
    second = handler.lambda_handler(s3_event(key), None)
    third = handler.lambda_handler(s3_event(key), None)

    assert first["batches"][0] == second["batches"][0] == third["batches"][0]

    # Exactly one quarantine object, not three.
    objects = aws.list_objects_v2(Bucket=QUARANTINE_BUCKET)
    assert objects["KeyCount"] == 1

    obj = aws.get_object(Bucket=QUARANTINE_BUCKET, Key=objects["Contents"][0]["Key"])
    with gzip.GzipFile(fileobj=io.BytesIO(obj["Body"].read())) as gz:
        rows = gz.read().decode().strip().splitlines()
    assert len(rows) == 2, "reprocessing duplicated the rejects"


def test_multiple_records_in_one_event_are_all_processed(aws):
    """S3 batches notifications. Handling only records[0] works perfectly in testing
    and drops events under load — which is when it matters."""
    import handler

    k1 = put_batch(aws, [valid_event()], key="dt=2026-06-20/hour=09/batch-0000.json.gz")
    k2 = put_batch(aws, [valid_event(amount=-1)], key="dt=2026-06-20/hour=10/batch-0000.json.gz")

    event = {"Records": [
        {"s3": {"bucket": {"name": RAW_BUCKET}, "object": {"key": k1}}},
        {"s3": {"bucket": {"name": RAW_BUCKET}, "object": {"key": k2}}},
    ]}
    result = handler.lambda_handler(event, None)

    assert len(result["batches"]) == 2
    assert result["batches"][0]["valid"] == 1
    assert result["batches"][1]["quarantined"] == 1


def test_url_encoded_keys_are_decoded(aws):
    """S3 URL-encodes keys in notifications. Skipping unquote_plus produces
    NoSuchKey on exactly the objects whose names are unusual."""
    import handler

    key = put_batch(aws, [valid_event()], key="dt=2026-06-20/hour=09/batch 0000.json.gz")
    encoded = key.replace(" ", "+")

    result = handler.lambda_handler(s3_event(encoded), None)
    assert result["batches"][0]["valid"] == 1


# --- Rate arithmetic --------------------------------------------------------

def test_quarantine_rate_is_computed_correctly(aws):
    import handler

    events = [valid_event(transaction_id=f"TXN{i:016d}") for i in range(90)]
    events += [valid_event(transaction_id=f"TXN{i:016d}", amount=-1) for i in range(90, 100)]
    key = put_batch(aws, events)

    batch = handler.lambda_handler(s3_event(key), None)["batches"][0]
    assert batch["total"] == 100
    assert batch["valid"] == 90
    assert batch["quarantined"] == 10
    assert batch["quarantine_rate_pct"] == 10.0


def test_empty_batch_does_not_divide_by_zero(aws):
    import handler

    key = put_batch(aws, [])
    batch = handler.lambda_handler(s3_event(key), None)["batches"][0]
    assert batch["total"] == 0
    assert batch["quarantine_rate_pct"] == 0.0


def test_entirely_bad_batch_reports_100_percent(aws):
    """The batch that would break a metric-math alarm dividing quarantine by valid:
    the denominator is zero exactly when the alarm should fire hardest. Publishing
    the rate as its own metric is why this works."""
    import handler

    key = put_batch(aws, [valid_event(amount=-1) for _ in range(10)])
    batch = handler.lambda_handler(s3_event(key), None)["batches"][0]

    assert batch["valid"] == 0
    assert batch["quarantine_rate_pct"] == 100.0


# --- Schema-level behaviour -------------------------------------------------

def test_vpa_is_lowercased(aws):
    """VPA handles are case-insensitive. If normalization happened later than the
    validator, tokenization would hash user@OKAXIS and user@okaxis to two different
    tokens and one person would become two customers in every velocity count."""
    from schema import UPITransaction

    txn = UPITransaction.model_validate(valid_event(payer_vpa="User001@OKAXIS"))
    assert txn.payer_vpa == "user001@okaxis"


def test_unknown_extra_fields_are_allowed(aws):
    """extra='allow' on purpose. An upstream ADDING an optional field is normal,
    safe schema evolution; treating it as a failure trains them to stop telling us
    about changes."""
    import handler

    key = put_batch(aws, [valid_event(new_upstream_field="something", another=42)])
    assert handler.lambda_handler(s3_event(key), None)["batches"][0]["valid"] == 1


def test_naive_timestamp_is_assumed_utc(aws):
    """The contract says UTC. Rejecting every naive timestamp would quarantine most
    of a well-behaved batch over a serialization detail; assuming a different zone
    would be the dangerous choice."""
    from schema import UPITransaction

    txn = UPITransaction.model_validate(valid_event(event_time="2026-06-20T09:15:00"))
    assert txn.event_time.tzinfo is not None
    assert txn.event_time.utcoffset().total_seconds() == 0


def test_amount_uses_decimal_not_float(aws):
    """Money in binary floating point accumulates error. 0.1 + 0.2 != 0.3 stops
    being a curiosity when the column is a payment amount."""
    from schema import UPITransaction

    txn = UPITransaction.model_validate(valid_event(amount=249.50))
    assert isinstance(txn.amount, Decimal)


def test_sub_paisa_precision_is_rejected(aws):
    """INR has two decimals. More precision means an upstream is doing arithmetic
    whose rounding should be someone's explicit decision, not ours."""
    from schema import UPITransaction
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        UPITransaction.model_validate(valid_event(amount=Decimal("249.5049")))


def test_far_future_timestamp_is_rejected_but_clock_skew_is_not(aws):
    """A year of headroom, not 'not in the future'. Device clock skew is real and
    small; a timestamp in 2085 is an epoch parsed as milliseconds."""
    from schema import UPITransaction
    from pydantic import ValidationError

    slightly_ahead = datetime.now(timezone.utc).replace(microsecond=0)
    txn = UPITransaction.model_validate(
        valid_event(event_time=slightly_ahead.isoformat().replace("+00:00", "Z"))
    )
    assert txn.event_time is not None

    with pytest.raises(ValidationError):
        UPITransaction.model_validate(valid_event(event_time="2085-01-01T00:00:00Z"))
