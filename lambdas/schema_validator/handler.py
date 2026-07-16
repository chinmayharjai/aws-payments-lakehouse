"""S3-triggered validator: read a raw batch, route bad events to quarantine.

Triggered by s3:ObjectCreated on the raw bucket. For each batch:

  1. Stream the gzipped NDJSON object
  2. Validate every line against the UPITransaction contract
  3. Write the rejects to quarantine, tagged with a reason
  4. Emit valid_count / quarantine_count / quarantine_rate to CloudWatch

What it deliberately does NOT do: write the valid events anywhere. They are
already in the raw bucket, and copying them to a "validated" prefix would double
the storage bill to record a boolean. Bronze reads raw directly and re-derives
validity; the validator's job is to *route the failures* and *report the rate*, not
to move the good data.

Idempotency: quarantine keys are derived deterministically from the source key, so
re-processing a batch overwrites rather than duplicating. That is what makes the
Lambda safe to retry, and Lambda WILL retry — twice, asynchronously — before the
DLQ.
"""

from __future__ import annotations

import gzip
import io
import json
import logging
import os
import urllib.parse
from datetime import datetime, timezone
from typing import Any, Iterator

import boto3
from botocore.config import Config
from pydantic import ValidationError

from schema import QuarantineReason, UPITransaction, classify_error

LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")
QUARANTINE_BUCKET = os.environ["QUARANTINE_BUCKET"]
METRIC_NAMESPACE = os.environ.get("METRIC_NAMESPACE", "UPILakehouse")

logger = logging.getLogger()
logger.setLevel(LOG_LEVEL)

# Clients are module-level so they survive across invocations on a warm container.
# Creating a boto3 client costs ~100ms; doing it per invocation would add that to
# every one of 336 batches for nothing.
_boto_config = Config(
    retries={"max_attempts": 3, "mode": "adaptive"},
    # adaptive, not standard: it client-side rate-limits when S3 starts throttling
    # rather than retrying into a service that is already telling us to slow down.
    max_pool_connections=50,
)
s3 = boto3.client("s3", config=_boto_config)
cloudwatch = boto3.client("cloudwatch", config=_boto_config)


class BatchResult:
    """Counts and rejects for one object."""

    def __init__(self, source_key: str):
        self.source_key = source_key
        self.valid = 0
        self.rejected: list[dict[str, Any]] = []
        self.reason_counts: dict[str, int] = {}

    def add_rejection(self, line_no: int, raw_line: str, reason: QuarantineReason,
                      detail: str) -> None:
        self.rejected.append({
            "source_key": self.source_key,
            "line_number": line_no,
            "quarantine_reason": reason.value,
            "validation_detail": detail,
            "quarantined_at": datetime.now(timezone.utc).isoformat(),
            "raw_event": raw_line,
            # The raw line is stored verbatim, unparsed. The whole value of
            # quarantine is being able to answer "what exactly did they send?" —
            # storing a re-serialized parse of it would answer a different question,
            # and for a malformed event the parse is the thing that failed.
        })
        self.reason_counts[reason.value] = self.reason_counts.get(reason.value, 0) + 1

    @property
    def total(self) -> int:
        return self.valid + len(self.rejected)

    @property
    def quarantine_rate(self) -> float:
        return (len(self.rejected) / self.total * 100) if self.total else 0.0


def iter_lines(bucket: str, key: str) -> Iterator[tuple[int, str]]:
    """Stream a gzipped NDJSON object line by line.

    Streaming rather than `.read()`. A 25K-event batch is a few MB, but Lambda's
    memory is also its CPU allocation and its billing unit, and the failure mode of
    reading whole objects is that it works until someone uploads a batch ten times
    the usual size, then OOMs in a way that looks like a code bug. GzipFile over the
    StreamingBody decompresses incrementally and holds one line at a time.
    """
    response = s3.get_object(Bucket=bucket, Key=key)
    body = response["Body"]

    with gzip.GzipFile(fileobj=body, mode="rb") as gz:
        with io.TextIOWrapper(gz, encoding="utf-8") as text:
            for i, line in enumerate(text, start=1):
                line = line.strip()
                if line:
                    yield i, line


def validate_batch(bucket: str, key: str) -> BatchResult:
    result = BatchResult(source_key=key)

    for line_no, line in iter_lines(bucket, key):
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            result.add_rejection(line_no, line, QuarantineReason.MALFORMED_JSON, str(exc))
            continue

        if not isinstance(payload, dict):
            result.add_rejection(line_no, line, QuarantineReason.MALFORMED_JSON,
                                 f"expected a JSON object, got {type(payload).__name__}")
            continue

        try:
            UPITransaction.model_validate(payload)
            result.valid += 1
        except ValidationError as exc:
            reason = classify_error(exc, payload)
            detail = "; ".join(
                f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}"
                for e in exc.errors()[:5]
            )
            result.add_rejection(line_no, line, reason, detail)
        except Exception as exc:  # noqa: BLE001
            # A bare except around a single event, deliberately. An unexpected
            # exception on one malformed event must not take down the batch: 24,999
            # good events should not be blocked because the 25,000th triggered a
            # pydantic edge case. The event is quarantined as unexpected_error,
            # which is itself a metric worth alarming on — a non-zero
            # unexpected_error rate means the validator has a bug, not the upstream.
            logger.exception("unexpected error validating line %d of %s", line_no, key)
            result.add_rejection(line_no, line, QuarantineReason.UNEXPECTED_ERROR, str(exc))

    return result


def quarantine_key_for(source_key: str) -> str:
    """Derive the quarantine key from the source key, deterministically.

    Deterministic is what makes the Lambda idempotent. A key containing a timestamp
    or a uuid would mean every retry writes a NEW quarantine object, so two retries
    of one batch triple-count the rejects and the quarantine rate metric becomes a
    function of how many times Lambda retried. Same input key -> same output key ->
    a retry overwrites.

    The dt=/hour= partitioning is preserved so quarantine is queryable by the same
    Athena/Spark partitioning as raw.
    """
    trimmed = source_key.removesuffix(".json.gz")
    return f"quarantine/{trimmed}.rejects.json.gz"


def write_quarantine(result: BatchResult) -> str | None:
    if not result.rejected:
        return None

    key = quarantine_key_for(result.source_key)

    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for row in result.rejected:
            gz.write((json.dumps(row, separators=(",", ":")) + "\n").encode("utf-8"))
    buf.seek(0)

    # One tag per reason, valued with its count — not a joined list.
    #
    # Two reasons. S3 tag VALUES are restricted to [a-zA-Z0-9 _.:/=+@-] and reject
    # a comma outright with InvalidTag, so a comma-joined list is not merely ugly,
    # it fails the PutObject. (Found by the test suite, not by reading the docs.)
    #
    # And it is the better shape anyway: `reason_invalid_vpa` as its own tag makes
    # "everything rejected for a bad VPA last week" an exact S3 Inventory tag
    # filter, and carries the count for free, where a joined string would need
    # parsing.
    #
    # S3 allows 10 tags per object. QuarantineReason is a closed enum of 8, plus
    # reject_count = 9 maximum. That headroom is exactly why the reason is an enum
    # and not free text — free-text reasons would blow the tag limit and the
    # CloudWatch dimension cardinality on the same day.
    tags = {f"reason_{reason}": str(count) for reason, count in result.reason_counts.items()}
    tags["reject_count"] = str(len(result.rejected))

    s3.put_object(
        Bucket=QUARANTINE_BUCKET,
        Key=key,
        Body=buf.getvalue(),
        ContentType="application/x-ndjson",
        ContentEncoding="gzip",
        Tagging=urllib.parse.urlencode(tags),
    )
    return key


def emit_metrics(result: BatchResult, partition: dict[str, str]) -> None:
    """Publish counts and the rate.

    The rate is published as its own metric rather than left for the alarm to
    compute. CloudWatch metric math can divide two metrics, but an alarm on
    `quarantine_count / valid_count` breaks when the denominator is zero — a batch
    of entirely-bad events divides by zero and the alarm goes INSUFFICIENT_DATA at
    precisely the moment it should fire hardest.
    """
    now = datetime.now(timezone.utc)
    common_dims = [{"Name": "Environment", "Value": os.environ.get("ENVIRONMENT", "dev")}]

    metrics = [
        {"MetricName": "ValidCount", "Value": result.valid, "Unit": "Count",
         "Dimensions": common_dims, "Timestamp": now},
        {"MetricName": "QuarantineCount", "Value": len(result.rejected), "Unit": "Count",
         "Dimensions": common_dims, "Timestamp": now},
        {"MetricName": "QuarantineRate", "Value": result.quarantine_rate, "Unit": "Percent",
         "Dimensions": common_dims, "Timestamp": now},
        {"MetricName": "BatchSize", "Value": result.total, "Unit": "Count",
         "Dimensions": common_dims, "Timestamp": now},
    ]

    # Per-reason counts, so the dashboard can show WHY the rate moved rather than
    # only that it did. Dimensioned by reason, which is bounded at 8 values — a
    # free-text reason here would create a new metric per distinct string and a
    # CloudWatch bill to match.
    for reason, count in result.reason_counts.items():
        metrics.append({
            "MetricName": "QuarantineByReason",
            "Value": count,
            "Unit": "Count",
            "Dimensions": common_dims + [{"Name": "Reason", "Value": reason}],
            "Timestamp": now,
        })

    # PutMetricData accepts 1000 metrics per call but only 20 per request in
    # practice for the free tier; chunk defensively.
    for i in range(0, len(metrics), 20):
        cloudwatch.put_metric_data(Namespace=METRIC_NAMESPACE, MetricData=metrics[i:i + 20])


def parse_partition(key: str) -> dict[str, str]:
    """Pull dt= and hour= out of the S3 key without opening the object.

    This is why the simulator writes Hive-style partitions: the date is in the key,
    so it costs nothing to read.
    """
    parts = {}
    for segment in key.split("/"):
        if "=" in segment:
            k, _, v = segment.partition("=")
            parts[k] = v
    return parts


def lambda_handler(event: dict, context: Any) -> dict:
    """S3 ObjectCreated handler.

    Processes every record in the event. S3 batches notifications, so one
    invocation can carry several objects — handling only records[0] is a bug that
    works perfectly in testing and drops events under load.
    """
    processed: list[dict[str, Any]] = []

    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        # unquote_plus is not optional. S3 URL-encodes keys in notifications, so
        # `dt=2026-06-01/hour=09/batch.json.gz` arrives with the `=` intact but a
        # space or `+` in any key would be mangled. Skipping this produces a
        # NoSuchKey on exactly the objects whose names are unusual.

        logger.info("validating s3://%s/%s", bucket, key)

        result = validate_batch(bucket, key)
        quarantine_key = write_quarantine(result)
        partition = parse_partition(key)
        emit_metrics(result, partition)

        logger.info(
            "batch=%s total=%d valid=%d quarantined=%d rate=%.2f%% reasons=%s",
            key, result.total, result.valid, len(result.rejected),
            result.quarantine_rate, result.reason_counts,
        )

        processed.append({
            "source_key": key,
            "total": result.total,
            "valid": result.valid,
            "quarantined": len(result.rejected),
            "quarantine_rate_pct": round(result.quarantine_rate, 2),
            "quarantine_key": quarantine_key,
            "reasons": result.reason_counts,
        })

    return {"batches": processed}
    # Exceptions are deliberately NOT caught here. An S3 read failure or a
    # CloudWatch outage should fail the invocation so Lambda retries it, and send
    # the batch to the DLQ if it keeps failing. Catching and returning success
    # would mean a batch silently never got validated while the dashboard showed a
    # green invocation — the worst of both outcomes.
