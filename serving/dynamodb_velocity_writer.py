"""Write velocity features to DynamoDB, and read them back for a fraud check.

The velocity gold table (from silver_to_gold.py) is huge and sparse: one row per
(token, 10-minute window). This module serves it as DynamoDB point lookups, which
is the access pattern that justifies DynamoDB over Postgres for this one table —
see the README's RDS-vs-DynamoDB section.

Two halves:
  write_velocity_batch  bulk-loads the gold windows (the ETL calls this)
  VelocityChecker       the real-time read path a fraud check would use

The read path is where the correctness subtlety lives: DynamoDB TTL deletion is
asynchronous and unbounded (typically minutes, occasionally 48 hours), so a reader
that trusts an item's absence to mean "expired" will serve stale velocity counts.
Every read here filters on expires_at explicitly.
"""

from __future__ import annotations

import time
from decimal import Decimal
from typing import Any, Iterable, Iterator

import boto3
from boto3.dynamodb.conditions import Key


class VelocityWriter:
    """Bulk-writes velocity windows. Called by the ETL after silver_to_gold."""

    def __init__(self, table_name: str, region: str = "ap-south-1"):
        self.table = boto3.resource("dynamodb", region_name=region).Table(table_name)

    def write_batch(self, windows: Iterable[dict[str, Any]]) -> int:
        """Write windows using batch_writer.

        batch_writer batches into 25-item BatchWriteItem calls and, crucially,
        retries the UnprocessedItems that DynamoDB returns under load. A hand-rolled
        put_item loop would be simpler and would silently drop items the moment the
        table throttles — which is exactly when velocity data matters most, because
        a throttling spike coincides with a traffic spike coincides with the fraud
        you are trying to catch.
        """
        written = 0
        with self.table.batch_writer() as batch:
            for window in windows:
                batch.put_item(Item=self._to_item(window))
                written += 1
        return written

    @staticmethod
    def _to_item(window: dict[str, Any]) -> dict[str, Any]:
        """Shape a gold row into a DynamoDB item.

        Floats become Decimal because DynamoDB rejects float outright — it has no
        float type, and boto3 raises rather than guessing a rounding. Passing money
        through str() -> Decimal() rather than Decimal(float) avoids inheriting the
        binary-float error the validator worked to keep out (Decimal(0.1) is
        0.1000000000000000055...).
        """
        return {
            "payer_token": window["payer_vpa_token"],
            "window_start": window["window_start"],
            "window_end": window.get("window_end", ""),
            "txn_count": int(window["txn_count"]),
            "total_amount": Decimal(str(window["total_amount"])),
            "avg_amount": Decimal(str(window["avg_amount"])),
            "distinct_payees": int(window.get("distinct_payees", 0)),
            "distinct_cities": int(window.get("distinct_cities", 0)),
            "odd_hour_count": int(window.get("odd_hour_count", 0)),
            "is_high_velocity": bool(window.get("is_high_velocity", False)),
            "is_small_value_burst": bool(window.get("is_small_value_burst", False)),
            "expires_at": int(window["expires_at"]),
            # expires_at is the DynamoDB TTL attribute. The table's TTL is
            # configured to this attribute name in Terraform. It is an epoch second
            # (an int), which is what DynamoDB TTL requires — a millisecond value
            # here means the item lives 1000x too long and the table never shrinks.
        }


class VelocityChecker:
    """The real-time read path. A fraud check calls this per incoming transaction."""

    def __init__(self, table_name: str, region: str = "ap-south-1"):
        self.table = boto3.resource("dynamodb", region_name=region).Table(table_name)

    def recent_windows(self, payer_token: str, lookback_seconds: int = 3600) -> list[dict]:
        """Windows for one token within the lookback, EXCLUDING expired ones.

        The FilterExpression on expires_at is not optional, and this is the single
        most important line in the file. DynamoDB TTL deletes asynchronously with no
        latency guarantee, so an expired item can linger for up to 48 hours after
        its expires_at. A reader that returns it would count a transaction from
        hours ago toward "the last 10 minutes" and either miss a real burst (the
        old windows dilute the recent rate) or invent one. Filtering on expires_at >
        now makes the read correct regardless of when DynamoDB gets around to the
        delete.

        Query, not Scan: this reads one partition (payer_token) with a range
        condition on window_start. A Scan would read the whole table to find one
        user's windows — the difference between a single-digit-millisecond lookup
        and a full-table read, which at 5M events is the difference between a fraud
        check and a timeout.
        """
        now = int(time.time())
        cutoff = _iso_from_epoch(now - lookback_seconds)

        response = self.table.query(
            KeyConditionExpression=(
                Key("payer_token").eq(payer_token)
                & Key("window_start").gte(cutoff)
            ),
            FilterExpression="expires_at > :now",
            ExpressionAttributeValues={":now": now},
            ScanIndexForward=False,  # newest first
        )
        return response.get("Items", [])

    def velocity_score(self, payer_token: str, lookback_seconds: int = 600) -> dict[str, Any]:
        """A composite velocity signal for one token over the lookback.

        Sums the windowed counts rather than re-counting raw transactions, because
        the windows are the precomputed feature — the whole point of the gold table
        is that the read path does arithmetic on ~6 window rows instead of scanning
        thousands of transactions per user per check.
        """
        windows = self.recent_windows(payer_token, lookback_seconds)

        total_txns = sum(int(w["txn_count"]) for w in windows)
        total_amount = sum(Decimal(str(w["total_amount"])) for w in windows)
        any_burst = any(w.get("is_small_value_burst") for w in windows)
        any_high = any(w.get("is_high_velocity") for w in windows)
        odd_hour = sum(int(w.get("odd_hour_count", 0)) for w in windows)

        return {
            "payer_token": payer_token,
            "lookback_seconds": lookback_seconds,
            "window_count": len(windows),
            "total_transactions": total_txns,
            "total_amount": total_amount,
            "avg_transaction": (total_amount / total_txns) if total_txns else Decimal(0),
            "flagged_small_value_burst": any_burst,
            "flagged_high_velocity": any_high,
            "odd_hour_transactions": odd_hour,
            # A crude composite so the caller has one number as well as the parts.
            # Real tuning happens against the labelled fraud accounts; this is a
            # placeholder shape, not a tuned model.
            "risk_flag": any_burst or any_high or (total_txns >= 15),
        }


def _iso_from_epoch(epoch: int) -> str:
    from datetime import datetime, timezone
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()


def chunked(iterable: Iterable[Any], size: int) -> Iterator[list[Any]]:
    batch: list[Any] = []
    for item in iterable:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def write_velocity_from_gold(table_name: str, gold_rows: Iterable[dict],
                             region: str = "ap-south-1") -> int:
    """Entry point the ETL calls: load velocity windows from a gold read."""
    writer = VelocityWriter(table_name, region)
    return writer.write_batch(gold_rows)
