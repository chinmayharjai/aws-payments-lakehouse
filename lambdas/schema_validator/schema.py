"""The UPI transaction contract, as a pydantic model.

This file IS the schema contract. Everything the pipeline believes about an
incoming event is stated here once, and the validator is just the thing that
applies it.

On strictness — the central decision, and the one that took a rewrite:

Pydantic's lax (default) mode coerces. `"amount": "150.00"` becomes `150.0` and
`"amount": true` becomes `1.0`. That is helpful in an API and dangerous in a
payment validator: a source that starts stringifying amounts has changed its
contract, and silently accepting it means the change surfaces months later as an
analyst wondering why a total is off.

The obvious fix — `model_config = ConfigDict(strict=True)` — is wrong, and the
test suite caught it. Model-wide strict mode rejects an ISO-8601 *string* for a
datetime field, a float for a Decimal field, and a plain string for an enum. Since
the input is JSON, where a timestamp can only BE a string, strict mode rejects
every well-formed event. It quarantines 100% of the batch and calls it validation.

So strictness is applied where coercion is actually dangerous, and lax parsing is
kept where JSON has no other way to express the value:

    amount     strict-ish, by hand. A before-validator rejects str and bool
               outright, then Decimal parses int/float/Decimal exactly.
    datetime   lax. "2026-06-20T09:15:00Z" is the only thing JSON can send, and
               "not-a-date" still fails to parse.
    enum       lax. "SUCCESS" resolves to the member; "REVERSED" and "success"
               do not, which is the check that matters.

The lesson worth keeping: strict=True felt like the rigorous choice and would have
rejected everything. Rigour is knowing which coercions are lossy.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

# NPCI caps most UPI transactions at 1 lakh INR. Above that is either a bug or
# something a human should look at — either way, not silently valid.
UPI_MAX_AMOUNT = Decimal("100000.00")
UPI_MIN_AMOUNT = Decimal("0.01")

# A VPA is user@handle: alphanumerics, dots, hyphens and underscores, then exactly
# one @, then an alphabetic handle. Deliberately not an email regex — VPAs are not
# emails, and the difference (no TLD, no plus-addressing, no quoted local part) is
# what makes "user@@okaxis" and "user@" catchable.
VPA_PATTERN = re.compile(r"^[a-zA-Z0-9](?:[a-zA-Z0-9._-]{0,254})@[a-zA-Z][a-zA-Z0-9]{1,63}$")

PHONE_PATTERN = re.compile(r"^\+91[6-9]\d{9}$")


class TransactionStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    PENDING = "PENDING"


class PaymentMode(str, Enum):
    UPI_INTENT = "UPI_INTENT"
    UPI_COLLECT = "UPI_COLLECT"
    UPI_QR = "UPI_QR"


class QuarantineReason(str, Enum):
    """Why an event was rejected.

    A closed enum rather than free text, because this value becomes an S3 object
    tag and a CloudWatch dimension. Free-text reasons mean "show me everything
    rejected for a bad VPA last week" is a full-text search over a bucket instead
    of a tag filter, and a high-cardinality metric dimension is how a CloudWatch
    bill gets interesting.
    """

    SCHEMA_VIOLATION = "schema_violation"
    INVALID_AMOUNT = "invalid_amount"
    INVALID_VPA = "invalid_vpa"
    INVALID_TIMESTAMP = "invalid_timestamp"
    UNKNOWN_STATUS = "unknown_status"
    AMOUNT_EXCEEDS_LIMIT = "amount_exceeds_limit"
    MALFORMED_JSON = "malformed_json"
    UNEXPECTED_ERROR = "unexpected_error"


class UPITransaction(BaseModel):
    """A single UPI payment event."""

    model_config = ConfigDict(
        # Deliberately NOT strict=True. See the module docstring: model-wide strict
        # mode rejects ISO strings for datetimes and would quarantine every
        # well-formed JSON event. Strictness is applied per-field where coercion is
        # lossy — see validate_amount_type below.
        extra="allow",
        # extra="allow", not "forbid", and this is a real judgement call.
        #
        # "forbid" would reject any event carrying a field we do not know about —
        # which sounds rigorous and would mean an upstream ADDING an optional field
        # takes the pipeline down. Additive changes are the normal, safe kind of
        # schema evolution, and a validator that treats them as failures trains the
        # upstream team to stop telling us about changes.
        #
        # The fields we depend on are validated strictly; fields we do not know
        # about pass through to bronze and are available if we later want them.
        # Removing or retyping a field we DO depend on still fails, which is the
        # change actually worth catching.
        frozen=True,
    )

    transaction_id: str = Field(min_length=8, max_length=64)
    rrn: str | None = Field(default=None, max_length=32)

    payer_vpa: str = Field(max_length=255)
    payee_vpa: str = Field(max_length=255)
    payer_phone: str | None = None

    amount: Decimal
    # Decimal, not float. Money in binary floating point accumulates error, and
    # 0.1 + 0.2 != 0.3 stops being a curiosity when the column is a payment amount.
    # The type rejection (str, bool) is enforced by validate_amount_type below,
    # because pydantic's own strict mode would also reject the float that JSON
    # legitimately sends.

    currency: str = Field(min_length=3, max_length=3)

    event_time: datetime
    ingest_time: datetime | None = None

    status: TransactionStatus
    payment_mode: PaymentMode | None = None

    merchant_category: str | None = Field(default=None, max_length=64)
    merchant_id: str | None = Field(default=None, max_length=64)

    city: str | None = Field(default=None, max_length=64)
    state: str | None = Field(default=None, max_length=8)

    device_id: str | None = Field(default=None, max_length=64)
    device_os: str | None = Field(default=None, max_length=16)
    psp_app: str | None = Field(default=None, max_length=32)

    @field_validator("payer_vpa", "payee_vpa")
    @classmethod
    def validate_vpa(cls, v: str) -> str:
        if not VPA_PATTERN.match(v):
            raise ValueError(f"not a valid VPA: {v!r}")
        return v.lower()
        # Lowercased here rather than downstream. VPA handles are case-insensitive,
        # so user@OKAXIS and user@okaxis are the same account — and if that
        # normalization happens anywhere later than the validator, the tokenization
        # in bronze_to_silver hashes them to two different tokens and one person
        # becomes two customers in every velocity count.

    @field_validator("payer_phone")
    @classmethod
    def validate_phone(cls, v: str | None) -> str | None:
        if v is None:
            return v
        if not PHONE_PATTERN.match(v):
            raise ValueError(f"not a valid Indian mobile number: {v!r}")
        return v

    @field_validator("amount", mode="before")
    @classmethod
    def validate_amount_type(cls, v: Any) -> Any:
        """Reject types that lax mode would silently coerce.

        This is the per-field strictness that model-wide strict=True was supposed
        to provide, without also rejecting the float JSON legitimately sends.

        bool is checked FIRST because bool is a subclass of int in Python. Check
        `isinstance(v, int)` before `isinstance(v, bool)` and True sails through as
        a one-rupee payment — a valid-looking transaction that nothing downstream
        would ever flag.
        """
        if isinstance(v, bool):
            raise ValueError(f"amount must be a number, got a boolean: {v!r}")
        if isinstance(v, str):
            raise ValueError(
                f"amount must be a JSON number, got a string: {v!r}. "
                "The upstream contract specifies a number; a string means the "
                "source changed how it serializes money."
            )
        if v is None:
            raise ValueError("amount is required")
        if not isinstance(v, (int, float, Decimal)):
            raise ValueError(f"amount must be a number, got {type(v).__name__}")
        return v

    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError(f"amount must be positive, got {v}")
        if v > UPI_MAX_AMOUNT:
            raise ValueError(f"amount {v} exceeds the UPI per-transaction limit of {UPI_MAX_AMOUNT}")
        if v < UPI_MIN_AMOUNT:
            raise ValueError(f"amount {v} is below the minimum {UPI_MIN_AMOUNT}")
        if v.as_tuple().exponent < -2:
            raise ValueError(f"amount {v} has sub-paisa precision")
            # INR has two decimal places. More precision means an upstream is doing
            # arithmetic it should not — a currency conversion, or a split — and the
            # rounding it implies should be someone's explicit decision, not ours.
        return v

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        if v.upper() != "INR":
            raise ValueError(f"only INR is supported on the UPI rail, got {v!r}")
        return v.upper()

    @field_validator("event_time", "ingest_time")
    @classmethod
    def validate_timestamp(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return v
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
            # A naive timestamp is assumed UTC rather than rejected. The source
            # contract says UTC, and rejecting every naive timestamp would
            # quarantine most of a well-behaved batch over a serialization detail.
            # Assuming a *different* zone would be the dangerous choice; assuming
            # the documented one is the honest reading of an underspecified field.

        now = datetime.now(timezone.utc)
        if v > now.replace(year=now.year + 1):
            raise ValueError(f"timestamp {v} is implausibly far in the future")
            # A year of headroom rather than "not in the future". Clock skew between
            # a device and a gateway is real and small; a timestamp in 2085 is a
            # parsing bug (an epoch read as milliseconds, usually). This catches the
            # bug without quarantining a batch because a phone's clock is 40 seconds
            # fast.
        return v

    def business_key(self) -> str:
        """The dedup key. transaction_id is unique per transaction in UPI; the
        gateway's retries re-emit the same one, which is what makes dedup possible
        at all."""
        return self.transaction_id


def classify_error(exc: Exception, raw: dict | None = None) -> QuarantineReason:
    """Map a validation failure to a quarantine reason.

    The reason becomes an S3 object tag and a metric dimension, so it has to be
    specific enough to act on. "schema_violation" on every rejected event would be
    technically true and operationally useless — the runbook's first question is
    "what KIND of bad?", and the answer decides whether this is an upstream deploy
    or a bad batch.
    """
    from pydantic import ValidationError

    if isinstance(exc, ValidationError):
        # Inspect the first error's location and message. Ordering matters: a
        # missing field is a schema violation even if the field is `amount`.
        for err in exc.errors():
            loc = ".".join(str(p) for p in err["loc"])
            msg = err["msg"].lower()

            if err["type"] == "missing":
                return QuarantineReason.SCHEMA_VIOLATION
            if loc == "amount":
                if "exceeds" in msg:
                    return QuarantineReason.AMOUNT_EXCEEDS_LIMIT
                return QuarantineReason.INVALID_AMOUNT
            if loc in ("payer_vpa", "payee_vpa"):
                return QuarantineReason.INVALID_VPA
            if loc in ("event_time", "ingest_time"):
                return QuarantineReason.INVALID_TIMESTAMP
            if loc == "status":
                return QuarantineReason.UNKNOWN_STATUS
        return QuarantineReason.SCHEMA_VIOLATION

    if isinstance(exc, (ValueError, TypeError)):
        return QuarantineReason.MALFORMED_JSON

    return QuarantineReason.UNEXPECTED_ERROR
