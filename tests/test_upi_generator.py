"""Tests for the UPI simulator.

These do not check that the generator runs. They check that the manifest tells
the truth about what it emitted — because every downstream claim ("the validator
quarantined 1.97% of events") is measured against the manifest, and a manifest
that lies makes every one of those numbers worthless.

Run:  pytest tests/test_upi_generator.py -v
"""

from __future__ import annotations

import gzip
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

SAMPLE_EVENTS = 40_000
SAMPLE_PAYERS = 3_000
SAMPLE_MERCHANTS = 600


@pytest.fixture(scope="module")
def dataset(tmp_path_factory) -> dict:
    """Generate a sample once; hand the events and manifest to every test."""
    out = tmp_path_factory.mktemp("upi") / "raw"
    result = subprocess.run(
        [sys.executable, str(REPO_ROOT / "simulator" / "upi_generator.py"),
         "--events", str(SAMPLE_EVENTS),
         "--payers", str(SAMPLE_PAYERS),
         "--merchants", str(SAMPLE_MERCHANTS),
         "--seed", "42",
         "--out", str(out)],
        capture_output=True, text=True, cwd=REPO_ROOT,
    )
    assert result.returncode == 0, f"generator failed:\n{result.stderr}"

    events = []
    for path in sorted(out.rglob("*.json.gz")):
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    events.append(json.loads(line))

    return {
        "manifest": json.loads((out.parent / "_manifest.json").read_text()),
        "events": events,
        "root": out,
    }


def test_manifest_event_count_matches_files(dataset):
    assert len(dataset["events"]) == dataset["manifest"]["emitted_events"]


def test_partition_layout_is_hive_style(dataset):
    """Spark's partition discovery and the Lambda's key parsing both depend on this."""
    files = list(dataset["root"].rglob("*.json.gz"))
    assert files, "no batches written"
    for path in files:
        hour_dir = path.parent.name
        date_dir = path.parent.parent.name
        assert date_dir.startswith("dt="), date_dir
        assert hour_dir.startswith("hour="), hour_dir
        datetime.strptime(date_dir.removeprefix("dt="), "%Y-%m-%d")
        assert 0 <= int(hour_dir.removeprefix("hour=")) <= 23


def test_partition_count_matches_manifest(dataset):
    partitions = {p.parent for p in dataset["root"].rglob("*.json.gz")}
    assert len(partitions) == dataset["manifest"]["partitions"]


def test_traffic_follows_a_daily_curve(dataset):
    """Uniform partitions would hide the skew that makes 19:00 the hour a Spark job
    actually struggles with. If this ever flattens, the load test stops being one."""
    by_hour: dict[int, int] = {}
    for path in dataset["root"].rglob("*.json.gz"):
        hour = int(path.parent.name.removeprefix("hour="))
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            by_hour[hour] = by_hour.get(hour, 0) + sum(1 for line in fh if line.strip())

    peak = max(by_hour.values())
    trough = min(by_hour.values())
    assert peak > trough * 3, f"traffic is too flat: peak {peak}, trough {trough}"

    busiest = max(by_hour, key=by_hour.__getitem__)
    assert busiest in range(17, 22), f"peak hour {busiest} is not an evening hour"


# --- The injected-defect contract ------------------------------------------

def test_malformed_events_are_present_at_the_declared_rate(dataset):
    declared = dataset["manifest"]["injected_problems"]["malformed"]["count"]
    assert declared > 0
    rate = declared / dataset["manifest"]["emitted_events"]
    assert 0.015 < rate < 0.025, f"malformed rate {rate:.4f} is far from the 2% knob"


def test_every_malformed_kind_actually_occurs(dataset):
    """A validator tested against only one failure shape proves nothing about the rest."""
    by_kind = dataset["manifest"]["injected_problems"]["malformed"]["by_kind"]
    expected = {
        "missing_required_field", "negative_amount", "zero_amount", "amount_as_string",
        "invalid_vpa", "bad_timestamp", "unknown_status", "amount_exceeds_upi_limit",
    }
    # duplicate_of_malformed is a 9th bucket that appears when a replayed event was
    # a corrupted one — it is malformed AND a duplicate, and the manifest counts it
    # toward both. Every one of the 8 primary kinds must still occur.
    assert expected <= set(by_kind), f"missing kinds: {expected - set(by_kind)}"
    assert all(v > 0 for v in by_kind.values())


def test_malformed_events_are_genuinely_invalid(dataset):
    """Each injected kind must actually violate the contract — otherwise the
    validator 'catching' them proves nothing."""
    events = dataset["events"]

    missing_required = [e for e in events
                        if not {"transaction_id", "amount", "payer_vpa", "event_time"} <= set(e)]
    assert missing_required, "no events with a missing required field"

    bad_amounts = [e for e in events
                   if isinstance(e.get("amount"), (int, float)) and e["amount"] <= 0]
    assert bad_amounts, "no non-positive amounts"

    stringified = [e for e in events if isinstance(e.get("amount"), str)]
    assert stringified, "no stringified amounts — pydantic strict mode has nothing to catch"

    over_limit = [e for e in events
                  if isinstance(e.get("amount"), (int, float)) and e["amount"] > 100_000]
    assert over_limit, "no events above the 1 lakh UPI cap"


def test_duplicates_share_transaction_id_but_differ_in_ingest_time(dataset):
    """This is the shape that defeats SELECT DISTINCT. If the duplicates were
    byte-identical, dedup would be trivial and the test of it meaningless."""
    events = [e for e in dataset["events"] if "transaction_id" in e]
    by_txn: dict[str, list[dict]] = {}
    for e in events:
        by_txn.setdefault(e["transaction_id"], []).append(e)

    dupes = {k: v for k, v in by_txn.items() if len(v) > 1}
    assert dupes, "no duplicate transaction_ids"

    differing_ingest = 0
    for copies in dupes.values():
        if len({c.get("ingest_time") for c in copies}) > 1:
            differing_ingest += 1
    assert differing_ingest > 0, "duplicates are byte-identical; DISTINCT would remove them"


def test_late_events_land_in_a_partition_that_does_not_match_event_date(dataset):
    """The whole point of the late-event injection: any job assuming
    partition == event date silently misplaces these."""
    mismatches = 0
    for path in dataset["root"].rglob("*.json.gz"):
        partition_date = path.parent.parent.name.removeprefix("dt=")
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                event = json.loads(line)
                event_time = event.get("event_time", "")
                if not isinstance(event_time, str) or len(event_time) < 10:
                    continue
                if event_time[:10] != partition_date:
                    mismatches += 1

    assert mismatches > 0, "no event lands outside its event-date partition"


def test_fraud_accounts_transact_small_and_often(dataset):
    """Ground truth for the gold layer's velocity signals. If the fraud accounts
    are indistinguishable from normal ones, scoring detection is meaningless.

    Restricted to *well-formed* amounts, and that restriction is the whole subtlety.
    The malformed injection is applied uniformly at random, so it also lands on
    fraud accounts — and `amount_exceeds_upi_limit` writes values up to 10M. Fraud
    accounts emit few events, so a handful of 10M corruptions drag their mean to
    ~270K and make the small-value pattern vanish. That is not the generator being
    wrong; it is a corrupted sample. The signal being tested lives in the valid
    events, which is also the only place silver_to_gold will ever look — the
    malformed ones are quarantined long before the velocity features are computed.
    """
    fraud_vpas = set(dataset["manifest"]["population"]["fraud_vpas"])
    assert fraud_vpas

    def well_formed_amounts(in_fraud_set: bool) -> list[float]:
        return [
            e["amount"] for e in dataset["events"]
            if ((e.get("payer_vpa") in fraud_vpas) is in_fraud_set)
            and isinstance(e.get("amount"), (int, float))
            and 0 < e["amount"] <= 100_000
        ]

    fraud_amounts = well_formed_amounts(True)
    normal_amounts = well_formed_amounts(False)

    assert fraud_amounts, "fraud accounts emitted no valid events"
    avg_fraud = sum(fraud_amounts) / len(fraud_amounts)
    avg_normal = sum(normal_amounts) / len(normal_amounts)
    assert avg_fraud < avg_normal / 5, \
        f"fraud avg {avg_fraud:.2f} is not distinctly small vs normal {avg_normal:.2f}"

    # And the amounts must sit under a typical review threshold — the point of the
    # pattern is that each transaction individually looks unremarkable.
    assert max(fraud_amounts) <= 50, f"largest fraud amount {max(fraud_amounts)} is not small"


# --- Shape of the valid data ------------------------------------------------

def test_valid_events_carry_every_required_field(dataset):
    """Whatever is not malformed must be genuinely clean, or the validator's
    quarantine rate measures the generator's sloppiness instead of the injection."""
    required = {"transaction_id", "payer_vpa", "payee_vpa", "amount", "currency",
                "event_time", "ingest_time", "status", "merchant_category", "city"}

    clean = [e for e in dataset["events"]
             if required <= set(e)
             and isinstance(e.get("amount"), (int, float))
             and e["amount"] > 0
             and e["amount"] <= 100_000
             and e.get("status") in {"SUCCESS", "FAILED", "PENDING"}]

    # The clean share should be close to the non-malformed share. Loose bound: this
    # asserts the generator is not accidentally emitting junk it did not declare.
    clean_share = len(clean) / len(dataset["events"])
    assert clean_share > 0.94, f"only {clean_share:.3f} of events are cleanly valid"


def test_pii_fields_are_present_and_will_need_tokenizing(dataset):
    """bronze_to_silver hashes these. If they were absent the tokenization step
    would be a no-op that still passes its own tests."""
    with_phone = [e for e in dataset["events"] if e.get("payer_phone")]
    assert with_phone
    assert all(e["payer_phone"].startswith("+91") for e in with_phone[:100])
    assert all("@" in e["payer_vpa"] for e in dataset["events"][:100] if e.get("payer_vpa"))


def test_ingest_time_is_never_before_event_time_for_valid_events(dataset):
    for event in dataset["events"]:
        et, it = event.get("event_time"), event.get("ingest_time")
        if not (isinstance(et, str) and isinstance(it, str)):
            continue
        try:
            e = datetime.fromisoformat(et.replace("Z", "+00:00"))
            i = datetime.fromisoformat(it.replace("Z", "+00:00"))
        except ValueError:
            continue  # bad_timestamp injection — expected
        assert i >= e, f"ingested before it happened: {event.get('transaction_id')}"


def test_generation_is_deterministic_for_a_seed(tmp_path):
    """Without this the measured numbers in the README rot."""
    def run(out: Path) -> bytes:
        subprocess.run(
            [sys.executable, str(REPO_ROOT / "simulator" / "upi_generator.py"),
             "--events", "4000", "--payers", "300", "--merchants", "80",
             "--seed", "7", "--out", str(out)],
            capture_output=True, text=True, cwd=REPO_ROOT, check=True,
        )
        blobs = []
        for path in sorted(out.rglob("*.json.gz")):
            with gzip.open(path, "rb") as fh:
                blobs.append(fh.read())
        return b"".join(blobs)

    assert run(tmp_path / "a") == run(tmp_path / "b")
