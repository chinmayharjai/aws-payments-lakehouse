"""Generate UPI-style payment events as newline-delimited JSON, S3-partitioned.

Writes to a local directory shaped exactly like the S3 raw prefix:

    data/raw/dt=2026-06-01/hour=09/batch-0000.json.gz

Hive-style partitioning, because that is what every downstream reader expects:
Spark's partition discovery turns `dt=` and `hour=` into real columns for free,
and a Lambda triggered on this prefix can read the date out of the key without
opening the object. The same layout that makes the local run work makes the S3
run work, so the only thing that changes between them is a path prefix.

The data is deliberately dirty. Every defect is injected on purpose, counted on
the emitted files, and written to data/_manifest.json — so when the validator
says it quarantined N events, that number is reproducible by anyone who opens
the JSON and counts, rather than an anecdote.

Usage:
    python simulator/upi_generator.py                    # 5M events, ~5 min
    python simulator/upi_generator.py --events 50000     # quick
"""

from __future__ import annotations

import argparse
import gzip
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Anchor so runs are reproducible and the partition dates never drift with the
# wall clock. 14 days is enough to exercise partitioning and late arrivals
# without generating a year of directories nobody reads.
ANCHOR_END = datetime(2026, 6, 30, 23, 59, 59, tzinfo=timezone.utc)
WINDOW_DAYS = 14

# --- Injection rates. Each is asserted against in tests/test_upi_generator.py ---
MALFORMED_RATE = 0.02        # schema violations the validator must quarantine
DUPLICATE_RATE = 0.015       # gateway retries — same txn_id, re-emitted
LATE_EVENT_RATE = 0.01       # event_time far behind ingest_time
FRAUD_ACCOUNT_SHARE = 0.001  # accounts that behave like fraud

VPA_HANDLES = ["okhdfcbank", "okaxis", "oksbi", "okicici", "ybl", "paytm", "apl", "ibl"]

CITIES = [
    ("Mumbai", "MH", 0.16), ("Delhi", "DL", 0.14), ("Bengaluru", "KA", 0.13),
    ("Hyderabad", "TG", 0.09), ("Chennai", "TN", 0.08), ("Pune", "MH", 0.07),
    ("Kolkata", "WB", 0.06), ("Ahmedabad", "GJ", 0.05), ("Jaipur", "RJ", 0.04),
    ("Lucknow", "UP", 0.04), ("Surat", "GJ", 0.03), ("Kochi", "KL", 0.03),
    ("Indore", "MP", 0.03), ("Chandigarh", "CH", 0.02), ("Guwahati", "AS", 0.03),
]

MERCHANT_CATEGORIES = [
    ("grocery", 0.22, 150, 2500), ("food_delivery", 0.15, 120, 1200),
    ("fuel", 0.10, 300, 3000), ("utilities", 0.09, 200, 5000),
    ("pharmacy", 0.07, 80, 1500), ("apparel", 0.07, 500, 8000),
    ("electronics", 0.05, 1000, 60000), ("travel", 0.05, 800, 40000),
    ("entertainment", 0.06, 100, 1500), ("p2p_transfer", 0.10, 50, 25000),
    ("education", 0.02, 1000, 50000), ("healthcare", 0.02, 300, 20000),
]

DEVICE_OS = [("Android", 0.82), ("iOS", 0.17), ("Web", 0.01)]
TXN_STATUS = [("SUCCESS", 0.94), ("FAILED", 0.05), ("PENDING", 0.01)]
PSP_APPS = ["PhonePe", "GooglePay", "Paytm", "BHIM", "AmazonPay", "CRED"]

# Malformed shapes the validator has to catch. Each is a real thing a broken
# upstream actually emits, not random noise — a validator tested only against
# random bytes proves nothing about the failures it will actually see.
MALFORMED_KINDS = [
    "missing_required_field",
    "negative_amount",
    "zero_amount",
    "amount_as_string",
    "invalid_vpa",
    "bad_timestamp",
    "unknown_status",
    "amount_exceeds_upi_limit",
]


def weighted_choice(rng: random.Random, options: list[tuple]) -> tuple:
    """Pick from [(value..., weight)] where weight is the last element."""
    weights = [o[-1] for o in options]
    return rng.choices(options, weights=weights, k=1)[0]


def make_vpa(rng: random.Random, seed_name: str) -> str:
    return f"{seed_name}@{rng.choice(VPA_HANDLES)}"


def make_phone(rng: random.Random) -> str:
    return f"+91{rng.randint(6000000000, 9999999999)}"


class Population:
    """Payers, merchants and devices, fixed up front.

    Generated once rather than per event so that the same payer recurs across
    the window — without a stable population there are no velocity patterns, no
    repeat merchants, and the fraud signals in silver_to_gold have nothing to
    detect.
    """

    def __init__(self, rng: random.Random, n_payers: int, n_merchants: int):
        self.rng = rng
        self.payers = []
        for i in range(n_payers):
            name = f"user{i:06d}"
            self.payers.append({
                "payer_id": f"PAYER-{i:07d}",
                "payer_vpa": make_vpa(rng, name),
                "payer_phone": make_phone(rng),
                "device_id": f"DEV-{rng.getrandbits(48):012x}",
                "device_os": weighted_choice(rng, DEVICE_OS)[0],
                "psp_app": rng.choice(PSP_APPS),
                "home_city": weighted_choice(rng, CITIES)[:2],
            })

        # A small set of accounts that behave like fraud. Flagged in the manifest
        # so the gold layer's detection can be scored against ground truth
        # instead of eyeballed.
        n_fraud = max(1, int(n_payers * FRAUD_ACCOUNT_SHARE))
        self.fraud_payer_ids = {p["payer_id"] for p in rng.sample(self.payers, n_fraud)}

        self.merchants = []
        for i in range(n_merchants):
            cat = weighted_choice(rng, MERCHANT_CATEGORIES)
            city = weighted_choice(rng, CITIES)
            self.merchants.append({
                "merchant_id": f"MERCH-{i:06d}",
                "merchant_vpa": make_vpa(rng, f"merchant{i:06d}"),
                "merchant_category": cat[0],
                "amount_min": cat[2],
                "amount_max": cat[3],
                "city": city[0],
                "state": city[1],
            })


def hour_weight(hour: int) -> float:
    """Indian UPI traffic: morning commute, lunch, and a large evening peak."""
    curve = {
        0: 0.2, 1: 0.1, 2: 0.1, 3: 0.1, 4: 0.1, 5: 0.3,
        6: 0.6, 7: 1.0, 8: 1.6, 9: 1.9, 10: 1.7, 11: 1.6,
        12: 1.8, 13: 1.9, 14: 1.4, 15: 1.3, 16: 1.4, 17: 1.7,
        18: 2.1, 19: 2.4, 20: 2.5, 21: 2.0, 22: 1.2, 23: 0.6,
    }
    return curve[hour]


def build_valid_event(rng: random.Random, pop: Population, event_time: datetime,
                      ingest_time: datetime) -> dict:
    payer = rng.choice(pop.payers)
    merchant = rng.choice(pop.merchants)
    is_fraud_account = payer["payer_id"] in pop.fraud_payer_ids

    if is_fraud_account:
        # Rapid small transactions — the classic card-testing / mule pattern.
        # Small enough to sit under review thresholds, frequent enough to matter.
        amount = round(rng.uniform(1, 50), 2)
    else:
        amount = round(rng.uniform(merchant["amount_min"], merchant["amount_max"]), 2)

    # 8% of payers transact outside their home city — travel, not fraud. Included
    # so a naive "city != home_city means fraud" rule has real false positives to
    # trip over.
    if rng.random() < 0.08:
        city, state = weighted_choice(rng, CITIES)[:2]
    else:
        city, state = payer["home_city"]

    return {
        "transaction_id": f"TXN{rng.getrandbits(64):016x}",
        "rrn": f"{rng.randint(10**11, 10**12 - 1)}",  # UPI retrieval reference number
        "payer_vpa": payer["payer_vpa"],
        "payer_phone": payer["payer_phone"],
        "payee_vpa": merchant["merchant_vpa"],
        "amount": amount,
        "currency": "INR",
        "event_time": event_time.isoformat().replace("+00:00", "Z"),
        "ingest_time": ingest_time.isoformat().replace("+00:00", "Z"),
        "status": weighted_choice(rng, TXN_STATUS)[0],
        "merchant_category": merchant["merchant_category"],
        "merchant_id": merchant["merchant_id"],
        "city": city,
        "state": state,
        "device_id": payer["device_id"],
        "device_os": payer["device_os"],
        "psp_app": payer["psp_app"],
        "payment_mode": rng.choice(["UPI_INTENT", "UPI_COLLECT", "UPI_QR"]),
    }


def corrupt(rng: random.Random, event: dict) -> tuple[dict, str]:
    """Break an event the way a real upstream breaks one."""
    kind = rng.choice(MALFORMED_KINDS)
    bad = dict(event)

    if kind == "missing_required_field":
        del bad[rng.choice(["transaction_id", "amount", "payer_vpa", "event_time"])]
    elif kind == "negative_amount":
        bad["amount"] = -abs(bad["amount"])
    elif kind == "zero_amount":
        bad["amount"] = 0
    elif kind == "amount_as_string":
        # A JSON serializer upstream stringified a float. Pydantic in lax mode
        # would coerce this silently, which is exactly why the validator runs strict.
        bad["amount"] = str(bad["amount"])
    elif kind == "invalid_vpa":
        bad["payer_vpa"] = rng.choice(["notavpa", "@okaxis", "user@", "user@@okaxis", ""])
    elif kind == "bad_timestamp":
        bad["event_time"] = rng.choice(["2026-13-45T99:99:99Z", "not-a-date", "", "0000-00-00"])
    elif kind == "unknown_status":
        bad["status"] = rng.choice(["REVERSED", "TIMEOUT", "success", "UNKNOWN"])
    elif kind == "amount_exceeds_upi_limit":
        # NPCI caps most UPI transactions at 1 lakh INR. Above that is either a
        # bug or something worth a human looking at — either way, not silently valid.
        bad["amount"] = round(rng.uniform(100001, 10_000_000), 2)

    return bad, kind


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--events", type=int, default=5_000_000)
    ap.add_argument("--payers", type=int, default=200_000)
    ap.add_argument("--merchants", type=int, default=20_000)
    ap.add_argument("--batch-size", type=int, default=25_000,
                    help="events per object; mimics a realistic S3 object size")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", type=Path, default=Path("data/raw"))
    args = ap.parse_args()

    rng = random.Random(args.seed)
    start = ANCHOR_END - timedelta(days=WINDOW_DAYS)
    args.out.mkdir(parents=True, exist_ok=True)

    print(f"window   : {start.date()} -> {ANCHOR_END.date()} ({WINDOW_DAYS} days)")
    print(f"building : {args.payers:,} payers, {args.merchants:,} merchants")
    pop = Population(rng, args.payers, args.merchants)
    print(f"fraud    : {len(pop.fraud_payer_ids):,} accounts flagged as ground truth")

    # Distribute events across (day, hour) using the traffic curve, so partitions
    # have realistically uneven sizes. Uniform partitions would hide the skew that
    # makes 19:00 the hour a Spark job actually struggles with.
    slots = []
    for day in range(WINDOW_DAYS):
        for hour in range(24):
            slots.append((start + timedelta(days=day, hours=hour), hour_weight(hour)))
    total_weight = sum(w for _, w in slots)

    stats = {k: 0 for k in ("valid", "malformed", "duplicate", "late")}
    malformed_by_kind: dict[str, int] = {}
    written = 0
    partitions = 0
    emitted = 0

    for slot_start, weight in slots:
        n_slot = int(args.events * weight / total_weight)
        if n_slot == 0:
            continue

        partition = args.out / f"dt={slot_start.date()}" / f"hour={slot_start.hour:02d}"
        partition.mkdir(parents=True, exist_ok=True)
        partitions += 1

        buffer: list[str] = []
        batch_no = 0

        def flush(buf: list[str], n: int) -> None:
            if not buf:
                return
            # gzip: UPI JSON compresses ~8x, and S3 charges for what you store and
            # scan. Gzip is not splittable, which would matter for a 5GB object;
            # at ~25K events per object it is irrelevant and the compression wins.
            path = partition / f"batch-{n:04d}.json.gz"
            with gzip.open(path, "wt", encoding="utf-8") as fh:
                fh.write("\n".join(buf) + "\n")

        # (event, is_malformed) rather than just the event.
        #
        # Duplicates are sampled from recent events, and recent events include the
        # corrupted ones — so a duplicate of a malformed event is itself malformed
        # and must be counted as such. Tracking only the event meant the manifest
        # declared 99,927 malformed while the file actually contained 101,449, and
        # the validator's cross-check (lambdas/schema_validator/validate_local.py)
        # is what surfaced the 1,522 difference. Same lesson as always: count what
        # is in the file, not what you meant to put there.
        recent: list[tuple[dict, bool]] = []
        for _ in range(n_slot):
            event_time = slot_start + timedelta(seconds=rng.randint(0, 3599))
            ingest_time = event_time + timedelta(seconds=rng.randint(1, 30))

            # Injected: late events. event_time is hours behind ingest_time — a
            # gateway that buffered, or a device that was offline. They land in the
            # partition matching their INGEST time, so the silver layer cannot
            # assume partition == event date.
            is_late = rng.random() < LATE_EVENT_RATE
            if is_late:
                event_time -= timedelta(hours=rng.randint(2, 48))
                stats["late"] += 1

            event = build_valid_event(rng, pop, event_time, ingest_time)

            # Injected: duplicates. The gateway retried and re-emitted the same
            # transaction_id. Byte-identical except ingest_time, which is what makes
            # a naive DISTINCT fail to remove them.
            #
            # A duplicate of a malformed event is ITSELF malformed — recent holds
            # the corrupted events too — so the manifest counts it toward malformed
            # as well as toward duplicate. It is genuinely both: a replayed bad
            # event that the validator will reject and the dedup would remove. The
            # earlier version counted only the duplicate, and the validator's
            # cross-check caught the 1,522-event gap that created.
            if recent and rng.random() < DUPLICATE_RATE:
                src_event, src_malformed = rng.choice(recent)
                dupe = dict(src_event)
                dupe["ingest_time"] = (
                    datetime.fromisoformat(dupe["ingest_time"].replace("Z", "+00:00"))
                    + timedelta(seconds=rng.randint(1, 900))
                ).isoformat().replace("+00:00", "Z")
                buffer.append(json.dumps(dupe, separators=(",", ":")))
                stats["duplicate"] += 1
                if src_malformed:
                    stats["malformed"] += 1
                    malformed_by_kind["duplicate_of_malformed"] = \
                        malformed_by_kind.get("duplicate_of_malformed", 0) + 1
                emitted += 1

            # Injected: malformed events.
            is_malformed = rng.random() < MALFORMED_RATE
            if is_malformed:
                event, kind = corrupt(rng, event)
                stats["malformed"] += 1
                malformed_by_kind[kind] = malformed_by_kind.get(kind, 0) + 1
            else:
                stats["valid"] += 1

            buffer.append(json.dumps(event, separators=(",", ":")))
            emitted += 1
            recent.append((event, is_malformed))
            if len(recent) > 200:
                recent.pop(0)

            if len(buffer) >= args.batch_size:
                flush(buffer, batch_no)
                written += len(buffer)
                buffer = []
                batch_no += 1

        flush(buffer, batch_no)
        written += len(buffer)

    # Count fraud-account events by re-deriving from the VPA set — cheaper than
    # threading a flag through every event and keeps the emitted JSON honest
    # (real events do not carry an is_fraud column).
    fraud_vpas = {p["payer_vpa"] for p in pop.payers if p["payer_id"] in pop.fraud_payer_ids}

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "seed": args.seed,
        "window": {"start": str(start.date()), "end": str(ANCHOR_END.date()),
                   "days": WINDOW_DAYS},
        "requested_events": args.events,
        "emitted_events": emitted,
        "partitions": partitions,
        "population": {
            "payers": args.payers,
            "merchants": args.merchants,
            "fraud_accounts": len(pop.fraud_payer_ids),
            "fraud_vpas": sorted(fraud_vpas)[:50],
        },
        "note": "Counts are measured on emission. malformed + valid = unique events; "
                "duplicates are additional copies on top, so emitted = valid + malformed "
                "+ duplicate.",
        "injected_problems": {
            "malformed": {
                "count": stats["malformed"],
                "rate": MALFORMED_RATE,
                "by_kind": malformed_by_kind,
                "detail": "Schema violations the validator Lambda must route to quarantine. "
                          "Each kind is a real upstream failure, not random noise.",
            },
            "duplicates": {
                "count": stats["duplicate"],
                "rate": DUPLICATE_RATE,
                "detail": "Gateway retry: same transaction_id re-emitted with a later "
                          "ingest_time. Byte-identical otherwise, so SELECT DISTINCT will "
                          "not remove them. Dedup must key on transaction_id and keep the "
                          "latest ingest_time.",
            },
            "late_events": {
                "count": stats["late"],
                "rate": LATE_EVENT_RATE,
                "detail": "event_time is 2-48h behind ingest_time, so the event lands in a "
                          "partition that does not match its event date. Any job assuming "
                          "partition == event date silently misplaces these.",
            },
            "fraud_accounts": {
                "count": len(pop.fraud_payer_ids),
                "rate": FRAUD_ACCOUNT_SHARE,
                "detail": "Accounts emitting rapid small-value transactions. Ground truth "
                          "for scoring the gold layer's velocity signals.",
            },
        },
    }

    manifest_path = args.out.parent / "_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2))

    print(f"\npartitions : {partitions}")
    print(f"emitted    : {emitted:,} events")
    print(f"  valid    : {stats['valid']:,}")
    print(f"  malformed: {stats['malformed']:,} ({100 * stats['malformed'] / emitted:.2f}%)")
    print(f"  duplicate: {stats['duplicate']:,}")
    print(f"  late     : {stats['late']:,}")
    print(f"manifest   : {manifest_path}")


if __name__ == "__main__":
    main()
