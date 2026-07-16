"""Run the validator's schema against the local raw data, with no AWS.

This is the evidence behind the quarantine rate quoted in the README. It applies
the exact same UPITransaction contract the Lambda applies — same file, same
validators — to the files the simulator wrote, and reports what it caught.

The point is to make the headline number reproducible by anyone with the repo and
no AWS account:

    python simulator/upi_generator.py
    python lambdas/schema_validator/validate_local.py

It also cross-checks against data/_manifest.json. The simulator declares how many
malformed events it injected; this counts how many the validator actually
rejected. If those disagree, one of them is wrong — either the validator is
missing a defect class, or it is rejecting events the generator believes are
clean. Both are worth knowing, and neither is visible from either side alone.
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pydantic import ValidationError

from schema import UPITransaction, classify_error


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", type=Path, default=Path("data/raw"))
    ap.add_argument("--manifest", type=Path, default=Path("data/_manifest.json"))
    args = ap.parse_args()

    if not args.raw.exists():
        print(f"No data at {args.raw}. Run: python simulator/upi_generator.py", file=sys.stderr)
        return 1

    valid = 0
    reasons: Counter[str] = Counter()
    batches = 0

    for path in sorted(args.raw.rglob("*.json.gz")):
        batches += 1
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError:
                    reasons["malformed_json"] += 1
                    continue
                if not isinstance(payload, dict):
                    reasons["malformed_json"] += 1
                    continue
                try:
                    UPITransaction.model_validate(payload)
                    valid += 1
                except ValidationError as exc:
                    reasons[classify_error(exc, payload).value] += 1
                except Exception as exc:  # noqa: BLE001
                    reasons["unexpected_error"] += 1

    quarantined = sum(reasons.values())
    total = valid + quarantined
    rate = (quarantined / total * 100) if total else 0.0

    print(f"batches      : {batches:,}")
    print(f"events       : {total:,}")
    print(f"valid        : {valid:,}")
    print(f"quarantined  : {quarantined:,}")
    print(f"rate         : {rate:.2f}%")
    print("\nby reason:")
    for reason, count in reasons.most_common():
        print(f"  {reason:<24} {count:>8,}  ({count / total * 100:.3f}%)")

    if not args.manifest.exists():
        return 0

    manifest = json.loads(args.manifest.read_text())
    declared = manifest["injected_problems"]["malformed"]["count"]

    print(f"\ncross-check against {args.manifest}:")
    print(f"  generator injected  : {declared:,} malformed")
    print(f"  validator rejected  : {quarantined:,}")
    print(f"  difference          : {quarantined - declared:+,}")

    if quarantined == declared:
        print("\n  Exact match: the validator caught precisely the injected defects "
              "and nothing else.")
    else:
        # Not necessarily a bug in either — but it must be explained rather than
        # rounded away, because both directions mean something.
        print("\n  MISMATCH. If the validator rejected MORE than were injected, it is")
        print("  rejecting events the generator considers clean (over-strict, and it")
        print("  would quarantine good production data). If FEWER, it is missing a")
        print("  defect class the generator injects (under-strict, and bad data")
        print("  reaches bronze). Neither is visible from one side alone.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
