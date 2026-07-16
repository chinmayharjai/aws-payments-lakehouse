# UPI Payments Compliance Lakehouse

**AWS (S3 · Lambda · RDS · DynamoDB · IAM · VPC · KMS · CloudWatch · CloudTrail · Secrets Manager · SNS) · PySpark · Databricks · Terraform · GitHub Actions**

PhonePe-scale payments: every transaction must land, get cleaned, get PII-masked, and be risk-queryable in minutes — with an audit trail a regulator would accept. Built on 5,074,342 simulated UPI events, deliberately dirty, through an S3 medallion architecture with security-by-design at every layer.

```mermaid
flowchart LR
    GEN["upi_generator.py<br/><i>5.07M events · 336 partitions</i>"]

    subgraph INGEST["Ingestion"]
        RAW[("S3 raw<br/><i>KMS · versioned</i>")]
        VAL["Lambda validator<br/><i>pydantic contract</i>"]
        QUAR[("S3 quarantine<br/><i>tagged reasons</i>")]
    end

    subgraph MEDALLION["Medallion ETL — Databricks/PySpark"]
        SILVER[("S3 silver<br/><i>deduped · PII tokenized</i>")]
        GOLD[("S3 gold<br/><i>risk + velocity</i>")]
        MAP[("PII mapping<br/><i>separate KMS key</i>")]
    end

    subgraph SERVE["Serving"]
        RDS[("RDS Postgres<br/><i>risk reporting</i>")]
        DDB[("DynamoDB<br/><i>velocity · TTL</i>")]
    end

    GEN -->|"dt=/hour="| RAW
    RAW -->|"s3:ObjectCreated"| VAL
    VAL -->|"2.00% rejected"| QUAR
    RAW --> SILVER
    SILVER --> GOLD
    SILVER -.->|"write-only"| MAP
    GOLD --> RDS
    GOLD --> DDB

    TF["Terraform<br/><i>7 modules · dev/prod</i>"] -.->|"provisions"| INGEST
    TF -.-> MEDALLION
    TF -.-> SERVE

    style INGEST fill:#4d3319,color:#fff
    style MEDALLION fill:#1a3a4d,color:#fff
    style SERVE fill:#1a4d2e,color:#fff
```

> **The meaningful observation:** the validator intercepts **2.00%** of events
> (101,449 of 5,074,342) before they reach bronze — and the number is *exact*. The
> validator's cross-check against the generator's manifest reports **precisely**
> 101,449 injected and 101,449 rejected, difference **+0**. That exactness is not
> luck: it cost two rounds of bugs the tests caught, including a manifest that
> under-counted duplicates-of-malformed events by 1,522. A validator you cannot
> reconcile against ground truth is a validator you are trusting, not verifying.
> — measured by [`validate_local.py`](lambdas/schema_validator/validate_local.py)

---

## What is measured, and what is not

This repo has **no AWS account attached**, and that line runs through every claim below.

| | |
|---|---|
| ✅ **Measured** — runs locally and in CI | The simulator (5.07M events), the validator's 2.00% rate + exact cross-check, 39 Lambda tests (moto), 15 PySpark transform tests (real Spark in CI), 9 DynamoDB tests (moto), the **idempotency proof on the full dataset**, `terraform validate`, and both CI workflows. |
| ⬜ **Not executed** — needs AWS | Every `terraform apply`, the real CloudTrail events, the Lambda running in Lambda, the Spark jobs on Databricks, and the **"11-minute rebuild"** the PRD asks for. |

Nothing in the second column is stated as a result. The "rebuild from zero in under
15 minutes" resume claim is **not measured here** — it needs a real `terraform apply`
against an account, timed. The method is in [Rebuild timing](#rebuild-timing-not-yet-measured); until then it is a target, not a number.

## Results

### Measured locally + in CI

| Metric | Value | Evidence |
|---|---:|---|
| Events generated | **5,074,342** | `data/_manifest.json` |
| Partitions (`dt=/hour=`) | 336 | ” |
| On disk (gzipped) | 345.7 MB | — |
| Generation time | ~232s | `upi_generator.py` |
| Malformed injected | 101,449 | manifest |
| **Validator quarantine rate** | **2.00%** | `validate_local.py` |
| **Cross-check (injected vs rejected)** | **+0, exact** | ” — the integration test |
| Duplicates removed (dedup) | **77,562** | `prove_idempotency.py` |
| Duplicate `transaction_id`s after dedup | **0** | ” |
| Kill-and-resume output | **byte-identical** | ” — 5 idempotency checks pass |
| Lambda tests (moto) | 39 | CI ✅ |
| PySpark transform tests (real Spark) | 15 | CI ✅ (JDK 17) |
| DynamoDB tests (moto) | 9 | CI ✅ |
| Terraform | `fmt` + `validate` pass | CI ✅ |

### Requires an AWS account

| Claim | Status |
|---|---|
| Full infra rebuild time | ⬜ **Not measured** — [method below](#rebuild-timing-not-yet-measured) |
| CloudTrail re-identification audit | ⬜ **Procedure written**, no captured events — [security/audit_evidence.md](security/audit_evidence.md) |
| Lambda quarantine at S3-trigger scale | ⬜ CI proves the logic on moto; the trigger itself needs deployment |
| Spark jobs on Databricks | ⬜ chispa proves the transforms in CI; the cluster run needs Databricks |

## Quick start

```bash
pip install -r requirements.txt

python simulator/upi_generator.py                     # ~4 min -> data/raw/, 5.07M events
python lambdas/schema_validator/validate_local.py     # the 2.00% rate + exact cross-check
python chaos/prove_idempotency.py                     # kill-and-resume idempotency, on real data
pytest tests lambdas/schema_validator/tests serving/tests   # 62 tests, no AWS
```

None of that needs a cloud account. To go further, the [Terraform](#terraform) and
Databricks sections require one.

## Security by design — the part that matters most

This is a payments pipeline, so the design assumes any single credential can leak
and asks, for each: **what is the blast radius, and is the compromise detectable?**
The answers are engineered to be "bounded" and "yes". Full walkthrough in
[security/audit_evidence.md](security/audit_evidence.md); the load-bearing decisions:

**The validator can read raw and write quarantine — and nothing else.** Not read its
own quarantine output, not see silver/gold, not write raw. A leaked validator role
reads payments (bad) but cannot exfiltrate the rejected PII or tamper with the
landing zone (bounded), and every read is a CloudTrail event (detectable).

**Tokenization is a real boundary, not a convention.** The ETL role *writes* the
token→VPA mapping (it computes the hashes) but has **no grant to read it back**.
Re-identification requires assuming a separate `pii_mapping_reader` role — which
shows up as a distinct `AssumeRole` event, not one `GetObject` among millions. And a
separate KMS key with an explicit key-policy `Deny` means even a principal granted
`kms:Decrypt:*` through an over-broad IAM policy **still cannot** read the mapping.
IAM is not the last line of defence for the most sensitive asset; the key policy is.

**The database has no route to the internet**, enforced three independent ways (no
NAT gateway, `publicly_accessible = false`, and an RDS security group with **zero
egress rules** — it cannot dial out even if code execution is achieved inside it).

**The salt is never hardcoded.** A fixed tokenization salt is *worse* than none — it
looks like security while a rainbow table breaks a 10-digit phone number in seconds.
It comes from Secrets Manager at runtime.

## The decisions worth reading

**Strictness is per-field, because model-wide `strict=True` would quarantine 100% of
the batch.** Pydantic's model-wide strict mode rejects an ISO-8601 *string* for a
datetime field — and JSON has no other way to send a timestamp. The test suite
caught it. Strictness is applied only where coercion is *lossy* (a `str` or `bool`
amount, which lax mode would silently turn into a number), while datetime and enum
parsing stay lax. *Rigour is knowing which coercions are lossy, not refusing all of
them.*

**RDS for analytical, DynamoDB for point-lookup — and each is wrong for the other's
pattern under load.** Velocity counters are always keyed by the current
transaction's token (point lookup → DynamoDB, with a TTL that's free and off the read
path). Risk aggregates are sliced by whatever a human picks (open-ended → Postgres,
where "top 5 cities by failure rate" is one index instead of a full-table `Scan`).
Full argument in [serving/README.md](serving/README.md).

**DynamoDB TTL deletion is asynchronous and unbounded (up to 48h late), so the read
path filters on `expires_at` explicitly** — never trusting an item's absence to mean
expired. A reader that skips this serves hours-old windows as "the last 10 minutes".
This is the single subtlest bug in the serving layer, and
`test_reader_excludes_expired_items_still_physically_present` guards it (moto never
auto-deletes, perfectly simulating the worst-case lag).

**One Terraform root parameterized by tfvars, not a directory per environment.**
`diff terraform/envs/dev/terraform.tfvars terraform/envs/prod/terraform.tfvars` is a
complete answer to "how do the environments differ?" — the question you ask when
something reproduces in one and not the other. Copied roots drift silently.

**Idempotency everywhere, because the recovery procedure is "rerun it".** The
generator is seeded, the Spark jobs overwrite by partition (dynamic mode — static
would overwrite the *entire table* on every run, turning "rerun the failed day" into
"delete the month"), and the Postgres load is `ON CONFLICT DO UPDATE`. The
[chaos proof](chaos/idempotency_test.md) confirms kill-and-resume is byte-identical
on the full dataset.

## The tests earned their keep — three real bugs

The test suites aren't decoration; each caught something that would have shipped:

1. **`strict=True` would have rejected every event** (see above). Caught by the first
   validator test run.
2. **The manifest under-counted defects by 1,522** — a duplicate of a malformed event
   is itself malformed, but was counted only as a duplicate. The validator's
   cross-check against ground truth found the gap; the generator now counts both.
3. **S3 tag values reject commas** — a comma-joined reason list failed `PutObject`
   with `InvalidTag`. Caught by a moto test, fixed to one tag per reason (which is
   the better shape anyway — an exact tag filter).

And `terraform validate` caught two more before they'd have hit an account: a
sensitive value in a `dynamic for_each`, and an empty principal list producing a
`MalformedPolicyDocument`.

## Repository map

| Path | What's there |
|---|---|
| [`simulator/`](simulator/upi_generator.py) | Seeded UPI generator. 4 defect classes, counted in `_manifest.json`, 14 tests |
| [`terraform/`](terraform/) | 8 modules (s3, lambda, rds, dynamodb, iam, vpc, kms, monitoring), dev/prod tfvars, `check` guardrails. `validate` passes in CI |
| [`lambdas/schema_validator/`](lambdas/schema_validator/) | pydantic contract + S3-trigger handler, 39 moto tests, the local cross-check |
| [`spark_jobs/`](spark_jobs/) | bronze→silver→gold, pure-function transforms, 15 chispa tests (real Spark in CI) |
| [`serving/`](serving/) | RDS DDL (partitioned, least-privilege role) + DynamoDB velocity writer, 9 tests, the RDS-vs-DynamoDB writeup |
| [`chaos/`](chaos/idempotency_test.md) | The idempotency proof — **measured on the full 5M dataset** |
| [`security/`](security/audit_evidence.md) | Data-access matrix, CloudTrail procedures, compromise-blast-radius table |
| [`runbooks/`](runbooks/) | Quarantine spike, Lambda failure recovery |
| [`.github/workflows/`](.github/workflows/) | tests.yml (5 jobs), terraform.yml (plan-on-PR, gated apply) |

## Terraform

```bash
cd terraform
terraform init -backend-config=envs/dev/backend.hcl
terraform plan  -var-file=envs/dev/terraform.tfvars     # plan-on-PR does this in CI
terraform apply -var-file=envs/dev/terraform.tfvars
```

Region is `ap-south-1` (Mumbai) — a compliance constraint, not a latency preference:
UPI payment data is subject to the RBI's data-localisation directive. `check` blocks
fail the **prod** plan if deletion protection, backups, or flow logs are off, or if
the raw bucket is set to expire. The first resource is a billing alarm.

### Rebuild timing (not yet measured)

The "rebuild from zero in under 15 minutes" claim needs a real account. To measure:

```bash
cd terraform
time terraform apply -var-file=envs/dev/terraform.tfvars -auto-approve
# record the wall-clock. The long poles are RDS (~8-10 min for a fresh instance)
# and the KMS key + VPC endpoints; S3/Lambda/DynamoDB are seconds.
```

| Measured rebuild time | Value |
|---|---|
| `terraform apply` from zero | _TODO — run the above against your account_ |

Honest expectation: **RDS creation alone is usually 8-10 minutes**, so "under 15" is
plausible but entirely gated on the database. The claim should quote the measured
number, and until it's run, it's a target.

## Honest limitations

- **The data is synthetic.** Every defect is one I injected, so the validator catches
  bugs whose shape I already knew. That's a real limit on what the 2.00% proves.
- **Nothing is deployed.** `terraform validate` proves the config is coherent, not
  that AWS accepts every argument; moto is a faithful S3/DynamoDB but not the real
  service; the CloudTrail evidence is a procedure, not captured events.
- **The fraud detection is heuristic, not a model.** Velocity thresholds are starting
  points to tune against the labelled fraud accounts, not tuned values.
- **The Spark jobs run in CI via chispa on tiny DataFrames.** The transform *logic* is
  proven; the cluster-scale I/O behaviour (partition overwrite on real Delta tables)
  is argued and unit-tested, not run at 5M scale here.
