# Runbook — validator Lambda failure

**Alerts:** `validator-errors` (>5 errors/5min), `validator-throttled`,
`validator-dlq-not-empty`. Each points here.

> The validator is idempotent: quarantine keys are derived deterministically from
> the source S3 key, so reprocessing a batch overwrites rather than duplicating.
> **That means the recovery for almost every failure is: fix the cause, then
> replay the batch from the DLQ.** There is no partial state to unwind. Where this
> runbook gets long is in *diagnosing which* failure you have, because the three
> alarms mean three different things.

## Triage by alarm

### `validator-errors` — the function is throwing

The Lambda is erroring, not rejecting. (Rejecting is normal; erroring is not.) The
errors are in the log:

```
# CloudWatch Logs Insights over /aws/lambda/upi-lakehouse-{env}-schema-validator
fields @timestamp, @message
| filter @message like /ERROR/ or @message like /Traceback/
| sort @timestamp desc | limit 20
```

| Symptom in the log | Cause | Fix |
|---|---|---|
| `NoSuchKey` | S3 event for an object that was deleted, or a key-encoding bug | If the key has spaces/`+`, the `unquote_plus` path is the suspect. Usually transient (object deleted after the event) — replay from DLQ |
| `AccessDenied` on GetObject | The execution role lost its raw-read grant, or KMS decrypt was revoked | Check `terraform plan` — did a recent apply change the IAM or KMS policy? |
| `botocore ... ThrottlingException` | Downstream (CloudWatch/S3) throttling | See the throttle alarm below; usually rides itself out |
| `pydantic ... ValidationError` in a Traceback | **This should be impossible** — validation errors are caught and quarantined, not raised. A raised one means the handler's try/except was changed | Revert the handler change |
| `MemoryError` / killed at the memory limit | A batch far larger than the usual 25K events | The streaming reader should prevent this; if it recurs, an upstream is writing oversized objects |

### `validator-throttled` — Lambda is throttled

Events are backing up in S3 because concurrent invocations hit the reserved
concurrency cap (`lambda_reserved_concurrency`, default 50). This is usually a
**backfill** — someone re-uploaded many partitions at once — not a problem with the
function.

```
fields @timestamp, @message | filter @type = "REPORT"
| stats count(*) by bin(1m)
```

**Options, in order of preference:**
1. **Wait.** The cap is a blast-radius control. Throttled events are retried by S3's
   async invocation (2 attempts over 1 hour), so a short backlog clears itself. The
   cap exists precisely so a backfill cannot scale the function to the account limit
   and starve every other function.
2. If the backlog is genuinely urgent, raise `lambda_reserved_concurrency` in the
   env tfvars, `terraform apply`, and lower it again after. This is a deliberate,
   reviewed change — not a console tweak that drifts from the code.

**Do not remove the concurrency cap entirely.** An unreserved function during a
full-dataset re-upload scales to 1,000 concurrent, each calling S3 and CloudWatch —
a cost spike and a good way to hit account-wide throttling.

### `validator-dlq-not-empty` — batches failed entirely

**This is the one that loses data if ignored.** A DLQ message is a batch the
validator failed to process after all retries — not quarantined (which is handled),
but *unprocessed*. If the DLQ retention (14 days) expires before anyone looks, those
events are gone with no record they existed.

```bash
# How many, and peek at one
aws sqs get-queue-attributes --queue-url <dlq-url> \
  --attribute-names ApproximateNumberOfMessages

aws sqs receive-message --queue-url <dlq-url> --max-number-of-messages 1
```

Each message is the S3 event for a failed batch. Recovery:

1. **Diagnose first.** Find the corresponding error in the Lambda log (match on the
   S3 key). Fix the cause — a DLQ replay before fixing the cause just fails the same
   way and burns the retry budget again.
2. **Replay.** Re-drive the S3 events from the DLQ back to the Lambda. Because the
   handler is idempotent, replaying a batch that partially succeeded is safe — the
   quarantine keys overwrite:
   ```bash
   # A small replay script re-invokes the Lambda with each DLQ message's S3 event,
   # deleting the message on success. The idempotency is what makes this safe to
   # run more than once.
   ```
3. **Confirm the DLQ is empty** and the quarantine/valid counts for those partitions
   look right.

## Why replay is always safe

The property that makes this runbook short: **the handler derives every output key
deterministically from the input key.** Reprocessing batch
`dt=2026-06-20/hour=09/batch-0000.json.gz` always writes to
`quarantine/dt=2026-06-20/hour=09/batch-0000.rejects.json.gz` — so a replay
overwrites the previous attempt's output rather than appending to it. There is no
"did it get halfway" state. This is verified by
`test_reprocessing_a_batch_is_idempotent` (exactly one quarantine object after three
runs) and is the same idempotency the whole pipeline is built on.

## What NOT to do

- **Do not delete DLQ messages to clear the alarm.** Each one is a batch of payment
  events that were never validated. Deleting them loses the events silently — the
  exact outcome the DLQ exists to prevent.
- **Do not disable the S3 trigger to "stop the errors".** New batches then land in
  raw and are never validated; the backlog grows invisibly and bronze fills with
  unvalidated data.
- **Do not increase the Lambda timeout to fix a `MemoryError`.** They are different
  limits — a memory kill is not a timeout, and more time does not add memory. Raise
  `lambda_memory_mb` (which also raises CPU) if batches are genuinely large.

## Escalation

| Situation | Action |
|---|---|
| DLQ has messages | Investigate within the retention window (14 days) — after that the events are unrecoverable |
| `AccessDenied` after a recent apply | The infra change broke the role. Check `terraform plan` against last-known-good |
| `unexpected_error` / raised `ValidationError` | Our bug in the handler — page the on-call engineer |
| Throttling during a planned backfill | Expected; wait, or raise concurrency via a reviewed apply |
