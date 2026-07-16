# Runbook — quarantine rate spike

**Alert:** `upi-lakehouse-{env}-quarantine-rate-high` — quarantine rate above 5%
for 15 minutes. **Baseline is ~2.00%** (measured; `data/_manifest.json`).

> The quarantine rate is a **ratio**, and the first job of triage is deciding which
> half moved. A rate spike is either the numerator rising (more bad events) or the
> denominator falling (fewer total events) — and they are completely different
> incidents with completely different fixes. Do not start theorising about the
> upstream until you have looked at both counts separately.

## 0. First 90 seconds — is it the numerator or the denominator?

```
# CloudWatch Logs Insights over /aws/lambda/upi-lakehouse-{env}-schema-validator
fields @timestamp, @message
| filter @message like /rate=/
| sort @timestamp desc
| limit 20
```

The log line carries `total=`, `valid=`, `quarantined=`, `rate=`. Compare to the
last quiet hour:

- **`total` roughly normal, `quarantined` up** → the upstream is sending more bad
  data. Go to §1.
- **`total` down, `quarantined` roughly flat** → the rate rose because the
  denominator shrank. The upstream volume dropped; a small number of bad events is
  now a large *fraction*. This is an upstream-volume incident, not a data-quality
  one. Go to §2.
- **Both up** → a bad deploy upstream, usually. §1.

## 1. Numerator up — more bad events

**Which reason?** The rate alone does not tell you *what kind* of bad. The
per-reason metric does:

```
fields @timestamp, @message
| filter @message like /reasons=/
| sort @timestamp desc | limit 5
```

Or, faster, the quarantine object tags — each rejected batch is tagged with
`reason_<kind>` and a count, so this is an S3 Inventory query, not a Spark job:

```bash
aws s3api list-objects-v2 --bucket upi-lakehouse-{env}-quarantine \
  --prefix "quarantine/dt=$(date +%Y-%m-%d)/" --query 'Contents[].Key' --output text \
| head -5 | while read k; do
    aws s3api get-object-tagging --bucket upi-lakehouse-{env}-quarantine --key "$k" \
      --query 'TagSet' --output text
  done
```

| Dominant reason | Almost always means | Action |
|---|---|---|
| `schema_violation` | An upstream deploy removed or renamed a required field | Contact the upstream team; the contract changed. Do NOT relax the validator to accept it |
| `invalid_amount` / `amount_exceeds_limit` | A serialization change (amounts stringified) or a units bug (paise vs rupees) | Check a sample raw event; if amounts are 100x off, it is a units bug upstream |
| `invalid_vpa` | A new PSP handle the VPA regex does not know, OR genuinely malformed VPAs | If it is a real new handle (e.g. a new bank), the regex needs updating — a code change, reviewed, not a hotfix |
| `invalid_timestamp` | A clock or format change upstream | Sample the raw; check whether event_time changed format |
| `unexpected_error` | **A bug in the validator itself**, not the data | This one is on us. Check the Lambda error logs; the validator is throwing, not rejecting |

**Read the actual rejected events before concluding.** They are in quarantine,
verbatim:
```bash
aws s3 cp s3://upi-lakehouse-{env}-quarantine/quarantine/dt=.../batch-0000.rejects.json.gz - \
  | gunzip | head -5
```
The `raw_event` field is exactly what the upstream sent. `validation_detail` says why
it failed.

**Do not "fix" a numerator spike by relaxing the validator.** The validator catching
more is the validator working. Every field it rejects is a field bronze would
otherwise ingest as bad data. The fix is upstream, or it is a reviewed change to the
contract — never a hotfix that lowers the bar so the alert goes quiet.

## 2. Denominator down — upstream volume dropped

The bad-event count is normal; the total collapsed. Confirm:
```
fields @timestamp, @message | filter @message like /total=/
| stats avg(total) by bin(5m)
```
If `total` fell off a cliff, the upstream stopped sending — a gateway outage, a
network partition, an S3 notification backlog. **The quarantine alarm is a
symptom; the real problem is that events are not arriving.** Check the raw bucket's
`PutObject` rate and the S3-to-Lambda notification metrics. This is an upstream
availability incident.

## 3. The alarm you hope never fires: rate suspiciously *zero*

There is a companion alarm — `quarantine-rate-suspiciously-zero` — for the rate
being **0% for an hour**. Given a known ~2% baseline, zero does not mean the data got
clean; it means **the validator stopped validating** (accepting everything) or
stopped running. A flat-green dashboard is the failure mode here. If that alarm
fires, treat it as more urgent than a spike: a validator that rejects nothing is
letting bad data into bronze silently.

## 4. What NOT to do

- **Do not raise the alarm threshold to silence it.** The threshold is 2.5× the
  measured baseline; if normal traffic exceeds it, the baseline moved and that is
  itself worth understanding, not muting.
- **Do not delete quarantined objects to "clean up".** They are the evidence of what
  was rejected and why. They expire on their own (lifecycle policy).
- **Do not relax the pydantic contract without a PR.** The contract is the thing
  that makes bronze trustworthy. Loosening it at 03:00 is how a payment validator
  becomes decoration.

## 5. Escalation

| Situation | Action |
|---|---|
| `schema_violation` spike traced to an upstream deploy | Notify the upstream team; the contract broke on their side |
| `unexpected_error` spike | **Our bug.** Page the on-call engineer — the validator is throwing |
| Denominator collapse (events not arriving) | Upstream availability incident — escalate to whoever owns the gateway |
| `quarantine-rate-suspiciously-zero` | Higher priority than a spike. The validator may be down or bypassed |
