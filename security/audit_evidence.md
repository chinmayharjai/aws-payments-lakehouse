# Security & audit evidence

> **What is real here.** The controls described below are all implemented in code
> you can read: the IAM policies (`terraform/modules/iam`), the KMS key policies
> (`terraform/modules/kms`), the bucket policies (`terraform/modules/s3`), the VPC
> isolation (`terraform/modules/vpc`). The **CloudTrail walkthrough is a procedure,
> not a captured log** — nothing has been deployed to an AWS account, so there are
> no real events to show. Every query below is one you would run against a live
> trail; the expected shapes are described, not pasted from a run that never
> happened.
>
> The data-access matrix, by contrast, is **generated from the Terraform** (the
> `data_access_matrix` output), so it is derived from the code that grants the
> access rather than maintained by hand next to it.

## The threat model, in one paragraph

This is a payments pipeline, so the assets are payment identifiers (VPAs, phone
numbers) and the ability to move or re-identify them. The design assumes any single
credential can be compromised and asks, for each one: what is the blast radius, and
is the compromise detectable? The answers are engineered to be "bounded" and "yes"
respectively, and this document is where you check that claim.

## Data-access matrix (role × dataset)

Generated from `terraform output data_access_matrix`. This is the regulator-facing
"who can touch what", and it is derived, not asserted.

| Role | raw (PII) | quarantine (PII) | silver (tokenized) | gold (tokenized) | PII mapping | velocity (DDB) | risk DB |
|------|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **validator Lambda** | read | write | — | — | — | — | — |
| **spark_etl** | read | — | read/write | read/write | **write-only** | write | read secret |
| **pii_mapping_reader** | — | — | — | — | **read** | — | — |
| **risk_app** (in-DB) | — | — | — | — | — | — | read marts |

The load-bearing cells are the blanks and the "write-only":

- **validator** cannot read quarantine (it writes rejects, never reads them), cannot
  see silver/gold, cannot write raw. A compromised validator role reads raw
  payments — bad, bounded, and every read is a CloudTrail `GetObject`.
- **spark_etl** *writes* the PII mapping (it computes the hashes) but has **no grant
  to read it back**. This is the single most important asymmetry in the system:
  the thing that tokenizes cannot de-tokenize.
- **pii_mapping_reader** is the only role that can read the mapping, and — because
  the mapping's KMS key policy has an explicit `Deny` on decrypt for every other
  principal — it is the only role that *can*, not merely the only one that *should*.

## Re-identification: how a regulator's "who unmasked this customer?" is answered

This is the question the whole tokenization design exists to answer, and the
architecture makes it answerable where a naive design does not.

Re-identifying a token requires **assuming the `pii_mapping_reader` role**. That is a
distinct `sts:AssumeRole` event in CloudTrail — not one `s3:GetObject` buried among
the millions the ETL makes every run. The query:

```sql
-- CloudTrail (via Athena over the trail's S3 export)
SELECT
    eventTime,
    userIdentity.arn        AS who,
    requestParameters,
    sourceIPAddress
FROM cloudtrail_logs
WHERE eventName = 'AssumeRole'
  AND requestParameters LIKE '%pii-mapping-reader%'
ORDER BY eventTime DESC;
```

Expected shape: **near-zero rows.** Re-identification should be rare and
deliberate, so this query returning anything is itself the signal. Every row is a
who, a when, and a source IP. Compare that to the naive design — mapping stored
beside the tokens, readable by the ETL role — where re-identification is an ordinary
`GetObject` indistinguishable from the ETL's normal work, and the regulator's
question has no answer.

The second layer: even a principal granted `kms:Decrypt:*` through an over-broad IAM
policy still cannot read the mapping, because the **key policy** denies it (an
explicit key-policy `Deny` overrides any IAM `Allow`). So the audit trail cannot be
bypassed by acquiring a broad IAM permission — the control is in the key, not just
the role.

## CloudTrail walkthrough — the four questions and their queries

Run these against the trail once deployed. Each is a question an auditor actually
asks.

**1. Who accessed raw payment data, and when?**
```sql
SELECT eventTime, userIdentity.arn, requestParameters.key AS object_key, sourceIPAddress
FROM cloudtrail_logs
WHERE eventName IN ('GetObject')
  AND requestParameters.bucketName LIKE '%-raw'
ORDER BY eventTime DESC;
```
Expected principals: only the validator role and the spark_etl role. **Any other
principal reading raw is an incident** — the data-access matrix says no one else
can, so a row here means either a grant drifted or a role was compromised.

**2. Did anyone try to disable the audit trail?**
```sql
SELECT eventTime, userIdentity.arn, eventName, errorCode
FROM cloudtrail_logs
WHERE eventName IN ('StopLogging', 'DeleteTrail', 'UpdateTrail', 'PutBucketPublicAccessBlock')
ORDER BY eventTime DESC;
```
Expected: rows only from a human administrator, and any from a pipeline role show
`errorCode = AccessDenied` — because the `baseline_deny` policy (attached to every
pipeline role) explicitly denies these. **The first move of a compromised credential
is to stop the logging; this is where you see it fail.**

**3. Were there access-denied spikes?** (a role probing for permissions it does not
have — the signature of a compromised credential exploring its blast radius)
```sql
SELECT userIdentity.arn, eventName, COUNT(*) AS denied
FROM cloudtrail_logs
WHERE errorCode = 'AccessDenied'
GROUP BY 1, 2 ORDER BY denied DESC;
```

**4. Who connected to the payments database?**
CloudTrail does **not** answer this, and pretending it does is the most common gap
in a "we have full audit coverage" claim. CloudTrail records the RDS **control
plane** — who created, modified or deleted the instance — not the **data plane** of
who ran a query. Database connection auditing comes from the Postgres
`log_connections`/`log_disconnections` parameters (set in
`terraform/modules/rds`), exported to CloudWatch Logs:
```
# CloudWatch Logs Insights over /aws/rds/instance/.../postgresql
fields @timestamp, @message
| filter @message like /connection authorized/
| sort @timestamp desc
```
This distinction — control plane in CloudTrail, data plane in the Postgres logs — is
the thing worth knowing, because a compliance checklist that ticks "CloudTrail
enabled" and stops there has no record of who read the risk data.

## Encryption posture

| Layer | At rest | In transit | Key |
|-------|---------|------------|-----|
| raw, quarantine | SSE-KMS (CMK) | TLS enforced by bucket policy `Deny` | `data` key |
| silver, gold | SSE-S3 | TLS enforced | S3-managed |
| PII mapping | SSE-KMS (**separate** CMK) | TLS enforced | `pii_mapping` key |
| RDS | `storage_encrypted` (CMK) | `rds.force_ssl = 1` | `data` key |
| DynamoDB | SSE (CMK) | TLS (HTTPS only) | `data` key |
| SQS DLQ | SSE (holds PII in failure context) | TLS | SQS-managed |

TLS is enforced by an explicit bucket-policy `Deny` on `aws:SecureTransport =
false`, not left to client configuration — "we use TLS" is a statement about every
client's config until it is a statement about the bucket policy, at which point it
is a property of the bucket.

## Network posture

The database has **no route to the internet and no public IP**. This is enforced
three ways, so removing any one does not open it:

1. **No NAT gateway** (VPC module default) — the private subnets have no egress route.
2. **`publicly_accessible = false`** on the RDS instance.
3. **The RDS security group has no egress rules at all** — the database cannot
   initiate an outbound connection even if code execution is achieved inside it.

VPC flow logs (prod) capture `traffic_type = ALL`, not just rejects — because
proving "nothing reached the database from outside" requires showing the *absence*
of accepted inbound flows, which you cannot do if you only logged the rejects.

## The compromise-blast-radius table

The summary an interviewer actually wants: for each credential, what happens if it
leaks.

| Compromised | Can do | Cannot do | Detectable via |
|-------------|--------|-----------|----------------|
| validator role | read raw payments | write raw, read quarantine, see silver/gold, disable logging | `GetObject` on raw by this role at unusual volume |
| spark_etl role | read raw, read/write silver+gold, **write** mapping | **read** the mapping, write raw, disable logging | mapping reads would `AccessDenied` — visible as denied spikes |
| pii_mapping_reader | read the mapping (re-identify) | anything else | every use is a distinct `AssumeRole` event — near-zero baseline |
| risk_app (DB) | read tokenized marts | DROP anything, read raw/mapping, reach silver | Postgres connection log |
| a broad IAM policy | much, in IAM terms | still cannot decrypt the mapping | key-policy `Deny` overrides IAM `Allow` |

The last row is the point of the two-key design: IAM is not the last line of defence
for the most sensitive asset. The key policy is.
