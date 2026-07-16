# Serving layer — RDS vs DynamoDB

The gold layer produces two tables that look similar and belong in completely
different stores. Getting this split right is the whole point of the serving
milestone; getting it wrong is a working system that costs 10x and times out under
load.

## The two access patterns

| | `fact_hourly_risk` → **RDS/Postgres** | `velocity_features` → **DynamoDB** |
|---|---|---|
| Question | "what did each city/category do this hour?" | "how many txns has this token made in 10 min?" |
| Read shape | analytical: `GROUP BY`, `JOIN`, ranges over many rows | point lookup: one key, single-digit ms |
| Cardinality | small & dense (~24 × cities × categories per day) | huge & sparse (one row per token per window) |
| Access key | ad-hoc — any combination of city/category/hour/date | always `(token, window_start)`, known at call time |
| Rows expire? | no — dropped by month as whole partitions | yes — every row, on its own, after 7 days |
| Who reads | the risk dashboard, a human, occasionally | a fraud check, per transaction, at payment time |

## Why not one store for both

**Put velocity in Postgres** and the fraud check — which runs on the hot path of
every payment — does a primary-key lookup that Postgres handles fine at low
volume. Then traffic hits the evening peak, the velocity table is the largest and
hottest in the database, TTL expiry becomes a continuous stream of `DELETE`s
competing with the reads, and the autovacuum that reclaims that space runs exactly
when the table is busiest. DynamoDB was built for this shape: partition-keyed point
reads that stay single-digit-millisecond regardless of table size, and TTL
deletion that is free and off the read path.

**Put the risk aggregates in DynamoDB** and the dashboard's first question — "top 5
cities by failure rate yesterday" — has no partition key. It becomes a `Scan` with
a filter, which reads the entire table to answer one query, costs read units in
proportion to everything stored rather than everything returned, and gets slower
every day. That query is a `GROUP BY ... ORDER BY ... LIMIT 5` in Postgres: one
index, milliseconds, done. DynamoDB has no `GROUP BY`; expressing an analytical
rollup in it means either a global secondary index per query shape (each a full
copy of the data) or doing the aggregation in the application.

## The rule, stated plainly

> DynamoDB when the access key is **known at call time** and the read is a **point
> lookup**. RDS when the query shape is **open-ended** and the read is
> **analytical**.

Velocity is always keyed by the token making the current transaction — known,
point. Risk reporting is a human slicing by whatever they want — open-ended,
analytical. The gold layer computes both from the same silver source; the serving
split is where they part.

## The correctness trap in the DynamoDB read path

DynamoDB TTL deletion is **asynchronous and unbounded** — typically minutes,
occasionally up to 48 hours after `expires_at`. An expired item can still be in the
table.

So `VelocityChecker.recent_windows` filters on `expires_at > now` **in the query**,
never trusting an item's absence to mean expired. A reader that skips this returns
hours-old windows as if current — either missing a real burst (old windows dilute
the recent rate) or inventing one. `test_reader_excludes_expired_items_still_physically_present`
is the guard: moto never auto-deletes, which perfectly simulates the worst-case lag,
and the test asserts the expired-but-present item does not leak into the read.

## The Postgres idempotency half

`fact_hourly_risk` reloads via `upsert_hourly_risk`, whose `ON CONFLICT ... DO
UPDATE` makes a reload of the same day overwrite rather than duplicate. This is the
database half of the same idempotency the Spark jobs have on storage: reprocess a
day, and both the Delta partition and the Postgres rows are replaced, not appended.
Without it, M6's chaos test (kill mid-run, rerun, prove identical counts) would show
doubled dashboard numbers.

Range partitioning by `event_date` means expiring a month is a `DROP PARTITION`
(instant) rather than a `DELETE` of millions of rows followed by a vacuum. And the
app connects as `risk_app` — `SELECT` on the marts, `EXECUTE` on the loader, and
nothing else — so a SQL injection reaching this database can read tokenized
aggregates but cannot `DROP` anything.

## Status

- **`dynamodb_velocity_writer.py`**: 9 tests pass against moto (real in-memory
  DynamoDB), including the TTL-lag correctness test. **Measured locally.**
- **`rds_ddl.sql`**: parses cleanly (23 statements, sqlglot Postgres dialect).
  **Not executed** — no Postgres instance attached. Run it against the RDS instance
  from `terraform/modules/rds` and the verification block at the foot proves the
  `risk_app` grants refuse a `DROP`.
