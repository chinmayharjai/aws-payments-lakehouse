# Chaos test — kill the pipeline mid-run, prove the rerun is identical

> **Measured, not asserted.** Every number here comes from
> [`prove_idempotency.py`](prove_idempotency.py), which runs the real dedup key
> over the real 5,074,342-event dataset:
>
> ```
> python simulator/upi_generator.py     # if data/raw is empty
> python chaos/prove_idempotency.py
> ```
>
> No Spark or AWS needed — the property being tested is a property of the dedup
> key, and the key is arithmetic.

## The claim

The pipeline's recovery procedure is "clear the task and rerun it" (see the
runbooks). That procedure is only safe if rerunning produces the **identical**
output — not "close", identical — no matter where the previous run died. This test
falsifies or confirms that claim on real data.

## What it does

Three scenarios against the 336 on-disk partitions:

1. **Full run** — process everything, dedup globally, fingerprint the output.
2. **Kill and resume** — process 60% of partitions, "die", then restart from
   scratch (which reprocesses everything). Compare to the full run.
3. **Reprocess a done partition** — the retry case: re-run one partition that was
   already processed, and confirm the global result is unchanged.

## Measured result

```
partitions on disk : 336

Run A (full)       : 4,996,780 rows, 0 duplicate transaction_ids
Run B (partial)    : 2,904,743 rows written before the kill (201/336 partitions)
Run B (resumed)    : 4,996,780 rows, 0 duplicate transaction_ids
Run C (reprocess 1): 4,996,780 rows

  [PASS] full run has zero duplicate transaction_ids
  [PASS] resumed run has zero duplicates
  [PASS] kill-and-resume is byte-identical to the clean run
  [PASS] reprocessing a done partition changes nothing
  [PASS] resumed row count equals full row count

raw events (well-formed JSON) : 5,074,342
after dedup                   : 4,996,780
duplicates removed            : 77,562
```

**The kill-and-resume output is byte-identical to the clean run** (same fingerprint
over the same 4,996,780 rows), and **zero transaction_ids are duplicated** in
either. Killing the pipeline after 201 of 336 partitions and restarting changed
nothing about the final state.

77,562 duplicates were removed — more than the 74,508 the generator injected as
gateway retries, because a duplicate of a malformed-but-parseable event is also a
duplicate, and a handful of collisions add to it. The number that matters is the
one after: **zero** survive.

## Why it holds — the two mechanisms

**Deterministic dedup.** `bronze_to_silver.deduplicate` keeps the latest
`ingest_time` per `transaction_id`, and breaks ties on a stable secondary key
(`rrn`, then source file). The tiebreak is the load-bearing part: without it, two
rows with equal `ingest_time` make the survivor depend on Spark's partitioning, so
two runs pick different survivors and the "identical" claim quietly fails in the
one case hardest to notice. `prove_idempotency.py` uses the same rule and the same
tiebreak.

**Global, not per-partition, dedup.** A gateway can replay a transaction into a
different hour's partition than the original — so deduplicating each partition in
isolation would leave cross-partition duplicates. Both the real Spark job and this
proof dedup across the whole read.

At the storage layer, the Spark job adds the third mechanism this proof abstracts
away: `spark.sql.sources.partitionOverwriteMode = dynamic`. Reprocessing one day's
data overwrites exactly that day's partitions and leaves the rest of the table
untouched. Static mode (the Spark default) overwrites the **entire table** on every
run — which would make a "just rerun the failed day" recovery delete every other
day. That is the single most dangerous default in the medallion, and it is set
correctly in both jobs.

## What this proof does and does not cover

**Does:** the dedup key is deterministic and order-independent, on real data, under
a mid-run kill. That is the property the whole idempotency story rests on.

**Does not:** it reimplements only the dedup, in pandas, to make the claim runnable
without a Spark cluster or an S3 bucket. It is not a test of the Spark job's I/O —
that the `INSERT OVERWRITE` actually replaces partitions rather than appending is
covered by `test_full_transform_is_idempotent` in `spark_jobs/tests/` (which runs
against real Spark in CI) and would ultimately be proven end-to-end by running the
job twice against a Databricks table and diffing. Against a live cluster, the
end-to-end version is:

```bash
# Full run
spark-submit bronze_to_silver.py --raw-path s3://.../raw --silver-path s3://.../silver ...
COUNT_A=$(spark-sql -e "SELECT COUNT(*) FROM delta.\`s3://.../silver\`")

# Kill a rerun halfway (Ctrl-C during stage 2), then rerun to completion
spark-submit bronze_to_silver.py --raw-path s3://.../raw --silver-path s3://.../silver ...
COUNT_B=$(spark-sql -e "SELECT COUNT(*) FROM delta.\`s3://.../silver\`")

# COUNT_A must equal COUNT_B, and:
spark-sql -e "SELECT transaction_id, COUNT(*) c FROM delta.\`s3://.../silver\` GROUP BY 1 HAVING c > 1"
# must return zero rows.
```

The pandas proof is the falsifiable core of that, run here because it can be, on
the full dataset, today.
