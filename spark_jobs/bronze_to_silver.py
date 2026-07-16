"""Bronze -> Silver: dedup, late-arrival handling, PII tokenization.

Runs on Databricks CE (or any Spark 3.5 with Delta). Reads the raw JSON that
survived validation, and produces a clean, deduplicated, PII-tokenized silver
Delta table plus a separately-secured token->VPA mapping.

The transformation logic lives in pure functions that take and return DataFrames,
with no I/O. That split is deliberate: it is what lets the chispa tests
(spark_jobs/tests/) exercise the dedup, the late-arrival logic and the
tokenization on tiny hand-built DataFrames without an S3 bucket or a 5M-row
dataset. The `main()` at the bottom is the only part that touches storage, and it
is the only part the tests do not cover — because there is nothing to assert about
`spark.read` that the Spark project does not already guarantee.

Idempotency is the property everything here is built around: rerunning this job on
the same input produces byte-identical output. That is what makes the recovery
procedure "rerun it" and what the chaos test in M6 proves.
"""

from __future__ import annotations

import argparse
import hashlib

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# The tokenization salt is read from Secrets Manager at runtime, never hardcoded.
# A hardcoded salt is worse than no salt: it looks like security while making every
# token reversible by anyone who reads this file, because an unsalted or
# fixed-salt hash of a 10-digit phone number is broken by a rainbow table in
# seconds. The salt is what makes the hash non-invertible without the mapping
# table.
SALT_SECRET_NAME = "upi-lakehouse/tokenization-salt"

PII_COLUMNS = ["payer_vpa", "payee_vpa", "payer_phone"]


def tokenize_column(salt: str):
    """A deterministic, salted SHA-256 tokenizer as a Spark UDF.

    Deterministic is required, not incidental: the same VPA must hash to the same
    token on every run and in every job, or a customer's transactions scatter
    across multiple tokens and every velocity count undercounts them. That rules
    out anything random (a per-row salt, a UUID) and rules in a keyed hash.

    SHA-256 over salt||value. The salt is prepended so that two deployments with
    different salts produce different token spaces — a token leaked from dev cannot
    be matched against prod. Truncating the hash would save bytes and reintroduce
    collision risk on 200K distinct payers; the full digest is cheap.
    """
    def _tokenize(value: str) -> str | None:
        if value is None:
            return None
        digest = hashlib.sha256(f"{salt}{value}".encode("utf-8")).hexdigest()
        return f"tok_{digest}"

    return F.udf(_tokenize, StringType())


def parse_timestamps(df: DataFrame) -> DataFrame:
    """Cast event_time and ingest_time to real timestamps, up front.

    Everything downstream — the dedup ordering, the event-date derivation, the
    late-arrival lag — depends on these being timestamps, not strings. Relying on
    spark.read.json to infer them is fragile: it infers timestamps only for some
    formats, keeps the 'Z'-suffixed ISO strings this data uses as plain strings,
    and a string ordering that happens to work for one format breaks silently for
    another. Casting explicitly here makes the transform correct regardless of how
    the input was read, which is also what lets the chispa tests build DataFrames
    from dicts (where timestamps arrive as strings) and get the same behaviour as
    production.
    """
    return (
        df.withColumn("event_time", F.to_timestamp("event_time"))
          .withColumn("ingest_time", F.to_timestamp("ingest_time"))
    )


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep one row per transaction_id: the latest by ingest_time.

    The gateway retries and re-emits the same transaction_id with a later
    ingest_time (74,508 duplicates in the test data). A GROUP BY or DISTINCT will
    not remove these — the rows differ in ingest_time — so this ranks within each
    transaction_id and keeps the newest.

    Newest, not oldest: if a transaction is ever re-emitted with a corrected field
    (a settled status, say), the later emission is the one the source means. Ties
    on ingest_time are broken by a stable secondary key so the choice is
    deterministic — without the tiebreak, two rows with identical ingest_time make
    the survivor depend on Spark's partitioning, and the job stops being idempotent
    in exactly the way that is hardest to notice.
    """
    window = Window.partitionBy("transaction_id").orderBy(
        F.col("ingest_time").desc(),
        F.col("rrn").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
    )
    return (
        df.withColumn("_rank", F.row_number().over(window))
          .filter(F.col("_rank") == 1)
          .drop("_rank")
    )


def resolve_event_time(df: DataFrame) -> DataFrame:
    """Assign each event to its true event date, and flag late arrivals.

    The event's partition (dt=/hour=) reflects when it was INGESTED, not when it
    happened. 49,877 events in the test data arrive 2-48h after their event_time,
    so their ingest partition is on a later day than their event date. A gold
    aggregation keyed on the partition would attribute those events to the wrong
    day — a silent misdating that grows with traffic.

    So silver carries an explicit event_date derived from the event_time itself,
    and an is_late_arrival flag for anything whose ingest lag exceeds the
    threshold. Downstream aggregations partition on event_date; the flag lets the
    gold layer decide whether to reprocess a trailing window (it does).
    """
    return (
        df.withColumn("event_date", F.to_date("event_time"))
          .withColumn("ingest_lag_seconds",
                      F.unix_timestamp("ingest_time") - F.unix_timestamp("event_time"))
          .withColumn("is_late_arrival",
                      F.col("ingest_lag_seconds") > F.lit(2 * 3600))
    )


def conform(df: DataFrame) -> DataFrame:
    """Standardise types and currency to a single silver schema.

    Amounts are cast to decimal(12,2) — the silver contract's money type. The
    validator already guaranteed two-decimal INR, so this is a type declaration
    rather than a rounding step, but declaring it here means every reader of silver
    gets a real decimal instead of a double that happens to look right.
    """
    return (
        df.withColumn("amount", F.col("amount").cast("decimal(12,2)"))
          .withColumn("currency", F.upper(F.col("currency")))
          .withColumn("status", F.upper(F.col("status")))
          .withColumn("event_hour", F.hour("event_time"))
    )


def tokenize_pii(df: DataFrame, salt: str) -> tuple[DataFrame, DataFrame]:
    """Replace PII columns with tokens; emit the mapping separately.

    Returns (silver_without_pii, pii_mapping). The mapping is written to a
    different location under a different KMS key (see the iam and kms modules), so
    that reading tokenized silver and reading the re-identification mapping are two
    different grants. Tokenizing and then storing the mapping next to the tokens
    would be theatre.
    """
    tokenizer = tokenize_column(salt)

    tokenized = df
    for col in PII_COLUMNS:
        tokenized = tokenized.withColumn(f"{col}_token", tokenizer(F.col(col)))

    # The mapping: distinct (raw, token) pairs only. Distinct because 5M
    # transactions map to ~220K distinct identifiers, and writing the mapping at
    # transaction grain would store the same pair 20+ times and leak the
    # transaction volume per identifier into a table that should only answer "what
    # is behind this token".
    mapping_frames = []
    for col in PII_COLUMNS:
        pairs = (
            df.select(F.col(col).alias("raw_value"))
              .filter(F.col("raw_value").isNotNull())
              .distinct()
              .withColumn("token", tokenizer(F.col("raw_value")))
              .withColumn("pii_type", F.lit(col))
        )
        mapping_frames.append(pairs)

    mapping = mapping_frames[0]
    for frame in mapping_frames[1:]:
        mapping = mapping.unionByName(frame)

    silver = tokenized.drop(*PII_COLUMNS)
    return silver, mapping.distinct()


def bronze_to_silver(raw: DataFrame, salt: str) -> tuple[DataFrame, DataFrame]:
    """The full transformation, as a pure function of its inputs.

    Ordering is not arbitrary. Dedup runs FIRST, before tokenization, for a
    concrete reason: tokenizing is a per-row UDF over 5M rows, and deduplicating
    first means it runs over ~4.9M rather than paying the hash cost on the 74,508
    duplicates that are about to be discarded. Event-time resolution runs before
    tokenization too, so the mapping is computed once on the deduplicated set.
    """
    parsed = parse_timestamps(raw)
    deduped = deduplicate(parsed)
    timed = resolve_event_time(deduped)
    conformed = conform(timed)
    silver, mapping = tokenize_pii(conformed, salt)
    return silver, mapping


def get_salt(dbutils, secret_scope: str) -> str:
    """Fetch the tokenization salt from the Databricks secret scope (backed by
    Secrets Manager). Never a literal, never a job parameter — a job parameter
    lands in the Databricks run config and the CloudTrail event."""
    return dbutils.secrets.get(scope=secret_scope, key="tokenization-salt")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-path", required=True)
    ap.add_argument("--silver-path", required=True)
    ap.add_argument("--mapping-path", required=True)
    ap.add_argument("--secret-scope", default="upi-lakehouse")
    ap.add_argument("--process-date", help="YYYY-MM-DD; reprocess one event_date's trailing window")
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("bronze_to_silver")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # dynamic overwrite is the mechanism the whole idempotency story rests on.
        # With it, `INSERT OVERWRITE` replaces only the partitions the job actually
        # wrote and leaves every other partition untouched — so reprocessing one
        # day's data does not delete the rest of the table. Static mode (the
        # default) would overwrite the ENTIRE table on every run, which is both
        # catastrophic and the classic way a "just rerun it" recovery deletes a
        # month of history.
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .getOrCreate()
    )

    try:
        from pyspark.dbutils import DBUtils
        salt = get_salt(DBUtils(spark), args.secret_scope)
    except Exception:  # noqa: BLE001
        # Outside Databricks (a local Spark run), fall back to an env var so the
        # job is runnable for testing. Documented as test-only; production always
        # has DBUtils and the secret scope.
        import os
        salt = os.environ["TOKENIZATION_SALT"]

    raw = spark.read.json(args.raw_path)
    if args.process_date:
        # Reprocess a trailing window rather than only the named day, because late
        # arrivals for process_date may have landed in later ingest partitions.
        # Reading event_date >= process_date - 2d catches them; dynamic overwrite
        # then replaces exactly those event_date partitions.
        raw = raw.filter(F.to_date("event_time") >= F.date_sub(F.lit(args.process_date), 2))

    silver, mapping = bronze_to_silver(raw, salt)

    (silver.write.format("delta").mode("overwrite")
        .partitionBy("event_date")
        .option("overwriteSchema", "true")
        .save(args.silver_path))

    (mapping.write.format("delta").mode("overwrite")
        .save(args.mapping_path))

    spark.stop()


if __name__ == "__main__":
    main()
