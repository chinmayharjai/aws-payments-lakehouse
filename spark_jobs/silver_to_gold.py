"""Silver -> Gold: hourly risk aggregates and velocity fraud features.

Reads tokenized silver and produces gold Delta tables for the risk-reporting
layer (RDS reads these) and the velocity features (DynamoDB serves these). As with
bronze_to_silver, the transformations are pure DataFrame functions and only
main() touches storage.

The two gold tables answer two different questions and are shaped for two
different serving stores, which is the whole reason M5 exists:

  hourly_risk_aggregates   "what did each city/category do in this hour?" — a
                           small, dense, analytical table. Goes to RDS/Postgres.
  velocity_features        "how many transactions has this token made in the last
                           10 minutes?" — a huge, sparse, point-lookup table. Goes
                           to DynamoDB.

Putting either in the other's store is the mistake the README's RDS-vs-DynamoDB
section is about.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# Odd-hours window for the fraud heuristic: 00:00-05:00. Legitimate UPI traffic
# collapses overnight (see the simulator's traffic curve), so a burst of activity
# in this window from one token is a stronger signal than the same burst at 20:00.
ODD_HOUR_START = 0
ODD_HOUR_END = 5


def hourly_aggregates(silver: DataFrame) -> DataFrame:
    """Orders per (event_date, event_hour, city, merchant_category).

    Grain chosen so the risk dashboard's common slices — by city, by category, by
    hour — are all a filter on this one table rather than a re-aggregation of
    silver. Successful vs failed is split at aggregation time because a failure
    rate spike is itself a fraud and outage signal, and computing it downstream
    would mean every consumer re-deriving it.
    """
    return (
        silver.groupBy("event_date", "event_hour", "city", "state", "merchant_category")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum(F.when(F.col("status") == "SUCCESS", 1).otherwise(0)).alias("success_count"),
            F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_count"),
            F.sum(F.when(F.col("status") == "SUCCESS", F.col("amount")).otherwise(0))
                .alias("success_amount"),
            F.countDistinct("payer_vpa_token").alias("distinct_payers"),
            F.countDistinct("merchant_id").alias("distinct_merchants"),
            F.avg("amount").alias("avg_amount"),
            F.expr("percentile_approx(amount, 0.5)").alias("median_amount"),
            F.max("amount").alias("max_amount"),
        )
        .withColumn("failure_rate",
                    F.round(F.col("failed_count") / F.col("txn_count"), 4))
        .withColumn("computed_at", F.current_timestamp())
    )


def velocity_features(silver: DataFrame, window_minutes: int = 10) -> DataFrame:
    """Per-token transaction velocity in fixed windows.

    The feature the fraud accounts in the test data are built to exercise: rapid
    small transactions from one token. A tumbling window per payer_vpa_token counts
    transactions and sums amounts, and flags windows whose count exceeds a
    threshold.

    Tumbling (non-overlapping) rather than sliding, because DynamoDB serves this as
    point lookups keyed by (token, window_start), and overlapping windows would
    mean a transaction contributes to several rows — multiplying the write volume
    and making the served count ambiguous ("which window's count is the real
    one?"). Tumbling gives exactly one window per transaction.
    """
    windowed = (
        silver.groupBy(
            F.col("payer_vpa_token"),
            F.window(F.col("event_time"), f"{window_minutes} minutes"),
        )
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount"),
            F.countDistinct("payee_vpa_token").alias("distinct_payees"),
            F.countDistinct("city").alias("distinct_cities"),
            F.sum(F.when((F.col("event_hour") >= ODD_HOUR_START) &
                         (F.col("event_hour") < ODD_HOUR_END), 1).otherwise(0))
                .alias("odd_hour_count"),
        )
        .select(
            F.col("payer_vpa_token"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "txn_count", "total_amount", "avg_amount",
            "distinct_payees", "distinct_cities", "odd_hour_count",
        )
    )

    return (
        windowed
        # The velocity flags. Small-and-frequent is the pattern; the thresholds
        # are starting points to tune against the labelled fraud accounts, not
        # tuned values.
        .withColumn("is_high_velocity", F.col("txn_count") >= F.lit(10))
        .withColumn("is_small_value_burst",
                    (F.col("txn_count") >= F.lit(8)) & (F.col("avg_amount") < F.lit(50)))
        .withColumn("is_multi_city",
                    (F.col("distinct_cities") >= F.lit(3)) & (F.col("txn_count") >= F.lit(5)))
        # TTL for DynamoDB: window_start + 7 days as an epoch second. The serving
        # writer copies this into the item's TTL attribute. Computed here so the
        # retention policy lives with the data that defines it rather than in the
        # writer.
        .withColumn("expires_at",
                    F.unix_timestamp("window_start") + F.lit(7 * 24 * 3600))
    )


def daily_risk_summary(hourly: DataFrame) -> DataFrame:
    """Roll the hourly aggregates up to a daily per-city summary.

    Derived from the hourly table, not recomputed from silver. Computing it from
    silver would be correct and wasteful — the hourly table already summed the
    5M rows, and a daily total is a sum of 24 hourly sums. Recomputing from silver
    also risks the two tables disagreeing if the aggregation logic ever drifts;
    deriving guarantees they reconcile.
    """
    return (
        hourly.groupBy("event_date", "city", "state")
        .agg(
            F.sum("txn_count").alias("daily_txn_count"),
            F.sum("success_amount").alias("daily_success_amount"),
            F.sum("failed_count").alias("daily_failed_count"),
            F.max("failure_rate").alias("peak_hourly_failure_rate"),
            F.max("max_amount").alias("largest_txn"),
        )
        .withColumn("computed_at", F.current_timestamp())
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--silver-path", required=True)
    ap.add_argument("--gold-path", required=True)
    ap.add_argument("--process-date", help="YYYY-MM-DD; reprocess one event_date")
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("silver_to_gold")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    silver = spark.read.format("delta").load(args.silver_path)
    if args.process_date:
        silver = silver.filter(F.col("event_date") == args.process_date)

    hourly = hourly_aggregates(silver)
    velocity = velocity_features(silver)
    daily = daily_risk_summary(hourly)

    # Partitioned by event_date and overwritten dynamically, so reprocessing one
    # day replaces exactly that day's aggregates — the same idempotency mechanism
    # as bronze_to_silver, for the same reason.
    (hourly.write.format("delta").mode("overwrite")
        .partitionBy("event_date")
        .option("overwriteSchema", "true")
        .save(f"{args.gold_path}/hourly_risk_aggregates"))

    (velocity.write.format("delta").mode("overwrite")
        .save(f"{args.gold_path}/velocity_features"))

    (daily.write.format("delta").mode("overwrite")
        .partitionBy("event_date")
        .option("overwriteSchema", "true")
        .save(f"{args.gold_path}/daily_risk_summary"))

    spark.stop()


if __name__ == "__main__":
    main()
