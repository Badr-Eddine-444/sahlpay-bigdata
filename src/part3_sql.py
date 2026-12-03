"""Part 3: Spark SQL, Broadcast Join, Window Functions, and Parquet output."""

from __future__ import annotations

import os
import sys

SRC_DIR = "/opt/spark/work-dir/src"
if os.path.isdir(SRC_DIR) and SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)
else:
    local_src = os.path.dirname(os.path.abspath(__file__))
    if local_src not in sys.path:
        sys.path.insert(0, local_src)

from pyspark.sql import Window
from pyspark.sql import functions as F

from common.schemas import MERCHANTS_SCHEMA, TRANSACTIONS_SCHEMA
from common.spark_session import get_spark_session

RAW_TRANSACTIONS_PATH = "s3a://lake/raw/transactions_batch.json"
RAW_MERCHANTS_PATH = "s3a://lake/raw/merchants.json"
ENRICHED_OUTPUT_PATH = "s3a://lake/part3_enriched/"


def main() -> None:
    spark = get_spark_session("SahlPay-Part3-SQL")
    tx_enriched_df = None
    try:
        # 1. Read raw datasets with explicit schemas (no inferSchema)
        tx_df = spark.read.schema(TRANSACTIONS_SCHEMA).json(RAW_TRANSACTIONS_PATH)
        merchants_df = spark.read.schema(MERCHANTS_SCHEMA).json(RAW_MERCHANTS_PATH)

        # 2. Clean & deduplicate transactions
        raw_count = tx_df.count()
        tx_clean_df = (
            tx_df.filter((F.col("status") == "COMPLETED") & (F.col("amount_mad") > 0))
            .dropDuplicates(["tx_id"])
        )
        clean_count = tx_clean_df.count()

        print("=== SahlPay Part 3 - Data Cleaning & Deduplication ===")
        print(f"Raw transactions   : {raw_count}")
        print(f"Clean transactions : {clean_count}")
        print(f"Filtered / dupes   : {raw_count - clean_count}")

        # 3. Enrich with Broadcast Join (rename merchant city to avoid ambiguity)
        merchants_renamed_df = merchants_df.withColumnRenamed("city", "merchant_city")
        tx_enriched_df = tx_clean_df.join(
            F.broadcast(merchants_renamed_df),
            tx_clean_df["payee_id"] == merchants_renamed_df["merchant_id"],
            how="left",
        )

        # 4. Catalyst optimization: inspect physical plan before caching
        print("\n=== Catalyst Physical Plan (BroadcastHashJoin Check) ===")
        tx_enriched_df.explain("formatted")

        tx_enriched_df.cache()

        # 5. KPI 1: Spark SQL aggregation by city and channel
        tx_enriched_df.createOrReplaceTempView("tx_enriched")
        print("\n=== KPI 1: Volume, Count & Average Ticket by City and Channel ===")
        kpi1_df = spark.sql(
            """
            SELECT
                city,
                channel,
                ROUND(SUM(amount_mad), 2) AS total_volume_mad,
                COUNT(*) AS tx_count,
                ROUND(AVG(amount_mad), 2) AS avg_ticket_mad
            FROM tx_enriched
            GROUP BY city, channel
            ORDER BY total_volume_mad DESC
            """
        )
        kpi1_df.show(50, truncate=False)

        # 6. KPI 2: Top 3 P2M merchants per city using dense_rank
        print("\n=== KPI 2: Top 3 P2M Merchants per City (dense_rank) ===")
        merchant_window = Window.partitionBy("city").orderBy(F.desc("total_revenue_mad"))
        kpi2_df = (
            tx_enriched_df.filter(
                (F.col("type") == "P2M") & F.col("merchant_id").isNotNull()
            )
            .groupBy("city", "merchant_id", "name", "category")
            .agg(
                F.round(F.sum("amount_mad"), 2).alias("total_revenue_mad"),
                F.count("*").alias("tx_count"),
            )
            .withColumn("rank", F.dense_rank().over(merchant_window))
            .filter(F.col("rank") <= 3)
            .orderBy("city", "rank")
        )
        kpi2_df.show(100, truncate=False)

        # 7. KPI 3: Per-wallet cumulative amount & velocity alert (< 60s) via lag
        print("\n=== KPI 3: Top 10 Fastest Velocity Alerts (< 60s between tx) ===")
        wallet_order_window = Window.partitionBy("payer_wallet").orderBy(
            "event_time", "tx_id"
        )
        wallet_cumul_window = wallet_order_window.rowsBetween(
            Window.unboundedPreceding, Window.currentRow
        )

        tx_velocity_df = (
            tx_enriched_df.withColumn(
                "cumulative_amount_mad",
                F.round(F.sum("amount_mad").over(wallet_cumul_window), 2),
            )
            .withColumn(
                "prev_event_time",
                F.lag("event_time").over(wallet_order_window),
            )
            .withColumn(
                "seconds_since_prev",
                F.round(
                    F.col("event_time").cast("double")
                    - F.col("prev_event_time").cast("double"),
                    2,
                ),
            )
        )

        velocity_alerts_df = (
            tx_velocity_df.filter(
                F.col("seconds_since_prev").isNotNull()
                & (F.col("seconds_since_prev") < 60)
            )
            .select(
                "tx_id",
                "payer_wallet",
                "payee_id",
                "city",
                "amount_mad",
                "cumulative_amount_mad",
                "event_time",
                "prev_event_time",
                "seconds_since_prev",
            )
            .orderBy(F.asc("seconds_since_prev"), F.desc("amount_mad"))
            .limit(10)
        )
        velocity_alerts_df.show(10, truncate=False)

        # 8. Save enriched dataset partitioned by city in Parquet
        print(f"\nWriting enriched Parquet dataset to {ENRICHED_OUTPUT_PATH} ...")
        tx_enriched_df.write.mode("overwrite").partitionBy("city").parquet(
            ENRICHED_OUTPUT_PATH
        )
        print("[SUCCESS] Part 3 completed and enriched data saved to MinIO.")
    finally:
        if tx_enriched_df is not None:
            tx_enriched_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
