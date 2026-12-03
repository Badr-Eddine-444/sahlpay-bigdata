"""Part 1 validation script: Spark Standalone cluster & MinIO Parquet I/O."""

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

from common.spark_session import get_spark_session


TEST_PARQUET_PATH = "s3a://lake/test_part1"


def main() -> None:
    spark = get_spark_session("SahlPay-Part1-Cluster-Test")
    try:
        sc = spark.sparkContext
        print("=== SahlPay Part 1 - Spark Cluster Info ===")
        print(f"Spark Version       : {spark.version}")
        print(f"Spark Master        : {sc.master}")
        print(f"Application Name    : {sc.appName}")
        print(f"Default Parallelism : {sc.defaultParallelism}")

        test_data = [
            (1, "spark-master", "ok"),
            (2, "minio-s3a", "ok"),
            (3, "kafka-kraft", "ok"),
        ]
        df_write = spark.createDataFrame(test_data, schema=["id", "service", "status"])

        print(f"\nWriting test Parquet DataFrame to {TEST_PARQUET_PATH} ...")
        df_write.write.mode("overwrite").parquet(TEST_PARQUET_PATH)

        print(f"Reading back Parquet DataFrame from {TEST_PARQUET_PATH} ...")
        df_read = spark.read.parquet(TEST_PARQUET_PATH)
        df_read.orderBy("id").show(truncate=False)

        row_count = df_read.count()
        print(
            f"[SUCCESS] Part 1 validated: Spark cluster connected and MinIO "
            f"Parquet read/write succeeded ({row_count} rows)."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
