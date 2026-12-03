"""Part 4: Kafka Structured Streaming ingestion into the Bronze layer."""

from __future__ import annotations

import logging
import sys

sys.path.insert(0, "/opt/spark/work-dir/src")

from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from common.schemas import TRANSACTIONS_SCHEMA
from common.spark_session import get_spark_session


KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "transactions"
BRONZE_OUTPUT_PATH = "s3a://lake/bronze/transactions/"
CHECKPOINT_PATH = "s3a://lake/checkpoints/bronze_transactions/"

logger = logging.getLogger(__name__)


def build_bronze_stream(spark: SparkSession):
    """Create the typed Bronze stream while preserving Kafka provenance."""
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    transactions = kafka_stream.select(
        F.from_json(F.col("value").cast("string"), TRANSACTIONS_SCHEMA).alias(
            "transaction"
        ),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )

    bronze_stream = transactions.select(
        F.col("transaction.tx_id").alias("tx_id"),
        F.col("transaction.type").alias("type"),
        F.col("transaction.payer_wallet").alias("payer_wallet"),
        F.col("transaction.payee_id").alias("payee_id"),
        F.col("transaction.device_id").alias("device_id"),
        F.col("transaction.city").alias("city"),
        F.col("transaction.channel").alias("channel"),
        F.col("transaction.status").alias("status"),
        F.col("transaction.amount_mad").alias("amount_mad"),
        F.col("transaction.event_time").alias("event_time"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("kafka_timestamp"),
    )

    return (
        bronze_stream.withColumn("ingestion_time", F.current_timestamp())
        .withColumn("ingestion_date", F.to_date("ingestion_time"))
    )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    spark = get_spark_session("SahlPay-Part4-Streaming-Bronze")
    query: StreamingQuery | None = None

    try:
        bronze_stream = build_bronze_stream(spark)
        logger.info("Starting Kafka -> Bronze stream for topic %s", KAFKA_TOPIC)
        query = (
            bronze_stream.writeStream.format("parquet")
            .outputMode("append")
            .partitionBy("ingestion_date")
            .option("path", BRONZE_OUTPUT_PATH)
            .option("checkpointLocation", CHECKPOINT_PATH)
            .trigger(processingTime="10 seconds")
            .start()
        )
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Streaming interrupted; stopping the query cleanly.")
    except Exception:
        logger.exception("Kafka -> Bronze streaming failed.")
        raise
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()