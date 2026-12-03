"""Explicit PySpark schemas for SahlPay datasets."""

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("tx_id", StringType(), nullable=False),
        StructField("type", StringType(), nullable=True),
        StructField("payer_wallet", StringType(), nullable=True),
        StructField("payee_id", StringType(), nullable=True),
        StructField("device_id", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
        StructField("channel", StringType(), nullable=True),
        StructField("status", StringType(), nullable=True),
        StructField("amount_mad", DoubleType(), nullable=True),
        StructField("event_time", TimestampType(), nullable=True),
    ]
)

MERCHANTS_SCHEMA = StructType(
    [
        StructField("merchant_id", StringType(), nullable=False),
        StructField("name", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
        StructField("category", StringType(), nullable=True),
        StructField("latitude", DoubleType(), nullable=True),
        StructField("longitude", DoubleType(), nullable=True),
    ]
)
