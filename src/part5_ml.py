"""Part 5: Fraud / High-Risk Transaction Detection with Spark MLlib."""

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

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.linalg import VectorUDT
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.spark_session import get_spark_session

ENRICHED_INPUT_PATH = "s3a://lake/part3_enriched/"
MODEL_OUTPUT_PATH = "s3a://lake/models/fraud_rf_pipeline"
PREDICTIONS_OUTPUT_PATH = "s3a://lake/part5_predictions/"

CATEGORICAL_COLS = ["type", "channel", "city", "category"]
NUMERIC_COLS = [
    "amount_mad",
    "seconds_since_prev",
    "tx_count_wallet",
    "amount_ratio",
    "hour_of_day",
]


def engineer_features(df: DataFrame) -> DataFrame:
    """Compute per-wallet window features, temporal features, and risk label."""
    prepared_df = df.fillna(
        {
            "category": "NONE",
            "type": "UNKNOWN",
            "channel": "UNKNOWN",
            "city": "UNKNOWN",
        }
    )

    wallet_order_window = Window.partitionBy("payer_wallet").orderBy("event_time", "tx_id")
    wallet_cumul_window = wallet_order_window.rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )

    prev_event_time = F.lag("event_time").over(wallet_order_window)

    featured_df = (
        prepared_df.withColumn(
            "seconds_since_prev",
            F.coalesce(
                F.col("event_time").cast("double") - prev_event_time.cast("double"),
                F.lit(3600.0),
            ),
        )
        .withColumn(
            "tx_count_wallet",
            F.count("*").over(wallet_cumul_window).cast("double"),
        )
        .withColumn(
            "wallet_avg_amount",
            F.avg("amount_mad").over(wallet_cumul_window),
        )
        .withColumn(
            "amount_ratio",
            F.when(
                F.col("wallet_avg_amount") > 0,
                F.col("amount_mad") / F.col("wallet_avg_amount"),
            ).otherwise(F.lit(1.0)),
        )
        .withColumn(
            "hour_of_day",
            F.coalesce(F.hour("event_time"), F.lit(0)).cast("double"),
        )
    )

    suspicious_condition = (
        (F.col("seconds_since_prev") < 60.0)
        | (F.col("amount_mad") > 12000.0)
        | (F.col("amount_ratio") > 2.5)
    )

    return featured_df.withColumn(
        "label", F.when(suspicious_condition, F.lit(1.0)).otherwise(F.lit(0.0))
    )


def build_ml_pipeline() -> Pipeline:
    """Build the StringIndexer + OneHotEncoder + VectorAssembler + StandardScaler + RF pipeline."""
    indexed_cols = [f"{col}_idx" for col in CATEGORICAL_COLS]
    encoded_cols = [f"{col}_vec" for col in CATEGORICAL_COLS]

    indexers = [
        StringIndexer(inputCol=col, outputCol=idx_col, handleInvalid="keep")
        for col, idx_col in zip(CATEGORICAL_COLS, indexed_cols)
    ]

    encoder = OneHotEncoder(
        inputCols=indexed_cols,
        outputCols=encoded_cols,
        handleInvalid="keep",
    )

    assembler = VectorAssembler(
        inputCols=encoded_cols + NUMERIC_COLS,
        outputCol="raw_features",
        handleInvalid="keep",
    )

    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="scaled_features",
        withMean=False,
        withStd=True,
    )

    rf = RandomForestClassifier(
        featuresCol="scaled_features",
        labelCol="label",
        numTrees=50,
        maxDepth=8,
        seed=42,
    )

    return Pipeline(stages=[*indexers, encoder, assembler, scaler, rf])


def print_feature_importances(
    rf_model, predictions_df: DataFrame, top_n: int = 15
) -> None:
    """Map RandomForest feature importances to feature names and print top N."""
    meta = predictions_df.schema["raw_features"].metadata
    attr_map: dict[int, str] = {}
    for attr_group in meta.get("ml_attr", {}).get("attrs", {}).values():
        for attr in attr_group:
            attr_map[attr["idx"]] = attr["name"]

    importances = rf_model.featureImportances.toArray()
    ranked = sorted(
        (
            (attr_map.get(idx, f"feature_{idx}"), float(score))
            for idx, score in enumerate(importances)
        ),
        key=lambda item: item[1],
        reverse=True,
    )

    print(f"\n=== Top {min(top_n, len(ranked))} Most Important Features ===")
    for rank, (name, score) in enumerate(ranked[:top_n], start=1):
        print(f"{rank:2d}. {name:<35s} : {score:.4f}")


def main() -> None:
    spark = get_spark_session("SahlPay-Part5-MLlib")
    features_df = None
    predictions_df = None
    try:
        print(f"Loading enriched Parquet dataset from {ENRICHED_INPUT_PATH} ...")
        enriched_df = spark.read.parquet(ENRICHED_INPUT_PATH)

        features_df = engineer_features(enriched_df).cache()

        print("\n=== Class Distribution (label: 0.0=Normal, 1.0=Suspicious) ===")
        features_df.groupBy("label").count().orderBy("label").show()

        train_df, test_df = features_df.randomSplit([0.8, 0.2], seed=42)
        print(f"Train rows: {train_df.count()} | Test rows: {test_df.count()}")

        pipeline = build_ml_pipeline()
        print("\nTraining RandomForest Pipeline on train_df ...")
        pipeline_model = pipeline.fit(train_df)

        predictions_df = pipeline_model.transform(test_df).cache()

        # Evaluation metrics
        roc_eval = BinaryClassificationEvaluator(
            labelCol="label",
            rawPredictionCol="rawPrediction",
            metricName="areaUnderROC",
        )
        pr_eval = BinaryClassificationEvaluator(
            labelCol="label",
            rawPredictionCol="rawPrediction",
            metricName="areaUnderPR",
        )
        acc_eval = MulticlassClassificationEvaluator(
            labelCol="label",
            predictionCol="prediction",
            metricName="accuracy",
        )
        f1_eval = MulticlassClassificationEvaluator(
            labelCol="label",
            predictionCol="prediction",
            metricName="f1",
        )

        print("\n=== Model Evaluation on Test Set ===")
        print(f"Area Under ROC (AUC-ROC) : {roc_eval.evaluate(predictions_df):.4f}")
        print(f"Area Under PR  (AUC-PR)  : {pr_eval.evaluate(predictions_df):.4f}")
        print(f"Accuracy                 : {acc_eval.evaluate(predictions_df):.4f}")
        print(f"F1 Score                 : {f1_eval.evaluate(predictions_df):.4f}")

        print("\n=== Confusion Matrix ===")
        (
            predictions_df.groupBy("label", "prediction")
            .count()
            .orderBy("label", "prediction")
            .show()
        )

        rf_model = pipeline_model.stages[-1]
        print_feature_importances(rf_model, predictions_df, top_n=15)

        print(f"\nSaving trained PipelineModel to {MODEL_OUTPUT_PATH} ...")
        pipeline_model.write().overwrite().save(MODEL_OUTPUT_PATH)

        # Drop raw vector columns before writing Parquet predictions
        predictions_clean_df = predictions_df.withColumn(
            "fraud_probability",
            F.round(vector_to_array("probability")[1], 4),
        )
        vector_cols = [
            field.name
            for field in predictions_clean_df.schema.fields
            if isinstance(field.dataType, VectorUDT)
        ]
        predictions_clean_df = predictions_clean_df.drop(*vector_cols)

        print(f"Saving test predictions (without vector columns) to {PREDICTIONS_OUTPUT_PATH} ...")
        predictions_clean_df.write.mode("overwrite").parquet(PREDICTIONS_OUTPUT_PATH)

        print("[SUCCESS] Part 5 completed: model and predictions saved to MinIO.")
    finally:
        if predictions_df is not None:
            predictions_df.unpersist()
        if features_df is not None:
            features_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
