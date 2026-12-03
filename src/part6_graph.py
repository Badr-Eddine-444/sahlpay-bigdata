"""Part 6: Graph Analytics & Circular Fraud Motif Detection with GraphFrames."""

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

from graphframes import GraphFrame
from pyspark.sql import functions as F

from common.spark_session import get_spark_session

ENRICHED_INPUT_PATH = "s3a://lake/part3_enriched/"
PAGERANK_OUTPUT_PATH = "s3a://lake/part6_graph/pagerank/"
COMPONENTS_OUTPUT_PATH = "s3a://lake/part6_graph/components/"
CHECKPOINT_DIR = "s3a://lake/checkpoints/part6"


def main() -> None:
    spark = get_spark_session("SahlPay-Part6-GraphFrames")
    spark.sparkContext.setCheckpointDir(CHECKPOINT_DIR)

    vertices_df = None
    edges_df = None
    pr_vertices_df = None
    cc_vertices_df = None
    try:
        print(f"Loading enriched Parquet dataset from {ENRICHED_INPUT_PATH} ...")
        enriched_df = spark.read.parquet(ENRICHED_INPUT_PATH)

        # 1. Build vertices (distinct union of payer_wallet and payee_id)
        payers_df = enriched_df.select(
            F.col("payer_wallet").alias("id"),
            F.lit("WALLET").alias("entity_type"),
            F.col("city"),
        )

        payee_city_col = (
            F.coalesce(F.col("merchant_city"), F.col("city"))
            if "merchant_city" in enriched_df.columns
            else F.col("city")
        )
        payees_df = enriched_df.select(
            F.col("payee_id").alias("id"),
            F.when(F.col("payee_id").startswith("M_"), F.lit("MERCHANT"))
            .otherwise(F.lit("WALLET"))
            .alias("entity_type"),
            payee_city_col.alias("city"),
        )

        vertices_df = (
            payers_df.unionByName(payees_df)
            .filter(F.col("id").isNotNull())
            .dropDuplicates(["id"])
            .cache()
        )

        # 2. Build edges
        edges_df = (
            enriched_df.select(
                F.col("payer_wallet").alias("src"),
                F.col("payee_id").alias("dst"),
                "tx_id",
                "type",
                "channel",
                "amount_mad",
                "event_time",
            )
            .filter(F.col("src").isNotNull() & F.col("dst").isNotNull())
            .cache()
        )

        g = GraphFrame(vertices_df, edges_df)

        print("\n=== Graph Summary ===")
        print(f"Total vertices : {g.vertices.count()}")
        print(f"Total edges    : {g.edges.count()}")

        # 3. In-Degrees & Out-Degrees
        print("\n=== Top 10 Nodes by In-Degree (Most Received Transactions) ===")
        (
            g.inDegrees.join(vertices_df, on="id", how="left")
            .select("id", "entity_type", "city", "inDegree")
            .orderBy(F.desc("inDegree"))
            .show(10, truncate=False)
        )

        print("\n=== Top 10 Nodes by Out-Degree (Top Senders) ===")
        (
            g.outDegrees.join(vertices_df, on="id", how="left")
            .select("id", "entity_type", "city", "outDegree")
            .orderBy(F.desc("outDegree"))
            .show(10, truncate=False)
        )

        # 4. PageRank
        print("\n=== Top 10 Most Influential Accounts (PageRank) ===")
        pr_result = g.pageRank(resetProbability=0.15, maxIter=10)
        pr_vertices_df = pr_result.vertices.select(
            "id", "entity_type", "city", "pagerank"
        ).cache()
        pr_vertices_df.orderBy(F.desc("pagerank")).show(10, truncate=False)

        # 5. Connected Components
        print("\n=== Connected Components (Communities) ===")
        cc_result = g.connectedComponents(algorithm="graphx")
        cc_vertices_df = cc_result.select(
            "id", "entity_type", "city", "component"
        ).cache()

        num_communities = cc_vertices_df.select("component").distinct().count()
        print(f"Total distinct communities : {num_communities}")
        print("Top 5 largest components:")
        (
            cc_vertices_df.groupBy("component")
            .count()
            .orderBy(F.desc("count"))
            .show(5, truncate=False)
        )

        # 6. Fraud Detection via Motif Finding (3-node P2P cycles)
        print("\n=== Motif Finding: Top 10 Circular 3-Node P2P Cycles ===")
        cycles_df = (
            g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
            .filter(
                (F.col("a.id") != F.col("b.id"))
                & (F.col("b.id") != F.col("c.id"))
                & (F.col("a.id") != F.col("c.id"))
                & (F.col("e1.type") == "P2P")
                & (F.col("e2.type") == "P2P")
                & (F.col("e3.type") == "P2P")
            )
            .select(
                F.col("a.id").alias("node_a"),
                F.col("b.id").alias("node_b"),
                F.col("c.id").alias("node_c"),
                F.col("e1.tx_id").alias("tx_ab"),
                F.col("e1.amount_mad").alias("amount_ab"),
                F.col("e2.tx_id").alias("tx_bc"),
                F.col("e2.amount_mad").alias("amount_bc"),
                F.col("e3.tx_id").alias("tx_ca"),
                F.col("e3.amount_mad").alias("amount_ca"),
            )
            .limit(10)
        )
        cycles_df.show(10, truncate=False)

        # 7. Save PageRank and Connected Components to MinIO Parquet
        print(f"\nSaving PageRank results to {PAGERANK_OUTPUT_PATH} ...")
        pr_vertices_df.write.mode("overwrite").parquet(PAGERANK_OUTPUT_PATH)

        print(f"Saving Connected Components results to {COMPONENTS_OUTPUT_PATH} ...")
        cc_vertices_df.write.mode("overwrite").parquet(COMPONENTS_OUTPUT_PATH)

        print("[SUCCESS] Part 6 completed: graph analytics saved to MinIO.")
    finally:
        for cached_df in (cc_vertices_df, pr_vertices_df, edges_df, vertices_df):
            if cached_df is not None:
                cached_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
