import json
import time

from common.spark_session import get_spark_session


INPUT_PATH = "s3a://lake/raw/transactions_batch.json"


def parse_transaction(line):
    """Convertit une ligne JSON en dictionnaire."""
    try:
        transaction = json.loads(line)

        # Vérification minimale des champs nécessaires
        required_fields = [
            "tx_id", "type", "payer_wallet", "payee_id",
            "device_id", "city", "channel", "status",
            "amount_mad", "event_time"
        ]

        if not all(field in transaction for field in required_fields):
            return None

        return transaction

    except (json.JSONDecodeError, TypeError):
        return None


def main():
    spark = get_spark_session("SahlPay-Part2-RDD")
    sc = spark.sparkContext

    try:
        print("\n========== PARTIE 2 : SPARK RDD ==========")

        # 1. Lecture des données depuis MinIO
        raw_rdd = sc.textFile(INPUT_PATH)

        print("Nombre de partitions :", raw_rdd.getNumPartitions())

        # 2. Parsing et nettoyage
        parsed_rdd = raw_rdd.map(parse_transaction).filter(
            lambda transaction: transaction is not None
        )

        clean_rdd = parsed_rdd.filter(
            lambda transaction:
                transaction["status"] == "COMPLETED"
                and transaction["amount_mad"] is not None
                and transaction["amount_mad"] > 0
        ).persist()

        total_clean = clean_rdd.count()
        print("\nTransactions valides :", total_clean)

        # 3. KPI 1 : Volume et nombre de transactions par ville
        city_stats = (
            clean_rdd
            .map(lambda tx: (
                tx["city"],
                (tx["amount_mad"], 1)
            ))
            .reduceByKey(
                lambda a, b: (a[0] + b[0], a[1] + b[1])
            )
            .sortBy(lambda item: item[1][0], ascending=False)
        )

        print("\n--- KPI 1 : Volume par ville ---")
        for city, (volume, count) in city_stats.collect():
            print(
                f"{city}: {volume:.2f} MAD | "
                f"{count} transactions"
            )

        # 4. KPI 2 : Montant moyen par canal
        channel_stats = (
            clean_rdd
            .map(lambda tx: (
                tx["channel"],
                (tx["amount_mad"], 1)
            ))
            .reduceByKey(
                lambda a, b: (a[0] + b[0], a[1] + b[1])
            )
            .mapValues(lambda value: value[0] / value[1])
        )

        print("\n--- KPI 2 : Montant moyen par canal ---")
        for channel, average in channel_stats.collect():
            print(f"{channel}: {average:.2f} MAD")

        # 5. KPI 3 : Top 10 commerçants par volume reçu
        merchant_stats = (
            clean_rdd
            .filter(lambda tx: tx["type"] == "P2M")
            .map(lambda tx: (
                tx["payee_id"],
                tx["amount_mad"]
            ))
            .reduceByKey(lambda a, b: a + b)
            .sortBy(lambda item: item[1], ascending=False)
            .take(10)
        )

        print("\n--- KPI 3 : Top 10 commerçants ---")
        for merchant_id, volume in merchant_stats:
            print(f"{merchant_id}: {volume:.2f} MAD")

        # 6. Benchmark groupByKey vs reduceByKey
        print("\n--- Benchmark groupByKey vs reduceByKey ---")

        city_amounts = clean_rdd.map(
            lambda tx: (tx["city"], tx["amount_mad"])
        )

        start = time.perf_counter()
        group_result = city_amounts.groupByKey().mapValues(
            lambda amounts: sum(amounts)
        ).collect()
        group_time = (time.perf_counter() - start) * 1000

        start = time.perf_counter()
        reduce_result = city_amounts.reduceByKey(
            lambda a, b: a + b
        ).collect()
        reduce_time = (time.perf_counter() - start) * 1000

        print(f"groupByKey : {group_time:.2f} ms")
        print(f"reduceByKey : {reduce_time:.2f} ms")

        print("\nBenchmark terminé.")
        print("Résultat groupByKey :", group_result)
        print("Résultat reduceByKey :", reduce_result)

        clean_rdd.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
