
# SahlPay BigData – Real-Time Fraud Analytics

## 1. Architecture du cluster

Le projet SahlPay repose sur une architecture Big Data distribuée permettant l'ingestion, le traitement et le stockage des transactions financières afin de faciliter la détection des fraudes.

Notre infrastructure Docker comprend :

- **Apache Kafka 3.7.1 (KRaft)** : ingestion et transport des transactions en temps réel.
- **Apache Spark 3.5.1** : traitement distribué des données avec un cluster composé d'un Master et de deux Workers.
- **MinIO** : stockage objet compatible avec l'API S3 pour notre Data Lake.
- **JupyterLab** : environnement de développement Python et PySpark.
- **Delta Lake** : gestion des données transactionnelles et des différentes couches du Data Lake.
- **GraphFrames / GraphX** : analyse des relations entre les comptes et détection des comportements suspects.

### Architecture générale

```text
Producer Python
      |
      v
Apache Kafka (Topic: transactions)
      |
      v
Apache Spark 3.5.1
  |           |
Master     Workers (2)
      |
      v
MinIO (Data Lake)
      |
  Bronze / Silver / Gold
      |
      v
Analyse et détection de fraude
```

## 2. Versions et dépendances Maven

### Environnement technique

| Technologie | Version |
|---|---|
| Apache Kafka | 3.7.1 |
| Apache Spark | 3.5.1 |
| Scala | 2.12 |
| Delta Lake | 3.2.0 |
| Hadoop AWS | 3.3.4 |
| JupyterLab | Docker |
| MinIO | S3 Compatible |

### Dépendances Maven

Les dépendances utilisées dans le projet sont :

- Spark SQL Kafka :
  `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`

- Delta Lake :
  `io.delta:delta-spark_2.12:3.2.0`

- Hadoop AWS :
  `org.apache.hadoop:hadoop-aws:3.3.4`

- AWS SDK :
  `com.amazonaws:aws-java-sdk-bundle:1.12.262`

- GraphFrames :
  `graphframes:graphframes:0.8.3-spark3.5-s_2.12`

## 3. Commandes de démarrage

### Construction de l'image Spark

```bash
docker compose build spark-master
```

### Démarrage du cluster

```bash
docker compose up -d --build
```

### Vérification des conteneurs

```bash
docker compose ps
```

### Initialisation de MinIO

```bash
docker exec sahlpay-mc mc alias set local http://minio:9000 minioadmin minioadmin123

docker exec sahlpay-mc mc mb --ignore-existing local/lake
```

### Création du Topic Kafka

```bash
docker exec sahlpay-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
```

## 4. Accès aux interfaces Web

| Service | Adresse |
|---|---|
| Spark Master UI | http://localhost:8080 |
| MinIO Console | http://localhost:9001 |
| JupyterLab | http://localhost:8888 |

### Identifiants MinIO

- Username : `minioadmin`
- Password : `minioadmin123`

### Vérification du cluster Spark

Le cluster doit afficher :

- 1 Spark Master actif.
- 2 Spark Workers actifs.
- 4 cœurs disponibles.
- 4 GiB de mémoire totale.

## 5. Partie 4 – Structured Streaming (Kafka → Bronze)

Le producteur publie des transactions JSON dans le topic Kafka `transactions`.
Le job Spark Structured Streaming (Spark 3.5.1) lit ce topic à partir des
offsets `latest`, désérialise `value` avec `TRANSACTIONS_SCHEMA`, puis écrit
chaque micro-batch en Parquet dans `s3a://lake/bronze/transactions/`. Les
fichiers sont partitionnés par `ingestion_date`; le chemin est résolu via la
configuration S3A/MinIO du module Spark partagé.

Le schéma Bronze contient les 10 champs métier (`tx_id`, `type`,
`payer_wallet`, `payee_id`, `device_id`, `city`, `channel`, `status`,
`amount_mad`, `event_time`), les métadonnées Kafka (`topic`, `partition`,
`offset`, `kafka_timestamp`), et les colonnes d'ingestion `ingestion_time` et
`ingestion_date`. `kafka_timestamp` conserve l'horodatage associé au message
par Kafka; `ingestion_time` correspond à son traitement par Spark.

Le checkpoint est stocké dans
`s3a://lake/checkpoints/bronze_transactions/`. Il conserve l'état du
traitement, notamment les offsets consommés et les commits des micro-batches,
afin de reprendre le flux de façon cohérente après un redémarrage. Ne supprimez
pas ce checkpoint pour relancer le même flux si vous souhaitez préserver sa
progression.

### Lancement et vérifications

Démarrer le pipeline dans un premier terminal :

```bash
docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/src/part4_streaming_bronze.py
```

Dans un second terminal, publier un lot fini de transactions :

```bash
python producer/producer.py --rate 25 --max-events 1000
```

Sous Windows, si `python` pointe vers Python 3.14, utilisez Python 3.11 avec
les dépendances du producteur :

```powershell
py -3.11 -m pip install -r producer\requirements.txt
py -3.11 producer\producer.py --rate 25 --max-events 1000
```

Vérifier la présence des Parquet partitionnés et du checkpoint :

```bash
docker exec sahlpay-mc mc ls --recursive local/lake/bronze/transactions/
docker exec sahlpay-mc mc ls --recursive local/lake/checkpoints/bronze_transactions/
```

Dans l'interface Spark, comparer les courbes **Input Rate** (messages Kafka
ingérés par seconde) et **Processing Rate** (messages traités par seconde).
Un Input Rate durablement supérieur au Processing Rate indique que le retard
de traitement peut augmenter; un Processing Rate supérieur permet de résorber
un retard existant. En l'absence de nouveaux messages, les taux retombent à
zéro. Ces courbes décrivent les micro-batches et leur évolution, pas le débit
de stockage Parquet seul.

Après une exécution réelle, enregistrer une capture de l'interface Spark sous
`report/figures/partie_4_streaming_ui.png`. Le dépôt ne contient pas encore
cette capture; elle doit être prise dans l'interface d'une exécution réelle.

---

**Projet académique : Écosystème Big Data 2 – EMSI, 5ème année**
**Projet : SahlPay – Real-Time Fraud Analytics**
