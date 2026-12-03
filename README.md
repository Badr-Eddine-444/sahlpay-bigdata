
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

## 6. Synthèse des pipelines Batch, ML et Graphes (Parties 1, 2, 3, 5 et 6)

### Scripts Spark dans `src/`

| Script | Rôle | Commande d'exécution |
|---|---|---|
| `src/part1_cluster.py` | Validation du cluster Spark Standalone et test lecture/écriture Parquet sur MinIO (`s3a://lake/test_part1`) | `docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/src/part1_cluster.py` |
| `src/part2_rdd.py` | Traitement bas niveau via RDD, calcul des KPIs métier et benchmark `groupByKey` vs `reduceByKey` | `docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/src/part2_rdd.py` |
| `src/part3_sql.py` | Nettoyage, déduplication, Broadcast Join, Spark SQL, Window Functions et export Parquet partitionné | `docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/src/part3_sql.py` |
| `src/part4_streaming_bronze.py` | Ingestion Kafka Structured Streaming vers la couche Bronze Parquet (`s3a://lake/bronze/transactions/`) | `docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/src/part4_streaming_bronze.py` |
| `src/part5_ml.py` | Feature engineering par wallet et entraînement du pipeline Random Forest (Spark MLlib) | `docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/src/part5_ml.py` |
| `src/part6_graph.py` | Analyse topologique (degrés, PageRank, composantes connexes) et détection de cycles P2P via GraphFrames | `docker exec -it sahlpay-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/src/part6_graph.py` |

### Résultats clés par partie

- **Partie 1 (Cluster & Stockage MinIO) :** validation de la connectivité entre `spark-master`, les deux workers (`spark-worker-1`, `spark-worker-2`) et MinIO via le connecteur S3A avec écriture et relecture Parquet dans `s3a://lake/test_part1`.
- **Partie 2 (RDD) :** benchmark `groupByKey` (`485,77 ms`) vs `reduceByKey` (`522,57 ms`) et validation des KPIs métier par ville et canal (Agadir en tête avec `21 171 837,39 MAD`).
- **Partie 3 (Spark SQL) :** déduplication et filtrage (`50 000` transactions brutes -> `16 432` transactions valides), optimisation Catalyst (`BroadcastHashJoin` + Predicate Pushdown), calculs analytiques par Window Functions (`dense_rank` pour le Top 3 des commerçants P2M par ville, `lag` pour la vélocité par wallet) et export Parquet partitionné par `city` dans `s3a://lake/part3_enriched/`.
- **Partie 5 (MLlib) :** pipeline `StringIndexer` -> `OneHotEncoder` -> `VectorAssembler` -> `StandardScaler` -> `RandomForestClassifier` (`AUC-ROC = 1.0000`, `Accuracy = 0.9982`, `F1 = 0.9982`), modèle sauvegardé dans `s3a://lake/models/fraud_rf_pipeline` et prédictions exportées dans `s3a://lake/part5_predictions/`.
- **Partie 6 (GraphFrames) :** graphe transactionnel de `5 284` sommets et `16 432` arêtes, calcul du PageRank (commerçant `M_0109` en tête avec un score de `7,40`), détection d'`1` composante connexe unique regroupant les `5 284` nœuds (algorithme GraphX avec checkpoint S3A `s3a://lake/checkpoints/part6`) et recherche de motifs circulaires P2P à 3 nœuds.

## 7. Structure du dépôt

```text
SahlPay/
├── docker/
│   ├── jupyter/Dockerfile          # Image JupyterLab basée sur sahlpay-spark:3.5.1
│   └── spark/Dockerfile            # Image Spark 3.5.1 avec JARs Kafka, Delta, S3A, GraphFrames
├── docker-compose.yml              # Orchestration Kafka, Spark Master/Workers, MinIO, mc, Jupyter
├── data/                           # Jeux de données bruts (merchants.json, transactions_batch.json)
├── producer/
│   ├── generate_data.py            # Générateur de données synthétiques batch
│   ├── producer.py                 # Producteur Kafka temps réel vers le topic transactions
│   └── requirements.txt            # Dépendances Python du producteur
├── scripts/
│   ├── create_topic.sh             # Création du topic Kafka transactions
│   ├── init_minio.sh               # Initialisation du bucket MinIO (lake)
│   └── submit_job.sh               # Utilitaire de soumission spark-submit
├── src/
│   ├── common/
│   │   ├── __init__.py
│   │   ├── schemas.py              # Schémas explicites TRANSACTIONS_SCHEMA et MERCHANTS_SCHEMA
│   │   └── spark_session.py        # Factory get_spark_session (Delta Lake + MinIO S3A)
│   ├── part1_cluster.py            # Partie 1 : validation cluster Spark & MinIO
│   ├── part2_rdd.py                # Partie 2 : RDD & benchmark groupByKey vs reduceByKey
│   ├── part3_sql.py                # Partie 3 : Spark SQL, Broadcast Join & Window Functions
│   ├── part4_streaming_bronze.py   # Partie 4 : Structured Streaming Kafka -> Bronze
│   ├── part5_ml.py                 # Partie 5 : pipeline MLlib Random Forest
│   └── part6_graph.py              # Partie 6 : GraphFrames (degrés, PageRank, motifs P2P)
├── report/
│   ├── figures/                    # Captures UI Spark, MinIO et résultats (Parties 1 à 6)
│   └── rapport_sahlpay.tex         # Rapport LaTeX du projet SahlPay
└── README.md
```

---

**Projet académique : Écosystème Big Data 2 – EMSI, 5ème année**
**Projet : SahlPay – Real-Time Fraud Analytics**
