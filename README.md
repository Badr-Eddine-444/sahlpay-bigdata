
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

---

**Projet académique : Écosystème Big Data 2 – EMSI, 5ème année**
**Projet : SahlPay – Real-Time Fraud Analytics**
