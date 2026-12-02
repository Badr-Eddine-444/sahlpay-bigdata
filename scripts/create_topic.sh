#!/bin/sh
set -e

/opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
