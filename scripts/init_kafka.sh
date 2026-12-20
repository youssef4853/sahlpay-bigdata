#!/bin/bash
# Create the `transactions` topic with exactly 3 partitions (idempotent) and print its description.
set -euo pipefail
BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
KT=/opt/kafka/bin/kafka-topics.sh
$KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1
$KT --bootstrap-server "$BOOTSTRAP" --describe --topic transactions
parts=$($KT --bootstrap-server "$BOOTSTRAP" --describe --topic transactions | grep -c "Partition: ")
[ "$parts" -eq 3 ] || { echo "ERROR: topic has $parts partitions, expected 3 (delete the topic and rerun)"; exit 1; }
echo "OK: topic transactions has 3 partitions"
