#!/bin/bash
# Part 5 F - stop / 2 minutes of production / restart from the same checkpoint. Run from the repo root.
# Every number printed comes from real queries; nothing is simulated. Save the console output as evidence.
set -euo pipefail
cd "$(dirname "$0")/.."
SUBMIT=scripts/spark_submit.sh
echo "### 1. producer on (20 ev/s) + pipeline run #1 (180 s, then clean stop; checkpoint kept)"
docker compose --profile producer up -d producer
$SUBMIT spark/streaming/part5_pipeline.py --run-seconds 180 --starting earliest
echo "### 2. state AFTER stop (before restart)"
$SUBMIT spark/streaming/part5_verify.py --label after_stop --history
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic transactions
echo "### 3. producer keeps running for 2 minutes while the pipeline is DOWN"
sleep 120
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic transactions
echo "### 4. restart with the SAME checkpoint (--starting is ignored: the checkpoint decides)"
$SUBMIT spark/streaming/part5_pipeline.py --run-seconds 180 --starting earliest
echo "### 5. state AFTER restart + checkpoint offsets"
$SUBMIT spark/streaming/part5_verify.py --label after_restart --history
docker compose run --rm --entrypoint mc minio-init ls local/lake/checkpoints/part5_silver_v1/offsets/ || true
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups || true
echo "Mirror the checkpoint offsets into a consumer group to compare with kafka-consumer-groups.sh: see scripts/mirror_offsets.py"
docker compose --profile producer stop producer
