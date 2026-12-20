#!/bin/bash
# End-to-end helper. Batch parts (1-3) are fully automatic; streaming/recovery/graph steps are listed in README.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || cp .env.example .env
mkdir -p data results
docker compose up -d --build
docker compose wait kafka-init 2>/dev/null || sleep 20           # topic created
python3 -m pip install -q -r producer/requirements.txt 2>/dev/null || true
python3 producer/producer.py --mode file --n 50000 --out data/transactions_history.jsonl --truth-out data/ground_truth.json
docker compose run --rm minio-init                                # bucket + uploads
echo "waiting for 2 workers to register..."; sleep 15
scripts/spark_submit.sh spark/batch/part1_cluster_check.py
scripts/spark_submit.sh spark/batch/part2_rdd.py
scripts/spark_submit.sh spark/batch/part3_dataframe.py
echo "Batch milestone done. Next: see README sections 'Part 4', 'Part 5', 'Part 6'."
