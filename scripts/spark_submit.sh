#!/bin/bash
# Run a PySpark script on the cluster: scripts/spark_submit.sh spark/batch/part2_rdd.py [args...]
# The script path is relative to the repository root (mounted at /opt/sahlpay in the containers).
set -euo pipefail
cd "$(dirname "$0")/.."
SCRIPT="$1"; shift
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --driver-memory "${DRIVER_MEMORY:-768m}" \
  "/opt/sahlpay/$SCRIPT" "$@"
