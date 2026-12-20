#!/bin/sh
# Create bucket `lake`, the Bronze/Silver/Gold/checkpoints prefixes, upload the merchants reference and,
# if present, the 50k history file (data/transactions_history.jsonl). Idempotent: rerun after generating the file.
set -eu
until mc alias set local http://minio:9000 "${MINIO_ROOT_USER:-minioadmin}" "${MINIO_ROOT_PASSWORD:-minioadmin}" >/dev/null 2>&1; do
  echo "waiting for MinIO..."; sleep 2
done
mc mb --ignore-existing local/lake
for p in bronze/transactions_raw bronze/history bronze/reference silver gold checkpoints; do
  echo -n "" | mc pipe "local/lake/$p/.keep" >/dev/null
done
mc cp /producer/merchants.json local/lake/bronze/reference/merchants.json
if [ -f /data/transactions_history.jsonl ]; then
  mc cp /data/transactions_history.jsonl local/lake/bronze/history/transactions_history.jsonl
else
  echo "(no data/transactions_history.jsonl yet: generate it, then rerun 'docker compose run --rm minio-init')"
fi
mc ls --recursive local/lake/
