#!/bin/bash
# Generate spark-defaults.conf from environment variables (MinIO credentials, Delta, resources), then exec the command.
set -e
CONF_DIR="$(readlink -f /opt/spark/conf)"   # may be a symlink to a folder that does not exist yet
mkdir -p "$CONF_DIR"
cat > "$CONF_DIR/spark-defaults.conf" <<CONF
spark.hadoop.fs.s3a.endpoint                 ${MINIO_ENDPOINT:-http://minio:9000}
spark.hadoop.fs.s3a.access.key               ${MINIO_ROOT_USER:-minioadmin}
spark.hadoop.fs.s3a.secret.key               ${MINIO_ROOT_PASSWORD:-minioadmin}
spark.hadoop.fs.s3a.path.style.access        true
spark.hadoop.fs.s3a.connection.ssl.enabled   false
spark.hadoop.fs.s3a.impl                     org.apache.hadoop.fs.s3a.S3AFileSystem
spark.sql.extensions                         io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog              org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.sql.session.timeZone                   UTC
spark.driver.host                            ${DRIVER_HOST:-spark-master}
spark.driver.bindAddress                     0.0.0.0
spark.driver.port                            7078
spark.blockManager.port                      7079
spark.executor.memory                        ${SPARK_EXECUTOR_MEMORY:-768m}
spark.cores.max                              ${SPARK_CORES_MAX:-2}
spark.eventLog.enabled                       false
CONF
exec "$@"
