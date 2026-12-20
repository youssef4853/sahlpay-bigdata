"""Spark session factory + lake path helpers (MinIO via s3a, or a local folder for tests)."""
import os

SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
LAKE_ROOT = os.environ.get("LAKE_ROOT", "s3a://lake")  # set LAKE_ROOT=/tmp/lake for local runs


def lake(*parts):
    """lake('silver', 'transactions_clean') -> s3a://lake/silver/transactions_clean"""
    return "/".join([LAKE_ROOT.rstrip("/")] + [p.strip("/") for p in parts])


def merchants_path():
    return os.environ.get("MERCHANTS_PATH", lake("bronze", "reference", "merchants.json"))


def get_spark(app_name, master=None, delta=False, extra_conf=None, shuffle_partitions=None):
    """Build a SparkSession.

    master: explicit master; else $SPARK_MASTER_URL; LOCAL_MODE=1 forces local[2] (unit tests / no cluster).
    The Kafka / Delta / hadoop-aws / GraphFrames jars are baked into the Docker image ($SPARK_HOME/jars),
    so no --packages download is needed at run time.
    """
    from pyspark.sql import SparkSession
    b = SparkSession.builder.appName(app_name)
    if os.environ.get("LOCAL_MODE") == "1":
        b = b.master("local[2]")
    else:
        b = b.master(master or SPARK_MASTER)
        # client mode: executors must be able to reach the driver container
        b = b.config("spark.driver.host", os.environ.get("DRIVER_HOST", "spark-master"))
        b = b.config("spark.driver.bindAddress", "0.0.0.0")
        b = b.config("spark.driver.port", os.environ.get("SPARK_DRIVER_PORT", "7078"))
        b = b.config("spark.blockManager.port", os.environ.get("SPARK_BLOCKMANAGER_PORT", "7079"))
        b = b.config("spark.executor.memory", os.environ.get("SPARK_EXECUTOR_MEMORY", "768m"))
        b = b.config("spark.cores.max", os.environ.get("SPARK_CORES_MAX", "4"))
    b = (b.config("spark.sql.session.timeZone", "UTC")
          .config("spark.sql.shuffle.partitions", str(shuffle_partitions or os.environ.get("SHUFFLE_PARTITIONS", "8"))))
    if LAKE_ROOT.startswith("s3a://"):
        b = (b.config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
              .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin"))
              .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"))
              .config("spark.hadoop.fs.s3a.path.style.access", "true")
              .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
              .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    if delta:
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    for k, v in (extra_conf or {}).items():
        b = b.config(k, v)
    return b.getOrCreate()


def print_cluster_info(spark):
    sc = spark.sparkContext
    print("Spark version        :", spark.version)
    print("Master URL           :", sc.master)
    print("Application name     :", sc.appName)
    print("defaultParallelism   :", sc.defaultParallelism)
    print("Spark UI             :", sc.uiWebUrl)
