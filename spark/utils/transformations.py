"""Reusable, unit-testable transformations shared by batch and streaming jobs."""
import os
import time
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType

from utils.schemas import (JSON_READ_OPTIONS, MERCHANT_SCHEMA, TRANSACTION_SCHEMA,
                           VALID_CHANNELS, VALID_STATUSES, VALID_TYPES)

WATERMARK = os.environ.get("WATERMARK_DELAY", "10 minutes")


# ----------------------------------------------------------------- amount_band
def amount_band_py(amount_mad):
    """micro: < 50 | standard: 50..2000 (inclusive) | eleve: > 2000"""
    if amount_mad is None:
        return None
    if amount_mad < 50:
        return "micro"
    if amount_mad <= 2000:
        return "standard"
    return "eleve"


amount_band_udf = F.udf(amount_band_py, StringType())  # Python UDF: serialises every row JVM <-> Python


def amount_band_col(col="amount_mad"):
    """Native Catalyst expression - runs inside the JVM, visible to the optimiser, supports codegen."""
    c = F.col(col) if isinstance(col, str) else col
    return (F.when(c.isNull(), F.lit(None).cast("string"))
             .when(c < 50, "micro")
             .when(c <= 2000, "standard")
             .otherwise("eleve"))


# ----------------------------------------------------------------- readers
def read_transactions_json(spark, path):
    return spark.read.schema(TRANSACTION_SCHEMA).options(**JSON_READ_OPTIONS).json(path)


def read_merchants(spark, path):
    # merchants.json is a pretty-printed JSON array -> multiLine
    return spark.read.schema(MERCHANT_SCHEMA).option("multiLine", "true").json(path)


def parse_kafka_value(kafka_df: DataFrame) -> DataFrame:
    """Kafka value (bytes) -> typed columns with from_json + explicit schema.
    Invalid JSON yields an all-null row, removed afterwards by `is_valid`."""
    return (kafka_df.select(F.col("value").cast("string").alias("raw"))
            .select(F.from_json("raw", TRANSACTION_SCHEMA, JSON_READ_OPTIONS).alias("e"))
            .select("e.*"))


# ----------------------------------------------------------------- cleaning / enrichment
def is_valid(df: DataFrame) -> DataFrame:
    """Keep only well-formed events (non-null keys, positive amount, known enums, payee consistent with type)."""
    return df.filter(
        F.col("tx_id").isNotNull() & F.col("payer_wallet").isNotNull() & F.col("payee_id").isNotNull()
        & F.col("event_time").isNotNull() & F.col("city").isNotNull()
        & (F.col("amount_mad") > 0)
        & F.col("status").isin(VALID_STATUSES) & F.col("type").isin(VALID_TYPES)
        & F.col("channel").isin(VALID_CHANNELS)
        & (((F.col("type") == "P2M") & F.col("payee_id").startswith("M-"))
           | ((F.col("type") == "P2P") & F.col("payee_id").startswith("W-"))))


def dedup(df: DataFrame, mode=None) -> DataFrame:
    """Drop duplicates on (tx_id, status).

    literal          : dropDuplicates(["tx_id","status"]) - what the assignment asks for. Because event_time is
                       not part of the key, Spark cannot use the watermark to expire the state: it grows with the
                       number of distinct (tx_id,status) pairs.
    within_watermark : dropDuplicatesWithinWatermark(["tx_id","status"]) (Spark >= 3.5) - same key, state purged
                       once the watermark passes. Recommended for long-running production jobs.
    """
    mode = mode or os.environ.get("DEDUP_MODE", "literal")
    if mode == "within_watermark":
        return df.dropDuplicatesWithinWatermark(["tx_id", "status"])
    return df.dropDuplicates(["tx_id", "status"])


def enrich(df: DataFrame, merchants: DataFrame) -> DataFrame:
    """(Stream-static) LEFT join with the merchants reference + amount_band + date.

    Only P2M rows can match (payee_id is a merchant id). P2P rows keep NULL merchant columns because their
    payee is a wallet; LEFT OUTER guarantees they are never dropped by the join."""
    m = F.broadcast(merchants.select(
        F.col("merchant_id"), F.col("name").alias("merchant_name"),
        F.col("city").alias("merchant_city"), F.col("category").alias("merchant_category")))
    cond = (df["type"] == "P2M") & (df["payee_id"] == m["merchant_id"])
    return (df.join(m, cond, "left").drop("merchant_id")
              .withColumn("amount_band", amount_band_col("amount_mad"))
              .withColumn("date", F.to_date("event_time")))


# ----------------------------------------------------------------- batch aggregations
def total_by_city(df: DataFrame) -> DataFrame:
    return (df.filter(F.col("status") == "COMPLETED").groupBy("city")
              .agg(F.round(F.sum("amount_mad"), 2).alias("total_amount"),
                   F.count("*").alias("nb_tx"),
                   F.round(F.avg("amount_mad"), 2).alias("avg_amount"))
              .orderBy("city"))


def collected_by_category_city(df_enriched: DataFrame) -> DataFrame:
    return (df_enriched.filter((F.col("type") == "P2M") & (F.col("status") == "COMPLETED")
                               & F.col("merchant_category").isNotNull())
            .groupBy("merchant_category", "city")
            .agg(F.round(F.sum("amount_mad"), 2).alias("collected_amount"), F.count("*").alias("nb_payments"))
            .orderBy("merchant_category", "city"))


# ----------------------------------------------------------------- streaming windows (Part 5)
def _wm(df, delay):
    """Apply a watermark only if asked: Spark forbids redefining a watermark that is already on the stream."""
    return df.withWatermark("event_time", delay) if delay else df


def tumbling_kpis(df: DataFrame, delay=None) -> DataFrame:
    """10-minute tumbling window per city. `df` must already carry a watermark (or pass delay=).
    tx_initiated = transactions started (exactly one INITIATED event per tx).
    Amounts are summed on COMPLETED events only, so a tx is never counted once per lifecycle step."""
    return (_wm(df, delay)
            .groupBy(F.window("event_time", "10 minutes").alias("window"), "city")
            .agg(F.sum(F.when(F.col("status") == "INITIATED", 1).otherwise(0)).alias("tx_initiated"),
                 F.sum(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("tx_completed"),
                 F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("tx_rejected"),
                 F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad")).otherwise(0.0)), 2)
                 .alias("total_amount_completed"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "city", "tx_initiated", "tx_completed", "tx_rejected", "total_amount_completed"))


def sliding_rejection(df: DataFrame, delay=None) -> DataFrame:
    """10-minute window sliding every 5 minutes.
    rejection_rate = REJECTED / (COMPLETED + REJECTED): each transaction ends in exactly one of these two
    terminal states, so the denominator is the number of finalised transactions in the window."""
    return (_wm(df, delay)
            .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("window"), "city")
            .agg(F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected"),
                 F.sum(F.when(F.col("status").isin("COMPLETED", "REJECTED"), 1).otherwise(0)).alias("terminal_tx"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "city", "rejected", "terminal_tx",
                    F.round(F.col("rejected") / F.col("terminal_tx"), 4).alias("rejection_rate")))


def device_sessions(df: DataFrame, delay=None, gap="5 minutes") -> DataFrame:
    """Session window (inactivity gap) per device: duration and number of events per session."""
    return (_wm(df, delay)
            .groupBy("device_id", F.session_window("event_time", gap).alias("session"))
            .agg(F.count("*").alias("nb_events"),
                 F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"))
            .select("device_id", F.col("session.start").alias("session_start"),
                    F.col("session.end").alias("session_end"), "nb_events",
                    (F.col("last_event").cast("long") - F.col("first_event").cast("long")).alias("session_duration_s")))


def timed(fn, *a, **k):
    t0 = time.perf_counter()
    r = fn(*a, **k)
    return r, time.perf_counter() - t0
