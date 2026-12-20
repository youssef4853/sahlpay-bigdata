"""Part 5 - production Spark-Kafka pipeline (Bronze -> Silver -> Gold + window KPIs).

  Kafka -> parse -> validate -> watermark + dropDuplicates(tx_id,status) -> enrich (stream-static join, amount_band)
        -> Silver  : Parquet lake/silver/transactions_clean   (partitioned by city, date)   [append]
        -> Gold    : Delta   lake/gold/kpi_city_10min         (tumbling 10 min KPIs)        [foreachBatch MERGE]
        -> extras  : sliding-window rejection rate + device sessions (Parquet under lake/gold/)

Exactly-once notes (see README / report): replayable Kafka source + checkpointed offsets + sinks that are
idempotent (file sink commit log; Delta MERGE keyed on window_start+city). The console sink is not.

Usage:
  spark-submit part5_pipeline.py [--starting earliest|latest] [--trigger-seconds 10] [--run-seconds N] [--dedup literal|within_watermark]
"""
import argparse
import os
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from utils.storage import get_spark, lake, merchants_path
from utils.transformations import (WATERMARK, dedup, device_sessions, enrich, is_valid, parse_kafka_value,
                                   read_merchants, sliding_rejection, tumbling_kpis)

KAFKA = os.environ.get("KAFKA_BOOTSTRAP_INTERNAL", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")
GOLD_PATH = lake("gold", "kpi_city_10min")


def upsert_gold(batch_df, batch_id):
    """foreachBatch: idempotent Delta MERGE keyed on (window_start, city).

    The aggregation runs in APPEND mode: each window is emitted exactly once with its FINAL value. If a batch is
    replayed after a failure, MERGE finds the same (window_start, city) key and rewrites the identical row,
    so a replay can neither duplicate nor lose a window."""
    spark = batch_df.sparkSession
    if batch_df.rdd.isEmpty():
        return
    if not DeltaTable.isDeltaTable(spark, GOLD_PATH):
        batch_df.limit(0).write.format("delta").mode("append").save(GOLD_PATH)
    (DeltaTable.forPath(spark, GOLD_PATH).alias("t")
     .merge(batch_df.alias("s"), "t.window_start = s.window_start AND t.city = s.city")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--starting", default="earliest", choices=["earliest", "latest"],
                    help="only used on the FIRST start; afterwards the checkpoint decides")
    ap.add_argument("--trigger-seconds", type=int, default=10)
    ap.add_argument("--run-seconds", type=int, default=0)
    ap.add_argument("--dedup", default=os.environ.get("DEDUP_MODE", "literal"), choices=["literal", "within_watermark"])
    ap.add_argument("--max-offsets-per-trigger", type=int, default=0, help="rate limit per micro-batch (0 = unlimited)")
    ap.add_argument("--checkpoint-suffix", default="v1", help="change to start a fresh pipeline")
    a = ap.parse_args()

    spark = get_spark("SahlPay-Part5-Pipeline", delta=True, shuffle_partitions=6)
    trig = {"processingTime": f"{a.trigger_seconds} seconds"}
    ck = lambda name: lake("checkpoints", f"part5_{name}_{a.checkpoint_suffix}")

    rd = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC)
          .option("startingOffsets", a.starting).option("failOnDataLoss", "false")
          .option("kafka.group.id", "sahlpay-spark-part5"))   # only used for committing/inspection; Spark itself tracks offsets in the checkpoint
    if a.max_offsets_per_trigger:
        rd = rd.option("maxOffsetsPerTrigger", a.max_offsets_per_trigger)
    kafka = rd.load()

    merchants = read_merchants(spark, merchants_path())          # static DataFrame (300 rows -> broadcast)
    typed = is_valid(parse_kafka_value(kafka))                   # A. cleaning
    # watermark BEFORE dropDuplicates: required for any bounded-state streaming dedup
    deduped = dedup(typed.withWatermark("event_time", WATERMARK), mode=a.dedup)
    clean = enrich(deduped, merchants)                           # B. stream-static join + amount_band + date

    # C. Silver: Parquet partitioned by city and date
    q_silver = (clean.writeStream.queryName("silver_clean").format("parquet").outputMode("append")
                .option("path", lake("silver", "transactions_clean"))
                .option("checkpointLocation", ck("silver")).partitionBy("city", "date").trigger(**trig).start())

    # D1. tumbling 10 min -> E. Gold Delta.
    # APPEND mode: Spark only supports several chained stateful operators (dedup -> window aggregation) in append
    # mode, so a window is emitted once, when the watermark passes its end (window end + 10 min, event time).
    # The sink is an idempotent MERGE keyed on (window_start, city).
    tumbling = tumbling_kpis(deduped.select("event_time", "city", "status", "amount_mad"))
    q_gold = (tumbling.writeStream.queryName("gold_kpi").outputMode("append").foreachBatch(upsert_gold)
              .option("checkpointLocation", ck("gold")).trigger(**trig).start())

    # D2. sliding 10 min / 5 min rejection rate (append: written once the window is closed by the watermark)
    q_slide = (sliding_rejection(deduped.select("event_time", "city", "status")).writeStream
               .queryName("rejection_sliding").format("parquet").outputMode("append")
               .option("path", lake("gold", "rejection_rate_sliding"))
               .option("checkpointLocation", ck("sliding")).trigger(**trig).start())

    # D3. session windows per device (gap 5 min)
    q_sess = (device_sessions(deduped.select("event_time", "device_id")).writeStream
              .queryName("device_sessions").format("parquet").outputMode("append")
              .option("path", lake("gold", "device_sessions"))
              .option("checkpointLocation", ck("sessions")).trigger(**trig).start())

    print("Started:", [q.name for q in spark.streams.active])
    if a.run_seconds:
        time.sleep(a.run_seconds)
        for q in spark.streams.active:
            q.stop()
        print("Queries stopped cleanly (checkpoints kept).")
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
