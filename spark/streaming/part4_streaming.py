"""Part 4 - Structured Streaming from Kafka.

Queries started from ONE driver (they run in parallel, each with its own checkpoint):
  q_console  : raw typed events -> console, append
  q_bronze   : raw Kafka records (value kept as the original JSON string) -> lake/bronze/transactions_raw (JSON)
  q_counts   : count per city & status -> console, COMPLETE mode (infinite table model)
  q_late     : windowed count (10 min) per city & status with 10-min watermark -> console, UPDATE mode;
               this is the query used to demonstrate the late-event behaviour via the progress log.

Usage: spark-submit part4_streaming.py [--starting latest|earliest] [--trigger-seconds 10] [--run-seconds 0]
"""
import argparse
import json
import os
import time

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from utils.storage import get_spark, lake
from utils.transformations import WATERMARK, parse_kafka_value, is_valid

KAFKA = os.environ.get("KAFKA_BOOTSTRAP_INTERNAL", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")


class ProgressLogger(StreamingQueryListener):
    """Prints watermark + state metrics for each micro-batch: this is the evidence for the late-event demo."""
    def onQueryStarted(self, event): pass
    def onQueryTerminated(self, event): pass
    def onQueryIdle(self, event): pass

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        if p.get("name") != "late_demo":
            return
        st = (p.get("stateOperators") or [{}])[0]
        print("[PROGRESS late_demo] batch=%s rows_in=%s eventTime=%s droppedByWatermark=%s stateRows=%s" % (
            p.get("batchId"), p.get("numInputRows"), p.get("eventTime"),
            st.get("numRowsDroppedByWatermark"), st.get("numRowsTotal")), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--starting", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--trigger-seconds", type=int, default=10)
    ap.add_argument("--run-seconds", type=int, default=0, help="0 = run until stopped")
    a = ap.parse_args()

    spark = get_spark("SahlPay-Part4-Streaming", shuffle_partitions=6)
    spark.streams.addListener(ProgressLogger())
    trig = {"processingTime": f"{a.trigger_seconds} seconds"}

    # 1. Source: Kafka. Each record is a row of the unbounded input table (key, value, topic, partition, offset, ...)
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC)
             .option("startingOffsets", a.starting)
             .option("failOnDataLoss", "false")
             .load())

    # 2. value -> typed columns (explicit schema from Part 3). Invalid JSON gives null rows -> filtered.
    events = is_valid(parse_kafka_value(kafka))

    # 3. Sink A: console (append)
    q_console = (events.writeStream.queryName("raw_console").outputMode("append").format("console")
                 .option("truncate", "false").option("numRows", 10).trigger(**trig).start())

    # 4. Sink B: Bronze JSON (raw payload preserved) with a dedicated checkpoint
    raw = kafka.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                       "topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp"))
    q_bronze = (raw.writeStream.queryName("bronze_raw").format("json").outputMode("append")
                .option("path", lake("bronze", "transactions_raw"))
                .option("checkpointLocation", lake("checkpoints", "part4_bronze"))
                .trigger(**trig).start())

    # 5. Count per city & status, COMPLETE mode: the whole result table is re-emitted at each micro-batch
    counts = events.groupBy("city", "status").count().orderBy("city", "status")
    q_counts = (counts.writeStream.queryName("counts_complete").outputMode("complete").format("console")
                .option("truncate", "false").option("numRows", 50).trigger(**trig).start())

    # 6. Watermarked windowed aggregation (UPDATE mode): the watermark = max(event_time seen) - 10 minutes.
    #    A window whose end < watermark is finalised, its state is dropped and later events for it are discarded.
    windowed = (events.withWatermark("event_time", WATERMARK)
                .groupBy(F.window("event_time", "10 minutes"), "city", "status").count())
    q_late = (windowed.writeStream.queryName("late_demo").outputMode("update").format("console")
              .option("truncate", "false").option("numRows", 20).trigger(**trig).start())

    print("Queries started:", [q.name for q in spark.streams.active])
    if a.run_seconds:
        time.sleep(a.run_seconds)
        for q in spark.streams.active:
            q.stop()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
