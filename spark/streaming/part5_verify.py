"""Part 5 evidence helper: counts + DESCRIBE HISTORY + checkpoint offsets. Run BEFORE stop, AFTER stop and AFTER restart.
  spark-submit part5_verify.py --label before_stop"""
import argparse
from pyspark.sql import functions as F
from utils.storage import get_spark, lake
from utils.evidence import save_result

ap = argparse.ArgumentParser(); ap.add_argument("--label", default="check"); ap.add_argument("--history", action="store_true")
ap.add_argument("--checkpoint-suffix", default="v1"); a = ap.parse_args()
spark = get_spark("SahlPay-Part5-Verify", delta=True)
silver = spark.read.parquet(lake("silver", "transactions_clean"))
n_rows = silver.count()
n_distinct = silver.select("tx_id", "status").distinct().count()
bronze_rows = spark.read.json(lake("bronze", "transactions_raw")).count() if a.label.startswith("bronze") else None
gold = spark.read.format("delta").load(lake("gold", "kpi_city_10min"))
tot = gold.agg(F.sum("tx_initiated").alias("initiated"), F.sum("tx_completed").alias("completed"),
               F.sum("tx_rejected").alias("rejected"), F.count("*").alias("windows")).collect()[0].asDict()
print(f"[{a.label}] silver_rows={n_rows} silver_distinct(tx_id,status)={n_distinct} duplicates={n_rows - n_distinct}")
print(f"[{a.label}] gold totals: {tot}")
if a.history:
    spark.sql(f"DESCRIBE HISTORY delta.`{lake('gold', 'kpi_city_10min')}`") \
         .select("version", "timestamp", "operation", "operationMetrics").show(20, truncate=False)
# offsets recorded by the checkpoint (latest committed batch)
import subprocess, os
off_dir = lake("checkpoints", f"part5_silver_{a.checkpoint_suffix}", "offsets")
files = spark.sparkContext.wholeTextFiles(off_dir + "/*").collect()
last = sorted(files, key=lambda kv: int(os.path.basename(kv[0])) if os.path.basename(kv[0]).isdigit() else -1)[-1]
print(f"[{a.label}] latest offsets file: {last[0]}\n{last[1]}")
save_result(f"part5_verify_{a.label}", {"silver_rows": n_rows, "silver_distinct": n_distinct, "gold": tot,
                                        "last_offsets_file": last[0], "last_offsets": last[1]})
spark.stop()
