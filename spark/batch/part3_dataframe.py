"""Part 3 - Spark SQL / DataFrames, UDF vs native, explain(True), Silver history write."""
import os
import statistics
import sys
import time

from pyspark.sql import functions as F

from utils.storage import get_spark, lake, merchants_path
from utils.transformations import (amount_band_col, amount_band_udf, collected_by_category_city, dedup, enrich,
                                   is_valid, read_merchants, read_transactions_json, total_by_city)
from utils.evidence import save_result
from batch.part2_rdd import build_completed_rdd, rdd_total_by_city


def bench(fn, runs=3):
    """Return (median seconds, all runs). First run excluded from nothing: all runs are kept & reported."""
    ts = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        ts.append(round(time.perf_counter() - t0, 3))
    return statistics.median(ts), ts


if __name__ == "__main__":
    tx_path = sys.argv[1] if len(sys.argv) > 1 else lake("bronze", "history", "transactions_history.jsonl")
    spark = get_spark("SahlPay-Part3-DataFrames")
    sc = spark.sparkContext
    res = {}

    tx = read_transactions_json(spark, tx_path)          # explicit StructType, no inference
    merchants = read_merchants(spark, merchants_path())
    print("transactions schema:"); tx.printSchema()
    res["rows_raw"], res["merchants"] = tx.count(), merchants.count()

    # --- 2. total by city: DataFrame API, then SQL
    df_city = total_by_city(tx)
    print("=== DataFrame API ==="); df_city.show(truncate=False)
    tx.createOrReplaceTempView("transactions")
    sql_city = spark.sql("""SELECT city, ROUND(SUM(amount_mad),2) AS total_amount, COUNT(*) AS nb_tx,
                                   ROUND(AVG(amount_mad),2) AS avg_amount
                            FROM transactions WHERE status = 'COMPLETED' GROUP BY city ORDER BY city""")
    print("=== Spark SQL ==="); sql_city.show(truncate=False)
    assert df_city.collect() == sql_city.collect(), "DataFrame and SQL results differ"

    # --- 3. P2M x merchants -> collected by category and city
    enriched = enrich(tx, merchants)
    print("=== Collected amount by category and city (top 15) ===")
    collected_by_category_city(enriched).show(15, truncate=False)

    # --- 4. amount_band: UDF vs native
    assert sorted(map(tuple, tx.withColumn("band", amount_band_udf("amount_mad")).groupBy("band").count().collect())) == \
        sorted(map(tuple, tx.withColumn("band", amount_band_col("amount_mad")).groupBy("band").count().collect())), "UDF != native"

    def band_bench(df, label):
        """df is cached first so that JSON parsing is NOT part of the measurement (only the band computation is)."""
        df = df.cache(); n = df.count()
        # a NEW query object per run: re-collecting the same DataFrame would reuse its shuffle files
        # (skipped stages) and give meaningless ~0 timings from run 2 onwards
        mu, ru = bench(lambda: df.withColumn("band", amount_band_udf("amount_mad")).groupBy("band").count().collect())
        mn, rn = bench(lambda: df.withColumn("band", amount_band_col("amount_mad")).groupBy("band").count().collect())
        print(f"[{label}] rows={n}  UDF median={mu}s runs={ru} | native median={mn}s runs={rn}")
        df.unpersist()
        return {"rows": n, "udf_median_s": mu, "udf_runs": ru, "native_median_s": mn, "native_runs": rn}

    scale = int(os.environ.get("BENCH_SCALE_DOUBLINGS", "4"))   # 4 doublings = x16 rows
    big = tx
    for _ in range(scale):
        big = big.union(big)
    res["band_bench_1x"] = band_bench(tx, "1x")
    res["band_bench_scaled"] = band_bench(big, f"x{2 ** scale}")
    udf_q = tx.withColumn("band", amount_band_udf("amount_mad")).groupBy("band").count()
    nat_q = tx.withColumn("band", amount_band_col("amount_mad")).groupBy("band").count()
    nat_q.show()
    print("--- physical plan with Python UDF (look for BatchEvalPython) ---"); udf_q.explain()
    print("--- physical plan native (when/otherwise compiled into the generated JVM code) ---"); nat_q.explain()

    # --- 6. explain(True) on the join
    def make_join():
        # rebuilt after each conf change: a DataFrame caches its physical plan once computed
        p2m = tx.filter((F.col("type") == "P2M") & (F.col("status") == "COMPLETED"))
        return (p2m.join(merchants, p2m["payee_id"] == merchants["merchant_id"], "inner")
                .groupBy("category", merchants["city"].alias("merchant_city"))
                .agg(F.sum("amount_mad").alias("collected")))

    join_df = make_join()
    print("\n=== explain(True) - default settings (autoBroadcastJoinThreshold=10MB) ===")
    join_df.explain(True)
    res["explain_default"] = join_df._jdf.queryExecution().toString()
    old = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    print("\n=== explain(True) - broadcast disabled (to show SortMergeJoin for comparison) ===")
    join_df = make_join()
    join_df.explain(True)
    res["explain_no_broadcast"] = join_df._jdf.queryExecution().toString()
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old)
    res["uses_broadcast_default"] = "BroadcastHashJoin" in res["explain_default"]
    res["uses_smj_when_disabled"] = "SortMergeJoin" in res["explain_no_broadcast"]

    # --- 7. RDD vs DataFrame timing on the same metric (total by city)
    med_rdd, runs_rdd = bench(lambda: rdd_total_by_city(build_completed_rdd(sc, tx_path)[1]).collect())
    med_df, runs_df = bench(lambda: total_by_city(tx).collect())
    print(f"total-by-city RDD       median={med_rdd}s runs={runs_rdd}")
    print(f"total-by-city DataFrame median={med_df}s runs={runs_df}")
    res.update(rdd_median_s=med_rdd, rdd_runs=runs_rdd, df_median_s=med_df, df_runs=runs_df)

    # --- 5. Silver: cleaned + deduplicated + enriched, Parquet partitioned by city
    clean = dedup(is_valid(tx), mode="literal")
    silver = enrich(clean, merchants)
    out = lake("silver", "transactions_history")
    silver.write.mode("overwrite").partitionBy("city").parquet(out)
    back = spark.read.parquet(out)
    res.update(rows_silver=back.count(), silver_path=out,
               duplicates_removed=res["rows_raw"] - back.count())
    print(f"Silver written to {out}: {res['rows_silver']} rows ({res['duplicates_removed']} removed: invalid/duplicates)")
    save_result("part3_dataframe", res)
    if len(sys.argv) > 2 and sys.argv[2] == "--hold":
        time.sleep(int(sys.argv[3]) if len(sys.argv) > 3 else 120)
    spark.stop()
