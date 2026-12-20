"""Part 2 - SparkCore / RDD batch analysis of transactions_history.jsonl.

Transformations are LAZY (build the DAG): textFile, map, filter, reduceByKey, aggregateByKey, mapValues.
Actions trigger execution: collect, take, count, takeOrdered.
"""
import json
import sys
import time

from utils.storage import get_spark, lake
from utils.evidence import save_result, job_stage_summary


def parse(line):
    """json.loads with defensive handling: corrupt lines become None and are filtered out (counted)."""
    try:
        d = json.loads(line)
        d["amount_mad"] = float(d["amount_mad"])
        return d
    except (ValueError, KeyError, TypeError):
        return None


def build_completed_rdd(sc, path):
    raw = sc.textFile(path)                                  # transformation (lazy): 1 partition per HDFS/S3 block
    parsed = raw.map(parse)                                  # narrow transformation
    valid = parsed.filter(lambda d: d is not None)           # narrow
    return raw, valid.filter(lambda d: d["status"] == "COMPLETED")  # narrow


def rdd_total_by_city(completed):
    return completed.map(lambda d: (d["city"], d["amount_mad"])).reduceByKey(lambda a, b: a + b)  # wide (shuffle)


def rdd_avg_by_city(completed):
    # sum and count in ONE pass: aggregateByKey with a (sum, count) accumulator, combiner on map side
    return (completed.map(lambda d: (d["city"], d["amount_mad"]))
            .aggregateByKey((0.0, 0), lambda acc, v: (acc[0] + v, acc[1] + 1), lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .mapValues(lambda s: (s[0], s[1], s[0] / s[1])))


def rdd_top_merchants(completed, k=5):
    p2m = completed.filter(lambda d: d["type"] == "P2M")
    counts = p2m.map(lambda d: (d["payee_id"], 1)).reduceByKey(lambda a, b: a + b)
    return counts.takeOrdered(k, key=lambda kv: (-kv[1], kv[0]))  # action


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else lake("bronze", "history", "transactions_history.jsonl")
    spark = get_spark("SahlPay-Part2-RDD")
    sc = spark.sparkContext
    res = {"input": path}

    raw, completed = build_completed_rdd(sc, path)
    print("=== RDD created lazily - nothing has run yet (no Spark job in the UI) ===")
    print("input partitions:", raw.getNumPartitions())

    sc.setJobGroup("p2-total", "total amount by city")
    t0 = time.perf_counter()
    total = rdd_total_by_city(completed)
    print("\n=== Lineage of total-by-city RDD (toDebugString) ===")
    print(total.toDebugString().decode())
    totals = dict(total.collect())                           # ACTION -> job runs
    res["time_total_by_city_s"] = round(time.perf_counter() - t0, 3)
    res["stages_total_by_city"] = job_stage_summary(sc, "p2-total")

    sc.setJobGroup("p2-avg", "avg amount by city")
    t0 = time.perf_counter()
    avg = rdd_avg_by_city(completed)
    print("\n=== Lineage of avg-by-city RDD ===")
    print(avg.toDebugString().decode())
    avgs = dict(avg.collect())
    res["time_avg_by_city_s"] = round(time.perf_counter() - t0, 3)
    res["stages_avg_by_city"] = job_stage_summary(sc, "p2-avg")

    print("\n=== Montant total et moyen par ville (COMPLETED) ===")
    print(f"{'city':<12}{'total_MAD':>16}{'nb_tx':>8}{'avg_MAD':>12}")
    table = []
    for city in sorted(totals):
        s, n, a = avgs[city]
        table.append({"city": city, "total_amount": round(totals[city], 2), "nb_tx": n, "avg_amount": round(a, 2)})
        print(f"{city:<12}{totals[city]:>16,.2f}{n:>8}{a:>12,.2f}")
    res["by_city"] = table

    sc.setJobGroup("p2-top5", "top 5 merchants")
    t0 = time.perf_counter()
    top5 = rdd_top_merchants(completed)
    res["time_top5_s"] = round(time.perf_counter() - t0, 3)
    res["stages_top5"] = job_stage_summary(sc, "p2-top5")
    print("\n=== Top 5 commerçants (paiements COMPLETED) ===")
    for m, c in top5:
        print(f"{m}  {c}")
    res["top5_merchants"] = top5

    # bad lines count (data quality)
    bad = raw.map(parse).filter(lambda d: d is None).count()
    res["corrupt_lines"] = bad
    print("\ncorrupt lines ignored:", bad)
    print("\nStages per job (from Spark statusTracker):", res["stages_total_by_city"], res["stages_avg_by_city"])
    save_result("part2_rdd", res)
    print("\nPause here to take the Spark UI screenshots (http://localhost:4040 -> Jobs/Stages/DAG). Press Ctrl+C or wait.")
    if len(sys.argv) > 2 and sys.argv[2] == "--hold":
        time.sleep(int(sys.argv[3]) if len(sys.argv) > 3 else 120)
    spark.stop()
