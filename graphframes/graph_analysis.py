"""Part 6.2 / 6.3 - GraphFrames (PySpark): graph model checks, motif finding, degrees, collector candidates.

Requires the GraphFrames JAR on the Spark classpath (baked in the Docker image, see docker/spark/Dockerfile) and its
Python package (shipped inside that JAR; PYTHONPATH is set in the image).

Usage: spark-submit graph_analysis.py
"""
import json
import os
import sys
import time

from pyspark.sql import DataFrame, Window, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "spark"))

from graphframes import GraphFrame  # noqa: E402  (needs the GraphFrames package)
from utils.storage import get_spark, lake  # noqa: E402
from utils.evidence import save_result  # noqa: E402
from anomaly_detection import Thresholds  # noqa: E402


def timed(label, fn, timings):
    t0 = time.perf_counter()
    out = fn()
    timings.append((label, round(time.perf_counter() - t0, 3)))
    print(f"[time] {label}: {timings[-1][1]} s")
    return out


def main():
    spark = get_spark("SahlPay-Part6-GraphFrames")
    # GraphFrames' iterative connectedComponents builds a deeply nested logical plan; Spark's
    # SQLExecution.explainString materialises that plan for the event log, which can exhaust the
    # driver heap. Cap the plan string length (Spark 3.5 conf) without changing the algorithm.
    spark.conf.set("spark.sql.maxPlanStringLength", "2000")
    # required by connectedComponents; must be shared by driver and executors (S3A on MinIO)
    spark.sparkContext.setCheckpointDir(os.environ.get("GRAPHFRAMES_CHECKPOINT_DIR", lake("checkpoints", "graphframes_cc")))
    t = Thresholds.load()
    res, timings = {}, []

    vertices = spark.read.parquet(lake("gold", "graph", "vertices")).cache()     # id, type
    edges = spark.read.parquet(lake("gold", "graph", "edges")).cache()            # src, dst, relationship, transaction_count, total_amount
    g = GraphFrame(vertices, edges)

    # ---- 1. counts by type + orphan edge validation
    print("=== vertices by type ==="); g.vertices.groupBy("type").count().show()
    print("=== edges by relationship ==="); g.edges.groupBy("relationship").count().show()
    res["vertices_by_type"] = {r["type"]: r["count"] for r in g.vertices.groupBy("type").count().collect()}
    res["edges_by_relationship"] = {r["relationship"]: r["count"] for r in g.edges.groupBy("relationship").count().collect()}
    ids = vertices.select(F.col("id").alias("vid"))
    orphans = (edges.join(ids, edges.src == ids.vid, "left_anti")
               .unionByName(edges.join(ids, edges.dst == ids.vid, "left_anti")))
    res["orphan_edges"] = orphans.count()
    print("orphan edges:", res["orphan_edges"])
    assert res["orphan_edges"] == 0, "graph contains orphan edges"

    # ---- 2. motifs (find) -------------------------------------------------------------------------------
    # 2a. shared device: (a)-[]->(d); (b)-[]->(d), restricted to USES_DEVICE edges and a < b (one row per pair)
    shared = timed("motif shared_device", lambda: g.find("(a)-[e1]->(d); (b)-[e2]->(d)")
                   .filter("e1.relationship = 'USES_DEVICE' AND e2.relationship = 'USES_DEVICE' AND a.id < b.id")
                   .select(F.col("d.id").alias("device"), F.col("a.id").alias("wallet_a"), F.col("b.id").alias("wallet_b")).cache(), timings)
    dev_counts = (shared.groupBy("device").agg(F.countDistinct("wallet_a", "wallet_b").alias("pairs"))
                  .withColumn("accounts", F.round((1 + F.sqrt(1 + 8 * F.col("pairs"))) / 2).cast("int")))   # pairs = n(n-1)/2
    print("=== devices shared by >= 2 wallets (top 10) ==="); dev_counts.orderBy(F.col("accounts").desc()).show(10)
    res["shared_device_pairs"] = shared.count()
    res["devices_with_ge_threshold_accounts"] = dev_counts.filter(F.col("accounts") >= t.shared_device_min_accounts).count()

    # 2b. circular transfers on the TRANSFERS_TO sub-graph: (a)->(b); (b)->(c); (c)->(a)
    tg = GraphFrame(vertices.filter("type = 'wallet'"), edges.filter("relationship = 'TRANSFERS_TO'"))
    cycles = timed("motif circular_transfer", lambda: tg.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
                   .filter("a.id < b.id AND a.id < c.id")      # a is the smallest id -> each cycle listed once
                   .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"),
                           F.least("e1.transaction_count", "e2.transaction_count", "e3.transaction_count").alias("min_tx_per_edge")).cache(), timings)
    print("=== 3-cycles A->B->C->A (all, before the min-activity filter) ==="); cycles.show(20, truncate=False)
    res["cycles_all"] = cycles.count()
    res["cycles_min_tx_ge_threshold"] = cycles.filter(F.col("min_tx_per_edge") >= t.cycle_min_edge_tx).count()

    # 2c. Account -> Account -> Merchant chains
    chains = timed("motif account_account_merchant", lambda: g.find("(a)-[e1]->(b); (b)-[e2]->(m)")
                   .filter("e1.relationship = 'TRANSFERS_TO' AND e2.relationship = 'PAYS' AND m.type = 'merchant'")
                   .select(F.col("a.id").alias("sender"), F.col("b.id").alias("intermediary"), F.col("m.id").alias("merchant")).cache(), timings)
    res["chains_account_account_merchant"] = chains.count()
    print("=== merchants most often at the end of a transfer->payment chain ===")
    chains.groupBy("merchant").count().orderBy(F.col("count").desc()).show(10)
    # release cached motif DataFrames before the iterative connectedComponents / pageRank algorithms
    for df in (shared, cycles, chains):
        df.unpersist()

    # ---- 3. degrees on the transfer graph + collector candidates --------------------------------------------
    inn = timed("inDegrees", lambda: tg.inDegrees.cache(), timings); inn.count()
    out = timed("outDegrees", lambda: tg.outDegrees.cache(), timings); out.count()
    deg = timed("degrees", lambda: tg.degrees.cache(), timings); deg.count()
    degdf = (deg.withColumnRenamed("degree", "degree").join(inn.withColumnRenamed("inDegree", "in_degree"), "id", "left")
             .join(out.withColumnRenamed("outDegree", "out_degree"), "id", "left").na.fill(0))
    degdf.write.mode("overwrite").parquet(lake("gold", "graph_metrics", "graphframes_degrees"))
    print("=== top in-degree accounts (collector candidates) ===")
    inn.orderBy(F.col("inDegree").desc()).show(10)
    res["collector_candidates_in_degree_ge_threshold"] = inn.filter(F.col("inDegree") >= t.collector_min_senders).count()
    print("in-degree distribution (bucketed):")
    inn.groupBy((F.floor(F.col("inDegree") / 5) * 5).alias("in_degree_bucket")).count().orderBy("in_degree_bucket").show()

    # ---- 4. algorithms for the GraphX comparison (same graph, same filter) ------------------------------------
    cc = timed("connectedComponents", lambda: tg.connectedComponents().cache(), timings); cc.count()
    cc.withColumn("component_size", F.count("*").over(Window.partitionBy("component"))) \
      .write.mode("overwrite").parquet(lake("gold", "graph_metrics", "graphframes_components"))
    pr = timed("pageRank", lambda: tg.pageRank(resetProbability=0.15, tol=0.0001).vertices.cache(), timings); pr.count()
    pr.select("id", "pagerank").write.mode("overwrite").parquet(lake("gold", "graph_metrics", "graphframes_pagerank"))

    spark.createDataFrame(timings, "operation string, seconds double").write.mode("overwrite") \
        .parquet(lake("gold", "graph_metrics", "graphframes_timings"))
    res["timings_s"] = dict(timings)
    save_result("part6_graphframes", res)
    spark.stop()


if __name__ == "__main__":
    main()
