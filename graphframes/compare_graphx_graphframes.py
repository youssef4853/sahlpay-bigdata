"""Part 6.5 - compare GraphFrames (DataFrame / PySpark) and GraphX (RDD / Scala) on the SAME transfer graph.

Reads the Parquet written by graph_analysis.py (graphframes_*) and SahlPayGraphX.scala (graphx_*).
Compares: degree values (exact), connected-component partitions (exact), top-k PageRank overlap, and run times.
Usage: spark-submit compare_graphx_graphframes.py
"""
import os
import sys

from pyspark.sql import DataFrame, Window, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "spark"))
from utils.storage import get_spark, lake  # noqa: E402
from utils.evidence import save_result  # noqa: E402


def compare_degrees(gf: DataFrame, gx: DataFrame) -> dict:
    j = gf.alias("f").join(gx.alias("x"), "id", "full_outer")
    only_f = j.filter(F.col("x.degree").isNull()).count()
    only_x = j.filter(F.col("f.degree").isNull()).count()
    both = j.filter(F.col("f.degree").isNotNull() & F.col("x.degree").isNotNull())
    diff = both.filter((F.col("f.degree") != F.col("x.degree")) | (F.col("f.in_degree") != F.col("x.in_degree"))
                       | (F.col("f.out_degree") != F.col("x.out_degree")))
    return {"vertices_graphframes": gf.count(), "vertices_graphx": gx.count(), "only_in_graphframes": only_f,
            "only_in_graphx": only_x, "compared": both.count(), "mismatches": diff.count()}


def comp_signature(df: DataFrame) -> DataFrame:
    """Component label normalised to the smallest vertex id of the component (labels differ between libraries)."""
    return df.select("id", F.min("id").over(Window.partitionBy("component")).alias("rep"))


def compare_components(gf: DataFrame, gx: DataFrame) -> dict:
    a, b = comp_signature(gf).alias("a"), comp_signature(gx).alias("b")
    j = a.join(b, "id", "full_outer")
    return {"vertices_compared": j.count(), "membership_mismatches": j.filter(F.col("a.rep") != F.col("b.rep")).count(),
            "components_graphframes": a.select("rep").distinct().count(), "components_graphx": b.select("rep").distinct().count()}


def compare_pagerank(gf: DataFrame, gx: DataFrame, k=20) -> dict:
    top_f = {r["id"] for r in gf.orderBy(F.col("pagerank").desc()).limit(k).collect()}
    top_x = {r["id"] for r in gx.orderBy(F.col("pagerank").desc()).limit(k).collect()}
    return {"top_k": k, "overlap": len(top_f & top_x)}


if __name__ == "__main__":
    spark = get_spark("SahlPay-Part6-Compare")
    rd = lambda n: spark.read.parquet(lake("gold", "graph_metrics", n))
    res = {"degrees": compare_degrees(rd("graphframes_degrees"), rd("graphx_degrees")),
           "components": compare_components(rd("graphframes_components"), rd("graphx_components")),
           "pagerank": compare_pagerank(rd("graphframes_pagerank"), rd("graphx_pagerank")),
           "timings_graphframes_s": {r["operation"]: r["seconds"] for r in rd("graphframes_timings").collect()},
           "timings_graphx_s": {r["algorithm"]: r["seconds"] for r in rd("graphx_timings").collect()}}
    for k, v in res.items():
        print(k, "->", v)
    print("NOTE: PageRank values are not comparable one-to-one (GraphFrames/GraphX normalise differently); "
          "the ranking overlap is what is compared. Timings include JVM/JIT warm-up and are not a benchmark.")
    save_result("part6_comparison", res)
    spark.stop()
