"""Part 6.1 - build the account / device / merchant graph from the Silver layer.

Vertices  (id, type)                       type in {wallet, device, merchant}
Edges     (src, dst, relationship, transaction_count, total_amount)
          USES_DEVICE  wallet -> device
          PAYS         wallet -> merchant   (P2M)
          TRANSFERS_TO wallet -> wallet     (P2P)

Only COMPLETED events build edges (a completed event = one real money movement).
Vertex ids are the business identifiers (W-..., D-..., M-...). Their prefixes make them globally unique; the code
also *asserts* that no id is claimed by two types. Edges whose end-point is not a vertex are orphans: they are
counted, reported and excluded.

Usage: spark-submit graph_builder.py [--silver PATH]    (default lake/silver/transactions_history)
"""
import argparse
import os
import sys

from pyspark.sql import DataFrame, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "spark"))

from utils.storage import get_spark, lake, merchants_path  # noqa: E402
from utils.transformations import read_merchants  # noqa: E402
from utils.evidence import save_result  # noqa: E402

EDGE_COLS = ["src", "dst", "relationship", "transaction_count", "total_amount"]


def build_vertices(completed: DataFrame, merchants: DataFrame) -> DataFrame:
    wallets = (completed.select(F.col("payer_wallet").alias("id"))
               .union(completed.filter("type = 'P2P'").select(F.col("payee_id").alias("id")))
               .distinct().withColumn("type", F.lit("wallet")))
    devices = completed.select(F.col("device_id").alias("id")).distinct().withColumn("type", F.lit("device"))
    merch = merchants.select(F.col("merchant_id").alias("id")).distinct().withColumn("type", F.lit("merchant"))
    v = wallets.unionByName(devices).unionByName(merch)
    clash = v.groupBy("id").agg(F.countDistinct("type").alias("n")).filter("n > 1").count()
    if clash:
        raise ValueError(f"{clash} vertex ids are used by more than one vertex type")
    return v.select("id", "type")


def build_edges_raw(completed: DataFrame) -> DataFrame:
    agg = [F.count("*").alias("transaction_count"), F.round(F.sum("amount_mad"), 2).alias("total_amount")]
    uses = (completed.groupBy(F.col("payer_wallet").alias("src"), F.col("device_id").alias("dst")).agg(*agg)
            .withColumn("relationship", F.lit("USES_DEVICE")))
    pays = (completed.filter("type = 'P2M'")
            .groupBy(F.col("payer_wallet").alias("src"), F.col("payee_id").alias("dst")).agg(*agg)
            .withColumn("relationship", F.lit("PAYS")))
    # self-transfers (src == dst) carry no structural information -> excluded
    transfers = (completed.filter("type = 'P2P' AND payer_wallet != payee_id")
                 .groupBy(F.col("payer_wallet").alias("src"), F.col("payee_id").alias("dst")).agg(*agg)
                 .withColumn("relationship", F.lit("TRANSFERS_TO")))
    return uses.unionByName(pays).unionByName(transfers).select(*EDGE_COLS)


def split_orphans(vertices: DataFrame, edges: DataFrame):
    ids = vertices.select(F.col("id").alias("vid"))
    ok_src = edges.join(ids, edges.src == ids.vid, "left_semi")
    ok = ok_src.join(ids, ok_src.dst == ids.vid, "left_semi")
    orphans = edges.join(ok, EDGE_COLS, "left_anti")
    return ok, orphans


def build_graph_tables(silver: DataFrame, merchants: DataFrame):
    completed = silver.filter("status = 'COMPLETED'")
    vertices = build_vertices(completed, merchants)
    raw = build_edges_raw(completed)
    edges, orphans = split_orphans(vertices, raw)
    return vertices, edges, orphans


def graph_paths():
    return lake("gold", "graph", "vertices"), lake("gold", "graph", "edges")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--silver", default=lake("silver", "transactions_history"))
    a = ap.parse_args()
    spark = get_spark("SahlPay-Part6-GraphBuilder")
    silver = spark.read.parquet(a.silver)
    merchants = read_merchants(spark, merchants_path())
    vertices, edges, orphans = build_graph_tables(silver, merchants)
    vertices, edges = vertices.cache(), edges.cache()
    vp, ep = graph_paths()
    vertices.write.mode("overwrite").parquet(vp)
    edges.write.mode("overwrite").parquet(ep)       # also the input of the GraphX (Scala) job
    stats = {
        "silver_path": a.silver,
        "vertices_by_type": {r["type"]: r["count"] for r in vertices.groupBy("type").count().collect()},
        "edges_by_relationship": {r["relationship"]: r["count"] for r in edges.groupBy("relationship").count().collect()},
        "orphan_edges_excluded": orphans.count(),
    }
    print(stats)
    save_result("part6_graph_build", stats)
    spark.stop()
