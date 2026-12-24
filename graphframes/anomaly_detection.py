"""Part 6.6/6.7 - explicit-threshold detection of unusual graph structures + evaluation + exports.

IMPORTANT: every row produced here is an *indicator requiring human investigation*, never a proof of fraud.
Families sharing a phone, a shop owner collecting small payments, or a savings circle can all trigger these rules.

Indicators (all thresholds in thresholds.json, overridable with --set key=value):
  shared_device      >= shared_device_min_accounts distinct wallets USES_DEVICE the same device
  collector          >= collector_min_senders distinct senders TRANSFERS_TO one wallet, average amount <= collector_max_avg_amount
  circular_transfer  3-cycle a->b->c->a of TRANSFERS_TO where every edge has >= cycle_min_edge_tx transactions
  large_component    undirected connected component of the transfer graph with component_min_size <= size <= component_max_size
                     (the very large "giant component" of ordinary social connectivity is deliberately excluded)
"""
import argparse
import json
import os
import sys
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame, Window, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "spark"))

from utils.storage import get_spark, lake  # noqa: E402
from utils.evidence import save_result, RESULTS_DIR  # noqa: E402

TRANSFER = "TRANSFERS_TO"


@dataclass
class Thresholds:
    shared_device_min_accounts: int = 4
    collector_min_senders: int = 20
    collector_max_avg_amount: float = 100.0
    component_min_size: int = 20
    component_max_size: int = 500
    cycle_min_edge_tx: int = 2

    def __post_init__(self):          # coerce types so Thresholds(collector_max_avg_amount=100) behaves like 100.0
        for k, v in list(asdict(self).items()):
            setattr(self, k, (float if k == "collector_max_avg_amount" else int)(v))

    @classmethod
    def load(cls, path=None, overrides=None):
        path = path or os.path.join(HERE, "thresholds.json")
        d = json.load(open(path)) if os.path.exists(path) else {}
        d.update(overrides or {})
        t = cls()
        for k, v in d.items():
            setattr(t, k, type(getattr(t, k))(v))
        return t


DET_COLS = ["anomaly_type", "entity_id", "members", "metric_name", "metric_value", "threshold", "reason"]


def _det(df, anomaly_type, metric_name, threshold, reason_expr):
    return df.select(F.lit(anomaly_type).alias("anomaly_type"), "entity_id", "members",
                     F.lit(metric_name).alias("metric_name"), F.col("metric_value").cast("double"),
                     F.lit(float(threshold)).alias("threshold"), reason_expr.alias("reason")).select(*DET_COLS)


# ---------------------------------------------------------------- detectors
def shared_devices(edges: DataFrame, t: Thresholds) -> DataFrame:
    g = (edges.filter("relationship = 'USES_DEVICE'").groupBy(F.col("dst").alias("entity_id"))
         .agg(F.countDistinct("src").alias("metric_value"), F.sort_array(F.collect_set("src")).alias("members"))
         .filter(F.col("metric_value") >= t.shared_device_min_accounts))
    return _det(g, "shared_device", "accounts_on_device", t.shared_device_min_accounts,
                F.format_string("device used by %d wallets (threshold %d)", F.col("metric_value").cast("int"),
                                F.lit(t.shared_device_min_accounts)))


def collectors(edges: DataFrame, t: Thresholds) -> DataFrame:
    g = (edges.filter(f"relationship = '{TRANSFER}'").groupBy(F.col("dst").alias("entity_id"))
         .agg(F.countDistinct("src").alias("metric_value"),
              (F.sum("total_amount") / F.sum("transaction_count")).alias("avg_amount"),
              F.sort_array(F.collect_set("src")).alias("members"))
         .filter((F.col("metric_value") >= t.collector_min_senders) & (F.col("avg_amount") <= t.collector_max_avg_amount)))
    return _det(g, "collector", "distinct_senders", t.collector_min_senders,
                F.format_string("%d distinct senders, avg transfer %.2f MAD (<= %.0f)", F.col("metric_value").cast("int"),
                                F.col("avg_amount"), F.lit(t.collector_max_avg_amount)))


def circular_transfers(edges: DataFrame, t: Thresholds) -> DataFrame:
    """Join-based equivalent of the GraphFrames motif (a)-[]->(b); (b)-[]->(c); (c)-[]->(a).
    graph_analysis.py runs the real GraphFrames find(); this version adds the per-edge activity filter
    and works without the GraphFrames JAR. Canonical form (a < b, a < c) keeps one row per cycle."""
    e = (edges.filter(f"relationship = '{TRANSFER}' AND transaction_count >= {t.cycle_min_edge_tx}")
         .select("src", "dst", "transaction_count", "total_amount"))
    e1, e2, e3 = e.alias("e1"), e.alias("e2"), e.alias("e3")
    cyc = (e1.join(e2, F.col("e1.dst") == F.col("e2.src"))
           .join(e3, (F.col("e2.dst") == F.col("e3.src")) & (F.col("e3.dst") == F.col("e1.src")))
           .filter((F.col("e1.src") < F.col("e1.dst")) & (F.col("e1.src") < F.col("e2.dst"))
                   & (F.col("e1.src") != F.col("e2.dst")))
           .select(F.col("e1.src").alias("a"), F.col("e1.dst").alias("b"), F.col("e2.dst").alias("c"),
                   F.least("e1.transaction_count", "e2.transaction_count", "e3.transaction_count").alias("metric_value"),
                   (F.col("e1.total_amount") + F.col("e2.total_amount") + F.col("e3.total_amount")).alias("cycle_amount")))
    cyc = cyc.select(F.concat_ws(">", "a", "b", "c").alias("entity_id"), F.array("a", "b", "c").alias("members"),
                     "metric_value", "cycle_amount")
    return _det(cyc, "circular_transfer", "min_tx_per_edge", t.cycle_min_edge_tx,
                F.format_string("3-cycle, every edge has >= %d tx, total %.2f MAD", F.col("metric_value").cast("int"),
                                F.col("cycle_amount")))


def connected_components(spark, nodes: DataFrame, edges: DataFrame, backend="auto", max_iter=60):
    """Return (DataFrame[id, component], backend_used). component = smallest vertex id in the component.

    backend 'graphframes': GraphFrame.connectedComponents() (needs the GraphFrames JAR + checkpoint dir)
    backend 'dataframe'  : pure DataFrame min-label propagation (same result; used when the JAR is absent / in unit tests)"""
    if backend in ("auto", "graphframes"):
        try:
            from graphframes import GraphFrame
            spark.sparkContext.setCheckpointDir(lake("checkpoints", "graphframes_cc"))
            res = GraphFrame(nodes.select("id"), edges.select("src", "dst")).connectedComponents()
            comp = res.withColumn("component", F.min("id").over(Window.partitionBy("component"))).select("id", "component")
            return comp, "graphframes"
        except Exception as ex:  # noqa: BLE001
            if backend == "graphframes":
                raise
            print(f"[anomaly] GraphFrames unavailable ({type(ex).__name__}); using DataFrame label propagation")
    und = edges.select(F.col("src").alias("a"), F.col("dst").alias("b")).union(
        edges.select(F.col("dst").alias("a"), F.col("src").alias("b"))).distinct()
    labels = nodes.select("id").distinct().withColumn("component", F.col("id")).localCheckpoint()
    for _ in range(max_iter):
        nb = (und.join(labels.select(F.col("id").alias("b"), F.col("component").alias("nb_label")), "b")
              .groupBy("a").agg(F.min("nb_label").alias("nb_min")))
        new = (labels.join(nb, labels.id == nb.a, "left")
               .select("id", F.least(F.col("component"), F.coalesce(F.col("nb_min"), F.col("component"))).alias("component"))
               .localCheckpoint())
        changed = new.join(labels.select("id", F.col("component").alias("old")), "id").filter("component != old").count()
        labels = new
        if changed == 0:
            break
    return labels, "dataframe"


def large_components(spark, edges: DataFrame, t: Thresholds, backend="auto"):
    te = edges.filter(f"relationship = '{TRANSFER}'")
    nodes = te.select(F.col("src").alias("id")).union(te.select(F.col("dst").alias("id"))).distinct()
    comp, used = connected_components(spark, nodes, te, backend)
    sized = (comp.groupBy("component").agg(F.count("*").alias("metric_value"), F.sort_array(F.collect_set("id")).alias("members"))
             .withColumn("entity_id", F.col("component")))
    sizes = sized.select("entity_id", "metric_value")
    flagged = sized.filter((F.col("metric_value") >= t.component_min_size) & (F.col("metric_value") <= t.component_max_size))
    det = _det(flagged, "large_component", "component_size", t.component_min_size,
               F.format_string("connected transfer cluster of %d wallets (range %d-%d)", F.col("metric_value").cast("int"),
                               F.lit(t.component_min_size), F.lit(t.component_max_size)))
    return det, sizes, used


def detect_all(spark, edges, t, cc_backend="auto"):
    comp_det, comp_sizes, backend = large_components(spark, edges, t, cc_backend)
    dets = [shared_devices(edges, t), collectors(edges, t), circular_transfers(edges, t), comp_det]
    out = dets[0]
    for d in dets[1:]:
        out = out.unionByName(d)
    return out, comp_sizes, backend


# ---------------------------------------------------------------- evaluation against the producer's ground truth
def evaluate(det: DataFrame, truth: dict) -> dict:
    """Compare detections with the scenarios injected by producer.py. FP = detections not matching an injected scenario
    (they may still be legitimate behaviour or genuinely suspicious organic cases: only an investigation can tell)."""
    rows = det.collect()
    by = {}
    for r in rows:
        by.setdefault(r["anomaly_type"], []).append(r)
    truth_sets = {
        "shared_device": {x["device_id"] for x in truth["shared_device"]},
        "collector": {x["wallet"] for x in truth["collector"]},
        "circular_transfer": {frozenset(x["wallets"]) for x in truth["circular_transfer"]},
    }
    report = {}

    def fin(name, tp, n_det, n_truth):
        fp = n_det - tp
        report[name] = {"injected": n_truth, "detected": n_det, "true_positives": tp, "false_negatives": n_truth - tp,
                        "false_positives": fp, "recall": round(tp / n_truth, 3) if n_truth else None,
                        "precision": round(tp / n_det, 3) if n_det else None}

    for name, key in (("shared_device", lambda r: r["entity_id"]), ("collector", lambda r: r["entity_id"]),
                      ("circular_transfer", lambda r: frozenset(r["members"]))):
        found = {key(r) for r in by.get(name, [])}
        fin(name, len(found & truth_sets[name]), len(found), len(truth_sets[name]))
    # a flagged component is "explained" if it contains an injected collector or an injected ring/shared account
    inj_wallets = ({x["wallet"] for x in truth["collector"]} | {w for x in truth["circular_transfer"] for w in x["wallets"]})
    comps = by.get("large_component", [])
    explained = [c for c in comps if inj_wallets & set(c["members"])]
    target = sum(1 for c in truth["collector"])  # stars are the injected structures that form mid-size components
    fin("large_component", len(explained), len(comps), target)
    return report


def sensitivity(spark, edges, truth, base: Thresholds, cc_backend="dataframe"):
    """Re-run the rules for several thresholds: shows how the false-positive count reacts."""
    grid = {"shared_device_min_accounts": [2, 3, 4, 6, 10], "collector_min_senders": [10, 15, 20, 30, 40],
            "cycle_min_edge_tx": [1, 2, 3, 5]}
    out = []
    for k, vals in grid.items():
        for v in vals:
            t = Thresholds(**{**asdict(base), k: type(getattr(base, k))(v)})
            fn = {"shared_device_min_accounts": ("shared_device", shared_devices),
                  "collector_min_senders": ("collector", collectors),
                  "cycle_min_edge_tx": ("circular_transfer", circular_transfers)}[k]
            rep = evaluate(fn[1](edges, t), truth)[fn[0]]
            out.append({"parameter": k, "value": v, "detected": rep["detected"], "tp": rep["true_positives"],
                        "fp": rep["false_positives"], "recall": rep["recall"]})
    return out


# ---------------------------------------------------------------- dashboard metrics + visualisation
def dashboard_metrics(spark, det, vertices, edges):
    n_wallets = vertices.filter("type = 'wallet'").count()
    rows = []
    cnt = {r["anomaly_type"]: r["n"] for r in det.groupBy("anomaly_type").agg(F.count("*").alias("n")).collect()}
    for atype in ("shared_device", "collector", "circular_transfer", "large_component"):
        rows.append((atype, "indicators_raised", float(cnt.get(atype, 0))))
    flagged = (det.filter("anomaly_type != 'large_component'").select(F.explode("members").alias("w"))
               .filter("w LIKE 'W-%'").distinct())
    n_flagged = flagged.count()
    rows += [("global", "wallets_total", float(n_wallets)), ("global", "wallets_flagged", float(n_flagged)),
             ("global", "wallets_flagged_pct", round(100.0 * n_flagged / max(n_wallets, 1), 3))]
    amt = (edges.filter(f"relationship = '{TRANSFER}'").join(flagged, F.col("src") == F.col("w")).agg(F.sum("total_amount")).collect()[0][0])
    rows.append(("global", "transfer_amount_from_flagged_wallets_mad", float(amt or 0.0)))
    return spark.createDataFrame(rows, "anomaly_type string, metric string, value double")


def draw_subgraph(det: DataFrame, edges: DataFrame, path):
    """Matplotlib/networkx is used ONLY to draw a few hundred nodes on the driver (the analysis itself is Spark)."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import networkx as nx

    picks = []
    for atype in ("shared_device", "collector", "circular_transfer"):
        r = det.filter(F.col("anomaly_type") == atype).orderBy(F.col("metric_value").desc()).limit(1).collect()
        if r:
            picks.append((atype, r[0]))
    if not picks:
        return None
    fig, axes = plt.subplots(1, len(picks), figsize=(6 * len(picks), 6))
    axes = axes if len(picks) > 1 else [axes]
    for ax, (atype, r) in zip(axes, picks):
        members = list(r["members"])[:25]
        keep = set(members) | ({r["entity_id"]} if atype != "circular_transfer" else set())
        rel = {"shared_device": "USES_DEVICE", "collector": TRANSFER, "circular_transfer": TRANSFER}[atype]
        sub = (edges.filter(F.col("relationship") == rel)
               .filter(F.col("src").isin(list(keep)) & F.col("dst").isin(list(keep))).collect())
        G = nx.DiGraph()
        for e in sub:
            G.add_edge(e["src"], e["dst"], w=e["transaction_count"])
        pos = nx.spring_layout(G, seed=1, k=0.9)
        colors = ["#d95f02" if n == r["entity_id"] else "#1b9e77" if n.startswith("W-") else "#7570b3" for n in G.nodes]
        nx.draw_networkx(G, pos, ax=ax, node_color=colors, node_size=260, font_size=6, arrows=True, edge_color="#999999")
        ax.set_title(f"{atype}: {r['reason'][:60]}", fontsize=9)
        ax.axis("off")
    fig.suptitle("Structural indicators requiring investigation (not proof of fraud)", fontsize=11)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fig.savefig(path, dpi=130, bbox_inches="tight")
    return path


# ---------------------------------------------------------------- CLI
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--truth", default=os.environ.get("GROUND_TRUTH", os.path.join(HERE, "..", "ground_truth.json")))
    ap.add_argument("--thresholds", default=None)
    ap.add_argument("--set", action="append", default=[], help="override, e.g. --set collector_min_senders=15")
    ap.add_argument("--cc-backend", default="auto", choices=["auto", "graphframes", "dataframe"])
    a = ap.parse_args()
    t = Thresholds.load(a.thresholds, dict(s.split("=") for s in a.set))
    spark = get_spark("SahlPay-Part6-AnomalyDetection")
    # GraphFrames connectedComponents creates a deeply nested plan; cap its stringified length to avoid
    # driver OOM during SQLExecution.explainString (same mitigation as graph_analysis.py).
    spark.conf.set("spark.sql.maxPlanStringLength", "2000")
    vertices = spark.read.parquet(lake("gold", "graph", "vertices"))
    edges = spark.read.parquet(lake("gold", "graph", "edges")).cache()

    det, comp_sizes, backend = detect_all(spark, edges, t, a.cc_backend)
    det = det.cache()
    print("thresholds:", asdict(t), "| components backend:", backend)
    det.orderBy("anomaly_type", F.col("metric_value").desc()).show(40, truncate=80)

    det.write.mode("overwrite").partitionBy("anomaly_type").parquet(lake("gold", "graph_analysis"))
    metrics = dashboard_metrics(spark, det, vertices, edges)
    metrics.write.mode("overwrite").parquet(lake("gold", "graph_analysis_metrics"))
    metrics.show(truncate=False)

    result = {"thresholds": asdict(t), "components_backend": backend,
              "component_size_distribution_top10": [r.asDict() for r in comp_sizes.orderBy(F.col("metric_value").desc()).limit(10).collect()]}
    if os.path.exists(a.truth):
        truth = json.load(open(a.truth))
        result["evaluation"] = evaluate(det, truth)
        result["sensitivity"] = sensitivity(spark, edges, truth, t)
        print(json.dumps(result["evaluation"], indent=2))
    else:
        print(f"[warn] ground truth {a.truth} not found: detection written, evaluation skipped")
    png = draw_subgraph(det, edges, os.path.join(RESULTS_DIR, "suspicious_subgraph.png"))
    result["figure"] = png
    save_result("part6_anomalies", result)
    spark.stop()


if __name__ == "__main__":
    main()
