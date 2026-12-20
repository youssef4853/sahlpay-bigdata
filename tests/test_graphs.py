"""Graph model integrity, orphan exclusion and detectors, on tiny hand-made data AND on the generated data."""
import json
import os

import pytest
from pyspark.sql import Row

from anomaly_detection import (Thresholds, circular_transfers, collectors, connected_components, detect_all,
                               evaluate, large_components, shared_devices)
from graph_builder import build_graph_tables
from producer import Config, generate_events, load_merchants
from utils.transformations import read_merchants

MERCH = os.path.join(os.path.dirname(__file__), "..", "producer", "merchants.json")
COLS = "tx_id string, type string, payer_wallet string, payee_id string, device_id string, city string, " \
       "channel string, status string, amount_mad double"


def tx(i, typ, payer, payee, dev, status="COMPLETED", amt=10.0):
    return (f"TX-{i:08d}", typ, payer, payee, dev, "Rabat", "APP", status, amt)


@pytest.fixture()
def tiny(spark):
    rows, i = [], 0
    def add(*a, **k):
        nonlocal i; i += 1; rows.append(tx(i, *a, **k))
    for _ in range(3): add("P2P", "W-1", "W-2", "D-a")           # ring W-1 -> W-2 -> W-3 -> W-1 (3 tx each)
    for _ in range(3): add("P2P", "W-2", "W-3", "D-b")
    for _ in range(3): add("P2P", "W-3", "W-1", "D-c")
    add("P2M", "W-1", "M-001", "D-a"); add("P2M", "W-9", "M-999", "D-z")      # M-999 is NOT in the referential -> orphan
    for w in ("W-4", "W-5", "W-6", "W-7"): add("P2M", w, "M-002", "D-shared")  # one device, 4 wallets
    for s in range(25): add("P2P", f"W-S{s:02d}", "W-COL", f"D-s{s}", amt=15.0)   # collector with 25 senders
    add("P2P", "W-1", "W-2", "D-a", status="REJECTED")                     # not COMPLETED -> must not create edges
    add("P2P", "W-5", "W-5", "D-shared")                                   # self-transfer excluded
    return spark.createDataFrame(rows, COLS)


def test_vertex_edge_integrity_and_orphans(spark, tiny):
    merchants = read_merchants(spark, MERCH)
    v, e, orphans = build_graph_tables(tiny, merchants)
    types = {r["type"] for r in v.collect()}
    assert types == {"wallet", "device", "merchant"}
    assert v.count() == v.select("id").distinct().count()                 # unique, stable identifiers
    assert {r["relationship"] for r in e.collect()} == {"USES_DEVICE", "PAYS", "TRANSFERS_TO"}
    ids = {r["id"] for r in v.collect()}
    assert all(r["src"] in ids and r["dst"] in ids for r in e.collect())  # no orphan edge survives
    assert {(r["src"], r["dst"]) for r in orphans.collect()} == {("W-9", "M-999")}   # unknown merchant -> orphan, excluded
    assert e.filter("src = dst").count() == 0                             # self-transfer excluded
    r = e.filter("src='W-1' AND dst='W-2' AND relationship='TRANSFERS_TO'").collect()[0]
    assert r["transaction_count"] == 3 and r["total_amount"] == 30.0      # REJECTED event ignored
    assert e.filter("relationship='USES_DEVICE' AND src='W-1'").count() == 1


def test_detectors_on_tiny_graph(spark, tiny):
    merchants = read_merchants(spark, MERCH)
    v, e, _ = build_graph_tables(tiny, merchants)
    t = Thresholds(shared_device_min_accounts=4, collector_min_senders=20, collector_max_avg_amount=100,
                   component_min_size=20, component_max_size=500, cycle_min_edge_tx=2)
    sd = {r["entity_id"]: r for r in shared_devices(e, t).collect()}
    assert set(sd) == {"D-shared"} and sd["D-shared"]["metric_value"] == 4
    col = collectors(e, t).collect()
    assert [r["entity_id"] for r in col] == ["W-COL"] and col[0]["metric_value"] == 25
    cyc = circular_transfers(e, t).collect()
    assert len(cyc) == 1 and sorted(cyc[0]["members"]) == ["W-1", "W-2", "W-3"]          # listed once, not 3 times
    assert circular_transfers(e, Thresholds(cycle_min_edge_tx=4)).count() == 0             # activity filter works
    det, sizes, backend = detect_all(spark, e, t, "dataframe")
    assert backend == "dataframe"
    assert {r["anomaly_type"] for r in det.collect()} == {"shared_device", "collector", "circular_transfer", "large_component"}


def test_connected_components_dataframe_backend(spark):
    nodes = spark.createDataFrame([(x,) for x in "abcdefg"], "id string")
    edges = spark.createDataFrame([("a", "b"), ("b", "c"), ("d", "e"), ("g", "f")], "src string, dst string")
    comp, used = connected_components(spark, nodes, edges, "dataframe")
    groups = {}
    for r in comp.collect():
        groups.setdefault(r["component"], set()).add(r["id"])
    assert sorted(map(sorted, groups.values())) == [["a", "b", "c"], ["d", "e"], ["f", "g"]]


def test_injected_scenarios_detected_end_to_end(spark, tmp_path):
    events, truth = generate_events(40000, Config(seed=21), load_merchants())
    df = spark.createDataFrame([(e["tx_id"], e["type"], e["payer_wallet"], e["payee_id"], e["device_id"], e["city"],
                                 e["channel"], e["status"], float(e["amount_mad"])) for e in events], COLS)
    v, e, orphans = build_graph_tables(df, read_merchants(spark, MERCH))
    assert orphans.count() == 0
    det, _, _ = detect_all(spark, e.cache(), Thresholds(), "dataframe")
    rep = evaluate(det.cache(), truth)
    for k in ("shared_device", "collector", "circular_transfer"):
        assert rep[k]["recall"] == 1.0, (k, rep[k])
    assert rep["large_component"]["recall"] == 1.0
    # false positives are reported, not hidden: with the default thresholds the synthetic data yields few of them
    assert sum(rep[k]["false_positives"] for k in rep) <= 3, rep
