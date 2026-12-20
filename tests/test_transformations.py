import json
import os

import pytest
from pyspark.sql import functions as F

from producer import Config, generate_events, load_merchants
from utils.schemas import TRANSACTION_SCHEMA
from utils.transformations import (amount_band_col, amount_band_py, amount_band_udf, collected_by_category_city,
                                   dedup, enrich, is_valid, read_merchants, read_transactions_json, total_by_city)
from batch.part2_rdd import build_completed_rdd, rdd_avg_by_city, rdd_top_merchants, rdd_total_by_city

MERCH = os.path.join(os.path.dirname(__file__), "..", "producer", "merchants.json")


@pytest.mark.parametrize("amount,band", [(0.01, "micro"), (49.99, "micro"), (50, "standard"), (2000, "standard"),
                                         (2000.01, "eleve"), (15000, "eleve"), (None, None)])
def test_amount_band_python(amount, band):
    assert amount_band_py(amount) == band


def test_amount_band_udf_equals_native(spark):
    rows = [(v,) for v in (0.5, 49.99, 50.0, 1999.99, 2000.0, 2000.01, 9999.0)] + [(None,)]
    df = spark.createDataFrame(rows, "amount_mad double")
    out = df.select("amount_mad", amount_band_udf("amount_mad").alias("u"), amount_band_col("amount_mad").alias("n")).collect()
    assert all(r["u"] == r["n"] for r in out)
    assert [r["n"] for r in out] == ["micro", "micro", "standard", "standard", "standard", "eleve", "eleve", None]


@pytest.fixture(scope="module")
def history(tmp_path_factory, spark):
    events, _ = generate_events(8000, Config(seed=11), load_merchants())
    p = tmp_path_factory.mktemp("h") / "h.jsonl"
    p.write_text("".join(json.dumps(e) + "\n" for e in events) + "{broken\n")     # one corrupt line
    return str(p), events


def test_rdd_matches_python_ground_truth(spark, history):
    path, events = history
    completed = build_completed_rdd(spark.sparkContext, path)[1]
    exp_tot, exp_n = {}, {}
    for e in events:
        if e["status"] == "COMPLETED":
            exp_tot[e["city"]] = exp_tot.get(e["city"], 0) + e["amount_mad"]
            exp_n[e["city"]] = exp_n.get(e["city"], 0) + 1
    got_tot = dict(rdd_total_by_city(completed).collect())
    assert got_tot.keys() == exp_tot.keys()
    assert all(abs(got_tot[c] - exp_tot[c]) < 1e-6 for c in exp_tot)
    got_avg = dict(rdd_avg_by_city(completed).collect())
    assert all(got_avg[c][1] == exp_n[c] and abs(got_avg[c][2] - exp_tot[c] / exp_n[c]) < 1e-6 for c in exp_tot)
    top = rdd_top_merchants(completed)
    exp_m = {}
    for e in events:
        if e["status"] == "COMPLETED" and e["type"] == "P2M":
            exp_m[e["payee_id"]] = exp_m.get(e["payee_id"], 0) + 1
    assert top == sorted(exp_m.items(), key=lambda kv: (-kv[1], kv[0]))[:5]


def test_dataframe_sql_rdd_agree(spark, history):
    path, _ = history
    tx = read_transactions_json(spark, path)
    df = {r["city"]: r["total_amount"] for r in total_by_city(tx).collect()}
    tx.createOrReplaceTempView("t_test")
    sql = {r["city"]: r["total"] for r in spark.sql(
        "SELECT city, ROUND(SUM(amount_mad),2) total FROM t_test WHERE status='COMPLETED' GROUP BY city").collect()}
    rdd = {c: round(v, 2) for c, v in rdd_total_by_city(build_completed_rdd(spark.sparkContext, path)[1]).collect()}
    assert df == sql == rdd


def test_explicit_schema_used_no_inference(spark, history):
    tx = read_transactions_json(spark, history[0])
    assert tx.schema == TRANSACTION_SCHEMA
    assert "_corrupt_record" not in tx.columns


def test_validation_dedup_enrichment_collected(spark, history):
    path, events = history
    tx = read_transactions_json(spark, path)
    merchants = read_merchants(spark, MERCH)
    assert merchants.count() == 300
    clean = dedup(is_valid(tx), "literal")
    assert clean.count() == len({(e["tx_id"], e["status"]) for e in events})        # corrupt row dropped, dups removed
    enr = enrich(clean, merchants)
    assert enr.count() == clean.count()                                             # LEFT join: no row lost or multiplied
    assert enr.filter("type='P2P' AND merchant_category IS NOT NULL").count() == 0
    assert enr.filter("type='P2M' AND merchant_category IS NULL").count() == 0
    coll = collected_by_category_city(enr)
    exp = sum(e["amount_mad"] for e in {(e["tx_id"], e["status"]): e for e in events}.values()
              if e["type"] == "P2M" and e["status"] == "COMPLETED")
    assert abs(coll.agg(F.sum("collected_amount")).collect()[0][0] - exp) < 0.5
