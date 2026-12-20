"""Runs the REAL Part-5 transformations on a file-based streaming source (no Kafka / Delta needed).
Validates: JSON validation, dropDuplicates(tx_id,status)+watermark, stream-static enrichment, tumbling / sliding /
session windows, and late-event handling. The Kafka source and Delta sink themselves can only be tested on the cluster."""
import json
import os
import shutil

import pytest
from pyspark.sql import functions as F

from producer import Config, generate_events, load_merchants
from utils.schemas import JSON_READ_OPTIONS, TRANSACTION_SCHEMA
from utils.transformations import (dedup, device_sessions, enrich, is_valid, read_merchants, sliding_rejection,
                                   tumbling_kpis)


@pytest.fixture(scope="module")
def stream_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("stream_in")
    events, _ = generate_events(30000, Config(seed=7), load_merchants())
    chunk = 3000
    for i in range(0, len(events), chunk):
        with open(d / f"part-{i // chunk:02d}.jsonl", "w") as f:
            f.writelines(json.dumps(e) + "\n" for e in events[i:i + chunk])
    # one corrupt line + one invalid enum, to check validation
    with open(d / "part-99.jsonl", "w") as f:
        f.write("{not json}\n")
        f.write(json.dumps({"tx_id": "X", "type": "P2M", "payer_wallet": "W-1", "payee_id": "M-001",
                            "device_id": "D-1", "city": "Rabat", "channel": "FAX", "status": "COMPLETED",
                            "amount_mad": 10, "event_time": "2026-11-15T12:00:00Z"}) + "\n")
    return str(d), events


def run(spark, src, out, query_builder, mode="append", name="q"):
    """Replay the files as a stream, one file per micro-batch, then wait for completion."""
    ck = os.path.join(out, "_ck")
    shutil.rmtree(out, ignore_errors=True)
    df = (spark.readStream.schema(TRANSACTION_SCHEMA).options(**JSON_READ_OPTIONS)
          .option("maxFilesPerTrigger", 1).json(src))
    q = (query_builder(df).writeStream.format("parquet").outputMode(mode)
         .option("path", os.path.join(out, "data")).option("checkpointLocation", ck)
         .trigger(availableNow=True).start())
    q.awaitTermination()
    return spark.read.parquet(os.path.join(out, "data"))


def test_dedup_enrich_silver(spark, stream_dir, tmp_path):
    src, events = stream_dir
    merchants = read_merchants(spark, os.path.join(os.path.dirname(__file__), "..", "producer", "merchants.json"))

    def build(df):
        typed = is_valid(df)
        return enrich(dedup(typed.withWatermark("event_time", "10 minutes"), "literal"), merchants)

    out = run(spark, src, str(tmp_path / "silver"), build)
    from datetime import datetime, timedelta
    ts = lambda e: datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ")
    first = {}
    for i, e in enumerate(events):
        first.setdefault((e["tx_id"], e["status"]), i)
    kept = {(r["tx_id"], r["status"]) for r in out.select("tx_id", "status").collect()}
    assert kept <= set(first)                                              # nothing invented
    # Spark drops events older than the watermark (max event_time of PREVIOUS micro-batches - 10 min).
    # Every event missing from Silver must be such a late event: this verifies "late data = dropped", nothing else is lost.
    missing = set(first) - kept
    assert len(missing) > 0                                                # the generator does produce 10-15 min late events
    for key in missing:
        i = first[key]; chunk = i // 3000
        wm = max(ts(e) for e in events[:chunk * 3000]) - timedelta(minutes=10)
        assert ts(events[i]) <= wm, (key, events[i], wm)
    assert out.select("tx_id", "status").distinct().count() == out.count()
    assert out.filter("type = 'P2P' AND merchant_category IS NOT NULL").count() == 0     # P2P never joined
    assert out.filter("type = 'P2M' AND merchant_category IS NULL").count() == 0         # every P2M enriched
    assert out.filter("type = 'P2P'").count() > 0                                        # ...and P2P not dropped by the join
    assert set(r[0] for r in out.select("amount_band").distinct().collect()) <= {"micro", "standard", "eleve"}
    assert out.filter("tx_id = 'X'").count() == 0                                        # invalid enum filtered


def test_dedup_within_watermark_mode(spark, stream_dir, tmp_path):
    src, events = stream_dir
    out = run(spark, src, str(tmp_path / "dw"),
              lambda df: dedup(is_valid(df).withWatermark("event_time", "10 minutes"), "within_watermark"))
    assert out.select("tx_id", "status").distinct().count() == out.count()


def test_tumbling_and_sliding_and_session(spark, stream_dir, tmp_path):
    src, events = stream_dir

    def base(df):
        return dedup(is_valid(df).withWatermark("event_time", "10 minutes"), "literal")

    tum = run(spark, src, str(tmp_path / "tum"), lambda df: tumbling_kpis(base(df)))
    assert tum.count() > 0
    assert tum.filter("(window_end - window_start) != INTERVAL 10 MINUTES").count() == 0
    sl = run(spark, src, str(tmp_path / "sl"), lambda df: sliding_rejection(base(df)))
    assert sl.count() > 0
    assert sl.filter("(window_end - window_start) != INTERVAL 10 MINUTES").count() == 0
    assert sl.filter("rejection_rate < 0 OR rejection_rate > 1").count() == 0
    se = run(spark, src, str(tmp_path / "se"), lambda df: device_sessions(base(df)))
    assert se.count() > 0
    assert se.filter("session_duration_s < 0 OR nb_events < 1").count() == 0
    # Append mode only emits CLOSED windows (those older than the final watermark), so totals are <= batch truth
    uniq = {(e["tx_id"], e["status"]): e for e in events}.values()
    truth_completed = sum(1 for e in uniq if e["status"] == "COMPLETED")
    assert tum.agg(F.sum("tx_completed")).collect()[0][0] <= truth_completed
