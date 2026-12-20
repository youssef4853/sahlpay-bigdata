import json
import re
from collections import Counter
from datetime import datetime, timedelta

import pytest

from producer import Config, TS_FMT, CATEGORIES, CHANNELS, CITIES, STATUSES, generate_events, generate_merchants, load_merchants

REQUIRED = {"tx_id", "type", "payer_wallet", "payee_id", "device_id", "city", "channel", "status", "amount_mad", "event_time"}


@pytest.fixture(scope="module")
def data():
    return generate_events(30000, Config(seed=123), load_merchants())


def test_merchants_file_exactly_300_with_fields():
    m = load_merchants()
    assert len(m) == 300 and len({x["merchant_id"] for x in m}) == 300
    assert all(set(x) == {"merchant_id", "name", "city", "category", "latitude", "longitude"} for x in m)
    assert {x["category"] for x in m} == set(CATEGORIES)
    assert all(x["city"] in CITIES for x in m)


def test_schema_and_business_rules(data):
    events, _ = data
    mids = {m["merchant_id"] for m in load_merchants()}
    for e in events:
        assert set(e) == REQUIRED
        assert re.fullmatch(r"TX-\d{8}", e["tx_id"])
        assert e["channel"] in CHANNELS and e["status"] in STATUSES and e["city"] in CITIES
        assert isinstance(e["amount_mad"], float) and e["amount_mad"] > 0
        datetime.strptime(e["event_time"], TS_FMT)
        if e["type"] == "P2M":
            assert e["payee_id"] in mids                       # merchant id
        else:
            assert e["type"] == "P2P" and e["payee_id"].startswith("W-") and e["payee_id"] != e["payer_wallet"]
    assert set(Counter(e["status"] for e in events)) == set(STATUSES)


def test_reproducible_with_seed():
    a, _ = generate_events(2000, Config(seed=5), load_merchants())
    b, _ = generate_events(2000, Config(seed=5), load_merchants())
    c, _ = generate_events(2000, Config(seed=6), load_merchants())
    assert a == b and a != c


def test_duplicates_about_2_percent_identical(data):
    events, _ = data
    seen, dups = {}, 0
    for e in events:
        k = (e["tx_id"], e["status"])
        if k in seen:
            dups += 1
            assert seen[k] == e                                 # identical payload
        seen[k] = e
    assert 0.012 < dups / len(events) < 0.03, dups / len(events)


def test_late_events_about_5_percent_up_to_15_min(data):
    events, _ = data
    # emission order == list order; reference time = running max of event_time (events arrive roughly in time order)
    ts = lambda e: datetime.strptime(e["event_time"], TS_FMT)
    run_max, late, max_lag = None, 0, timedelta(0)
    for e in events:
        t = ts(e)
        if run_max is not None and t < run_max - timedelta(seconds=40):   # > coordinated lifecycle jitter
            late += 1
            max_lag = max(max_lag, run_max - t)
        run_max = t if run_max is None else max(run_max, t)
    assert 0.03 < late / len(events) < 0.08, late / len(events)
    assert max_lag <= timedelta(minutes=16)


def test_late_rate_is_configurable():
    ev, _ = generate_events(5000, Config(seed=1, late_rate=0.0, duplicate_rate=0.0), load_merchants())
    ts = [datetime.strptime(e["event_time"], TS_FMT) for e in ev]
    assert all(b >= a - timedelta(seconds=1) for a, b in zip(ts, ts[1:]))   # time-ordered when no late events
    assert len({(e["tx_id"], e["status"]) for e in ev}) == len(ev)         # no duplicates


def test_injected_scenarios_present_in_data(data):
    events, truth = data
    assert len(truth["shared_device"]) == 3 and len(truth["circular_transfer"]) == 3 and len(truth["collector"]) == 3
    dev_wallets = {}
    for e in events:
        dev_wallets.setdefault(e["device_id"], set()).add(e["payer_wallet"])
    for s in truth["shared_device"]:
        assert len(dev_wallets[s["device_id"]]) >= 4
    edges = {(e["payer_wallet"], e["payee_id"]) for e in events if e["type"] == "P2P" and e["status"] == "COMPLETED"}
    for r in truth["circular_transfer"]:
        a, b, c = r["wallets"]
        assert {(a, b), (b, c), (c, a)} <= edges
    senders = {}
    for e in events:
        if e["type"] == "P2P" and e["status"] == "COMPLETED":
            senders.setdefault(e["payee_id"], set()).add(e["payer_wallet"])
    for c in truth["collector"]:
        assert len(senders[c["wallet"]]) >= 20
