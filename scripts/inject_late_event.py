#!/usr/bin/env python3
"""Part 4 late-event demo. Sends to Kafka (1) a 'current' event to move the watermark forward, then (2) an event whose
event_time is 15 minutes older than the newest event time. Watch the `[PROGRESS late_demo]` lines of part4_streaming.py:
eventTime.watermark advances after (1); after (2) the late row is discarded (numRowsDroppedByWatermark / unchanged state).
  python3 scripts/inject_late_event.py --bootstrap localhost:9094"""
import argparse, json, time
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer

ap = argparse.ArgumentParser(); ap.add_argument("--bootstrap", default="localhost:9094"); ap.add_argument("--topic", default="transactions")
ap.add_argument("--late-minutes", type=int, default=15); ap.add_argument("--wait", type=int, default=25)
a = ap.parse_args()
p = Producer({"bootstrap.servers": a.bootstrap})
fmt = "%Y-%m-%dT%H:%M:%SZ"
def ev(tag, t):
    return {"tx_id": f"TX-DEMO-{tag}", "type": "P2P", "payer_wallet": "W-10001", "payee_id": "W-10002", "device_id": "D-demo",
            "city": "Rabat", "channel": "APP", "status": "COMPLETED", "amount_mad": 123.45, "event_time": t.strftime(fmt)}
now = datetime.now(timezone.utc)
p.produce(a.topic, key="TX-DEMO-NOW", value=json.dumps(ev("NOW", now))); p.flush()
print(f"sent CURRENT event  event_time={now.strftime(fmt)}  -> watermark will become ~{(now - timedelta(minutes=10)).strftime(fmt)}")
time.sleep(a.wait)
late = now - timedelta(minutes=a.late_minutes)
p.produce(a.topic, key="TX-DEMO-LATE", value=json.dumps(ev("LATE", late))); p.flush()
print(f"sent LATE event     event_time={late.strftime(fmt)}  ({a.late_minutes} min behind; older than the watermark => dropped)")
