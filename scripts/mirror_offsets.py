#!/usr/bin/env python3
"""Part 5 F: Spark keeps Kafka offsets in its CHECKPOINT and does not commit them to Kafka, so
`kafka-consumer-groups.sh --describe` cannot see the pipeline's progress by itself. To compare the two sources of
truth, this script commits the offsets found in a checkpoint `offsets/<batch>` file to a *mirror* consumer group.
  mc cat local/lake/checkpoints/part5_silver_v1/offsets/<N> > /tmp/offsets.txt
  python3 scripts/mirror_offsets.py --offsets-file /tmp/offsets.txt --bootstrap localhost:9094
  kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sahlpay-checkpoint-mirror"""
import argparse, json
from confluent_kafka import Consumer, TopicPartition

ap = argparse.ArgumentParser(); ap.add_argument("--offsets-file", required=True); ap.add_argument("--bootstrap", default="localhost:9094")
ap.add_argument("--group", default="sahlpay-checkpoint-mirror"); a = ap.parse_args()
lines = [l for l in open(a.offsets_file).read().splitlines() if l.strip()]
offsets = json.loads(lines[-1])                      # last line: {"transactions": {"0": 123, "1": 120, "2": 119}}
c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": a.group, "enable.auto.commit": False})
tps = [TopicPartition(t, int(p), int(o)) for t, parts in offsets.items() for p, o in parts.items()]
c.commit(offsets=tps, asynchronous=False); c.close()
print("committed to group", a.group, [(t.topic, t.partition, t.offset) for t in tps])
