#!/usr/bin/env python3
"""Streaming baseline: the same per-record functions in one Python process, without an engine."""
import argparse, json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import common  # noqa: E402
from confluent_kafka import Consumer, Producer  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topics", required=True)
    ap.add_argument("--out-topic", required=True)
    ap.add_argument("--group", default="hetbench-python")
    ap.add_argument("--ready-file", default="")
    ap.add_argument("--parallelism", type=int, default=1)
    ap.add_argument("--memory", default="")
    a = ap.parse_args()
    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": a.group, "auto.offset.reset": "earliest", "enable.metrics.push": False})
    c.subscribe([t for t in a.topics.split(",") if t])
    p = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 0, "enable.metrics.push": False})
    if a.ready_file:
        open(a.ready_file, "w").write(str(time.time()))
    while True:
        m = c.poll(0.1)
        if m is None or m.error():
            continue
        r = json.loads(m.value())
        out = {"frame_id": r.get("frame_id"), "kind": r.get("kind"), "ts": r.get("ts"),
               "openness": common.stream_openness(r.get("img")), "closed": common.stream_closed(r.get("label"))}
        p.produce(a.out_topic, key=out["frame_id"], value=json.dumps(out))
        p.poll(0)


if __name__ == "__main__":
    main()
