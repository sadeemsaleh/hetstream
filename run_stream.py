#!/usr/bin/env python3
"""Streaming experiment E5: replay the data through Kafka at fixed rates and measure per-record latency."""
import argparse, csv, glob, json, multiprocessing as mp, os, random, shutil, signal, subprocess, sys, threading, time, uuid

import psutil
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

HERE = os.path.dirname(os.path.abspath(__file__))
FIELDS = ["engine", "layout", "rate_fps", "rep", "parallelism", "kind", "status", "sent", "received",
          "completeness", "lat_p50_ms", "lat_p95_ms", "lat_p99_ms", "lat_mean_ms", "lat_max_ms",
          "achieved_send_fps", "out_rps", "cpu_avg_pct", "rss_avg_mb", "rss_peak_mb", "ready_s"]


def load_frames(data_dir, limit):
    labels = {}
    for p in sorted(glob.glob(os.path.join(data_dir, "labels", "*.csv"))):
        for line in open(p):
            fid, _idx, _win, lab = line.rstrip("\n").split(",")
            labels[fid] = lab
    frames = []
    for p in sorted(glob.glob(os.path.join(data_dir, "images", "*.jsonl"))):
        for line in open(p):
            r = json.loads(line)
            frames.append((r["frame_id"], r["img"], labels.get(r["frame_id"], "0")))
    frames.sort()
    if not frames:
        sys.exit(f"No prepared data in {data_dir}; run prepare_data.py first.")
    return frames[:limit] if limit else frames


def produce(bootstrap, layout, topics, frames, rate, seconds, t0, q):
    p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 1, "acks": "1", "enable.metrics.push": False,
                  "queue.buffering.max.messages": 1000000, "queue.buffering.max.kbytes": 1048576})
    counts, n, i = {}, 0, 0
    end = t0 + seconds
    while True:
        due = t0 + n / rate
        now = time.time()
        if due >= end:
            break
        if due > now:
            time.sleep(due - now)
        fid, img, lab = frames[i % len(frames)]
        i += 1
        ts = int(time.time() * 1000)
        if layout == "separate":
            msgs = [(topics[0], {"frame_id": fid, "kind": "image", "img": img, "label": None, "ts": ts}),
                    (topics[1], {"frame_id": fid, "kind": "text", "img": None, "label": lab, "ts": ts})]
        else:
            msgs = [(topics[0], {"frame_id": fid, "kind": "rich", "img": img, "label": lab, "ts": ts})]
        for topic, m in msgs:
            while True:
                try:
                    p.produce(topic, key=fid, value=json.dumps(m))
                    break
                except BufferError:
                    p.poll(0.01)
            counts.setdefault(m["kind"], []).append(ts)
        p.poll(0)
        n += 1
    p.flush(60)
    q.put({"counts": counts, "frames": n, "elapsed": time.time() - t0})


def kill_tree(proc):
    try:
        parent = psutil.Process(proc.pid)
        kids = parent.children(recursive=True)
        for k in kids + [parent]:
            try:
                k.send_signal(signal.SIGTERM)
            except psutil.NoSuchProcess:
                pass
        gone, alive = psutil.wait_procs(kids + [parent], timeout=15)
        for k in alive:
            k.kill()
    except psutil.NoSuchProcess:
        pass


class Sampler(threading.Thread):
    """Samples CPU time and RSS of the engine's process tree; only samples inside [t_from, t_to] count."""

    def __init__(self, pid):
        super().__init__(daemon=True)
        self.root, self.stop, self.samples = psutil.Process(pid), threading.Event(), []

    def run(self):
        while not self.stop.is_set():
            try:
                procs = [self.root] + self.root.children(recursive=True)
                cpu, rss = 0.0, 0
                for p in procs:
                    try:
                        t = p.cpu_times()
                        cpu += t.user + t.system
                        rss += p.memory_info().rss
                    except psutil.NoSuchProcess:
                        pass
                self.samples.append((time.time(), cpu, rss))
            except psutil.NoSuchProcess:
                return
            time.sleep(0.5)

    def window(self, t_from, t_to):
        s = [x for x in self.samples if t_from <= x[0] <= t_to]
        if len(s) < 2:
            return None, None, None
        cpu = (s[-1][1] - s[0][1]) / (s[-1][0] - s[0][0]) * 100
        rss = [x[2] / 2**20 for x in s]
        return cpu, sum(rss) / len(rss), max(rss)


def pct(xs, q):
    if not xs:
        return None
    xs = sorted(xs)
    k = (len(xs) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def run_one(a, engine, layout, rate, rep, frames, logdir):
    rid = uuid.uuid4().hex[:8]
    in_topics = [f"het-{rid}-img", f"het-{rid}-txt"] if layout == "separate" else [f"het-{rid}-rich"]
    out_topic = f"het-{rid}-out"
    admin = AdminClient({"bootstrap.servers": a.bootstrap, "enable.metrics.push": False})
    new = [NewTopic(t, num_partitions=a.parallelism, replication_factor=1) for t in in_topics]
    # the broker stamps the arrival time of each result, so latency is measured outside the engine
    new.append(NewTopic(out_topic, num_partitions=a.parallelism, replication_factor=1,
                        config={"message.timestamp.type": "LogAppendTime"}))
    for f in admin.create_topics(new).values():
        f.result(30)

    work = os.path.join("/tmp", f"hetbench-{rid}")
    os.makedirs(work, exist_ok=True)
    ready = os.path.join(work, "ready")
    if engine == "spark":
        cmd = [a.spark_python, os.path.join(HERE, "jobs", "spark_stream.py"), "--checkpoint", os.path.join(work, "ckpt")]
    elif engine in ("flink", "flink-lowlat"):
        cmd = [a.flink_python, os.path.join(HERE, "jobs", "flink_stream.py"), "--group", f"g-{rid}"]
        if engine == "flink-lowlat":
            cmd += ["--bundle-ms", str(a.lowlat_ms)]
    else:
        cmd = [a.spark_python, os.path.join(HERE, "jobs", "python_stream.py"), "--group", f"g-{rid}"]
    cmd += ["--bootstrap", a.bootstrap, "--topics", ",".join(in_topics), "--out-topic", out_topic,
            "--parallelism", str(a.parallelism), "--memory", a.memory, "--ready-file", ready]
    log = open(os.path.join(logdir, f"{engine}-{layout}-{rate}-r{rep}-{rid}.log"), "w")
    t_launch = time.time()
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    sampler = Sampler(proc.pid)
    sampler.start()

    results, probes_seen = [], threading.Event()
    stop_consume = threading.Event()
    last_msg = [time.time()]

    def consume():
        c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"collector-{rid}",
                      "auto.offset.reset": "earliest", "enable.auto.commit": False, "enable.metrics.push": False})
        c.subscribe([out_topic])
        while not stop_consume.is_set():
            m = c.poll(0.2)
            if m is None or m.error():
                continue
            last_msg[0] = time.time()
            r = json.loads(m.value())
            if r.get("kind") == "probe":
                probes_seen.set()
                continue
            results.append((r["kind"], r["ts"], m.timestamp()[1]))
        c.close()

    consumer = threading.Thread(target=consume, daemon=True)
    consumer.start()

    status = "ok"
    prod = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 0, "enable.metrics.push": False})
    # measure only after a probe record has passed through the job, so start-up is excluded
    while not probes_seen.is_set():
        if proc.poll() is not None:
            status = "job exited"
            break
        if time.time() - t_launch > a.ready_timeout:
            status = "not ready"
            break
        for t in in_topics:
            prod.produce(t, value=json.dumps({"frame_id": "probe", "kind": "probe", "img": None,
                                              "label": None, "ts": int(time.time() * 1000)}))
        prod.flush(5)
        probes_seen.wait(0.5)
    ready_s = time.time() - t_launch

    info = None
    if status == "ok":
        ctx = mp.get_context("spawn")
        q = ctx.Queue()
        t0 = time.time() + 3.0
        pp = ctx.Process(target=produce, args=(a.bootstrap, layout, in_topics, frames, rate,
                                              a.warmup_s + a.measure_s, t0, q))
        pp.start()
        info = q.get()
        pp.join()
        m_from, m_to = t0 + a.warmup_s, t0 + a.warmup_s + a.measure_s
        t_drain = time.time()
        while time.time() - last_msg[0] < a.quiet_s and time.time() - t_drain < a.drain_max_s:
            time.sleep(0.5)
        if proc.poll() is not None:
            status = "job exited"
    stop_consume.set()
    consumer.join(10)
    sampler.stop.set()
    kill_tree(proc)
    log.close()
    try:
        for f in admin.delete_topics(in_topics + [out_topic]).values():
            f.result(30)
    except Exception:
        pass
    shutil.rmtree(work, ignore_errors=True)

    rows = []
    if info is None:
        rows.append({"engine": engine, "layout": layout, "rate_fps": rate, "rep": rep, "parallelism": a.parallelism,
                     "kind": "", "status": status, "ready_s": round(ready_s, 2)})
        return rows
    cpu, rss_avg, rss_peak = sampler.window(m_from, m_to)
    lo, hi = int(m_from * 1000), int(m_to * 1000)
    for kind, sent_ts in info["counts"].items():
        sent = sum(1 for t in sent_ts if lo <= t < hi)
        lats = [arr - ts for k, ts, arr in results if k == kind and lo <= ts < hi]
        rows.append({
            "engine": engine, "layout": layout, "rate_fps": rate, "rep": rep, "parallelism": a.parallelism,
            "kind": kind, "status": status, "sent": sent, "received": len(lats),
            "completeness": round(len(lats) / sent, 4) if sent else None,
            "lat_p50_ms": pct(lats, .50), "lat_p95_ms": pct(lats, .95), "lat_p99_ms": pct(lats, .99),
            "lat_mean_ms": sum(lats) / len(lats) if lats else None, "lat_max_ms": max(lats) if lats else None,
            "achieved_send_fps": round(info["frames"] / info["elapsed"], 1),
            "out_rps": round(len(lats) / a.measure_s, 1),
            "cpu_avg_pct": round(cpu, 1) if cpu is not None else None,
            "rss_avg_mb": round(rss_avg, 1) if rss_avg else None,
            "rss_peak_mb": round(rss_peak, 1) if rss_peak else None,
            "ready_s": round(ready_s, 2)})
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=os.environ.get("HB_KAFKA", "kafka:9092"))
    ap.add_argument("--data", default="data/main")
    ap.add_argument("--results", default="results")
    ap.add_argument("--engines", default="spark,flink,flink-lowlat,python",
                    help="flink-lowlat = Flink with small UDF bundle and buffer timeouts; python = single-process baseline")
    ap.add_argument("--lowlat-ms", type=int, default=10)
    ap.add_argument("--layouts", default="separate,rich")
    ap.add_argument("--rates", default="100,400,1000", help="input rates in frames per second")
    ap.add_argument("--reps", type=int, default=2)
    ap.add_argument("--parallelism", type=int, default=4)
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--warmup-s", type=int, default=20)
    ap.add_argument("--measure-s", type=int, default=60)
    ap.add_argument("--quiet-s", type=int, default=15, help="drain ends after this long without output")
    ap.add_argument("--drain-max-s", type=int, default=180)
    ap.add_argument("--ready-timeout", type=int, default=300)
    ap.add_argument("--max-frames", type=int, default=0)
    ap.add_argument("--spark-python", default=os.environ.get("HB_SPARK_PY", os.path.join(HERE, ".venv-spark", "bin", "python")))
    ap.add_argument("--flink-python", default=os.environ.get("HB_FLINK_PY", os.path.join(HERE, ".venv-flink", "bin", "python")))
    ap.add_argument("--seed", type=int, default=11)
    a = ap.parse_args()

    md = AdminClient({"bootstrap.servers": a.bootstrap, "enable.metrics.push": False}).list_topics(timeout=15)
    print(f"Kafka at {a.bootstrap}: {len(md.brokers)} broker(s)")
    frames = load_frames(a.data, a.max_frames)
    os.makedirs(a.results, exist_ok=True)
    logdir = os.path.join(a.results, "stream_logs")
    os.makedirs(logdir, exist_ok=True)
    out = os.path.join(a.results, "stream_runs.csv")
    new = not os.path.exists(out)
    fh = open(out, "a", newline="")
    w = csv.DictWriter(fh, fieldnames=FIELDS)
    if new:
        w.writeheader()

    configs = [(e, l, int(r), rep) for rep in range(1, a.reps + 1) for e in a.engines.split(",")
               for l in a.layouts.split(",") for r in a.rates.split(",")]
    random.Random(a.seed).shuffle(configs)
    per = a.warmup_s + a.measure_s + 60
    print(f"{len(configs)} runs, about {len(configs) * per / 3600:.1f} h; {len(frames)} frames loaded")
    t_start = time.time()
    for i, (e, l, r, rep) in enumerate(configs, 1):
        print(f"[{i}/{len(configs)}] {e:5s} {l:8s} {r:4d} frames/s (rep {rep}) ...", end=" ", flush=True)
        rows = run_one(a, e, l, r, rep, frames, logdir)
        for row in rows:
            w.writerow(row)
        fh.flush()
        summ = ", ".join(f"{x['kind']} p95 {x['lat_p95_ms']:.0f} ms, {x['received']}/{x['sent']} received"
                         for x in rows if x.get("lat_p95_ms") is not None)
        left = (time.time() - t_start) / i * (len(configs) - i)
        print((summ or rows[0]["status"]) + f"; about {left / 60:.0f} min left")
    print(f"\nDone. Results in {out}")


if __name__ == "__main__":
    main()
