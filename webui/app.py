#!/usr/bin/env python3
"""HetStream web interface. Run: python webui/app.py --port 5000"""
import argparse, csv, json, os, queue, random, shutil, subprocess, sys, tarfile, threading, time, traceback, uuid
from types import SimpleNamespace

from flask import Flask, abort, jsonify, redirect, render_template, request, url_for

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import run_bench  # noqa: E402
import run_stream  # noqa: E402

DATA = os.path.join(ROOT, "data")
UI = os.path.join(ROOT, "results", "ui")
SPARK_PY = os.environ.get("HB_SPARK_PY", os.path.join(ROOT, ".venv-spark", "bin", "python"))
FLINK_PY = os.environ.get("HB_FLINK_PY", os.path.join(ROOT, ".venv-flink", "bin", "python"))
KAFKA = os.environ.get("HB_KAFKA", "kafka:9092")
MEMORY = os.environ.get("HB_MEMORY", "4g")
ENGINE_NAMES = {"spark": "Spark", "flink": "Flink", "flink-lowlat": "Flink (low-latency)", "python": "Python baseline"}

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 4 * 1024 ** 3
jobs = queue.Queue()
lock = threading.Lock()


def sub_dir(sid):
    return os.path.join(UI, sid)


def load(sid):
    p = os.path.join(sub_dir(sid), "submission.json")
    return json.load(open(p)) if os.path.exists(p) else None


def save(sub):
    with lock:
        p = os.path.join(sub_dir(sub["id"]), "submission.json")
        json.dump(sub, open(p + ".tmp", "w"), indent=2)
        os.replace(p + ".tmp", p)


def all_subs():
    if not os.path.isdir(UI):
        return []
    subs = [load(s) for s in os.listdir(UI)]
    return sorted([s for s in subs if s], key=lambda s: s["created"], reverse=True)


def prepared_datasets():
    out = []
    if os.path.isdir(DATA):
        for root, dirs, files in os.walk(DATA):
            if "meta.json" in files:
                m = json.load(open(os.path.join(root, "meta.json")))
                out.append({"path": os.path.relpath(root, ROOT), "frames": m.get("frames"), "source": m.get("source")})
            if root.count(os.sep) - DATA.count(os.sep) >= 2:
                dirs[:] = []
    return sorted(out, key=lambda d: d["path"])


def mean(xs):
    xs = [float(x) for x in xs if x not in ("", None)]
    return sum(xs) / len(xs) if xs else None


def std(xs):
    xs = [float(x) for x in xs if x not in ("", None)]
    if len(xs) < 2:
        return 0.0 if xs else None
    m = sum(xs) / len(xs)
    return (sum((x - m) ** 2 for x in xs) / (len(xs) - 1)) ** 0.5


def r(x, d=3):
    return None if x is None else round(x, d)


def batch_summary(sub, eng):
    rows = [x for x in sub.get("rows", []) if x["engine"] == eng and x["status"] == "ok"]
    if not rows:
        return None
    first = rows[0]
    return {
        "engine": ENGINE_NAMES[eng], "engine_version": first.get("engine_version"), "mode": "batch (files)",
        "workload": sub["config"]["workload"], "parallelism": sub["config"]["parallelism"],
        "datasets_processed": [t for t, k in (("images", "records_image"), ("csv", "records_text")) if int(first.get(k) or 0)],
        "images_processed": int(first.get("records_image") or 0), "csv_rows_processed": int(first.get("records_text") or 0),
        "total_records_processed": int(first.get("records_total") or 0),
        "repetitions": len(rows),
        "processing_time_seconds": r(mean(x["processing_s"] for x in rows)),
        "processing_time_seconds_std": r(std(x["processing_s"] for x in rows)),
        "startup_time_seconds": r(mean(x["startup_s"] for x in rows)),
        "end_to_end_time_seconds": r(mean(x["wall_s"] for x in rows)),
        "throughput_records_per_sec": r(mean(x["throughput_rps"] for x in rows), 1),
        "cpu_percent_avg": r(mean(x["cpu_avg_pct"] for x in rows), 1),
        "memory_rss_mb_avg": r(mean(x["rss_avg_mb"] for x in rows), 1),
        "memory_rss_mb_peak": r(max(float(x["rss_peak_mb"]) for x in rows), 1),
        "windows": int(first.get("windows") or 0), "alerts": int(first.get("alerts") or 0),
    }


def stream_summary(sub, eng):
    rows = [x for x in sub.get("rows", []) if x["engine"] == eng and x.get("status") == "ok" and x.get("kind")]
    if not rows:
        return None
    out = {"engine": ENGINE_NAMES[eng], "mode": "stream (Kafka)", "layout": sub["config"]["layout"],
           "input_rate_frames_per_sec": sub["config"]["rate"], "parallelism": sub["config"]["parallelism"],
           "repetitions": len({x["rep"] for x in rows}), "latency_ms": {}}
    for kind in sorted({x["kind"] for x in rows}):
        k = [x for x in rows if x["kind"] == kind]
        out["latency_ms"][kind] = {"p50": r(mean(x["lat_p50_ms"] for x in k), 1), "p95": r(mean(x["lat_p95_ms"] for x in k), 1),
                                   "p99": r(mean(x["lat_p99_ms"] for x in k), 1),
                                   "records_sent": sum(int(x["sent"]) for x in k), "records_received": sum(int(x["received"]) for x in k)}
    out["cpu_percent_avg"] = r(mean(x["cpu_avg_pct"] for x in rows), 1)
    out["memory_rss_mb_avg"] = r(mean(x["rss_avg_mb"] for x in rows), 1)
    out["engine_ready_seconds"] = r(mean(x["ready_s"] for x in rows), 1)
    return out


def summaries(sub):
    f = batch_summary if sub["config"]["mode"] == "batch" else stream_summary
    return {e: f(sub, e) for e in sub["config"]["engines"]}


def prepare_upload(sub):
    d = sub_dir(sub["id"])
    raw = os.path.join(d, "upload")
    os.makedirs(raw, exist_ok=True)
    with tarfile.open(os.path.join(d, "images.tar")) as t:
        t.extractall(raw, filter="data")
    shutil.copy(os.path.join(d, "labels.csv"), os.path.join(raw, "labels.csv"))
    out = os.path.join(d, "dataset")
    cmd = [SPARK_PY, os.path.join(ROOT, "prepare_data.py"), "--upload", raw, "--out", out]
    if sub["config"].get("max_frames"):
        cmd += ["--max-frames", str(sub["config"]["max_frames"])]
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError("Preparing the upload failed:\n" + p.stdout[-2000:] + p.stderr[-2000:])
    shutil.rmtree(raw, ignore_errors=True)
    return out


def worker():
    while True:
        sid = jobs.get()
        sub = load(sid)
        try:
            sub["status"] = "running"
            sub["step"] = "Preparing the dataset"
            save(sub)
            data = prepare_upload(sub) if sub["config"]["source"] == "upload" else os.path.join(ROOT, sub["config"]["dataset"])
            sub["dataset_meta"] = json.load(open(os.path.join(data, "meta.json")))
            run_eval(sub, data)
            sub["status"] = "done"
            sub["step"] = "Finished"
        except Exception as e:  # noqa: BLE001
            sub["status"] = "failed"
            sub["step"] = str(e)[:2000]
            traceback.print_exc()
        sub["finished"] = time.time()
        sub["summaries"] = summaries(sub)
        save(sub)
        json.dump(sub["summaries"], open(os.path.join(sub_dir(sid), "summary.json"), "w"), indent=2)


def run_eval(sub, data):
    c = sub["config"]
    logdir = os.path.join(sub_dir(sub["id"]), "logs")
    engines, reps = c["engines"], c["reps"]
    sub["progress"] = {e: 0 for e in engines}
    rnd = random.Random(7)
    if c["mode"] == "stream":
        a = SimpleNamespace(bootstrap=KAFKA, parallelism=c["parallelism"], memory=MEMORY, warmup_s=c["warmup_s"],
                            measure_s=c["measure_s"], quiet_s=15, drain_max_s=180, ready_timeout=300, lowlat_ms=10,
                            spark_python=SPARK_PY, flink_python=FLINK_PY)
        frames = run_stream.load_frames(data, 0)
    for rep in range(1, reps + 1):
        order = engines[:]
        rnd.shuffle(order)
        for eng in order:
            sub["step"] = f"{ENGINE_NAMES[eng]}: repetition {rep} of {reps}"
            save(sub)
            if c["mode"] == "batch":
                row = run_bench.run_config(eng, c["workload"], data, c["parallelism"], "blocking", MEMORY, 3600, logdir,
                                           f"{eng}_r{rep}", SPARK_PY, FLINK_PY)
                row.update(rep=rep, experiment="UI")
                sub["rows"].append(row)
            else:
                os.makedirs(logdir, exist_ok=True)
                for row in run_stream.run_one(a, eng, c["layout"], c["rate"], rep, frames, logdir):
                    sub["rows"].append({k: ("" if v is None else v) for k, v in row.items()})
            sub["progress"][eng] = int(100 * rep / reps)
            sub["summaries"] = summaries(sub)
            save(sub)


@app.route("/")
def index():
    return render_template("index.html", datasets=prepared_datasets(), engines=ENGINE_NAMES)


@app.post("/start")
def start():
    f = request.form
    mode = f.get("mode", "batch")
    engines = [e for e in ENGINE_NAMES if f.get(f"eng_{e}")]
    if mode == "batch":
        engines = [e for e in engines if e in ("spark", "flink")]
    if not engines:
        return render_template("index.html", datasets=prepared_datasets(), engines=ENGINE_NAMES,
                               error="Choose at least one engine.")
    sid = time.strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:4]
    os.makedirs(sub_dir(sid), exist_ok=True)
    tar, lab = request.files.get("images"), request.files.get("labels")
    if tar and tar.filename and lab and lab.filename:
        tar.save(os.path.join(sub_dir(sid), "images.tar"))
        lab.save(os.path.join(sub_dir(sid), "labels.csv"))
        source, dataset, name = "upload", "", f"{tar.filename} + {lab.filename}"
    elif f.get("dataset"):
        source, dataset, name = "prepared", f["dataset"], f["dataset"]
    else:
        shutil.rmtree(sub_dir(sid))
        return render_template("index.html", datasets=prepared_datasets(), engines=ENGINE_NAMES,
                               error="Upload both an image archive (TAR) and a CSV file, or choose a prepared dataset.")
    sub = {"id": sid, "created": time.time(), "status": "queued", "step": "Waiting for earlier evaluations",
           "dataset_name": name, "rows": [], "progress": {e: 0 for e in engines},
           "config": {"mode": mode, "engines": engines, "source": source, "dataset": dataset,
                      "workload": f.get("workload", "mixed"), "layout": f.get("layout", "separate"),
                      "rate": int(f.get("rate", 200)), "parallelism": int(f.get("parallelism", 4)),
                      "reps": int(f.get("reps", 1)), "warmup_s": int(f.get("warmup_s", 15)),
                      "measure_s": int(f.get("measure_s", 45)), "max_frames": int(f.get("max_frames") or 0)}}
    save(sub)
    jobs.put(sid)
    return redirect(url_for("submission", sid=sid))


@app.route("/submission/<sid>")
def submission(sid):
    sub = load(sid) or abort(404)
    return render_template("submission.html", sub=sub, names=ENGINE_NAMES)


@app.route("/api/submission/<sid>")
def api_submission(sid):
    sub = load(sid) or abort(404)
    return app.response_class(json.dumps({k: sub.get(k) for k in ("status", "step", "progress", "summaries")}),
                              mimetype="application/json")


@app.route("/submissions")
def submissions():
    return render_template("submissions.html", subs=all_subs(), names=ENGINE_NAMES)


@app.route("/dashboard")
def dashboard():
    subs = [s for s in all_subs() if s.get("summaries")]
    batch, stream = {}, {}
    for s in subs:
        for e, m in (s.get("summaries") or {}).items():
            if not m:
                continue
            if s["config"]["mode"] == "batch":
                b = batch.setdefault(e, {"time": [], "tput": [], "cpu": [], "mem": []})
                b["time"].append(m["processing_time_seconds"]); b["tput"].append(m["throughput_records_per_sec"])
                b["cpu"].append(m["cpu_percent_avg"]); b["mem"].append(m["memory_rss_mb_avg"])
            else:
                for kind, l in m["latency_ms"].items():
                    stream.setdefault(e, {}).setdefault(kind, []).append(l["p95"])
    bdata = {e: {k: mean(v) for k, v in batch[e].items()} for e in ENGINE_NAMES if e in batch}
    sdata = {e: {k: mean(v) for k, v in stream[e].items()} for e in ENGINE_NAMES if e in stream}
    counts = {"batch": sum(1 for s in subs if s["config"]["mode"] == "batch"),
              "stream": sum(1 for s in subs if s["config"]["mode"] == "stream")}
    return render_template("dashboard.html", bdata=bdata, sdata=sdata, names=ENGINE_NAMES, counts=counts)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=5000)
    a = ap.parse_args()
    os.makedirs(UI, exist_ok=True)
    for s in all_subs():
        if s["status"] in ("queued", "running"):
            s["status"], s["step"] = "failed", "Interrupted by a restart of the interface"
            save(s)
    threading.Thread(target=worker, daemon=True).start()
    app.run(host=a.host, port=a.port, threaded=True)


if __name__ == "__main__":
    main()
