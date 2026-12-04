#!/usr/bin/env python3
"""Batch experiments E1-E4: run each configuration on Spark and Flink and record time, CPU, and memory."""
import argparse, csv, json, os, random, subprocess, sys, time

import psutil

HERE = os.path.dirname(os.path.abspath(__file__))
FIELDS = ["experiment", "engine", "engine_version", "workload", "dataset", "image_size", "parallelism",
          "shuffle", "rep", "status", "wall_s", "startup_s", "processing_s", "records_text", "records_image",
          "records_total", "throughput_rps", "cpu_s", "cpu_avg_pct", "rss_avg_mb", "rss_peak_mb",
          "windows", "alerts", "agreement", "timestamp"]


def run_job(cmd, timeout, interval=0.25):
    """Run cmd, sampling CPU and RSS of its process tree. Returns (exit_code, wall_s, cpu_s, rss_avg, rss_peak)."""
    t0 = time.time()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    root = psutil.Process(proc.pid)
    cpu_by_pid, rss_samples = {}, []
    log = []

    def sample():
        try:
            procs = [root] + root.children(recursive=True)
        except psutil.Error:
            return
        rss = 0
        for p in procs:
            try:
                t = p.cpu_times()
                cpu_by_pid[p.pid] = max(cpu_by_pid.get(p.pid, 0.0), t.user + t.system)
                rss += p.memory_info().rss
            except psutil.Error:
                pass
        if rss:
            rss_samples.append(rss)

    import threading
    reader = threading.Thread(target=lambda: log.extend(proc.stdout), daemon=True)
    reader.start()
    while proc.poll() is None:
        sample()
        if time.time() - t0 > timeout:
            for p in [root] + root.children(recursive=True):
                try:
                    p.kill()
                except psutil.Error:
                    pass
            break
        time.sleep(interval)
    proc.wait()
    reader.join(timeout=5)
    wall = time.time() - t0
    mb = 1024 * 1024
    rss_avg = sum(rss_samples) / len(rss_samples) / mb if rss_samples else 0.0
    rss_peak = max(rss_samples) / mb if rss_samples else 0.0
    return proc.returncode, wall, sum(cpu_by_pid.values()), rss_avg, rss_peak, "".join(log)


def run_config(eng, wl, data, par, shuffle, memory, timeout, logdir, tag, spark_python, flink_python):
    """Run one batch job and return a result row (also used by the web interface)."""
    os.makedirs(logdir, exist_ok=True)
    py = spark_python if eng == "spark" else flink_python
    job = os.path.join(HERE, "jobs", f"{eng}_job.py")
    res_json = os.path.join(logdir, tag + ".json")
    cmd = [py, job, "--data", data, "--workload", wl, "--parallelism", str(par), "--memory", memory, "--out", res_json]
    if eng == "flink":
        cmd += ["--shuffle", shuffle]
    code, wall, cpu, rss_avg, rss_peak, log = run_job(cmd, timeout)
    open(os.path.join(logdir, tag + ".log"), "w").write(log)
    row = {k: "" for k in FIELDS}
    row.update(engine=eng, workload=wl, dataset=os.path.basename(os.path.normpath(data)), parallelism=par,
               shuffle=shuffle if eng == "flink" else "", wall_s=round(wall, 3), cpu_s=round(cpu, 2),
               cpu_avg_pct=round(100 * cpu / wall, 1) if wall else "", rss_avg_mb=round(rss_avg, 1),
               rss_peak_mb=round(rss_peak, 1), timestamp=time.strftime("%Y-%m-%d %H:%M:%S"))
    if code == 0 and os.path.exists(res_json):
        r = json.load(open(res_json))
        for k in ("engine_version", "startup_s", "processing_s", "records_text", "records_image",
                  "records_total", "windows", "alerts", "agreement"):
            row[k] = r.get(k, "")
        row["throughput_rps"] = round(r["records_total"] / r["processing_s"], 1) if r["processing_s"] else ""
        row["status"] = "ok"
    else:
        row["status"] = f"failed({code})"
    return row


def plan(args):
    """List of (experiment, engine, workload, dataset_dir, image_size, parallelism, shuffle)."""
    runs = []
    main = os.path.join(args.data_root, "main")
    exps = [e.strip().upper() for e in args.exp.split(",")]
    if "E1" in exps:
        for w in ("text", "image", "mixed"):
            for eng in ("spark", "flink"):
                runs.append(("E1", eng, w, main, "main", args.parallelism, "blocking"))
    if "E2" in exps:
        for size in args.sizes:
            d = os.path.join(args.data_root, f"size{size}")
            for eng in ("spark", "flink"):
                runs.append(("E2", eng, "image", d, size, args.parallelism, "blocking"))
    if "E3" in exps:
        for p in args.scale:
            for eng in ("spark", "flink"):
                runs.append(("E3", eng, "mixed", main, "main", p, "blocking"))
    if "E4" in exps:
        for mode in ("blocking", "pipelined"):
            runs.append(("E4", "flink", "mixed", main, "main", args.parallelism, mode))
    for r in runs:
        if not os.path.isdir(r[3]):
            sys.exit(f"Dataset folder {r[3]} is missing. Run prepare_data.py first (see README).")
    return runs


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--exp", default="E1,E2,E3,E4")
    ap.add_argument("--data-root", default="data")
    ap.add_argument("--results", default="results")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1, help="1 = one discarded run per engine before measuring")
    ap.add_argument("--parallelism", type=int, default=4)
    ap.add_argument("--scale", default="1,2,4", help="parallelism levels for E3")
    ap.add_argument("--sizes", default="64,128,256", help="image sizes (px) for E2")
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--timeout", type=int, default=3600, help="seconds before a run is killed")
    ap.add_argument("--spark-python", default=os.environ.get("HB_SPARK_PY", os.path.join(HERE, ".venv-spark", "bin", "python")))
    ap.add_argument("--flink-python", default=os.environ.get("HB_FLINK_PY", os.path.join(HERE, ".venv-flink", "bin", "python")))
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()
    args.scale = [int(x) for x in args.scale.split(",")]
    args.sizes = [int(x) for x in args.sizes.split(",")]

    os.makedirs(os.path.join(args.results, "logs"), exist_ok=True)
    out_csv = os.path.join(args.results, "runs.csv")
    new = not os.path.exists(out_csv)
    fh = open(out_csv, "a", newline="")
    wr = csv.DictWriter(fh, fieldnames=FIELDS)
    if new:
        wr.writeheader()

    configs = plan(args)
    rnd = random.Random(args.seed)
    warm = []
    for c in configs:
        if c[1] not in [w[1] for w in warm]:
            warm.append(c)
    schedule = [(c, -1) for c in warm][: len(warm) if args.warmup else 0]
    for rep in range(args.reps):
        order = configs[:]
        rnd.shuffle(order)
        schedule += [(c, rep) for c in order]
    total, t_start = len(schedule), time.time()
    print(f"{len(configs)} configurations x {args.reps} repetitions + {len(warm) if args.warmup else 0} warm-up runs = {total} runs")
    for done, ((exp, eng, wl, data, size, par, shuffle), rep) in enumerate(schedule, 1):
        tag = f"{exp}_{eng}_{wl}_s{size}_p{par}_{shuffle}_r{rep}"
        label = "warm-up" if rep < 0 else f"rep {rep + 1}/{args.reps}"
        print(f"[{done}/{total}] {exp} {eng:5s} {wl:5s} size={size} p={par} {shuffle if eng == 'flink' else ''} ({label}) ...", end=" ", flush=True)
        row = run_config(eng, wl, data, par, shuffle, args.memory, args.timeout, os.path.join(args.results, "logs"),
                         tag, args.spark_python, args.flink_python)
        left = (time.time() - t_start) / done * (total - done)
        if rep < 0:
            print(f"{row['wall_s']:.1f}s (discarded)")
            continue
        row.update(experiment=exp, image_size=size, rep=rep + 1)
        if row["status"] == "ok":
            print(f"{row['processing_s']:.1f}s processing, {row['wall_s']:.1f}s total; about {left / 60:.0f} min left")
        else:
            print(f"FAILED; see {tag}.log")
        wr.writerow(row)
        fh.flush()
    fh.close()
    print(f"\nDone. Results in {out_csv}. Next: python analyze.py --results {args.results}")


if __name__ == "__main__":
    main()
