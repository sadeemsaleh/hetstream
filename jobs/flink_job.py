#!/usr/bin/env python3
"""Batch job on Flink. Workloads: text, image, mixed (images joined with labels per window)."""
import argparse, json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import common  # noqa: E402
from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment  # noqa: E402
from pyflink.table.udf import udf  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--workload", choices=["text", "image", "mixed"], required=True)
    ap.add_argument("--parallelism", type=int, default=4)
    ap.add_argument("--shuffle", choices=["blocking", "pipelined"], default="blocking")
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    t_start = time.time()
    env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    conf = env.get_config()
    conf.set("parallelism.default", str(a.parallelism))
    conf.set("python.executable", sys.executable)
    conf.set("python.client.executable", sys.executable)
    conf.set("execution.batch-shuffle-mode",
             "ALL_EXCHANGES_BLOCKING" if a.shuffle == "blocking" else "ALL_EXCHANGES_PIPELINED")
    conf.set("taskmanager.memory.process.size", a.memory)
    # the adaptive batch scheduler allows only blocking exchanges and may change parallelism
    conf.set("jobmanager.scheduler", "Default")
    env.add_python_file(os.path.join(HERE, "common.py"))

    env.create_temporary_function("parse_label", udf(common.parse_label, result_type=DataTypes.INT()))
    env.create_temporary_function("predict_closed", udf(common.predict_closed, result_type=DataTypes.INT()))
    data = os.path.abspath(a.data)
    env.execute_sql(f"""
        CREATE TEMPORARY TABLE labels_raw (frame_id STRING, idx BIGINT, win BIGINT, label_raw STRING)
        WITH ('connector' = 'filesystem', 'path' = 'file://{data}/labels', 'format' = 'csv')""")
    env.execute_sql(f"""
        CREATE TEMPORARY TABLE images_raw (frame_id STRING, idx BIGINT, win BIGINT, img STRING)
        WITH ('connector' = 'filesystem', 'path' = 'file://{data}/images', 'format' = 'json')""")
    t_ready = time.time()

    labels = "SELECT frame_id, win, parse_label(label_raw) AS label FROM labels_raw"
    images = "SELECT frame_id, win, predict_closed(img) AS pred FROM images_raw"
    if a.workload == "text":
        sql = f"SELECT win, COUNT(*) AS n, AVG(CAST(label AS DOUBLE)) AS closed_ratio FROM ({labels}) GROUP BY win"
    elif a.workload == "image":
        sql = f"SELECT win, COUNT(*) AS n, AVG(CAST(pred AS DOUBLE)) AS closed_ratio FROM ({images}) GROUP BY win"
    else:
        sql = f"""
            SELECT i.win, COUNT(*) AS n,
                   AVG(CAST(i.pred AS DOUBLE)) AS closed_ratio,
                   AVG(CAST(l.label AS DOUBLE)) AS label_ratio,
                   AVG(CAST(CASE WHEN i.pred = l.label THEN 1 ELSE 0 END AS DOUBLE)) AS agreement
            FROM ({images}) AS i JOIN ({labels}) AS l ON i.frame_id = l.frame_id
            GROUP BY i.win"""

    with env.execute_sql(sql).collect() as it:
        rows = [tuple(r) for r in it]
    t_done = time.time()

    n_frames = sum(r[1] for r in rows)
    n_text = n_frames if a.workload in ("text", "mixed") else 0
    n_img = n_frames if a.workload in ("image", "mixed") else 0
    alerts = sum(1 for r in rows if r[2] > common.ALERT_RATIO)
    agreement = (sum(r[4] * r[1] for r in rows) / n_frames) if a.workload == "mixed" and n_frames else None
    try:
        import importlib.metadata as md
        version = md.version("apache-flink")
    except Exception:
        version = "unknown"

    res = {"engine": "flink", "engine_version": version, "workload": a.workload, "parallelism": a.parallelism,
           "shuffle": a.shuffle, "startup_s": round(t_ready - t_start, 3),
           "processing_s": round(t_done - t_ready, 3), "records_text": n_text, "records_image": n_img,
           "records_total": n_text + n_img, "windows": len(rows), "alerts": alerts,
           "agreement": None if agreement is None else round(agreement, 4)}
    json.dump(res, open(a.out, "w"), indent=2)
    print(json.dumps(res))


if __name__ == "__main__":
    main()
