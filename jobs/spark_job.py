#!/usr/bin/env python3
"""Batch job on Spark. Workloads: text, image, mixed (images joined with labels per window)."""
import argparse, json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

import common  # noqa: E402
from pyspark.sql import SparkSession, functions as F, types as T  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--workload", choices=["text", "image", "mixed"], required=True)
    ap.add_argument("--parallelism", type=int, default=4)
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    t_start = time.time()
    spark = (SparkSession.builder.appName(f"hetbench-{a.workload}")
             .master(f"local[{a.parallelism}]")
             .config("spark.driver.memory", a.memory)
             .config("spark.sql.shuffle.partitions", str(a.parallelism))
             .config("spark.default.parallelism", str(a.parallelism))
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.adaptive.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.addPyFile(os.path.join(HERE, "common.py"))
    t_ready = time.time()

    labels_schema = T.StructType([T.StructField("frame_id", T.StringType()), T.StructField("idx", T.LongType()),
                                  T.StructField("win", T.LongType()), T.StructField("label_raw", T.StringType())])
    images_schema = T.StructType([T.StructField("frame_id", T.StringType()), T.StructField("idx", T.LongType()),
                                  T.StructField("win", T.LongType()), T.StructField("img", T.StringType())])
    parse_label = F.udf(common.parse_label, T.IntegerType())
    predict_closed = F.udf(common.predict_closed, T.IntegerType())

    n_text = n_img = 0
    if a.workload in ("text", "mixed"):
        labels = (spark.read.csv(os.path.join(a.data, "labels"), schema=labels_schema)
                  .select("frame_id", "win", parse_label("label_raw").alias("label")))
    if a.workload in ("image", "mixed"):
        images = (spark.read.schema(images_schema).json(os.path.join(a.data, "images"))
                  .select("frame_id", "win", predict_closed("img").alias("pred")))

    if a.workload == "text":
        result = labels.groupBy("win").agg(F.count("*").alias("n"), F.avg("label").alias("closed_ratio"))
    elif a.workload == "image":
        result = images.groupBy("win").agg(F.count("*").alias("n"), F.avg("pred").alias("closed_ratio"))
    else:
        joined = images.join(labels.drop("win"), on="frame_id", how="inner")
        result = joined.groupBy("win").agg(
            F.count("*").alias("n"), F.avg("pred").alias("closed_ratio"), F.avg("label").alias("label_ratio"),
            F.avg((F.col("pred") == F.col("label")).cast("int")).alias("agreement"))

    rows = result.collect()
    t_done = time.time()

    n_frames = sum(r["n"] for r in rows)
    if a.workload in ("text", "mixed"):
        n_text = n_frames
    if a.workload in ("image", "mixed"):
        n_img = n_frames
    alerts = sum(1 for r in rows if r["closed_ratio"] > common.ALERT_RATIO)
    agreement = (sum(r["agreement"] * r["n"] for r in rows) / n_frames) if a.workload == "mixed" and n_frames else None

    res = {"engine": "spark", "engine_version": spark.version, "workload": a.workload,
           "parallelism": a.parallelism, "startup_s": round(t_ready - t_start, 3),
           "processing_s": round(t_done - t_ready, 3), "records_text": n_text, "records_image": n_img,
           "records_total": n_text + n_img, "windows": len(rows), "alerts": alerts,
           "agreement": None if agreement is None else round(agreement, 4)}
    json.dump(res, open(a.out, "w"), indent=2)
    print(json.dumps(res))
    spark.stop()


if __name__ == "__main__":
    main()
