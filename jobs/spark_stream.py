#!/usr/bin/env python3
"""Streaming job on Spark: reads records from Kafka and writes one result per record to Kafka."""
import argparse, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import common  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType  # noqa: E402

TYPES = {"string": StringType(), "bigint": LongType()}
SCHEMA = StructType([StructField(n, TYPES[t]) for n, t in common.STREAM_FIELDS])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topics", default="", help="comma-separated input topics")
    ap.add_argument("--out-topic", default="")
    ap.add_argument("--in-dir", default="")
    ap.add_argument("--out-dir", default="")
    ap.add_argument("--checkpoint", required=True)
    ap.add_argument("--parallelism", type=int, default=4)
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--ready-file", default="")
    a = ap.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    b = (SparkSession.builder.master(f"local[{a.parallelism}]").appName("hetbench-stream")
         .config("spark.driver.memory", a.memory)
         .config("spark.sql.shuffle.partitions", str(a.parallelism))
         .config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true"))
    if a.source == "kafka":
        b = b.config("spark.jars.packages",
                     os.environ.get("HB_SPARK_KAFKA_PKG", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.addPyFile(os.path.join(HERE, "common.py"))

    openness = F.udf(common.stream_openness, DoubleType())
    closed = F.udf(common.stream_closed, IntegerType())

    if a.source == "kafka":
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", a.bootstrap)
               .option("subscribe", a.topics)
               .option("startingOffsets", "earliest")
               .option("failOnDataLoss", "false")
               .load())
        rec = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r")).select("r.*")
    else:
        rec = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(a.in_dir)

    out = rec.select("frame_id", "kind", "ts",
                     openness(F.col("img")).alias("openness"),
                     closed(F.col("label")).alias("closed"))

    if a.source == "kafka":
        q = (out.select(F.col("frame_id").alias("key"),
                        F.to_json(F.struct("frame_id", "kind", "ts", "openness", "closed")).alias("value"))
             .writeStream.format("kafka")
             .option("kafka.bootstrap.servers", a.bootstrap)
             .option("topic", a.out_topic)
             .option("kafka.linger.ms", "0")
             .option("checkpointLocation", a.checkpoint)
             .start())
    else:
        q = (out.writeStream.format("json").option("path", a.out_dir)
             .option("checkpointLocation", a.checkpoint).start())

    if a.ready_file:
        open(a.ready_file, "w").write(str(time.time()))
    q.awaitTermination()


if __name__ == "__main__":
    main()
