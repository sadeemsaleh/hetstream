#!/usr/bin/env python3
"""Streaming job on Flink: reads records from Kafka and writes one result per record to Kafka."""
import argparse, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import common  # noqa: E402
from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment  # noqa: E402
from pyflink.table.udf import udf  # noqa: E402

COLS = ", ".join(f"{n} {t.upper()}" for n, t in common.STREAM_FIELDS)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topics", default="", help="comma-separated input topics")
    ap.add_argument("--out-topic", default="")
    ap.add_argument("--in-dir", default="")
    ap.add_argument("--group", default="hetbench")
    ap.add_argument("--parallelism", type=int, default=4)
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--ready-file", default="")
    ap.add_argument("--bundle-ms", type=int, default=0,
                    help="if > 0, flush Python UDF bundles and network buffers after this many ms (low-latency setting)")
    ap.add_argument("--kafka-jar", default=os.environ.get("HB_FLINK_KAFKA_JAR", ""))
    a = ap.parse_args()

    env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    conf = env.get_config()
    conf.set("parallelism.default", str(a.parallelism))
    conf.set("python.executable", sys.executable)
    conf.set("python.client.executable", sys.executable)
    conf.set("taskmanager.memory.process.size", a.memory)
    if a.bundle_ms > 0:
        # by default Flink buffers Python UDF input for up to 1000 ms; flink-lowlat lowers it
        conf.set("python.fn-execution.bundle.time", str(a.bundle_ms))
        conf.set("execution.buffer-timeout.interval", f"{a.bundle_ms} ms")
    if a.source == "kafka":
        if not a.kafka_jar or not os.path.exists(a.kafka_jar):
            sys.exit("Flink Kafka connector jar not found; set HB_FLINK_KAFKA_JAR or --kafka-jar")
        conf.set("pipeline.jars", "file://" + os.path.abspath(a.kafka_jar))
    env.add_python_file(os.path.join(HERE, "common.py"))
    env.create_temporary_function("openness", udf(common.stream_openness, result_type=DataTypes.DOUBLE()))
    env.create_temporary_function("closed", udf(common.stream_closed, result_type=DataTypes.INT()))

    if a.source == "kafka":
        topics = ";".join(t for t in a.topics.split(",") if t)
        env.execute_sql(f"""
            CREATE TEMPORARY TABLE src ({COLS}) WITH (
              'connector' = 'kafka', 'topic' = '{topics}',
              'properties.bootstrap.servers' = '{a.bootstrap}', 'properties.group.id' = '{a.group}',
              'scan.startup.mode' = 'earliest-offset',
              'format' = 'json', 'json.ignore-parse-errors' = 'true')""")
        env.execute_sql(f"""
            CREATE TEMPORARY TABLE sink (frame_id STRING, kind STRING, ts BIGINT, openness DOUBLE, closed INT)
            WITH ('connector' = 'kafka', 'topic' = '{a.out_topic}',
                  'properties.bootstrap.servers' = '{a.bootstrap}', 'properties.linger.ms' = '0',
                  'format' = 'json')""")
    else:
        env.execute_sql(f"""
            CREATE TEMPORARY TABLE src ({COLS}) WITH (
              'connector' = 'filesystem', 'path' = 'file://{os.path.abspath(a.in_dir)}',
              'format' = 'json', 'source.monitor-interval' = '1s')""")
        env.execute_sql("""
            CREATE TEMPORARY TABLE sink (frame_id STRING, kind STRING, ts BIGINT, openness DOUBLE, closed INT)
            WITH ('connector' = 'print')""")

    result = env.execute_sql(
        "INSERT INTO sink SELECT frame_id, kind, ts, openness(img), closed(label) FROM src")
    if a.ready_file:
        open(a.ready_file, "w").write(str(time.time()))
    result.wait()


if __name__ == "__main__":
    main()
