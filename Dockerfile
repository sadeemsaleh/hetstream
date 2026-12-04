# Environment for the benchmark and the web interface (used by Docker Compose and Codespaces)
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless procps curl tar zip unzip git build-essential \
 && rm -rf /var/lib/apt/lists/*
ENV PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1

COPY requirements-spark.txt requirements-flink.txt /tmp/
RUN python -m venv /opt/venv-spark && /opt/venv-spark/bin/pip install -r /tmp/requirements-spark.txt \
 && python -m venv /opt/venv-flink && /opt/venv-flink/bin/pip install -r /tmp/requirements-flink.txt
ENV HB_SPARK_PY=/opt/venv-spark/bin/python HB_FLINK_PY=/opt/venv-flink/bin/python

ENV HB_FLINK_KAFKA_JAR=/opt/jars/flink-sql-connector-kafka-5.0.0-2.2.jar \
    HB_SPARK_KAFKA_PKG=org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1
RUN mkdir -p /opt/jars \
 && curl -fL --retry 5 -o "$HB_FLINK_KAFKA_JAR" \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar \
 && /opt/venv-spark/bin/python -c "from pyspark.sql import SparkSession as S; S.builder.master('local[1]').config('spark.jars.packages','$HB_SPARK_KAFKA_PKG').getOrCreate().stop()"

ENV HB_KAFKA=kafka:9092
WORKDIR /hetbench
COPY . /hetbench
EXPOSE 5000
CMD ["bash"]
