import os

from pyspark.sql import SparkSession

KAFKA_JARS = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "org.apache.kafka:kafka-clients:3.6.0",
])

# clickhouse-jdbc alone does not pull an HTTP transport, so Spark's JDBC writer
# fails at connect time with "no suitable driver / no http client". The
# http-client + httpclient5 coordinates supply it. Keep this list identical to
# the --packages passed in docker-compose.yml and the Makefile.
CLICKHOUSE_JAR = ",".join([
    "com.clickhouse:clickhouse-jdbc:0.6.0",
    "com.clickhouse:clickhouse-http-client:0.6.0",
    "org.apache.httpcomponents.client5:httpclient5:5.2.1",
])


def get_streaming_spark(app_name: str) -> SparkSession:
    # Master is intentionally not set here — it comes from spark-submit
    # (--master local[*] in the containers, or a standalone/K8s master in
    # production). If --packages was already passed to spark-submit, the
    # spark.jars.packages below is a harmless no-op (same coordinates).
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", f"{KAFKA_JARS},{CLICKHOUSE_JAR}")
        # Writable Ivy dir so --packages resolves inside a read-only container
        .config("spark.jars.ivy", os.environ.get("SPARK_IVY_DIR", "/tmp/.ivy2"))
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        # Structured Streaming checkpoints (not the legacy DStream WAL) provide
        # offset/state recovery; each job sets its own checkpointLocation.
        .getOrCreate()
    )
