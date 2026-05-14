import os

from pyspark.sql import SparkSession

KAFKA_JARS = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "org.apache.kafka:kafka-clients:3.6.0",
])

CLICKHOUSE_JAR = "com.clickhouse:clickhouse-jdbc:0.6.0"


def get_streaming_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", f"{KAFKA_JARS},{CLICKHOUSE_JAR}")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        # Exactly-once: write-ahead log
        .config("spark.streaming.receiver.writeAheadLog.enable", "true")
        .getOrCreate()
    )
