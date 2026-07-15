"""
Spark Structured Streaming job: nyc-taxi-anomalies (Kafka) → ClickHouse.

Closes the loop the README architecture diagram promises: `anomaly_stream`
publishes detected anomalies to the `nyc-taxi-anomalies` Kafka topic (so they
can also fan out to alerting), and this job consumes that topic and lands the
rows in ClickHouse's `streaming.anomalies` table for the Grafana dashboard.

Kept as a separate job (rather than writing to ClickHouse directly from
`anomaly_stream`) so the Kafka topic remains the integration point for any
downstream alerting consumer — the same append-only, replayable contract the
rest of the pipeline uses.

Usage:
    spark-submit streaming/jobs/anomaly_sink.py \
        --kafka-servers kafka:9092 \
        --clickhouse-url jdbc:clickhouse://clickhouse:8123/streaming
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import DataFrame, functions as F

from sink.clickhouse_writer import write_to_clickhouse
from streaming.jobs.anomaly_stream import ANOMALY_SCHEMA, OUT_TOPIC
from streaming.utils.spark_session import get_streaming_spark


def parse_anomaly_stream(df: DataFrame) -> DataFrame:
    """Decode the JSON anomaly envelope produced by anomaly_stream into the
    column layout of the ClickHouse `anomalies` table."""
    return (
        df.select(F.from_json(F.col("value").cast("string"), ANOMALY_SCHEMA).alias("a"))
          .select("a.*")
          .filter(F.col("anomaly_type").isNotNull())
    )


def foreach_batch_writer(clickhouse_url: str, table: str):
    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        write_to_clickhouse(batch_df, clickhouse_url, table, batch_id)
    return write_batch


def run(kafka_servers: str, checkpoint_path: str, clickhouse_url: str) -> None:
    spark = get_streaming_spark("anomaly-sink")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", OUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
    anomalies = parse_anomaly_stream(raw)

    query = (
        anomalies.writeStream
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .option("checkpointLocation", f"{checkpoint_path}/anomaly_sink")
        .foreachBatch(foreach_batch_writer(clickhouse_url, "anomalies"))
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka-servers",  default="kafka:9092")
    parser.add_argument("--checkpoint",     default="/tmp/checkpoints/anomaly-sink")
    parser.add_argument("--clickhouse-url", default="jdbc:clickhouse://clickhouse:8123/streaming")
    args = parser.parse_args()
    run(args.kafka_servers, args.checkpoint, args.clickhouse_url)
