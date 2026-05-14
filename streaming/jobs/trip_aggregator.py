"""
Spark Structured Streaming job: windowed trip aggregations → ClickHouse.

Windows:
  - 5-minute tumbling window: trip count, avg fare, total revenue per zone
  - 1-minute sliding window (5-min slide): peak zone detection

Exactly-once guarantee:
  - Kafka source with idempotent producer settings
  - ClickHouse sink via foreachBatch with deduplication on window_start + location_id

Usage:
    spark-submit streaming/jobs/trip_aggregator.py \
        --kafka-servers kafka:9092 \
        --checkpoint s3a://checkpoints/trip-aggregator
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import DataFrame, functions as F

from sink.clickhouse_writer import write_to_clickhouse
from streaming.utils.kafka_utils import read_kafka_stream
from streaming.utils.spark_session import get_streaming_spark

TOPIC = "nyc-taxi-trips"


def build_5min_aggregation(df: DataFrame) -> DataFrame:
    return (
        df.withWatermark("event_time", "10 minutes")
          .groupBy(
              F.window("event_time", "5 minutes").alias("window"),
              F.col("pickup_location"),
          )
          .agg(
              F.count("*").alias("trip_count"),
              F.sum("fare_amount").alias("total_fare"),
              F.avg("fare_amount").alias("avg_fare"),
              F.avg("trip_distance").alias("avg_distance"),
              F.sum("passenger_count").alias("total_passengers"),
          )
          .select(
              F.col("window.start").alias("window_start"),
              F.col("window.end").alias("window_end"),
              F.col("pickup_location").alias("location_id"),
              "trip_count",
              "total_fare",
              "avg_fare",
              "avg_distance",
              "total_passengers",
          )
    )


def foreach_batch_writer(clickhouse_url: str, table: str):
    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        write_to_clickhouse(batch_df, clickhouse_url, table, batch_id)
    return write_batch


def run(kafka_servers: str, checkpoint_path: str, clickhouse_url: str) -> None:
    spark = get_streaming_spark("trip-aggregator")

    raw = read_kafka_stream(spark, kafka_servers, TOPIC)
    agg = build_5min_aggregation(raw)

    query = (
        agg.writeStream
           .outputMode("update")
           .trigger(processingTime="30 seconds")
           .option("checkpointLocation", f"{checkpoint_path}/trip_aggregator")
           .foreachBatch(foreach_batch_writer(clickhouse_url, "trip_aggregations"))
           .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka-servers",   default="kafka:9092")
    parser.add_argument("--checkpoint",      default="s3a://checkpoints/trip-aggregator")
    parser.add_argument("--clickhouse-url",  default="jdbc:clickhouse://clickhouse:8123/streaming")
    args = parser.parse_args()
    run(args.kafka_servers, args.checkpoint, args.clickhouse_url)
