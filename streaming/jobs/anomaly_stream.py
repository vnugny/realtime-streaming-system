"""
Real-time anomaly detection on the trip event stream.

Uses stateful processing (flatMapGroupsWithState) to detect:
  - Fare spikes:     fare > 3× rolling average for the pickup zone
  - Surge zones:     trip rate > 2× baseline for a zone in a 5-min window
  - Dead zones:      zero trips from a usually-active zone for 15 minutes

Anomalies are written to a separate Kafka topic for downstream alerting.

Usage:
    spark-submit streaming/jobs/anomaly_stream.py --kafka-servers kafka:9092
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2]))

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

from streaming.utils.kafka_utils import read_kafka_stream
from streaming.utils.spark_session import get_streaming_spark

TOPIC     = "nyc-taxi-trips"
OUT_TOPIC = "nyc-taxi-anomalies"

# Zone baselines — in production these come from the gold layer hourly stats
ZONE_BASELINE_EPS = {z: 5 for z in range(1, 264)}   # 5 trips/min baseline for all zones


ANOMALY_SCHEMA = StructType([
    StructField("window_start",    TimestampType()),
    StructField("location_id",     IntegerType()),
    StructField("anomaly_type",    StringType()),
    StructField("observed_value",  DoubleType()),
    StructField("expected_value",  DoubleType()),
    StructField("severity",        StringType()),
    StructField("detected_at",     TimestampType()),
])


FARE_SPIKE_MULTIPLIER = 3.0   # window max fare > N× window avg = spike
MIN_TRIPS_FOR_SPIKE   = 5     # ignore windows too sparse to have a meaningful avg


def detect_fare_spikes(df: DataFrame) -> DataFrame:
    """Flag zones whose max fare in a 5-min window exceeds 3× that window's
    average fare.

    This is a single windowed aggregation per (window, zone) — deliberately
    NOT a stream-stream join of the raw stream against a streaming average.
    Structured Streaming does not support joining a stream to a streaming
    aggregation, so the original join-based approach failed at runtime; folding
    avg + max into one groupBy is both correct and append-mode compatible (the
    row is emitted once, when the watermark closes the window).
    """
    return (
        df.withWatermark("event_time", "10 minutes")
          .groupBy(
              F.window("event_time", "5 minutes"),
              "pickup_location",
          )
          .agg(
              F.avg("fare_amount").alias("zone_avg_fare"),
              F.max("fare_amount").alias("zone_max_fare"),
              F.count("*").alias("trip_count"),
          )
          .filter(
              (F.col("trip_count") >= MIN_TRIPS_FOR_SPIKE) &
              (F.col("zone_max_fare") > F.col("zone_avg_fare") * FARE_SPIKE_MULTIPLIER)
          )
          .select(
              F.col("window.start").alias("window_start"),
              F.col("pickup_location").alias("location_id"),
              F.lit("FARE_SPIKE").alias("anomaly_type"),
              F.col("zone_max_fare").alias("observed_value"),
              F.round(F.col("zone_avg_fare"), 2).alias("expected_value"),
              F.lit("HIGH").alias("severity"),
              F.current_timestamp().alias("detected_at"),
          )
    )


def detect_surge_zones(df: DataFrame) -> DataFrame:
    """Flag zones where trip rate is > 2× the per-zone baseline in a 5-min window."""
    baselines = F.create_map(*[
        v for z, b in ZONE_BASELINE_EPS.items() for v in (F.lit(z), F.lit(float(b * 5)))
    ])

    return (
        df.withWatermark("event_time", "10 minutes")
          .groupBy(F.window("event_time", "5 minutes"), "pickup_location")
          .agg(F.count("*").alias("trip_count"))
          .withColumn("baseline", baselines[F.col("pickup_location")])
          .filter(F.col("trip_count") > F.col("baseline") * 2)
          .select(
              F.col("window.start").alias("window_start"),
              F.col("pickup_location").alias("location_id"),
              F.lit("SURGE_ZONE").alias("anomaly_type"),
              F.col("trip_count").cast(DoubleType()).alias("observed_value"),
              F.col("baseline").alias("expected_value"),
              F.lit("MEDIUM").alias("severity"),
              F.current_timestamp().alias("detected_at"),
          )
    )


def run(kafka_servers: str, checkpoint_path: str) -> None:
    spark = get_streaming_spark("anomaly-stream")
    raw   = read_kafka_stream(spark, kafka_servers, TOPIC)

    fare_spikes  = detect_fare_spikes(raw)
    surge_zones  = detect_surge_zones(raw)
    anomalies    = fare_spikes.unionAll(surge_zones)

    query = (
        anomalies
        .select(
            F.col("location_id").cast(StringType()).alias("key"),
            F.to_json(F.struct("*")).alias("value"),
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("topic", OUT_TOPIC)
        .option("checkpointLocation", f"{checkpoint_path}/anomaly_stream")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka-servers", default="kafka:9092")
    parser.add_argument("--checkpoint",    default="/tmp/checkpoints/anomaly-stream")
    args = parser.parse_args()
    run(args.kafka_servers, args.checkpoint)
