"""Unit tests for the anomaly-detection transforms.

Runs the Spark transforms over static (batch) DataFrames — same pattern as
test_trip_aggregator. Requires a JVM (Java 17), which CI provides.
"""
from datetime import datetime, timezone

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

from streaming.jobs.anomaly_stream import detect_fare_spikes, detect_surge_zones
from streaming.jobs.anomaly_sink import parse_anomaly_stream


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("anomaly-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


TRIP_SCHEMA = StructType([
    StructField("event_id",         StringType(),    False),
    StructField("event_time",       TimestampType(), False),
    StructField("vendor_id",        IntegerType(),   True),
    StructField("pickup_location",  IntegerType(),   True),
    StructField("dropoff_location", IntegerType(),   True),
    StructField("passenger_count",  IntegerType(),   True),
    StructField("trip_distance",    DoubleType(),    True),
    StructField("fare_amount",      DoubleType(),    True),
    StructField("tip_amount",       DoubleType(),    True),
    StructField("total_amount",     DoubleType(),    True),
    StructField("payment_type",     IntegerType(),   True),
    StructField("rate_code",        IntegerType(),   True),
])

T = datetime(2024, 1, 15, 10, 2, 0, tzinfo=timezone.utc)


def trip(event_id, pickup_location, fare_amount, event_time=T):
    return Row(
        event_id=event_id, event_time=event_time, vendor_id=1,
        pickup_location=pickup_location, dropoff_location=200, passenger_count=1,
        trip_distance=2.0, fare_amount=fare_amount, tip_amount=1.0,
        total_amount=fare_amount + 1.0, payment_type=1, rate_code=1,
    )


class TestFareSpikes:
    def test_flags_zone_with_outlier_fare(self, spark):
        # 5 normal $10 fares + one $90 spike in the same zone/window.
        rows = [trip(f"n{i}", 100, 10.0) for i in range(5)] + [trip("spike", 100, 90.0)]
        df = spark.createDataFrame(rows, schema=TRIP_SCHEMA)

        result = detect_fare_spikes(df).collect()

        assert len(result) == 1
        r = result[0]
        assert r["location_id"] == 100
        assert r["anomaly_type"] == "FARE_SPIKE"
        assert r["observed_value"] == pytest.approx(90.0)      # window max
        assert r["expected_value"] < 30.0                       # window avg, well under max

    def test_no_spike_when_fares_uniform(self, spark):
        rows = [trip(f"n{i}", 100, 10.0) for i in range(6)]
        df = spark.createDataFrame(rows, schema=TRIP_SCHEMA)
        assert detect_fare_spikes(df).count() == 0

    def test_sparse_window_ignored(self, spark):
        # Only 2 trips (< MIN_TRIPS_FOR_SPIKE) — even a big outlier is ignored.
        rows = [trip("n1", 100, 10.0), trip("spike", 100, 90.0)]
        df = spark.createDataFrame(rows, schema=TRIP_SCHEMA)
        assert detect_fare_spikes(df).count() == 0


class TestSurgeZones:
    def test_flags_zone_over_2x_baseline(self, spark):
        # Baseline is 25 trips / 5-min window; threshold is 2× = 50. 60 trips fires.
        rows = [trip(f"s{i}", 100, 12.0) for i in range(60)]
        df = spark.createDataFrame(rows, schema=TRIP_SCHEMA)
        result = detect_surge_zones(df).collect()
        assert len(result) == 1
        assert result[0]["anomaly_type"] == "SURGE_ZONE"
        assert result[0]["observed_value"] == pytest.approx(60.0)

    def test_normal_volume_not_flagged(self, spark):
        rows = [trip(f"s{i}", 100, 12.0) for i in range(10)]
        df = spark.createDataFrame(rows, schema=TRIP_SCHEMA)
        assert detect_surge_zones(df).count() == 0


class TestAnomalySinkParsing:
    def test_parses_json_envelope_into_columns(self, spark):
        payload = (
            '{"window_start":"2024-01-15T10:00:00.000Z","location_id":100,'
            '"anomaly_type":"FARE_SPIKE","observed_value":90.0,"expected_value":12.5,'
            '"severity":"HIGH","detected_at":"2024-01-15T10:05:00.000Z"}'
        )
        df = spark.createDataFrame([Row(value=payload)])
        parsed = parse_anomaly_stream(df.withColumn("value", F.col("value").cast("string")))
        rows = parsed.collect()
        assert len(rows) == 1
        assert rows[0]["location_id"] == 100
        assert rows[0]["anomaly_type"] == "FARE_SPIKE"
        assert set(parsed.columns) == {
            "window_start", "location_id", "anomaly_type",
            "observed_value", "expected_value", "severity", "detected_at",
        }
