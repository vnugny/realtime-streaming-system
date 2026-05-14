from datetime import datetime, timezone

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

from streaming.jobs.trip_aggregator import build_5min_aggregation


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("streaming-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


SCHEMA = StructType([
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


def make_row(event_id, event_time, pickup_location, fare_amount, trip_distance=2.0):
    return Row(
        event_id=event_id,
        event_time=event_time,
        vendor_id=1,
        pickup_location=pickup_location,
        dropoff_location=200,
        passenger_count=1,
        trip_distance=trip_distance,
        fare_amount=fare_amount,
        tip_amount=2.0,
        total_amount=fare_amount + 2.0,
        payment_type=1,
        rate_code=1,
    )


def test_aggregation_groups_by_window_and_zone(spark):
    t = datetime(2024, 1, 15, 10, 2, 0, tzinfo=timezone.utc)
    rows = [
        make_row("e1", t, pickup_location=100, fare_amount=10.0),
        make_row("e2", t, pickup_location=100, fare_amount=20.0),
        make_row("e3", t, pickup_location=200, fare_amount=15.0),
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA)
    agg = build_5min_aggregation(df)
    result = agg.collect()

    zone_100 = next(r for r in result if r["location_id"] == 100)
    assert zone_100["trip_count"] == 2
    assert zone_100["avg_fare"] == pytest.approx(15.0)
    assert zone_100["total_fare"] == pytest.approx(30.0)

    zone_200 = next(r for r in result if r["location_id"] == 200)
    assert zone_200["trip_count"] == 1


def test_aggregation_output_columns(spark):
    t = datetime(2024, 1, 15, 10, 2, 0, tzinfo=timezone.utc)
    rows = [make_row("e1", t, pickup_location=100, fare_amount=10.0)]
    df   = spark.createDataFrame(rows, schema=SCHEMA)
    agg  = build_5min_aggregation(df)

    expected = {"window_start", "window_end", "location_id", "trip_count",
                "total_fare", "avg_fare", "avg_distance", "total_passengers"}
    assert set(agg.columns) == expected
