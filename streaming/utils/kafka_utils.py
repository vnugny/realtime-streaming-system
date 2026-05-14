from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

TRIP_EVENT_SCHEMA = StructType([
    StructField("event_id",         StringType(),    False),
    StructField("event_time",       StringType(),    False),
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


def read_kafka_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    starting_offsets: str = "latest",
) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 10_000)
        .load()
        .select(F.from_json(F.col("value").cast("string"), TRIP_EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .filter(F.col("event_time").isNotNull())
        .filter(F.col("fare_amount") > 0)
    )
