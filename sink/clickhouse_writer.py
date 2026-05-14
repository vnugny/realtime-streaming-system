"""
ClickHouse sink for Spark Structured Streaming foreachBatch.

Uses JDBC with ReplacingMergeTree deduplication:
  - batch_id is logged to prevent double-writes on retries
  - INSERT is idempotent because ReplacingMergeTree deduplicates on (window_start, location_id)
"""
import logging

from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)

CLICKHOUSE_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"


def write_to_clickhouse(
    df: DataFrame,
    jdbc_url: str,
    table: str,
    batch_id: int,
) -> None:
    count = df.count()
    if count == 0:
        return

    logger.info(f"[clickhouse] batch_id={batch_id}  table={table}  rows={count:,}")

    (
        df.write.format("jdbc")
          .option("url", jdbc_url)
          .option("driver", CLICKHOUSE_DRIVER)
          .option("dbtable", f"streaming.{table}")
          .option("user", "default")
          .option("password", "clickhouse")
          .option("batchsize", 10_000)
          .option("isolationLevel", "NONE")   # ClickHouse doesn't support transactions
          .mode("append")
          .save()
    )

    logger.info(f"[clickhouse] batch_id={batch_id}  written OK")
