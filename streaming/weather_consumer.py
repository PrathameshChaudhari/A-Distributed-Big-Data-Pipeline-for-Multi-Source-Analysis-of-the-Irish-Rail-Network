"""
weather_consumer.py - Stage 3: Spark Structured Streaming from Kafka.

This file Consumes weather station events from the `ireland-weather-stream` Kafka topic,
applies real-time aggregations (windowed counts, geographic clustering),
and writes results to:
  • MongoDB (weather_stream collection – every micro-batch)
  • Azure Blob Storage (checkpointed Parquet files – continuous append)

Streaming analysis:
  C1. Station event volume per 1-minute tumbling window
  C2. Geographic quadrant coverage (NW / NE / SW / SE Ireland)
  C3. Running total of unique stations observed

Run:
    python -m streaming.weather_consumer
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)

from config.config import (
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_WEATHER,
    MONGO_URI, MONGO_DB, MONGO_COLLECTIONS,
    AZURE_CONTAINER_PROCESSED,
)
from utils.spark_utils import get_spark_session, stop_spark
from utils.logger import get_logger

logger = get_logger(__name__)

# ── Schema for incoming Kafka JSON payload ─────────────────────────────────────

STATION_SCHEMA = StructType([
    StructField("station_id",    StringType(),  True),
    StructField("latitude",      DoubleType(),  True),
    StructField("longitude",     DoubleType(),  True),
    StructField("seen_count",    IntegerType(), True),
    StructField("generated_utc", StringType(),  True),
    StructField("station_count", IntegerType(), True),
    StructField("source",        StringType(),  True),
    StructField("event_ts",      StringType(),  True),
])


def _kafka_source(spark: SparkSession):
    """Subscribe to Kafka topic and return raw streaming DataFrame."""
    logger.info(
        "Connecting to Kafka: servers=%s topic=%s",
        KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_WEATHER
    )
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe",               KAFKA_TOPIC_WEATHER)
        .option("startingOffsets",         "latest")
        .option("failOnDataLoss",          "false")
        .load()
    )


def parse_payload(raw_df):
    """Deserialise JSON from Kafka value bytes into typed columns."""
    return (
        raw_df
        .select(
            F.col("key").cast(StringType()).alias("kafka_key"),
            F.col("timestamp").alias("kafka_ts"),
            F.from_json(F.col("value").cast(StringType()), STATION_SCHEMA).alias("data"),
        )
        .select(
            "kafka_key",
            "kafka_ts",
            F.col("data.station_id").alias("station_id"),
            F.col("data.latitude").alias("latitude"),
            F.col("data.longitude").alias("longitude"),
            F.col("data.seen_count").alias("seen_count"),
            F.col("data.station_count").alias("station_count"),
            F.col("data.source").alias("source"),
            F.to_timestamp(F.col("data.event_ts")).alias("event_ts"),
        )
        .withColumn(
            "quadrant",
            F.when((F.col("latitude") >= 53.5) & (F.col("longitude") <  -8.0), "NW")
             .when((F.col("latitude") >= 53.5) & (F.col("longitude") >= -8.0), "NE")
             .when((F.col("latitude") <  53.5) & (F.col("longitude") <  -8.0), "SW")
             .otherwise("SE")
        )
    )


# ── Streaming sinks ────────────────────────────────────────────────────────────

def _mongo_foreach_writer(collection_name: str):
    """
    Return a ForeachBatchFunction that upserts each micro-batch to MongoDB.
    Using foreachBatch allows us to use the standard MongoDB Spark Connector
    write path even in streaming mode.
    """
    def write_batch(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        logger.info("Writing micro-batch %d to MongoDB:%s", batch_id, collection_name)
        (
            batch_df.write
            .format("mongodb")
            .mode("append")
            .option("connection.uri", MONGO_URI)
            .option("database",       MONGO_DB)
            .option("collection",     collection_name)
            .save()
        )
    return write_batch


def _azure_parquet_writer(blob_prefix: str, checkpoint_prefix: str):
    """Return a streaming write that appends Parquet files to local dir (then Azure)."""
    local_path  = f"/tmp/streaming/{blob_prefix}"
    ckpt_path   = f"/tmp/streaming/checkpoints/{checkpoint_prefix}"

    def write_batch(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        out = f"{local_path}/batch_{batch_id:08d}"
        logger.info("Writing streaming batch %d → %s", batch_id, out)
        batch_df.write.mode("overwrite").parquet(out)
        # Upload this batch to Azure Blob
        from utils.azure_utils import upload_directory
        upload_directory(out, f"{blob_prefix}/batch_{batch_id:08d}",
                         container=AZURE_CONTAINER_PROCESSED)

    return write_batch


def run_streaming_pipeline(timeout_secs: int | None = None) -> None:
    """
    Start Spark Structured Streaming consumer.

    Args:
        timeout_secs: Terminate the stream after this many seconds (None = run forever).
    """
    spark = get_spark_session("IrelandRail-Weather-Streaming")
    os.makedirs("/tmp/streaming/checkpoints", exist_ok=True)

    try:
        raw     = _kafka_source(spark)
        parsed  = parse_payload(raw)

        # ── C1: Windowed station event counts (1-min tumbling window) ──────────
        windowed = (
            parsed
            .withWatermark("kafka_ts", "2 minutes")
            .groupBy(
                F.window("kafka_ts", "1 minute"),
                "quadrant"
            )
            .agg(
                F.count("station_id").alias("event_count"),
                F.approx_count_distinct("station_id").alias("unique_stations"),
                F.avg("seen_count").alias("avg_seen_count"),
            )
            .withColumn("window_start", F.col("window.start"))
            .withColumn("window_end",   F.col("window.end"))
            .drop("window")
        )

        # ── C2: Per-station enriched stream (raw events → MongoDB) ─────────────
        raw_to_mongo = (
            parsed.writeStream
            .outputMode("append")
            .foreachBatch(_mongo_foreach_writer(MONGO_COLLECTIONS["weather_stream"]))
            .option("checkpointLocation", "/tmp/streaming/checkpoints/raw_mongo")
            .trigger(processingTime="10 seconds")
            .start()
        )

        # ── C3: Windowed aggregates → MongoDB ──────────────────────────────────
        agg_to_mongo = (
            windowed.writeStream
            .outputMode("update")
            .foreachBatch(_mongo_foreach_writer("analysis_weather_windows"))
            .option("checkpointLocation", "/tmp/streaming/checkpoints/agg_mongo")
            .trigger(processingTime="30 seconds")
            .start()
        )

        # ── C4: Raw stream → Azure Blob (Parquet) ──────────────────────────────
        raw_to_azure = (
            parsed.writeStream
            .outputMode("append")
            .foreachBatch(_azure_parquet_writer("weather/stream/raw", "raw_azure"))
            .option("checkpointLocation", "/tmp/streaming/checkpoints/raw_azure")
            .trigger(processingTime="30 seconds")
            .start()
        )

        # ── Console sink for development/debugging ─────────────────────────────
        console_q = (
            parsed.writeStream
            .outputMode("append")
            .format("console")
            .option("truncate", "false")
            .option("numRows", "10")
            .trigger(processingTime="10 seconds")
            .start()
        )

        logger.info("Streaming pipeline started – %d active queries", 4)

        if timeout_secs:
            logger.info("Running for %d seconds then stopping", timeout_secs)
            raw_to_mongo.awaitTermination(timeout_secs)
        else:
            raw_to_mongo.awaitTermination()   # block until killed

    except Exception as exc:
        logger.error("Streaming pipeline error: %s", exc, exc_info=True)
        raise
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    import os
    timeout = int(os.getenv("STREAM_TIMEOUT", "0")) or None
    run_streaming_pipeline(timeout_secs=timeout)