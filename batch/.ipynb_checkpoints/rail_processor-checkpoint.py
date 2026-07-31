"""
rail_processor.py - Stage 2b: Rail Network + Passenger Traffic batch processing.

Loads and enriches:
  • OSi 250k Rail Network CSV  (geometric rail line segments)
  • CSO TCA02 Rail Traffic CSV (historical passenger volumes 1981–present)

Analyses:
  B1. Traffic trend analysis – year-on-year % change in passenger-km
  B2. Statistical summary of network segment lengths
  B3. Correlation analysis between traffic types (passengers vs freight)
"""

import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, LongType
)

from config.config import (
    LOCAL_RAW, AZURE_CONTAINER_PROCESSED, MONGO_URI, MONGO_DB,
    MONGO_COLLECTIONS,
)
from utils.spark_utils import get_spark_session, stop_spark
from utils.azure_utils import ensure_containers
from utils.logger import get_logger

logger = get_logger(__name__)

# ── Schema definitions ─────────────────────────────────────────────────────────

NETWORK_SCHEMA = StructType([
    StructField("OBJECTID",      IntegerType(), True),
    StructField("FCsubtype",     IntegerType(), True),
    StructField("LEN",           DoubleType(),  True),
    StructField("Shape__Length", DoubleType(),  True),
])

TRAFFIC_SCHEMA = StructType([
    StructField("STATISTIC",        StringType(), True),
    StructField("Statistic_Label",  StringType(), True),
    StructField("TLIST",            StringType(), True),
    StructField("Year",             IntegerType(), True),
    StructField("C02196V02652",     StringType(), True),
    StructField("State",            StringType(), True),
    StructField("UNIT",             StringType(), True),
    StructField("VALUE",            LongType(),   True),
])


def load_rail_network(spark: SparkSession) -> DataFrame:
    path = LOCAL_RAW["rail_network"]
    logger.info("Loading rail network CSV: %s", path)
    df = (
        spark.read
        .option("header", "true")
        .option("encoding", "UTF-8")
        .option("sep", ",")
        .csv(path)
    )
    # Strip BOM from column names if present
    clean_cols = [c.replace("\ufeff", "").replace("\xef\xbb\xbf", "") for c in df.columns]
    df = df.toDF(*clean_cols)
    # Cast columns to correct types
    if "OBJECTID" in df.columns:
        df = df.withColumn("OBJECTID", F.col("OBJECTID").cast("integer"))
    if "FCsubtype" in df.columns:
        df = df.withColumn("FCsubtype", F.col("FCsubtype").cast("integer"))
    if "LEN" in df.columns:
        df = df.withColumn("LEN", F.col("LEN").cast("double"))
    if "Shape__Length" in df.columns:
        df = df.withColumn("Shape__Length", F.col("Shape__Length").cast("double"))
    return df


def load_rail_traffic(spark: SparkSession) -> DataFrame:
    path = LOCAL_RAW["rail_traffic"]
    logger.info("Loading rail traffic CSV: %s", path)
    raw = (
        spark.read
        .option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("encoding", "UTF-8")
        .option("multiLine", "true")
        .csv(path)
    )
    # Strip BOM from column names
    clean_cols = [c.replace("\ufeff", "").strip() for c in raw.columns]
    raw = raw.toDF(*clean_cols)
    # Rename columns to match schema (strip quotes / spaces)
    rename_map = {
        "STATISTIC":          "STATISTIC",
        "Statistic Label":    "Statistic_Label",
        "TLIST(A1)":          "TLIST",
        "Year":               "Year",
        "C02196V02652":       "C02196V02652",
        "State":              "State",
        "UNIT":               "UNIT",
        "VALUE":              "VALUE",
    }
    for old, new in rename_map.items():
        if old in raw.columns and old != new:
            raw = raw.withColumnRenamed(old, new)

    return (
        raw.withColumn("Year",  F.col("Year").cast(IntegerType()))
           .withColumn("VALUE", F.col("VALUE").cast(LongType()))
           .dropna(subset=["Year", "VALUE"])
    )


# ── Cleaning ───────────────────────────────────────────────────────────────────

def clean_network(df: DataFrame) -> DataFrame:
    """Remove null geometry rows, add _id and segment_km column."""
    return (
        df.dropna(subset=["LEN", "Shape__Length"])
          .filter(F.col("LEN") > 0)
          .withColumn("segment_km", F.round(F.col("Shape__Length") / 1000.0, 3))
          .withColumn("_id", F.col("OBJECTID").cast(StringType()))
    )


def clean_traffic(df: DataFrame) -> DataFrame:
    """Filter out invalid/missing values and add _id."""
    return (
        df.filter(F.col("VALUE").isNotNull())
          .filter(F.col("Year").between(1960, 2030))
          .withColumn("_id", F.concat(F.col("STATISTIC"), F.lit("_"), F.col("Year").cast(StringType())))
    )


# ── Analytical queries ─────────────────────────────────────────────────────────

def analysis_traffic_trend(traffic: DataFrame) -> DataFrame:
    """
    B1: Year-on-year % change in rail passenger-km.

    Answers: Has rail passenger demand in Ireland grown consistently,
    and which years saw the largest shocks (e.g. recessions, COVID)?
    """
    logger.info("Running B1: passenger traffic trend with YoY change")
    w = Window.partitionBy("STATISTIC").orderBy("Year")

    return (
        traffic.filter(F.col("STATISTIC") == "TCA02C1")   # passenger-km metric
               .withColumn("prev_value", F.lag("VALUE", 1).over(w))
               .withColumn(
                   "yoy_pct_change",
                   F.round(
                       (F.col("VALUE") - F.col("prev_value")) / F.col("prev_value") * 100,
                       2
                   )
               )
               .select("Year", "Statistic_Label", "VALUE", "yoy_pct_change", "UNIT")
               .orderBy("Year")
    )


def analysis_network_statistics(network: DataFrame) -> DataFrame:
    """
    B2: Statistical distribution of rail network segment lengths.
    Shows the variance in rail segment size across the Irish network.
    """
    logger.info("Running B2: network segment statistics")
    return (
        network.agg(
            F.count("OBJECTID").alias("total_segments"),
            F.round(F.sum("segment_km"),  2).alias("total_km"),
            F.round(F.avg("segment_km"),  3).alias("avg_segment_km"),
            F.round(F.min("segment_km"),  3).alias("min_segment_km"),
            F.round(F.max("segment_km"),  3).alias("max_segment_km"),
            F.round(F.stddev("segment_km"), 3).alias("stddev_km"),
        )
        .withColumn("_id", F.lit("network_summary"))
    )


def analysis_traffic_by_metric(traffic: DataFrame) -> DataFrame:
    """
    B3: Pivot traffic data to compare passenger-km vs freight-km trends.
    """
    logger.info("Running B3: traffic breakdown by metric type")
    return (
        traffic.groupBy("Year")
               .pivot("STATISTIC")
               .agg(F.first("VALUE"))
               .orderBy("Year")
               .withColumn("_id", F.col("Year").cast(StringType()))
    )


def write_to_mongo(df: DataFrame, collection: str) -> None:
    from config.config import MONGO_URI, MONGO_DB
    logger.info("Writing to MongoDB: %s", collection)
    (
        df.write
          .format("mongodb")
          .mode("overwrite")
          .option("connection.uri", MONGO_URI)
          .option("database", MONGO_DB)
          .option("collection", collection)
          .save()
    )


def write_to_azure(df: DataFrame, blob_path: str) -> None:
    """Write Parquet locally then attempt Azure upload. Skips Azure gracefully if unavailable."""
    local_out = f"/tmp/processed/{blob_path}"
    os.makedirs(local_out, exist_ok=True)
    try:
        df.write.mode("overwrite").parquet(local_out)
        logger.info("Parquet saved locally: %s", local_out)
    except Exception as exc:
        logger.warning("Parquet write failed: %s", exc)
        return
    try:
        from utils.azure_utils import upload_directory
        from config.config import AZURE_CONTAINER_PROCESSED
        upload_directory(local_out, blob_path, container=AZURE_CONTAINER_PROCESSED)
        logger.info("Azure upload complete: %s", blob_path)
    except Exception as exc:
        logger.warning("Azure upload skipped (unavailable): %s", str(exc)[:120])


def run_rail_pipeline() -> None:
    """
    End-to-end rail network + traffic batch pipeline.
    """
    spark = get_spark_session("IrelandRail-RailData-Batch")
    ensure_containers()

    try:
        # ── Load & clean ──────────────────────────────────────────────────────
        network = clean_network(load_rail_network(spark)).cache()
        traffic = clean_traffic(load_rail_traffic(spark)).cache()

        logger.info("Network segments: %d | Traffic records: %d",
                    network.count(), traffic.count())

        # ── Persist cleaned data → MongoDB ────────────────────────────────────
        write_to_mongo(network, MONGO_COLLECTIONS["rail_network"])
        write_to_mongo(traffic, MONGO_COLLECTIONS["rail_traffic"])

        write_to_azure(network, "rail/cleaned/network")
        write_to_azure(traffic, "rail/cleaned/traffic")

        # ── Analysis B1: Traffic trend ────────────────────────────────────────
        b1 = analysis_traffic_trend(traffic)
        b1.show(30, truncate=False)
        write_to_mongo(b1.withColumn("_id", F.col("Year").cast(StringType())),
                       "analysis_traffic_trend")
        write_to_azure(b1, "rail/analysis/traffic_trend")

        # ── Analysis B2: Network statistics ───────────────────────────────────
        b2 = analysis_network_statistics(network)
        b2.show(truncate=False)
        write_to_mongo(b2, "analysis_network_stats")
        write_to_azure(b2, "rail/analysis/network_stats")

        # ── Analysis B3: Traffic by metric ────────────────────────────────────
        b3 = analysis_traffic_by_metric(traffic)
        b3.show(30, truncate=False)
        write_to_mongo(b3, "analysis_traffic_pivot")
        write_to_azure(b3, "rail/analysis/traffic_pivot")

        logger.info("Rail data batch pipeline completed successfully")

    except Exception as exc:
        logger.error("Rail pipeline failed: %s", exc, exc_info=True)
        raise
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    run_rail_pipeline()