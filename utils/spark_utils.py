"""
spark_utils.py - Spark session factory with MongoDB and Azure configurations.
"""

from pyspark.sql import SparkSession
from config.config import (
    SPARK_APP_NAME, SPARK_MASTER, SPARK_LOG_LEVEL,
    MONGO_URI, MONGO_DB,
    AZURE_CONNECTION_STRING,
)
from utils.logger import get_logger

logger = get_logger(__name__)


def get_spark_session(app_name: str | None = None,
                      enable_hive: bool = False) -> SparkSession:
    """
    Build and return a SparkSession configured for:
        - MongoDB Spark Connector (read/write)
        - Azure Blob Storage via hadoop-azure
        - Kafka streaming support

    Args:
        app_name:    Override the default application name.
        enable_hive: Enable Hive support (requires Hive metastore).

    Returns:
        Configured SparkSession instance.
    """
    name = app_name or SPARK_APP_NAME
    logger.info("Initialising SparkSession: %s  master=%s", name, SPARK_MASTER)

    builder = (
        SparkSession.builder
        .appName(name)
        .master(SPARK_MASTER)
        # ── MongoDB connector ──────────────────────────────────────────────────
        .config("spark.mongodb.read.connection.uri",  f"{MONGO_URI}{MONGO_DB}")
        .config("spark.mongodb.write.connection.uri", f"{MONGO_URI}{MONGO_DB}")
        # ── Azure Blob Storage via WASB (Azurite for local dev) ────────────────
        .config("fs.azure.account.auth.type", "SharedKey")
        .config(
            "spark.hadoop.fs.azure",
            "org.apache.hadoop.fs.azure.NativeAzureFileSystem",
        )
        # ── Kafka integration ──────────────────────────────────────────────────
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.streaming.schemaInference", "true")
        # ── Performance tuning ─────────────────────────────────────────────────
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
    )

    if enable_hive:
        builder = builder.enableHiveSupport()

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(SPARK_LOG_LEVEL)
    logger.info("SparkSession ready (version %s)", spark.version)
    return spark


def stop_spark(spark: SparkSession) -> None:
    """Gracefully stop a SparkSession."""
    logger.info("Stopping SparkSession")
    spark.stop()
