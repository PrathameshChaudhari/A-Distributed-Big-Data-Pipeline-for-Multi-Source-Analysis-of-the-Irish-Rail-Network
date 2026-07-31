"""
config.py - Central configuration for Ireland Rail Big Data Pipeline
MSc Data Analytics - H9DISS1
"""

import os

# ─── Azure Blob Storage ────────────────────────────────────────────────────────
# Azurite well-known development account credentials
# Using explicit component config instead of connection string to avoid
# YAML/environment variable encoding issues with the base64 account key

_AZURITE_HOST = os.getenv("AZURITE_HOST", "azurite")

# Build connection string programmatically - avoids YAML truncation of == in key
AZURE_ACCOUNT_NAME = "devstoreaccount1"
AZURE_ACCOUNT_KEY  = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OqHvG9bBcO2/qJOi0s8Kkr1rOFGQ=="
AZURE_BLOB_ENDPOINT = f"http://{_AZURITE_HOST}:10000/{AZURE_ACCOUNT_NAME}"

AZURE_CONNECTION_STRING = (
    f"DefaultEndpointsProtocol=http;"
    f"AccountName={AZURE_ACCOUNT_NAME};"
    f"AccountKey={AZURE_ACCOUNT_KEY};"
    f"BlobEndpoint={AZURE_BLOB_ENDPOINT};"
)

AZURE_CONTAINER_RAW       = "raw-data"
AZURE_CONTAINER_PROCESSED = "processed-data"

# ─── MongoDB ───────────────────────────────────────────────────────────────────
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017/")
MONGO_DB  = "ireland_rail"

MONGO_COLLECTIONS = {
    "gtfs_stops":       "gtfs_stops",
    "gtfs_routes":      "gtfs_routes",
    "gtfs_trips":       "gtfs_trips",
    "rail_network":     "rail_network",
    "rail_traffic":     "rail_traffic",
    "weather_stream":   "weather_stream",
    "analysis_results": "analysis_results",
}

# ─── Kafka ─────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC_WEATHER     = "ireland-weather-stream"
KAFKA_TOPIC_GTFS_RT     = "gtfs-realtime-updates"
KAFKA_GROUP_ID          = "rail-pipeline-consumer"

# ─── Spark ─────────────────────────────────────────────────────────────────────
SPARK_APP_NAME  = "IrelandRailPipeline"
SPARK_MASTER    = os.getenv("SPARK_MASTER", "local[*]")
SPARK_LOG_LEVEL = "WARN"

SPARK_PACKAGES = [
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
]

# ─── Data Paths ────────────────────────────────────────────────────────────────
DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data")

LOCAL_RAW = {
    "gtfs_zip":     os.path.join(DATA_DIR, "raw", "GTFS_Realtime.zip"),
    "rail_network": os.path.join(DATA_DIR, "raw", "rail_network.csv"),
    "rail_traffic": os.path.join(DATA_DIR, "raw", "rail_traffic.csv"),
    "weather_json": os.path.join(DATA_DIR, "raw", "showdata.json"),
}

GTFS_EXTRACT_DIR = os.path.join(DATA_DIR, "raw", "gtfs_extracted")

# ─── Logging ───────────────────────────────────────────────────────────────────
LOG_DIR    = os.path.join(os.path.dirname(os.path.dirname(__file__)), "logs")
LOG_LEVEL  = "INFO"
LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"