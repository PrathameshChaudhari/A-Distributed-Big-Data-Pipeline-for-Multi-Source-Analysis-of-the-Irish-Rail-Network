"""
Stage 1: Raw data ingestion.

Workflow:
  1. Extract GTFS zip locally 
  2. Upload all 4 raw datasets to Azure Blob Storage 
  3. List blobs to verify upload succeeded
  4. Subsequent Spark stages download programmatically from Blob

"""

import os
import zipfile
from utils.logger import get_logger
from utils.azure_utils import (
    upload_file, ensure_containers, list_blobs,
    AZURE_CONTAINER_RAW,
)

logger = get_logger(__name__)


def _extract_gtfs(zip_path: str, dest_dir: str) -> None:
    """Extract the GTFS zip archive to dest_dir, skipping if already done."""
    sentinel = os.path.join(dest_dir, "stop_times.txt")
    if os.path.isfile(sentinel):
        logger.info("GTFS already extracted - skipping extraction")
        return
    os.makedirs(dest_dir, exist_ok=True)
    logger.info("Extracting GTFS archive (%s) -> %s", zip_path, dest_dir)
    with zipfile.ZipFile(zip_path, "r") as zf:
        zf.extractall(dest_dir)
    logger.info("GTFS extraction complete - %d files",
                len(os.listdir(dest_dir)))


def upload_raw_datasets() -> dict:
    """Upload all source datasets to Azure Blob Storage (raw-data container).
    Returns a dict mapping dataset name → Blob URI."""
    from config.config import LOCAL_RAW, GTFS_EXTRACT_DIR

    uploaded = {}

    # Ensure Blob containers exist before uploading
    try:
        ensure_containers()
        logger.info("Azure Blob containers verified/created")
    except Exception as exc:
        logger.error("Could not connect to Azure Blob: %s", exc)
        logger.warning("Pipeline will continue with local files only")
        # Still extract GTFS locally so Spark can run
        if os.path.isfile(LOCAL_RAW["gtfs_zip"]):
            _extract_gtfs(LOCAL_RAW["gtfs_zip"], GTFS_EXTRACT_DIR)
            uploaded["gtfs_extracted"] = GTFS_EXTRACT_DIR
        return uploaded

    #  1. GTFS zip 
    if os.path.isfile(LOCAL_RAW["gtfs_zip"]):
        logger.info("Uploading GTFS zip to Azure Blob...")
        uri = upload_file(LOCAL_RAW["gtfs_zip"], "gtfs/GTFS_Realtime.zip")
        uploaded["gtfs_zip"] = uri
        # Also extract locally for Spark
        _extract_gtfs(LOCAL_RAW["gtfs_zip"], GTFS_EXTRACT_DIR)
        # Upload extracted CSVs too — Spark will read these from Blob
        for fn in ["stops.txt", "routes.txt", "trips.txt", "stop_times.txt"]:
            local = os.path.join(GTFS_EXTRACT_DIR, fn)
            if os.path.isfile(local):
                uri = upload_file(local, f"gtfs/extracted/{fn}")
                uploaded[f"gtfs_{fn}"] = uri
    else:
        logger.warning("GTFS zip not found at %s", LOCAL_RAW["gtfs_zip"])

    #  2. Rail Network CSV 
    if os.path.isfile(LOCAL_RAW["rail_network"]):
        uri = upload_file(LOCAL_RAW["rail_network"], "csv/rail_network.csv")
        uploaded["rail_network"] = uri

    #  3. Rail Traffic CSV 
    if os.path.isfile(LOCAL_RAW["rail_traffic"]):
        uri = upload_file(LOCAL_RAW["rail_traffic"], "csv/rail_traffic.csv")
        uploaded["rail_traffic"] = uri

    #  4. Weather JSON 
    if os.path.isfile(LOCAL_RAW["weather_json"]):
        uri = upload_file(LOCAL_RAW["weather_json"], "json/showdata.json")
        uploaded["weather_json"] = uri

    # Verify uploads by listing blobs in container
    try:
        blob_names = list_blobs(AZURE_CONTAINER_RAW)
        logger.info("== Azure Blob raw-data container now contains %d blobs ==",
                    len(blob_names))
        for name in blob_names:
            logger.info("    blob: %s", name)
    except Exception as exc:
        logger.warning("Could not list blobs: %s", exc)

    logger.info("Ingestion complete - %d datasets uploaded to Azure Blob",
                sum(1 for k in uploaded if "_zip" in k or k.startswith("rail")
                    or k.startswith("weather")))
    return uploaded


if __name__ == "__main__":
    result = upload_raw_datasets()
    for k, v in result.items():
        print(f"  {k}: {v}")