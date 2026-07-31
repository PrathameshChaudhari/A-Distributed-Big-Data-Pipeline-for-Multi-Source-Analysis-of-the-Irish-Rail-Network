"""
ingest.py - Stage 1: Raw data ingestion.

Copies source datasets to Azure Blob Storage (raw-data container).
If Azure/Azurite is unavailable, falls back to local processing gracefully.
"""

import os
import zipfile
from utils.logger import get_logger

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
    logger.info("GTFS extraction complete - %d files", len(os.listdir(dest_dir)))


def _try_azure_upload(local_path: str, blob_name: str) -> str | None:
    """Attempt Azure upload, return URI on success or None on failure."""
    try:
        from utils.azure_utils import upload_file, ensure_containers
        ensure_containers()
        uri = upload_file(local_path, blob_name)
        return uri
    except Exception as exc:
        logger.warning("Azure upload skipped (Azurite unavailable): %s", exc)
        return None


def upload_raw_datasets() -> dict:
    """
    Upload raw datasets to Azure Blob Storage.
    Falls back gracefully if Azure/Azurite is not reachable.
    Always extracts GTFS zip for local Spark processing.
    """
    from config.config import LOCAL_RAW, GTFS_EXTRACT_DIR

    uploaded = {}

    # ── 1. GTFS: extract locally (always needed for Spark) ─────────────────
    if os.path.isfile(LOCAL_RAW["gtfs_zip"]):
        logger.info("GTFS zip found: %s", LOCAL_RAW["gtfs_zip"])
        _extract_gtfs(LOCAL_RAW["gtfs_zip"], GTFS_EXTRACT_DIR)
        uploaded["gtfs_extracted"] = GTFS_EXTRACT_DIR

        uri = _try_azure_upload(LOCAL_RAW["gtfs_zip"], "gtfs/GTFS_Realtime.zip")
        if uri:
            uploaded["gtfs_zip_azure"] = uri
    else:
        logger.warning("GTFS zip not found at %s", LOCAL_RAW["gtfs_zip"])

    # ── 2. Rail Network CSV ─────────────────────────────────────────────────
    if os.path.isfile(LOCAL_RAW["rail_network"]):
        uploaded["rail_network"] = LOCAL_RAW["rail_network"]
        uri = _try_azure_upload(LOCAL_RAW["rail_network"], "csv/rail_network.csv")
        if uri:
            uploaded["rail_network_azure"] = uri
    else:
        logger.warning("Rail network CSV not found at %s", LOCAL_RAW["rail_network"])

    # ── 3. Rail Traffic CSV ─────────────────────────────────────────────────
    if os.path.isfile(LOCAL_RAW["rail_traffic"]):
        uploaded["rail_traffic"] = LOCAL_RAW["rail_traffic"]
        uri = _try_azure_upload(LOCAL_RAW["rail_traffic"], "csv/rail_traffic.csv")
        if uri:
            uploaded["rail_traffic_azure"] = uri
    else:
        logger.warning("Rail traffic CSV not found at %s", LOCAL_RAW["rail_traffic"])

    # ── 4. Weather JSON ─────────────────────────────────────────────────────
    if os.path.isfile(LOCAL_RAW["weather_json"]):
        uploaded["weather_json"] = LOCAL_RAW["weather_json"]
        uri = _try_azure_upload(LOCAL_RAW["weather_json"], "json/showdata.json")
        if uri:
            uploaded["weather_json_azure"] = uri
    else:
        logger.warning("Weather JSON not found at %s", LOCAL_RAW["weather_json"])

    logger.info("Ingestion complete - %d datasets ready", len(uploaded))
    return uploaded


if __name__ == "__main__":
    result = upload_raw_datasets()
    for k, v in result.items():
        print(f"  {k}: {v if isinstance(v, str) else f'{len(v)} blobs'}")