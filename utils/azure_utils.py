"""
azure_utils.py - Azure Blob Storage operations for the pipeline.
Fixed: uses BlobServiceClient with explicit account_url + credential to bypass
Azurite signing issues seen with connection-string-based auth.
"""

import os
from azure.storage.blob import BlobServiceClient, ContainerClient
from azure.core.exceptions import ResourceExistsError
from utils.logger import get_logger

logger = get_logger(__name__)

# Azurite well-known dev credentials
AZURE_ACCOUNT_NAME = "devstoreaccount1"
AZURE_ACCOUNT_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
_AZURITE_HOST = os.getenv("AZURITE_HOST", "azurite")
AZURE_BLOB_ENDPOINT = f"http://{_AZURITE_HOST}:10000/{AZURE_ACCOUNT_NAME}"

AZURE_CONTAINER_RAW = "raw-data"
AZURE_CONTAINER_PROCESSED = "processed-data"


def _get_service_client() -> BlobServiceClient:
    """Build BlobServiceClient with explicit credential dict — Azurite-friendly."""
    return BlobServiceClient(
        account_url=AZURE_BLOB_ENDPOINT,
        credential={
            "account_name": AZURE_ACCOUNT_NAME,
            "account_key": AZURE_ACCOUNT_KEY,
        },
    )


def ensure_containers() -> None:
    """Create raw-data and processed-data containers if missing."""
    svc = _get_service_client()
    for cname in (AZURE_CONTAINER_RAW, AZURE_CONTAINER_PROCESSED):
        try:
            svc.create_container(cname)
            logger.info("Created Azure container: %s", cname)
        except ResourceExistsError:
            logger.debug("Container already exists: %s", cname)


def upload_file(local_path: str, blob_name: str,
                container: str = AZURE_CONTAINER_RAW) -> str:
    """Upload a single file to Azure Blob, returns the blob URI."""
    svc = _get_service_client()
    blob = svc.get_blob_client(container=container, blob=blob_name)
    with open(local_path, "rb") as f:
        blob.upload_blob(f, overwrite=True)
    uri = f"{AZURE_BLOB_ENDPOINT}/{container}/{blob_name}"
    logger.info("Uploaded → %s (%.1f KB)", uri,
                os.path.getsize(local_path) / 1024)
    return uri


def upload_directory(local_dir: str, blob_prefix: str,
                     container: str = AZURE_CONTAINER_PROCESSED) -> list:
    """Recursively upload all files under local_dir to Blob under blob_prefix."""
    uris = []
    for root, _, files in os.walk(local_dir):
        for fn in files:
            local_path = os.path.join(root, fn)
            rel = os.path.relpath(local_path, local_dir).replace(os.sep, "/")
            blob_name = f"{blob_prefix}/{rel}"
            uris.append(upload_file(local_path, blob_name, container))
    logger.info("Uploaded directory %s → %d blobs in %s",
                local_dir, len(uris), container)
    return uris


def download_blob_to_local(blob_name: str, local_path: str,
                           container: str = AZURE_CONTAINER_RAW) -> str:
    """Programmatic download from Blob — used by Spark stage to demonstrate
    READING from Blob storage (not just writing)."""
    svc = _get_service_client()
    blob = svc.get_blob_client(container=container, blob=blob_name)
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    with open(local_path, "wb") as f:
        f.write(blob.download_blob().readall())
    logger.info("Downloaded blob %s → %s", blob_name, local_path)
    return local_path


def list_blobs(container: str = AZURE_CONTAINER_RAW) -> list:
    """List all blobs in a container — verifies upload success."""
    svc = _get_service_client()
    cclient: ContainerClient = svc.get_container_client(container)
    names = [b.name for b in cclient.list_blobs()]
    logger.info("Container %s contains %d blobs", container, len(names))
    return names