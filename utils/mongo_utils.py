"""
mongo_utils.py - MongoDB connection and CRUD helper functions.

All pipeline modules use this module to interact with MongoDB, ensuring
consistent error handling, logging, and connection reuse.
"""

from __future__ import annotations

from typing import Any, Iterator

import pymongo
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.errors import BulkWriteError, ConnectionFailure

from config.config import MONGO_URI, MONGO_DB, MONGO_COLLECTIONS
from utils.logger import get_logger

logger = get_logger(__name__)

# Module-level client (reused across calls within the same process)
_client: MongoClient | None = None


def get_client() -> MongoClient:
    """Return (and lazily create) the shared MongoClient."""
    global _client
    if _client is None:
        try:
            _client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5_000)
            # Trigger a quick connection check
            _client.admin.command("ping")
            logger.info("Connected to MongoDB at %s", MONGO_URI)
        except ConnectionFailure as exc:
            logger.error("Cannot connect to MongoDB: %s", exc)
            raise
    return _client


def get_collection(collection_key: str) -> Collection:
    """
    Return a pymongo Collection by its logical key defined in config.

    Args:
        collection_key: One of the keys in MONGO_COLLECTIONS, e.g. 'gtfs_stops'.

    Returns:
        pymongo.collection.Collection ready for CRUD operations.
    """
    name = MONGO_COLLECTIONS.get(collection_key)
    if name is None:
        raise ValueError(f"Unknown collection key: {collection_key!r}. "
                         f"Valid keys: {list(MONGO_COLLECTIONS)}")
    return get_client()[MONGO_DB][name]


def upsert_many(collection_key: str, documents: list[dict], key_field: str = "_id") -> dict:
    """
    Bulk upsert documents into a collection using replace_one with upsert=True.

    Args:
        collection_key: Logical name of the target collection.
        documents:      List of document dicts to upsert.
        key_field:      Field used as the match key for upsert.

    Returns:
        Summary dict with inserted_count, modified_count, errors.
    """
    if not documents:
        logger.warning("upsert_many called with empty document list for %s", collection_key)
        return {"inserted": 0, "modified": 0, "errors": 0}

    col = get_collection(collection_key)
    ops = [
        pymongo.ReplaceOne({key_field: doc[key_field]}, doc, upsert=True)
        for doc in documents
        if key_field in doc
    ]

    try:
        result = col.bulk_write(ops, ordered=False)
        summary = {
            "inserted": result.upserted_count,
            "modified": result.modified_count,
            "errors": 0,
        }
        logger.info(
            "upsert_many → %s: inserted=%d modified=%d",
            collection_key, summary["inserted"], summary["modified"]
        )
        return summary
    except BulkWriteError as exc:
        logger.error("Bulk write error on %s: %s", collection_key, exc.details)
        return {"inserted": 0, "modified": 0, "errors": len(exc.details.get("writeErrors", []))}


def insert_many(collection_key: str, documents: list[dict], ordered: bool = False) -> int:
    """
    Insert documents. Silently skips duplicates when ordered=False.

    Returns:
        Number of successfully inserted documents.
    """
    if not documents:
        return 0
    col = get_collection(collection_key)
    try:
        result = col.insert_many(documents, ordered=ordered)
        n = len(result.inserted_ids)
        logger.info("insert_many → %s: %d documents", collection_key, n)
        return n
    except BulkWriteError as exc:
        inserted = exc.details.get("nInserted", 0)
        logger.warning("insert_many partial write to %s: %d inserted", collection_key, inserted)
        return inserted


def find_all(collection_key: str, query: dict | None = None,
             projection: dict | None = None) -> list[dict]:
    """Return all documents matching *query* from a collection."""
    col = get_collection(collection_key)
    cursor = col.find(query or {}, projection or {})
    docs = list(cursor)
    logger.debug("find_all → %s: %d documents", collection_key, len(docs))
    return docs


def count_documents(collection_key: str, query: dict | None = None) -> int:
    col = get_collection(collection_key)
    return col.count_documents(query or {})


def create_index(collection_key: str, fields: list[tuple[str, int]],
                 unique: bool = False) -> str:
    """Create an index on the specified fields."""
    col = get_collection(collection_key)
    idx = col.create_index(fields, unique=unique)
    logger.info("Created index %s on %s", idx, collection_key)
    return idx


def drop_collection(collection_key: str) -> None:
    col = get_collection(collection_key)
    col.drop()
    logger.warning("Dropped collection: %s", collection_key)
