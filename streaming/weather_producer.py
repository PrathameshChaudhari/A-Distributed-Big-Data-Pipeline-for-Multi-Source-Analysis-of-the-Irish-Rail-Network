"""
weather_producer.py - Kafka Producer: Met Éireann station data streaming.

This file Reads the showdata.json station catalogue and emits individual station
records as JSON messages to the Kafka topic `ireland-weather-stream`.

Run:
    python -m streaming.weather_producer
"""

import json
import time
import signal
import sys
from typing import Generator

from kafka import KafkaProducer
from kafka.errors import KafkaError

from config.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_WEATHER,
    LOCAL_RAW,
)
from utils.logger import get_logger

logger = get_logger(__name__)

# Flag used by signal handler to stop gracefully
_running = True


def _signal_handler(sig, frame):
    global _running
    logger.info("Received signal %s – shutting down producer", sig)
    _running = False


signal.signal(signal.SIGTERM, _signal_handler)
signal.signal(signal.SIGINT,  _signal_handler)


def _create_producer() -> KafkaProducer:
    """Instantiate a KafkaProducer with JSON serialisation."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",                      # strongest delivery guarantee
        retries=3,
        request_timeout_ms=30_000,
    )


def _parse_stations(json_path: str) -> list[dict]:
    """
    Parse the Met Éireann showdata.json catalogue.

    The JSON contains a `phenomena_catalog` dict where keys are strings like
    "Latitude:51.683" and "Longitude:-9.217".  We reconstruct station records
    by pairing lat/lon entries and enriching with metadata.
    """
    with open(json_path, encoding="utf-8") as f:
        raw = json.load(f)

    catalog = raw.get("phenomena_catalog", {})
    stations: list[dict] = []
    station_id = 0

    # Pair up lat/lon keys to form station records
    lat_keys  = {k: v for k, v in catalog.items() if k.startswith("Latitude:")}
    lon_keys  = {k: v for k, v in catalog.items() if k.startswith("Longitude:")}

    for lat_k, lat_meta in lat_keys.items():
        lat_val = float(lat_k.split(":")[1])
        # Find best matching lon entry (simple sequential pairing for demo)
        for lon_k, lon_meta in lon_keys.items():
            lon_str = lon_k.split(":")[-1].replace("_", "")
            try:
                lon_val = float(lon_str)
            except ValueError:
                continue

            station_id += 1
            stations.append({
                "station_id":   f"SYNOP_{station_id:04d}",
                "latitude":     lat_val,
                "longitude":    lon_val,
                "seen_count":   lat_meta.get("seen_count", 0),
                "generated_utc": raw.get("generated_utc"),
                "station_count": raw.get("station_count"),
                "source":       "met_eireann_showdata",
            })
            break   # one lon per lat for this simplified mapping

    logger.info("Parsed %d station records from %s", len(stations), json_path)
    return stations


def _station_stream(stations: list[dict],
                    replay_delay_s: float = 0.2) -> Generator[dict, None, None]:
    """
    Yield station records in an infinite loop to simulate a live stream.

    Args:
        stations:       List of station dicts to replay.
        replay_delay_s: Seconds to wait between messages.
    """
    import datetime
    cycle = 0
    while _running:
        cycle += 1
        logger.info("Starting stream cycle %d (%d records)", cycle, len(stations))
        for station in stations:
            if not _running:
                return
            # Add a live-style timestamp to each message
            msg = {**station, "event_ts": datetime.datetime.utcnow().isoformat()}
            yield msg
            time.sleep(replay_delay_s)
        logger.info("Cycle %d complete – replaying", cycle)


def run_producer(replay_delay_s: float = 0.2, max_messages: int | None = None) -> None:
    """
    Main producer loop.  Sends weather station records to Kafka.

    Args:
        replay_delay_s: Delay between messages (lower = faster for testing).
        max_messages:   Stop after this many messages (None = infinite).
    """
    json_path = LOCAL_RAW["weather_json"]
    if not json_path:
        raise FileNotFoundError(f"Weather JSON not found at {json_path}")

    stations = _parse_stations(json_path)
    if not stations:
        raise RuntimeError("No stations parsed – check showdata.json structure")

    producer = _create_producer()
    sent = 0

    logger.info(
        "Starting Kafka producer → topic=%s  servers=%s",
        KAFKA_TOPIC_WEATHER, KAFKA_BOOTSTRAP_SERVERS
    )

    try:
        for msg in _station_stream(stations, replay_delay_s):
            future = producer.send(
                topic=KAFKA_TOPIC_WEATHER,
                key=msg["station_id"],
                value=msg,
            )
            # Non-blocking – callback logs errors asynchronously
            future.add_errback(lambda e: logger.error("Kafka send error: %s", e))

            sent += 1
            if sent % 100 == 0:
                logger.info("Sent %d messages to %s", sent, KAFKA_TOPIC_WEATHER)

            if max_messages and sent >= max_messages:
                logger.info("Reached max_messages=%d – stopping", max_messages)
                break

    except Exception as exc:
        logger.error("Producer error: %s", exc, exc_info=True)
        raise
    finally:
        producer.flush()
        producer.close()
        logger.info("Producer closed – total messages sent: %d", sent)


if __name__ == "__main__":
    # Allow a quick finite run for testing: REPLAY_LIMIT env var
    import os
    limit = int(os.getenv("REPLAY_LIMIT", "0")) or None
    run_producer(replay_delay_s=0.1, max_messages=limit)
