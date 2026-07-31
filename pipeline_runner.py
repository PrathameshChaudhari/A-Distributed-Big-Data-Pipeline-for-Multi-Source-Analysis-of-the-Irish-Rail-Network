"""
pipeline_runner.py - Master orchestrator for the Ireland Rail Big Data Pipeline.

Executes the complete end-to-end pipeline in the correct order:

  Stage 1 – Ingestion:   Upload raw datasets to Azure Blob Storage
  Stage 2 – Batch:       GTFS processing (Spark)
  Stage 3 – Batch:       Rail network + traffic processing (Spark)
  Stage 4 – Streaming:   Start Kafka producer + Spark Structured Streaming consumer

Stages 1–3 are synchronous.  Stage 4 launches the producer in a background
thread and the consumer as the main blocking call.

Usage:
    # Full pipeline (batch + streaming)
    python pipeline_runner.py

    # Batch only
    python pipeline_runner.py --batch-only

    # Streaming only (assumes batch already ran)
    python pipeline_runner.py --stream-only

    # Quick smoke-test (bounded streaming, fast replay)
    python pipeline_runner.py --smoke-test
"""

import argparse
import sys
import threading
import time
import os

from utils.logger import get_logger

logger = get_logger("pipeline_runner")


def run_ingestion() -> None:
    logger.info("=" * 60)
    logger.info("STAGE 1: Raw data ingestion → Azure Blob Storage")
    logger.info("=" * 60)
    from batch.ingest import upload_raw_datasets
    result = upload_raw_datasets()
    logger.info("Ingestion complete: %d datasets uploaded", len(result))


def run_gtfs_batch() -> None:
    logger.info("=" * 60)
    logger.info("STAGE 2: GTFS batch processing (Apache Spark)")
    logger.info("=" * 60)
    from batch.gtfs_processor import run_gtfs_pipeline
    run_gtfs_pipeline()
    logger.info("GTFS batch complete")


def run_rail_batch() -> None:
    logger.info("=" * 60)
    logger.info("STAGE 3: Rail network + traffic batch processing (Spark)")
    logger.info("=" * 60)
    from batch.rail_processor import run_rail_pipeline
    run_rail_pipeline()
    logger.info("Rail batch complete")


def run_streaming(timeout_secs: int | None = None,
                  producer_limit: int | None = None) -> None:
    logger.info("=" * 60)
    logger.info("STAGE 4: Real-time streaming pipeline (Kafka + Spark)")
    logger.info("=" * 60)

    # ── Start Kafka producer in background thread ──────────────────────────────
    from streaming.weather_producer import run_producer

    def _producer_thread():
        try:
            run_producer(replay_delay_s=0.1, max_messages=producer_limit)
        except Exception as exc:
            logger.error("Producer thread error: %s", exc, exc_info=True)

    producer_t = threading.Thread(target=_producer_thread, daemon=True,
                                  name="kafka-producer")
    producer_t.start()
    logger.info("Kafka producer started (thread: %s)", producer_t.name)

    # Give the producer a moment to connect and start sending
    time.sleep(5)

    # ── Start Spark Structured Streaming consumer (blocks) ─────────────────────
    from streaming.weather_consumer import run_streaming_pipeline
    run_streaming_pipeline(timeout_secs=timeout_secs)

    logger.info("Streaming pipeline finished")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ireland Rail Big Data Pipeline – MSc H9DISS1"
    )
    parser.add_argument("--batch-only",  action="store_true",
                        help="Run only the batch stages (1, 2, 3)")
    parser.add_argument("--stream-only", action="store_true",
                        help="Run only the streaming stage (4)")
    parser.add_argument("--smoke-test",  action="store_true",
                        help="Run a bounded test (60s streaming, 500 messages)")
    parser.add_argument("--skip-ingest", action="store_true",
                        help="Skip Stage 1 (ingestion) – useful if data already uploaded")
    args = parser.parse_args()

    start_time = time.time()
    logger.info("Ireland Rail Big Data Pipeline starting")
    logger.info("Mode: batch_only=%s stream_only=%s smoke_test=%s",
                args.batch_only, args.stream_only, args.smoke_test)

    try:
        if args.stream_only:
            timeout  = 60 if args.smoke_test else None
            limit    = 500 if args.smoke_test else None
            run_streaming(timeout_secs=timeout, producer_limit=limit)

        elif args.batch_only:
            if not args.skip_ingest:
                run_ingestion()
            run_gtfs_batch()
            run_rail_batch()

        else:
            # Full pipeline
            if not args.skip_ingest:
                run_ingestion()
            run_gtfs_batch()
            run_rail_batch()

            timeout  = 60  if args.smoke_test else None
            limit    = 500 if args.smoke_test else None
            run_streaming(timeout_secs=timeout, producer_limit=limit)

        elapsed = time.time() - start_time
        logger.info("Pipeline completed successfully in %.1f seconds", elapsed)

    except KeyboardInterrupt:
        logger.info("Pipeline interrupted by user (Ctrl-C)")
        sys.exit(0)
    except Exception as exc:
        logger.error("Pipeline failed: %s", exc, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
