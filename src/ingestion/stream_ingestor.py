"""Streaming ingestion runner for WeGo GTFS-Realtime vehicle data."""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta
from threading import Event
from uuid import uuid4

from src.config.settings import Settings
from src.io.gtfs_client import fetch_gtfs_realtime_vehicle_positions
from src.io.kinesis_writer import write_records_to_kinesis

logger = logging.getLogger(__name__)


def ingest_snapshot(settings: Settings, ingest_run_id: str | None = None) -> int:
    """Fetch one snapshot and publish it to Kinesis for S3 delivery."""
    run_id = ingest_run_id or f"wego-{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
    ingestion_ts = datetime.now(UTC).isoformat()
    rows = fetch_gtfs_realtime_vehicle_positions(settings.gtfs_realtime_url)

    for row in rows:
        row.update(ingest_run_id=run_id, ingestion_ts=ingestion_ts)

    published = write_records_to_kinesis(
        settings.kinesis_stream_name,
        rows,
        settings.aws_region,
    )

    logger.info("Published %s rows for run %s.", published, run_id)
    return published


def run_stream_ingestion(settings: Settings) -> int:
    """Poll and persist snapshots for the configured bounded window."""
    ingest_run_id = f"wego-{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
    deadline = datetime.now(UTC) + timedelta(minutes=settings.stream_window_minutes)

    total_rows = 0
    while datetime.now(UTC) < deadline:
        total_rows += ingest_snapshot(settings, ingest_run_id)
        remaining = (deadline - datetime.now(UTC)).total_seconds()
        if remaining > 0:
            time.sleep(min(settings.poll_interval_seconds, remaining))

    return total_rows


def run_continuous_ingestion(settings: Settings, stop_event: Event) -> int:
    """Poll and publish snapshots until the service receives a shutdown signal."""
    total_rows = 0
    logger.info(
        "Starting continuous ingestion. poll_interval_seconds=%s",
        settings.poll_interval_seconds,
    )

    while not stop_event.is_set():
        try:
            total_rows += ingest_snapshot(settings)
        except Exception:
            # A transient feed or AWS failure should not permanently stop ingestion.
            logger.exception("Snapshot ingestion failed; retrying after the poll interval.")

        stop_event.wait(settings.poll_interval_seconds)

    logger.info("Continuous ingestion stopped. total_rows=%s", total_rows)
    return total_rows
