"""Streaming ingestion runner for WeGo GTFS-Realtime vehicle data."""

from __future__ import annotations

import logging
import os
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from src.io.gtfs_client import fetch_gtfs_realtime_vehicle_positions
from src.io.kinesis_writer import write_records_to_kinesis

logger = logging.getLogger(__name__)


def run_stream_ingestion(
    gtfs_realtime_url: str,
    poll_interval_seconds: int,
    stream_window_minutes: int,
    kinesis_stream_name: str | None = None,
) -> int:
    """Poll GTFS-Realtime for a bounded window and publish snapshots to Kinesis.

    This function is intentionally window-bounded so schedulers (Airflow,
    cron, or GitHub Actions) can repeatedly invoke it without orphaning a
    forever-running process. Kinesis Firehose automatically handles S3 delivery.
    """
    ingest_run_id = f"wego-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:8]}"
    deadline = datetime.now(UTC) + timedelta(minutes=stream_window_minutes)

    kinesis_stream = kinesis_stream_name or os.getenv("KINESIS_STREAM_NAME", "wego-gtfs-stream")

    total_rows = 0
    iteration = 0

    while datetime.now(UTC) < deadline:
        iteration += 1

        try:
            rows = fetch_gtfs_realtime_vehicle_positions(gtfs_realtime_url)
            inserted = write_records_to_kinesis(kinesis_stream, rows)
            total_rows += inserted
            logger.info(
                "Ingestion iteration=%s run_id=%s fetched=%s inserted=%s cumulative=%s",
                iteration,
                ingest_run_id,
                len(rows),
                inserted,
                total_rows,
            )
        except Exception as exc:  # noqa: BLE001
            logger.exception("Ingestion iteration failed: %s", exc)

        time.sleep(poll_interval_seconds)

    return total_rows
