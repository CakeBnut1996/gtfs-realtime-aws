"""Single command-line entrypoint for GTFS stream ingestion and dbt transformations."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event

from dotenv import load_dotenv

from src.config.settings import get_settings
from src.ingestion.stream_ingestor import (
    ingest_snapshot,
    run_continuous_ingestion,
    run_stream_ingestion,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def hourly_window(now: datetime | None = None, lookback_hours: int = 2) -> dict:
    """Return the closed UTC hour window and its S3 partition values."""
    window_end = (
        (now or datetime.now(UTC)).astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    )
    window_start = window_end - timedelta(hours=lookback_hours)
    partitions = []
    partition_hour = window_start
    while partition_hour < window_end:
        partitions.append(
            {
                "year": partition_hour.strftime("%Y"),
                "month": partition_hour.strftime("%m"),
                "day": partition_hour.strftime("%d"),
                "hour": partition_hour.strftime("%H"),
            }
        )
        partition_hour += timedelta(hours=1)

    return {
        "window_start": window_start.strftime("%Y-%m-%d %H:%M:%S"),
        "window_end": window_end.strftime("%Y-%m-%d %H:%M:%S"),
        "batch_partitions": partitions,
    }


def run_dbt_build(dbt_project_dir: str, now: datetime | None = None) -> None:
    """Refresh aggregates for the last two completed UTC hours."""
    project_dir = Path(dbt_project_dir).resolve()
    cmd = [
        "dbt",
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir / "profiles"),
        "--vars",
        json.dumps(hourly_window(now)),
    ]
    logger.info("Running dbt command: %s", " ".join(cmd))
    subprocess.run(cmd, check=True)


def parse_args() -> argparse.Namespace:
    """Parse command-line options for orchestrators and local operators."""
    parser = argparse.ArgumentParser(
        description="Run WeGo GTFS ingestion and/or dbt transformations."
    )
    parser.add_argument(
        "--mode",
        choices=["ingest", "continuous", "dbt", "full", "snapshot"],
        default="full",
        help=(
            "ingest=bounded stream, continuous=run until stopped, dbt=hourly aggregation, "
            "full=bounded stream+dbt, snapshot=single publish"
        ),
    )
    parser.add_argument(
        "--dbt-project-dir",
        default="dbt",
        help="Path to dbt project directory.",
    )
    return parser.parse_args()


def run_snapshot_ingest() -> int:
    """Publish one immediate snapshot for Firehose delivery to S3."""
    return ingest_snapshot(get_settings())


def run_continuous_service() -> int:
    """Run ingestion until SIGTERM or SIGINT requests a graceful shutdown."""
    stop_event = Event()

    def request_shutdown(signum: int, _frame: object) -> None:
        logger.info("Received signal %s; stopping continuous ingestion.", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    return run_continuous_ingestion(get_settings(), stop_event)


def main() -> None:
    """Execute selected pipeline mode."""
    load_dotenv()
    args = parse_args()

    if args.mode in {"ingest", "full"}:
        inserted_total = run_stream_ingestion(get_settings())
        logger.info("Windowed ingestion complete. total_rows=%s", inserted_total)

    if args.mode == "continuous":
        run_continuous_service()

    if args.mode == "snapshot":
        run_snapshot_ingest()

    if args.mode in {"dbt", "full"}:
        run_dbt_build(args.dbt_project_dir)


if __name__ == "__main__":
    main()
