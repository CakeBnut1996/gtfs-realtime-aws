"""Single command-line entrypoint for GTFS stream ingestion and dbt transformations."""

from __future__ import annotations

import argparse
import logging
import os
import subprocess

from src.config.settings import get_settings
from src.ingestion.stream_ingestor import run_stream_ingestion

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def run_dbt_build(dbt_project_dir: str) -> None:
    """Execute dbt build to refresh staging views and marts tables."""
    cmd = ["dbt", "build", "--project-dir", dbt_project_dir]
    logger.info("Running dbt command: %s", " ".join(cmd))
    subprocess.run(cmd, check=True)


def parse_args() -> argparse.Namespace:
    """Parse command-line options for orchestrators and local operators."""
    parser = argparse.ArgumentParser(description="Run WeGo GTFS ingestion and/or dbt transformations.")
    parser.add_argument(
        "--mode",
        choices=["ingest", "dbt", "full", "snapshot"],
        default="full",
        help="ingest=stream only, dbt=run dbt models only, full=stream+dbt, snapshot=single fetch+insert",
    )
    parser.add_argument(
        "--dbt-project-dir",
        default="dbt",
        help="Path to dbt project directory.",
    )
    return parser.parse_args()


def run_snapshot_ingest() -> int:
    """Ingest one immediate GTFS snapshot to AWS Kinesis Data Stream."""
    from src.io.gtfs_client import fetch_gtfs_realtime_vehicle_positions
    from src.io.kinesis_writer import write_records_to_kinesis

    settings = get_settings()
    rows = fetch_gtfs_realtime_vehicle_positions(settings.gtfs_realtime_url)

    kinesis_stream = os.getenv("KINESIS_STREAM_NAME", "wego-gtfs-stream")
    inserted = write_records_to_kinesis(kinesis_stream, rows)

    logger.info("Snapshot ingest processed %s rows into Kinesis.", inserted)
    return inserted


def main() -> None:
    """Execute selected pipeline mode."""
    args = parse_args()
    settings = get_settings()

    if args.mode in {"ingest", "full"}:
        inserted_total = run_stream_ingestion(
            gtfs_realtime_url=settings.gtfs_realtime_url,
            poll_interval_seconds=settings.poll_interval_seconds,
            stream_window_minutes=settings.stream_window_minutes,
        )
        logger.info("Windowed ingestion complete. total_rows=%s", inserted_total)

    if args.mode == "snapshot":
        run_snapshot_ingest()

    if args.mode in {"dbt", "full"}:
        run_dbt_build(args.dbt_project_dir)


if __name__ == "__main__":
    # Accept dotenv-style local development when .env is present.
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except Exception:  # noqa: BLE001
        pass

    os.environ.setdefault("DBT_PROFILES_DIR", "dbt/profiles")
    main()
