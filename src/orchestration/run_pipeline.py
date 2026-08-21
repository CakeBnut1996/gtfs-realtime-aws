"""Single command-line entrypoint for ingestion and dbt execution."""

from __future__ import annotations

import argparse
import logging
import os
import subprocess

from src.config.settings import get_settings
from src.ingestion.stream_ingestor import run_stream_ingestion
from src.io.db import build_engine, ensure_raw_schema

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def run_dbt_build(dbt_project_dir: str) -> None:
    """Execute dbt build to refresh staging, marts, tests, and docs artifacts."""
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
        help="ingest=stream only, dbt=model only, full=stream+dbt, snapshot=single fetch+insert",
    )
    parser.add_argument(
        "--dbt-project-dir",
        default="dbt",
        help="Path to dbt project directory.",
    )
    return parser.parse_args()


def run_snapshot_ingest() -> int:
    """Ingest one immediate GTFS snapshot for lightweight scheduled jobs."""
    from uuid import uuid4

    from src.io.gtfs_client import fetch_gtfs_realtime_vehicle_positions

    settings = get_settings()
    ingest_run_id = f"wego-snapshot-{uuid4().hex[:10]}"
    rows = fetch_gtfs_realtime_vehicle_positions(settings.gtfs_realtime_url)

    kinesis_stream = os.getenv("KINESIS_STREAM_NAME")
    s3_bucket = os.getenv("S3_BUCKET_NAME")

    if kinesis_stream:
        from src.io.kinesis_writer import write_records_to_kinesis

        inserted = write_records_to_kinesis(kinesis_stream, rows)
    elif s3_bucket:
        from src.io.s3_writer import write_snapshot_to_s3

        write_snapshot_to_s3(s3_bucket, rows, ingest_run_id)
        inserted = len(rows)
    else:
        from src.io.db import build_engine, ensure_raw_schema, write_vehicle_positions

        engine = build_engine(settings.database_url)
        ensure_raw_schema(engine)
        inserted = write_vehicle_positions(engine, rows, ingest_run_id)

    logger.info("Snapshot ingest processed %s rows.", inserted)
    return inserted


def main() -> None:
    """Execute selected pipeline mode."""
    args = parse_args()
    settings = get_settings()

    if args.mode in {"ingest", "full"}:
        engine = build_engine(settings.database_url)
        ensure_raw_schema(engine)

        inserted_total = run_stream_ingestion(
            engine=engine,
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
