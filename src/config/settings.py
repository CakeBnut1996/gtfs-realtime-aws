"""Centralized settings loader.

This module keeps all runtime configuration in one place so local runs,
Airflow tasks, and GitHub Actions jobs all read the same environment variables.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Environment-backed settings required by ingestion and transformation jobs."""

    # WeGo Transit GTFS-Realtime Vehicle Positions endpoint.
    # Uses GTFS_REALTIME_URL if non-empty, otherwise falls back to default WeGo URL.
    gtfs_realtime_url: str = (
        os.getenv("GTFS_REALTIME_URL")
        or "https://www.wegotransit.com/BusTracker/map/vehiclePositions"
    )

    # SQLAlchemy connection string for the raw/analytics warehouse.
    # Example: postgresql+psycopg://user:password@host:5432/wego_transit
    database_url: str = os.getenv("DATABASE_URL", "")

    # Batch insert size to control memory usage and transaction size.
    batch_size: int = int(os.getenv("BATCH_SIZE", "500"))

    # Stream polling cadence in seconds. For near real-time ingestion,
    # this is commonly set between 15 and 60 seconds.
    poll_interval_seconds: int = int(os.getenv("POLL_INTERVAL_SECONDS", "30"))

    # Maximum minutes for a single streaming ingestion execution.
    # Airflow can run this repeatedly for continuous ingestion.
    stream_window_minutes: int = int(os.getenv("STREAM_WINDOW_MINUTES", "5"))

    # S3 bucket for storing raw GTFS JSON data and reading hourly stats.
    s3_bucket_name: str = os.getenv("S3_BUCKET_NAME", "wego-gtfs-raw-data")

    # AWS region for S3 and Redshift resources.
    aws_region: str = os.getenv("AWS_REGION", "us-east-1")


def get_settings() -> Settings:
    """Return immutable settings so every caller uses the same configuration."""
    return Settings()
