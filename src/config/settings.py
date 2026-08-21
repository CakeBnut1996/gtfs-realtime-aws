"""Environment-backed pipeline settings."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Settings required to publish and persist vehicle snapshots."""

    gtfs_realtime_url: str
    kinesis_stream_name: str
    aws_region: str
    poll_interval_seconds: int
    stream_window_minutes: int


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"{name} must be set")
    return value


def get_settings() -> Settings:
    """Read and validate settings at runtime, after dotenv has loaded."""
    return Settings(
        gtfs_realtime_url=_required("GTFS_REALTIME_URL"),
        kinesis_stream_name=_required("KINESIS_STREAM_NAME"),
        aws_region=os.getenv("AWS_REGION", "us-east-1"),
        poll_interval_seconds=int(os.getenv("POLL_INTERVAL_SECONDS", "30")),
        stream_window_minutes=int(os.getenv("STREAM_WINDOW_MINUTES", "5")),
    )
