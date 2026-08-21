from __future__ import annotations

import json
from datetime import UTC, datetime
from threading import Event

import pytest

from src.config.settings import Settings, get_settings
from src.ingestion import stream_ingestor
from src.io import kinesis_writer
from src.orchestration.run_pipeline import hourly_window


def test_get_settings_reads_environment_at_call_time(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GTFS_REALTIME_URL", "https://example.test/feed")
    monkeypatch.setenv("KINESIS_STREAM_NAME", "stream")
    settings = get_settings()

    assert settings.gtfs_realtime_url == "https://example.test/feed"
    assert settings.aws_region == "us-east-1"


def test_kinesis_records_are_newline_delimited(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict] = []

    class Client:
        def put_records(self, **kwargs):
            captured.extend(kwargs["Records"])
            return {"FailedRecordCount": 0}

    monkeypatch.setattr(kinesis_writer.boto3, "client", lambda *args, **kwargs: Client())

    assert kinesis_writer.write_records_to_kinesis("stream", [{"vehicle_id": "1"}]) == 1
    assert captured[0]["Data"].endswith(b"\n")
    assert json.loads(captured[0]["Data"]) == {"vehicle_id": "1"}


def test_snapshot_adds_ingestion_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(
        gtfs_realtime_url="https://example.test/feed",
        kinesis_stream_name="stream",
        aws_region="us-east-1",
        poll_interval_seconds=30,
        stream_window_minutes=5,
    )
    published: list[dict] = []

    monkeypatch.setattr(
        stream_ingestor,
        "fetch_gtfs_realtime_vehicle_positions",
        lambda _: [{"vehicle_id": "1"}],
    )
    monkeypatch.setattr(
        stream_ingestor,
        "write_records_to_kinesis",
        lambda _stream, rows, _region: published.extend(rows) or len(rows),
    )

    assert stream_ingestor.ingest_snapshot(settings, "run-1") == 1
    assert published[0]["ingest_run_id"] == "run-1"
    assert published[0]["ingestion_ts"]


def test_continuous_ingestion_stops_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings(
        gtfs_realtime_url="https://example.test/feed",
        kinesis_stream_name="stream",
        aws_region="us-east-1",
        poll_interval_seconds=0,
        stream_window_minutes=5,
    )
    stop_event = Event()
    snapshots = 0

    def ingest_then_stop(_settings: Settings) -> int:
        nonlocal snapshots
        snapshots += 1
        if snapshots == 2:
            stop_event.set()
        return 3

    monkeypatch.setattr(stream_ingestor, "ingest_snapshot", ingest_then_stop)

    assert stream_ingestor.run_continuous_ingestion(settings, stop_event) == 6
    assert snapshots == 2


def test_continuous_ingestion_retries_after_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = Settings(
        gtfs_realtime_url="https://example.test/feed",
        kinesis_stream_name="stream",
        aws_region="us-east-1",
        poll_interval_seconds=0,
        stream_window_minutes=5,
    )
    stop_event = Event()
    attempts = 0

    def fail_then_stop(_settings: Settings) -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("temporary failure")
        stop_event.set()
        return 4

    monkeypatch.setattr(stream_ingestor, "ingest_snapshot", fail_then_stop)

    assert stream_ingestor.run_continuous_ingestion(settings, stop_event) == 4
    assert attempts == 2


def test_hourly_window_uses_two_completed_utc_partitions() -> None:
    window = hourly_window(datetime(2026, 8, 21, 0, 5, tzinfo=UTC))

    assert window["window_start"] == "2026-08-20 22:00:00"
    assert window["window_end"] == "2026-08-21 00:00:00"
    assert window["batch_partitions"] == [
        {"year": "2026", "month": "08", "day": "20", "hour": "22"},
        {"year": "2026", "month": "08", "day": "20", "hour": "23"},
    ]
