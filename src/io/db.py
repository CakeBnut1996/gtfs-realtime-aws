"""Database helpers for writing GTFS real-time records into PostgreSQL.

The ingestion layer writes snapshots into `raw.vehicle_positions` and keeps the
schema simple so dbt can own downstream modeling.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

RAW_SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.vehicle_positions (
    record_id BIGSERIAL PRIMARY KEY,
    ingest_run_id TEXT NOT NULL,
    ingestion_ts TIMESTAMPTZ NOT NULL,
    entity_id TEXT,
    trip_id TEXT,
    route_id TEXT,
    start_time TEXT,
    start_date TEXT,
    vehicle_id TEXT,
    vehicle_label TEXT,
    license_plate TEXT,
    current_stop_sequence INTEGER,
    stop_id TEXT,
    current_status INTEGER,
    vehicle_timestamp BIGINT,
    congestion_level INTEGER,
    occupancy_status INTEGER,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    bearing DOUBLE PRECISION,
    speed DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_vehicle_positions_vehicle_timestamp
    ON raw.vehicle_positions (vehicle_id, vehicle_timestamp);

CREATE INDEX IF NOT EXISTS idx_vehicle_positions_route_id
    ON raw.vehicle_positions (route_id);
"""


INSERT_SQL = text(
    """
    INSERT INTO raw.vehicle_positions (
        ingest_run_id,
        ingestion_ts,
        entity_id,
        trip_id,
        route_id,
        start_time,
        start_date,
        vehicle_id,
        vehicle_label,
        license_plate,
        current_stop_sequence,
        stop_id,
        current_status,
        vehicle_timestamp,
        congestion_level,
        occupancy_status,
        latitude,
        longitude,
        bearing,
        speed
    ) VALUES (
        :ingest_run_id,
        :ingestion_ts,
        :entity_id,
        :trip_id,
        :route_id,
        :start_time,
        :start_date,
        :vehicle_id,
        :vehicle_label,
        :license_plate,
        :current_stop_sequence,
        :stop_id,
        :current_status,
        :vehicle_timestamp,
        :congestion_level,
        :occupancy_status,
        :latitude,
        :longitude,
        :bearing,
        :speed
    )
    """
)


def build_engine(database_url: str) -> Engine:
    """Create a SQLAlchemy engine for the configured warehouse database."""
    if not database_url:
        raise ValueError("DATABASE_URL is required to connect to the raw warehouse.")
    return create_engine(database_url, pool_pre_ping=True)


def ensure_raw_schema(engine: Engine) -> None:
    """Create raw schema/table/indexes if they do not exist yet."""
    with engine.begin() as conn:
        conn.execute(text(RAW_SCHEMA_SQL))


def write_vehicle_positions(
    engine: Engine,
    rows: Iterable[dict[str, Any]],
    ingest_run_id: str,
) -> int:
    """Write one GTFS snapshot batch into the raw table.

    Each call tags records with a single `ingest_run_id` so operational logs can
    trace exactly which ingestion run produced which rows.
    """
    row_list = list(rows)
    if not row_list:
        return 0

    now = datetime.now(UTC)
    payload = [
        {
            "ingest_run_id": ingest_run_id,
            "ingestion_ts": now,
            **row,
        }
        for row in row_list
    ]

    with engine.begin() as conn:
        conn.execute(INSERT_SQL, payload)
    return len(payload)
