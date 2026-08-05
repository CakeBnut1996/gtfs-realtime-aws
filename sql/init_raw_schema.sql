-- Raw schema bootstrap script for direct SQL execution.
-- This mirrors the DDL in src/io/db.py for teams that prefer SQL-first setup.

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
