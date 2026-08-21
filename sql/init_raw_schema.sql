-- Raw schema bootstrap script for Redshift execution.
-- Provisions the raw schema, raw table, and provides the COPY command from S3 Firehose dumps.

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.vehicle_positions (
    record_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    ingest_run_id VARCHAR(100),
    ingestion_ts TIMESTAMP DEFAULT sysdate,
    entity_id VARCHAR(100),
    trip_id VARCHAR(100),
    route_id VARCHAR(100),
    start_time VARCHAR(20),
    start_date VARCHAR(20),
    vehicle_id VARCHAR(100),
    vehicle_label VARCHAR(100),
    license_plate VARCHAR(50),
    current_stop_sequence INTEGER,
    stop_id VARCHAR(100),
    current_status INTEGER,
    vehicle_timestamp BIGINT,
    congestion_level INTEGER,
    occupancy_status INTEGER,
    latitude FLOAT8,
    longitude FLOAT8,
    bearing FLOAT8,
    speed FLOAT8
);

-- Command to load data from S3 raw bucket (created via Kinesis Firehose):
-- COPY raw.vehicle_positions
-- FROM 's3://<your-project-name>-raw-data/raw_vehicle_positions/'
-- IAM_ROLE '<your-redshift-s3-role-arn>'
-- FORMAT AS JSON 'auto';
