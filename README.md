# WeGo GTFS-Realtime Pipeline

## Data flow

```text
WeGo GTFS-Realtime API
          │
          ▼
Python snapshot ingestion
          │
          ├── Adds ingest_run_id and ingestion_ts
          ▼
       Kinesis
          │
          ▼
       Firehose
          │
          ▼
S3 hourly Parquet partitions
          │
          │ Every hour: query the last two completed partitions
          ▼
Redshift Spectrum external table
          │
          ▼
analytics.stg_vehicle_positions
       dbt staging view
          │
          ▼
analytics.vehicle_hourly_speed
  persistent hourly aggregates + tests
```

S3 is the only raw vehicle-position store. Redshift reads the required S3
partitions through Spectrum and permanently stores only hourly aggregates.

## Folder layout

```text
.github/workflows/   GitHub Actions pipeline orchestration
airflow/dags/        Hourly Airflow pipeline definition
dbt/
  macros/            Spectrum setup, partition registration, and dbt materializations
  models/staging/    S3 partition filtering and type standardization
  models/marts/      Hourly vehicle-speed analytics
  profiles/          Environment-backed Redshift connection profile
infra/terraform/     AWS Kinesis, Firehose, S3, and Redshift infrastructure
src/
  config/            Runtime environment settings
  ingestion/         Snapshot and bounded-stream ingestion workflow
  io/                GTFS client and Kinesis writer
  orchestration/     Command-line pipeline entrypoint
tests/                Pipeline unit tests
```
