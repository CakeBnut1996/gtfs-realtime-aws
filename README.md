# WeGo GTFS-Realtime Pipeline

## Data flow

```text
WeGo GTFS-Realtime API
          │
          ▼ polls every 30 seconds
ECS Fargate ingestion service
          │
          ├── Adds ingest_run_id and ingestion_ts
          ▼
       Kinesis
          │
          ▼
       Firehose
          │
          ▼
S3 continuously written hourly Parquet partitions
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

The ingestion container runs continuously as a one-task ECS Fargate service.
GitHub Actions builds and deploys that container when ingestion code changes.
A separate workflow runs dbt at minute 5 of every hour and processes the last
two completed UTC partitions.

## Operations

- ECS service: `wego-gtfs-ingestion` in cluster `wego-gtfs-cluster`
- Ingestion logs: CloudWatch Logs `/ecs/wego-gtfs-ingestion`
- Pipeline dashboard: CloudWatch dashboard `wego-gtfs-pipeline`
- Raw delivery errors: CloudWatch Logs `/aws/kinesisfirehose/wego-gtfs-firehose-s3`
- Hourly analytics logs and dbt artifacts: GitHub Actions workflow `Hourly WeGo dbt Analytics`

For a local bounded five-minute ingestion run, use `--mode ingest`. For a local
process that runs until interrupted, use `--mode continuous`.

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
