# WeGo Transit GTFS-Realtime Pipeline

Production-ready scaffold for Nashville WeGo streaming data ingestion, hourly dbt SQL transformations, Redshift target storage, and AWS infrastructure.

## What this pipeline does

1. Ingests GTFS-Realtime vehicle positions from WeGo into raw storage (`raw.vehicle_positions` / S3 bucket).
2. Runs an hourly Airflow DAG (`wego_gtfs_hourly_pipeline`) every hour (`0 * * * *`).
3. Executes dbt models (`stg_vehicle_positions` and `vehicle_hourly_speed`) to calculate `vehicle_id`, `hour`, and `avg_speed`.
4. Updates the single Redshift analytics table (`vehicle_hourly_speed`).

## Repository layout

```text
src/
	config/         # Environment-backed settings
	io/             # Database + GTFS API client code
	ingestion/      # Streaming ingestion loop
	transforms/     # Shared transformation helpers
	orchestration/  # CLI entrypoint for ingestion and dbt execution
dbt/
	models/staging/ # stg_vehicle_positions view
	models/marts/   # vehicle_hourly_speed table
	profiles/
airflow/dags/     # Airflow hourly DAG (wego_gtfs_hourly_pipeline)
infra/terraform/  # AWS infrastructure definitions
sql/              # Redshift raw table bootstrap script
```

## Core tables

- `raw.vehicle_positions`: raw GTFS snapshots.
- `analytics.stg_vehicle_positions`: staging view in dbt.
- `analytics.vehicle_hourly_speed`: Single target analytics table with `vehicle_id`, `hour`, and `avg_speed`.

## Local setup

1. Install dependencies:

```bash
uv sync
```

2. Create environment file:

```bash
cp .env.example .env
```

3. Copy dbt profile template:

```bash
cp dbt/profiles/profiles.yml.example dbt/profiles/profiles.yml
```

4. Run ingestion + dbt in one command:

```bash
uv run python -m src.orchestration.run_pipeline --mode full
```

Useful modes:

- `--mode ingest`: stream window only.
- `--mode snapshot`: single GTFS snapshot pull.
- `--mode dbt`: run dbt models only.

## Scheduling

### Airflow (recommended)

- `wego_gtfs_hourly_pipeline`: runs hourly at `0 * * * *` to fetch GTFS data and execute dbt speed transformations in Redshift.

### GitHub Actions (generic fallback)

- Workflow: `.github/workflows/wego_pipeline.yml`
- Ingests GTFS snapshot and executes dbt build.

## AWS deployment with Terraform (S3 + Athena)

From `infra/terraform`:

```bash
terraform init
terraform plan -var-file=terraform.tfvars
terraform apply -var-file=terraform.tfvars
```

Key resources provisioned:

- S3 data bucket for GTFS raw storage
- S3 query results bucket (7-day lifecycle retention)
- Athena workgroup & Glue Catalog database
- DDL named query for `vehicle_positions`

## GitHub secrets needed

- `REDSHIFT_HOST`
- `REDSHIFT_USER`
- `REDSHIFT_PASSWORD`
- `GTFS_REALTIME_URL`
- `KINESIS_STREAM_NAME`

The workflow uses the optional GitHub Actions repository variable
`REDSHIFT_DBNAME` for the Redshift database name. It defaults to
`wego_analytics`, matching Terraform's `redshift_database_name` default. Set the
variable only if the deployed namespace uses a different database name.
