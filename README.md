# WeGo Transit GTFS-Realtime Pipeline

Production-ready scaffold for Nashville WeGo streaming data ingestion, nightly dbt transformation, AWS infrastructure, and Grafana observability.

## What this pipeline does

1. Ingests GTFS-Realtime vehicle positions from WeGo into a raw PostgreSQL table.
2. Runs dbt models nightly at 11:00 PM America/Chicago.
3. Produces a final insights table with the top-mileage bus for each day plus status metrics.
4. Adds infrastructure-as-code for AWS deployment and managed observability.

## Why PostgreSQL on AWS

Best fit for this use case: **Amazon RDS PostgreSQL**.

- GTFS pings are append-heavy and work well in row-store Postgres.
- dbt has first-class support via `dbt-postgres`.
- SQL window functions are excellent for mileage calculations from sequential GPS points.
- Easy integration with Airflow, Grafana, and CloudWatch.

If volume grows significantly (multi-city + long retention), evolve to Redshift for marts while keeping raw ingestion in Postgres.

## Repository layout

```text
src/
	config/         # Environment-backed settings
	io/             # Database + GTFS API client code
	ingestion/      # Streaming ingestion loop
	transforms/     # Shared transformation helpers
	orchestration/  # CLI entrypoint for ingestion/dbt runs
dbt/
	models/staging/
	models/marts/
	profiles/
airflow/dags/     # Airflow DAGs for minutely ingestion + nightly dbt
infra/terraform/  # AWS infrastructure definitions
monitoring/grafana/
sql/              # SQL bootstrap for raw schema
```

## Core tables

- `raw.vehicle_positions`: raw GTFS snapshots.
- `analytics.stg_vehicle_positions`: typed staging view.
- `analytics.fct_vehicle_daily_mileage`: daily mileage/status per vehicle.
- `analytics.daily_max_mileage_bus_insights`: one row/day, highest mileage bus + context.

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
- `--mode snapshot`: single GTFS pull only.
- `--mode dbt`: dbt only.

## Scheduling

### Airflow (recommended)

- `wego_gtfs_realtime_ingestion`: every minute.
- `wego_gtfs_daily_insights`: daily at `0 23 * * *` in `America/Chicago`.

### GitHub Actions (generic fallback)

- Workflow: `.github/workflows/wego_pipeline.yml`
- Runs nightly via cron and can be triggered manually.

## AWS deployment with Terraform (S3 + Athena)

From `infra/terraform`:

```bash
terraform init
terraform plan -var-file=terraform.tfvars
terraform apply -var-file=terraform.tfvars
```

Key resources provisioned:

- S3 data bucket for GTFS raw/Parquet storage
- S3 query results bucket (7-day lifecycle retention)
- Athena workgroup & Glue Catalog database
- DDL named query for `vehicle_positions`


## Grafana monitoring

Included assets:

- Datasource provisioning template for PostgreSQL + CloudWatch.
- Dashboard JSON tracking:
	- Daily top-mileage bus trend
	- Ingestion pings in last 5 minutes
	- Estimated AWS charges

## GitHub secrets needed

- `DATABASE_URL`
- `GTFS_REALTIME_URL`
- `DB_HOST`
- `DB_PORT`
- `DB_USER`
- `DB_PASSWORD`
- `DB_NAME`

## Notes on 11 PM execution

GitHub Actions cron uses UTC. The workflow is set to `04:00 UTC` which aligns with 11 PM in Nashville during daylight time. During standard time, change to `05:00 UTC` for strict local-time alignment.
