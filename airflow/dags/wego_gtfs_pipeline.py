"""Airflow orchestration for hourly WeGo GTFS ingestion and dbt speed transformation.

The hourly DAG:
1) Publishes a GTFS vehicle-position snapshot for Firehose delivery to S3.
2) Aggregates the last two completed S3 partitions into Redshift.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path
from typing import Any

try:
    import pendulum  # type: ignore[reportMissingImports]
    from airflow.operators.python import PythonOperator  # type: ignore[reportMissingImports]

    from airflow import DAG
except ImportError:  # pragma: no cover
    pendulum = None
    DAG = Any
    PythonOperator = Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from src.orchestration.run_pipeline import run_dbt_build, run_snapshot_ingest

CHICAGO_TZ = pendulum.timezone("America/Chicago") if pendulum else None


def ingest_gtfs_task() -> int:
    """Fetch a snapshot and publish it for S3 delivery."""
    return run_snapshot_ingest()


def run_dbt_transformation_task() -> None:
    """Execute dbt transformations to update vehicle_hourly_speed table."""
    run_dbt_build(str(PROJECT_ROOT / "dbt"))


if pendulum:
    with DAG(
        dag_id="wego_gtfs_hourly_pipeline",
        description="Hourly DAG to fetch GTFS data and execute dbt vehicle speed transformations in Redshift",
        start_date=datetime(2026, 1, 1, tzinfo=CHICAGO_TZ),
        schedule="5 * * * *",
        catchup=False,
        max_active_runs=1,
        tags=["wego", "gtfs", "hourly", "dbt", "redshift"],
    ) as hourly_dag:
        ingest_gtfs = PythonOperator(
            task_id="ingest_gtfs",
            python_callable=ingest_gtfs_task,
        )

        run_dbt = PythonOperator(
            task_id="run_dbt_transformation",
            python_callable=run_dbt_transformation_task,
        )

        ingest_gtfs >> run_dbt
