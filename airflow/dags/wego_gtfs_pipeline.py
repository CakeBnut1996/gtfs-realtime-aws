"""Optional Airflow orchestration for the hourly dbt speed transformation.

Continuous GTFS ingestion runs independently as an ECS Fargate service. This
hourly DAG only aggregates the last two completed S3 partitions into Redshift.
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

from src.orchestration.run_pipeline import run_dbt_build

CHICAGO_TZ = pendulum.timezone("America/Chicago") if pendulum else None


def run_dbt_transformation_task() -> None:
    """Execute dbt transformations to update vehicle_hourly_speed table."""
    run_dbt_build(str(PROJECT_ROOT / "dbt"))


if pendulum:
    with DAG(
        dag_id="wego_gtfs_hourly_pipeline",
        description="Hourly dbt vehicle speed transformation in Redshift",
        start_date=datetime(2026, 1, 1, tzinfo=CHICAGO_TZ),
        schedule="5 * * * *",
        catchup=False,
        max_active_runs=1,
        tags=["wego", "gtfs", "hourly", "dbt", "redshift"],
    ) as hourly_dag:
        run_dbt = PythonOperator(
            task_id="run_dbt_transformation",
            python_callable=run_dbt_transformation_task,
        )
