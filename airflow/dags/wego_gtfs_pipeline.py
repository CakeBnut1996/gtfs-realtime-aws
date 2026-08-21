"""Airflow orchestration for hourly WeGo GTFS ingestion and dbt speed transformation.

The hourly DAG:
1) Ingests GTFS vehicle position snapshots to S3 / raw database table.
2) Executes dbt build to transform raw data into vehicle_hourly_speed table in Redshift.
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

try:
    import pendulum  # type: ignore[reportMissingImports]
    from airflow import DAG
    from airflow.operators.python import PythonOperator  # type: ignore[reportMissingImports]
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
    """Fetch GTFS snapshot and store in raw target / S3 bucket."""
    return run_snapshot_ingest()


def run_dbt_transformation_task() -> None:
    """Execute dbt transformations to update vehicle_hourly_speed table."""
    env = os.environ.copy()
    env.setdefault("DBT_PROFILES_DIR", str(PROJECT_ROOT / "dbt" / "profiles"))
    run_dbt_build(str(PROJECT_ROOT / "dbt"))


if pendulum:
    with DAG(
        dag_id="wego_gtfs_hourly_pipeline",
        description="Hourly DAG to fetch GTFS data and execute dbt vehicle speed transformations in Redshift",
        start_date=datetime(2026, 1, 1, tzinfo=CHICAGO_TZ),
        schedule="0 * * * *",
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
