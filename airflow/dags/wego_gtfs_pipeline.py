"""Airflow orchestration for WeGo GTFS ingestion and nightly dbt insights.

Two DAGs are declared:
1) wego_gtfs_realtime_ingestion: pulls GTFS snapshots every minute.
2) wego_gtfs_daily_insights: runs dbt build daily at 11:00 PM America/Chicago.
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

from src.config.settings import get_settings
from src.ingestion.stream_ingestor import run_stream_ingestion
from src.io.db import build_engine, ensure_raw_schema

CHICAGO_TZ = pendulum.timezone("America/Chicago") if pendulum else None


def ingest_window_task() -> int:
    """Run a short ingestion window for near real-time GTFS collection."""
    settings = get_settings()
    engine = build_engine(settings.database_url)
    ensure_raw_schema(engine)

    return run_stream_ingestion(
        engine=engine,
        gtfs_realtime_url=settings.gtfs_realtime_url,
        poll_interval_seconds=settings.poll_interval_seconds,
        stream_window_minutes=settings.stream_window_minutes,
    )


def nightly_dbt_task() -> None:
    """Run dbt build to refresh daily mileage and top-vehicle insights."""
    env = os.environ.copy()
    env.setdefault("DBT_PROFILES_DIR", str(PROJECT_ROOT / "dbt" / "profiles"))

    subprocess.run(
        ["dbt", "build", "--project-dir", str(PROJECT_ROOT / "dbt")],
        check=True,
        env=env,
    )


if pendulum:
    with DAG(
        dag_id="wego_gtfs_realtime_ingestion",
        description="Near real-time ingestion of WeGo GTFS vehicle positions",
        start_date=datetime(2026, 1, 1, tzinfo=CHICAGO_TZ),
        schedule="*/1 * * * *",
        catchup=False,
        max_active_runs=1,
        tags=["wego", "gtfs", "ingestion"],
    ) as ingestion_dag:
        ingest_window = PythonOperator(
            task_id="ingest_window",
            python_callable=ingest_window_task,
        )

    with DAG(
        dag_id="wego_gtfs_daily_insights",
        description="Nightly dbt build for top mileage bus insights",
        start_date=datetime(2026, 1, 1, tzinfo=CHICAGO_TZ),
        schedule="0 23 * * *",
        catchup=False,
        max_active_runs=1,
        tags=["wego", "gtfs", "dbt", "insights"],
    ) as insights_dag:
        run_nightly_dbt = PythonOperator(
            task_id="run_nightly_dbt",
            python_callable=nightly_dbt_task,
        )
