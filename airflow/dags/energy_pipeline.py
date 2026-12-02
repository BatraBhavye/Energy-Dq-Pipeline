"""Airflow DAG orchestrating raw ingestion, DQ checks, clean transform, and analytics refresh."""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Self

_PROJECT_ROOT = Path(os.getenv("ENERGY_PROJECT_ROOT", str(Path(__file__).resolve().parents[2])))
if not (_PROJECT_ROOT / "src").exists() and Path("/opt/airflow/project/src").exists():
    _PROJECT_ROOT = Path("/opt/airflow/project")

if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.quality.checks import get_connection, run_all_checks

logger = logging.getLogger(__name__)

try:
    from airflow.operators.python import PythonOperator

    from airflow import DAG

    _AIRFLOW_AVAILABLE = True
except ImportError:
    _AIRFLOW_AVAILABLE = False

    class DAG:  # type: ignore[no-redef]
        """Minimal fallback DAG stub for local syntax validation when Airflow is absent."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.dag_id = kwargs.get("dag_id") or (args[0] if args else "")
            self.tasks: list[Any] = []

        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_: object) -> None:
            return None

    class PythonOperator:  # type: ignore[no-redef]
        """Minimal fallback operator stub for local syntax validation when Airflow is absent."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.task_id = kwargs.get("task_id", "")
            self.downstream: list[PythonOperator] = []

        def __rshift__(self, other: PythonOperator) -> PythonOperator:
            self.downstream.append(other)
            return other


DEFAULT_DATA_FILE = str(_PROJECT_ROOT / "data" / "household_power_consumption.txt")


def task_load_raw(**_: Any) -> None:
    """Execute src/extract/load_raw.py idempotently."""
    data_file = os.getenv("ENERGY_DATA_FILE", DEFAULT_DATA_FILE)
    limit = os.getenv("ENERGY_LOAD_LIMIT")
    cmd = [sys.executable, str(_PROJECT_ROOT / "src" / "extract" / "load_raw.py"), data_file]
    if limit:
        cmd.extend(["--limit", limit])

    logger.info("Running load_raw: %s", " ".join(cmd))
    subprocess.run(cmd, check=True)


def task_run_dq_checks(**context: Any) -> str:
    """Execute DQ checks and push generated run_id via XCom."""
    run_id, results, quality_score = run_all_checks()
    logger.info(
        "Completed DQ checks for run_id=%s (%d checks, score=%.4f).",
        run_id,
        len(results),
        quality_score,
    )
    ti = context.get("ti")
    if ti is not None:
        ti.xcom_push(key="run_id", value=run_id)
    return run_id


def task_transform_clean(**context: Any) -> None:
    """Execute src/transform/clean.py using run_id from run_dq_checks XCom."""
    ti = context.get("ti")
    run_id = None
    if ti is not None:
        run_id = ti.xcom_pull(task_ids="run_dq_checks", key="run_id") or ti.xcom_pull(
            task_ids="run_dq_checks"
        )

    cmd = [sys.executable, str(_PROJECT_ROOT / "src" / "transform" / "clean.py")]
    if run_id:
        cmd.extend(["--run-id", str(run_id)])

    logger.info("Running transform_clean: %s", " ".join(cmd))
    subprocess.run(cmd, check=True)


def task_refresh_analytics_views(**_: Any) -> None:
    """Apply analytics views and indexes idempotently."""
    views_sql = (_PROJECT_ROOT / "sql" / "analytics" / "01_views.sql").read_text(
        encoding="utf-8"
    )
    indexes_sql = (_PROJECT_ROOT / "sql" / "analytics" / "02_indexes.sql").read_text(
        encoding="utf-8"
    )

    conn = get_connection()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(views_sql)
            cur.execute(indexes_sql)
    finally:
        conn.close()
    logger.info("Refreshed analytics views and indexes.")


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="energy_dq_pipeline",
    description="Daily ingestion, data quality checks, clean transform, and analytics refresh.",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["energy", "data-quality", "postgres"],
) as dag:
    load_raw = PythonOperator(
        task_id="load_raw",
        python_callable=task_load_raw,
    )

    run_dq_checks = PythonOperator(
        task_id="run_dq_checks",
        python_callable=task_run_dq_checks,
    )

    transform_clean = PythonOperator(
        task_id="transform_clean",
        python_callable=task_transform_clean,
    )

    refresh_analytics_views = PythonOperator(
        task_id="refresh_analytics_views",
        python_callable=task_refresh_analytics_views,
    )

    load_raw >> run_dq_checks >> transform_clean >> refresh_analytics_views


if __name__ == "__main__":
    mode = "Airflow" if _AIRFLOW_AVAILABLE else "syntax-check fallback"
    print(f"Parsed DAG '{dag.dag_id}' cleanly ({mode} mode).")
