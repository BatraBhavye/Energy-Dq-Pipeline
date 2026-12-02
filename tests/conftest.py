"""Pytest fixtures providing an isolated energy_test_db PostgreSQL database."""

from __future__ import annotations

import os
import sys
from collections.abc import Generator
from pathlib import Path

import psycopg2
import pytest
from psycopg2.extensions import connection as PgConnection

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

TEST_DB_NAME = "energy_test_db"


def _admin_connect(dbname: str = "postgres") -> PgConnection:
    """Connect to PostgreSQL using configured host/credentials."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "energy_user"),
        password=os.getenv("POSTGRES_PASSWORD", "energy_pass"),
        dbname=dbname,
    )


@pytest.fixture(scope="session", autouse=True)
def setup_test_database() -> Generator[None, None, None]:
    """Create and initialize energy_test_db from DDL scripts for the test session."""
    os.environ["POSTGRES_DB"] = TEST_DB_NAME
    os.environ.pop("DATABASE_URL", None)

    admin_conn = _admin_connect("postgres")
    admin_conn.autocommit = True
    try:
        with admin_conn.cursor() as cur:
            cur.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid();
                """,
                (TEST_DB_NAME,),
            )
            cur.execute(f"DROP DATABASE IF EXISTS {TEST_DB_NAME};")
            cur.execute(f"CREATE DATABASE {TEST_DB_NAME};")
    finally:
        admin_conn.close()

    ddl_dir = REPO_ROOT / "sql" / "ddl"
    schemas_sql = (ddl_dir / "01_init_schemas.sql").read_text(encoding="utf-8")
    tables_sql = (ddl_dir / "02_tables.sql").read_text(encoding="utf-8")

    test_conn = _admin_connect(TEST_DB_NAME)
    try:
        with test_conn, test_conn.cursor() as cur:
            cur.execute(schemas_sql)
            cur.execute(tables_sql)
    finally:
        test_conn.close()

    yield


@pytest.fixture()
def db_conn() -> Generator[PgConnection, None, None]:
    """Provide a clean connection to energy_test_db with all tables truncated."""
    assert os.environ["POSTGRES_DB"] == TEST_DB_NAME
    conn = _admin_connect(TEST_DB_NAME)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    raw.household_power,
                    clean.fact_power_reading,
                    clean.dim_date,
                    dq.check_results,
                    dq.rejected_rows
                RESTART IDENTITY;
                """
            )
        yield conn
    finally:
        conn.close()
