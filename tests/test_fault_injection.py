"""Integration tests verifying load_raw -> checks -> clean on clean & corrupted samples."""

from __future__ import annotations

from pathlib import Path

from psycopg2.extensions import connection as PgConnection

from src.extract.load_raw import load_raw_file
from src.quality.checks import run_all_checks
from src.transform.clean import run_transform

CLEAN_SAMPLE_PATH = Path("data/sample_clean.txt")
CORRUPTED_SAMPLE_PATH = Path("data/synthetic_corrupted.txt")


def test_clean_baseline_pipeline(db_conn: PgConnection) -> None:
    loaded = load_raw_file(CLEAN_SAMPLE_PATH)
    assert loaded == 10_000

    check_run_id, results, quality_score = run_all_checks(conn=db_conn)
    assert quality_score == 100.0
    assert len(results) == 7
    assert all(res.rows_failed == 0 and res.status == "PASS" for res in results)

    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT check_name, rows_failed, status, quality_score
            FROM dq.check_results
            WHERE run_id = %s;
            """,
            (check_run_id,),
        )
        persisted_checks = cur.fetchall()

    assert len(persisted_checks) == 7
    assert all(row[1] == 0 and row[2] == "PASS" and float(row[3]) == 100.0 for row in persisted_checks)

    summary = run_transform(conn=db_conn, run_id=check_run_id)
    assert summary.raw_count == 10_000
    assert summary.clean_count == 10_000
    assert summary.rejected_count == 0
    assert summary.raw_count == summary.clean_count + summary.rejected_count


def test_synthetic_corrupted_pipeline(db_conn: PgConnection) -> None:
    loaded = load_raw_file(CORRUPTED_SAMPLE_PATH)
    assert loaded == 10_040

    check_run_id, _, quality_score = run_all_checks(conn=db_conn)
    assert quality_score < 100.0

    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT check_name, rows_failed
            FROM dq.check_results
            WHERE run_id = %s;
            """,
            (check_run_id,),
        )
        failures_by_check = {name: int(failed) for name, failed in cur.fetchall()}

    assert failures_by_check == {
        "schema_drift": 0,
        "missing_values": 50,
        "duplicate_timestamps": 50,
        "voltage_range": 50,
        "non_negative_power": 50,
        "sub_meter_consistency": 0,
        "time_continuity": 1,
    }

    summary = run_transform(conn=db_conn, run_id=check_run_id)
    assert summary.raw_count == 10_040
    assert summary.clean_count == 9_840
    assert summary.rejected_count == 200
    assert summary.raw_count == summary.clean_count + summary.rejected_count

    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT rule_name, COUNT(*)
            FROM dq.rejected_rows
            WHERE run_id = %s
            GROUP BY rule_name;
            """,
            (check_run_id,),
        )
        rejected_counts = {rule: int(cnt) for rule, cnt in cur.fetchall()}

    assert rejected_counts == {
        "missing_values": 50,
        "duplicate_timestamps": 50,
        "voltage_range": 50,
        "non_negative_power": 50,
    }
