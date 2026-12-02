"""Unit tests for all 7 data quality checks and weighted quality score calculation."""

from __future__ import annotations

from psycopg2.extensions import connection as PgConnection

from src.quality.checks import (
    CHECK_WEIGHTS,
    CheckResult,
    DQConfig,
    check_duplicate_timestamps,
    check_missing_values,
    check_non_negative_power,
    check_schema_drift,
    check_sub_meter_consistency,
    check_time_continuity,
    check_voltage_range,
    compute_quality_score,
    determine_status,
)


def _insert_raw_rows(conn: PgConnection, rows: list[tuple[str | None, ...]]) -> None:
    """Insert synthetic rows into raw.household_power in energy_test_db."""
    sql = """
        INSERT INTO raw.household_power (
            date_str,
            time_str,
            global_active_power,
            global_reactive_power,
            voltage,
            global_intensity,
            sub_metering_1,
            sub_metering_2,
            sub_metering_3,
            source_file
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """
    with conn, conn.cursor() as cur:
        cur.executemany(sql, rows)


def test_compute_quality_score_all_pass() -> None:
    results = [
        CheckResult(name, "Test", 100, 0, "PASS") for name in CHECK_WEIGHTS
    ]
    assert compute_quality_score(results) == 100.0


def test_compute_quality_score_weighted_partial() -> None:
    results = [
        CheckResult("schema_drift", "Integrity", 11, 0, "PASS"),          # 1.0 * 0.20
        CheckResult("missing_values", "Completeness", 100, 10, "FAIL"),    # 0.9 * 0.20
        CheckResult("duplicate_timestamps", "Uniqueness", 100, 0, "PASS"), # 1.0 * 0.15
        CheckResult("voltage_range", "Validity", 100, 20, "FAIL"),         # 0.8 * 0.15
        CheckResult("non_negative_power", "Validity", 100, 0, "PASS"),     # 1.0 * 0.10
        CheckResult("sub_meter_consistency", "Consistency", 100, 0, "PASS"), # 1.0 * 0.10
        CheckResult("time_continuity", "Timeliness", 100, 50, "FAIL"),     # 0.5 * 0.10
    ]
    # Expected = (0.20 + 0.18 + 0.15 + 0.12 + 0.10 + 0.10 + 0.05) * 100 = 90.0
    assert compute_quality_score(results) == 90.0


def test_compute_quality_score_zero_weights() -> None:
    assert compute_quality_score([], weights={}) == 0.0


def test_determine_status_and_pass_rate() -> None:
    assert determine_status("missing_values", 100, 0) == "PASS"
    assert determine_status("missing_values", 100, 5) == "WARN"
    assert determine_status("missing_values", 100, 6) == "FAIL"
    assert determine_status("schema_drift", 11, 1) == "FAIL"
    assert CheckResult("x", "Test", 0, 0, "PASS").pass_rate == 1.0
    assert CheckResult("x", "Test", 0, 1, "FAIL").pass_rate == 0.0


def test_check_schema_drift(db_conn: PgConnection) -> None:
    with db_conn.cursor() as cur:
        ok_res = check_schema_drift(cur, DQConfig())
        bad_cfg = DQConfig(expected_columns=("date_str", "time_str", "missing_col"))
        bad_res = check_schema_drift(cur, bad_cfg)

    assert ok_res.rows_tested == 11
    assert ok_res.rows_failed == 0
    assert ok_res.status == "PASS"
    assert bad_res.rows_failed > 0
    assert bad_res.status == "FAIL"


def test_check_missing_values(db_conn: PgConnection) -> None:
    _insert_raw_rows(
        db_conn,
        [
            ("01/05/2007", "00:00:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:01:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "1", "t.txt"),
            ("01/05/2007", "00:02:00", "?", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:03:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "", "t.txt"),
            ("01/05/2007", "00:04:00", "1.0", "0.1", None, "4.0", "0", "0", "0", "t.txt"),
        ],
    )
    with db_conn.cursor() as cur:
        res = check_missing_values(cur)

    assert res.rows_tested == 5
    assert res.rows_failed == 3
    assert res.status == "FAIL"


def test_check_duplicate_timestamps(db_conn: PgConnection) -> None:
    _insert_raw_rows(
        db_conn,
        [
            ("01/05/2007", "00:00:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:00:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:00:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:01:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
        ],
    )
    with db_conn.cursor() as cur:
        res = check_duplicate_timestamps(cur)

    assert res.rows_tested == 4
    assert res.rows_failed == 2


def test_check_voltage_range(db_conn: PgConnection) -> None:
    _insert_raw_rows(
        db_conn,
        [
            ("01/05/2007", "00:00:00", "1.0", "0.1", "209.9", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:01:00", "1.0", "0.1", "210.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:02:00", "1.0", "0.1", "240.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:03:00", "1.0", "0.1", "260.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:04:00", "1.0", "0.1", "260.1", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:05:00", "1.0", "0.1", "?", "4.0", "0", "0", "0", "t.txt"),
        ],
    )
    with db_conn.cursor() as cur:
        res = check_voltage_range(cur, DQConfig(voltage_min=210.0, voltage_max=260.0))

    assert res.rows_tested == 5
    assert res.rows_failed == 2


def test_check_non_negative_power(db_conn: PgConnection) -> None:
    _insert_raw_rows(
        db_conn,
        [
            ("01/05/2007", "00:00:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:01:00", "-0.5", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:02:00", "1.0", "0.1", "235.0", "4.0", "-1", "0", "0", "t.txt"),
        ],
    )
    with db_conn.cursor() as cur:
        res = check_non_negative_power(cur)

    assert res.rows_tested == 3
    assert res.rows_failed == 2


def test_check_sub_meter_consistency(db_conn: PgConnection) -> None:
    _insert_raw_rows(
        db_conn,
        [
            # 1.200 kW * 1000 / 60 = 20.0 Wh/min; sum = 15 <= 20.0 (PASS)
            ("01/05/2007", "00:00:00", "1.200", "0.1", "235.0", "4.0", "5", "5", "5", "t.txt"),
            # 1.200 kW -> 20.0 Wh/min; sum = 25 > 20.0 + 1e-6 (FAIL)
            ("01/05/2007", "00:01:00", "1.200", "0.1", "235.0", "4.0", "10", "10", "5", "t.txt"),
            # Negative power excluded from consistency check (tested by non_negative_power)
            ("01/05/2007", "00:02:00", "-1.500", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
        ],
    )
    with db_conn.cursor() as cur:
        res = check_sub_meter_consistency(cur, DQConfig())

    assert res.rows_tested == 2
    assert res.rows_failed == 1


def test_check_time_continuity(db_conn: PgConnection) -> None:
    _insert_raw_rows(
        db_conn,
        [
            ("01/05/2007", "00:00:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:01:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:05:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
            ("01/05/2007", "00:06:00", "1.0", "0.1", "235.0", "4.0", "0", "0", "0", "t.txt"),
        ],
    )
    with db_conn.cursor() as cur:
        res = check_time_continuity(cur)

    assert res.rows_tested == 3
    assert res.rows_failed == 1
