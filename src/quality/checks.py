"""Automated data quality checks for raw.household_power."""

from __future__ import annotations

import argparse
import logging
import os
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor

EXPECTED_RAW_COLUMNS: tuple[str, ...] = (
    "date_str",
    "time_str",
    "global_active_power",
    "global_reactive_power",
    "voltage",
    "global_intensity",
    "sub_metering_1",
    "sub_metering_2",
    "sub_metering_3",
    "load_timestamp",
    "source_file",
)

MEASUREMENT_COLUMNS: tuple[str, ...] = (
    "global_active_power",
    "global_reactive_power",
    "voltage",
    "global_intensity",
    "sub_metering_1",
    "sub_metering_2",
    "sub_metering_3",
)

NON_NEGATIVE_COLUMNS: tuple[str, ...] = (
    "global_active_power",
    "global_reactive_power",
    "global_intensity",
    "sub_metering_1",
    "sub_metering_2",
    "sub_metering_3",
)

NUMERIC_REGEX = "^-?[0-9]+(\\.[0-9]+)?$"

# Weighted quality_score weights per check (must sum to 1.00):
# - schema_drift (0.20): Structural contract breach invalidates downstream parsing.
# - missing_values (0.20): Sensor reading completeness directly governs data coverage.
# - duplicate_timestamps (0.15): Timestamp uniqueness is required for fact table PK integrity.
# - voltage_range (0.15): Physical grid voltage bounds validate meter health.
# - non_negative_power (0.10): Negative power, intensity, or sub-metering is physically invalid.
# - sub_meter_consistency (0.10): Sub-metered energy cannot exceed total active energy per minute.
# - time_continuity (0.10): 1-minute sampling continuity supports accurate time-series analytics.
CHECK_WEIGHTS: dict[str, float] = {
    "schema_drift": 0.20,
    "missing_values": 0.20,
    "duplicate_timestamps": 0.15,
    "voltage_range": 0.15,
    "non_negative_power": 0.10,
    "sub_meter_consistency": 0.10,
    "time_continuity": 0.10,
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DQConfig:
    """Configurable thresholds for raw data quality checks."""

    voltage_min: float = 210.0
    voltage_max: float = 260.0
    sub_meter_tolerance: float = 1e-6
    expected_columns: tuple[str, ...] = EXPECTED_RAW_COLUMNS

    @classmethod
    def from_env(cls) -> DQConfig:
        """Build DQConfig from environment variables with safe defaults."""
        return cls(
            voltage_min=float(os.getenv("DQ_VOLTAGE_MIN", "210.0")),
            voltage_max=float(os.getenv("DQ_VOLTAGE_MAX", "260.0")),
            sub_meter_tolerance=float(os.getenv("DQ_SUB_METER_TOLERANCE", "1e-6")),
        )


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single data quality check."""

    check_name: str
    dimension: str
    rows_tested: int
    rows_failed: int
    status: str

    @property
    def pass_rate(self) -> float:
        """Return fractional pass rate in [0.0, 1.0]."""
        if self.rows_tested <= 0:
            return 1.0 if self.rows_failed == 0 else 0.0
        passed = max(0, self.rows_tested - self.rows_failed)
        return min(1.0, passed / self.rows_tested)


def get_connection() -> PgConnection:
    """Create a PostgreSQL connection from environment variables."""
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return psycopg2.connect(database_url)

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "energy_user"),
        password=os.getenv("POSTGRES_PASSWORD", "energy_pass"),
        dbname=os.getenv("POSTGRES_DB", "energy_db"),
    )


def determine_status(check_name: str, rows_tested: int, rows_failed: int) -> str:
    """Assign PASS, WARN, or FAIL status from check failure rate."""
    if rows_failed == 0:
        return "PASS"
    if check_name == "schema_drift" or rows_tested <= 0:
        return "FAIL"
    pass_rate = max(0.0, (rows_tested - rows_failed) / rows_tested)
    return "WARN" if pass_rate >= 0.95 else "FAIL"


def compute_quality_score(
    results: Sequence[CheckResult],
    weights: Mapping[str, float] = CHECK_WEIGHTS,
) -> float:
    """Compute a 0-100 weighted quality score from check pass rates."""
    total_weight = sum(weights.get(result.check_name, 0.0) for result in results)
    if total_weight <= 0.0:
        return 0.0

    weighted_sum = sum(
        result.pass_rate * weights.get(result.check_name, 0.0) for result in results
    )
    return round((weighted_sum / total_weight) * 100.0, 4)


def check_schema_drift(cur: PgCursor, config: DQConfig) -> CheckResult:
    """Integrity: Verify raw.household_power column names and count match contract."""
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'raw' AND table_name = 'household_power'
        ORDER BY ordinal_position;
        """
    )
    actual_columns = tuple(row[0] for row in cur.fetchall())
    expected = config.expected_columns

    positional_mismatches = sum(
        1
        for idx, col in enumerate(expected)
        if idx >= len(actual_columns) or actual_columns[idx] != col
    )
    extra_columns = max(0, len(actual_columns) - len(expected))
    rows_tested = len(expected)
    rows_failed = min(rows_tested, positional_mismatches + extra_columns)

    return CheckResult(
        check_name="schema_drift",
        dimension="Integrity",
        rows_tested=rows_tested,
        rows_failed=rows_failed,
        status=determine_status("schema_drift", rows_tested, rows_failed),
    )


def check_missing_values(cur: PgCursor) -> CheckResult:
    """Completeness: Count rows with '?', '', or NULL in any measurement column."""
    missing_predicate = " OR ".join(
        f"({col} IN ('?', '') OR {col} IS NULL)" for col in MEASUREMENT_COLUMNS
    )
    cur.execute(
        f"""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE {missing_predicate})
        FROM raw.household_power;
        """
    )
    rows_tested, rows_failed = (int(v) for v in cur.fetchone())
    return CheckResult(
        check_name="missing_values",
        dimension="Completeness",
        rows_tested=rows_tested,
        rows_failed=rows_failed,
        status=determine_status("missing_values", rows_tested, rows_failed),
    )


def check_duplicate_timestamps(cur: PgCursor) -> CheckResult:
    """Uniqueness: Count duplicate (date_str, time_str) combinations."""
    cur.execute(
        """
        WITH counts AS (
            SELECT COUNT(*) AS cnt
            FROM raw.household_power
            GROUP BY date_str, time_str
        )
        SELECT
            COALESCE(SUM(cnt), 0)::BIGINT,
            COALESCE(SUM(cnt - 1) FILTER (WHERE cnt > 1), 0)::BIGINT
        FROM counts;
        """
    )
    rows_tested, rows_failed = (int(v) for v in cur.fetchone())
    return CheckResult(
        check_name="duplicate_timestamps",
        dimension="Uniqueness",
        rows_tested=rows_tested,
        rows_failed=rows_failed,
        status=determine_status("duplicate_timestamps", rows_tested, rows_failed),
    )


def check_voltage_range(cur: PgCursor, config: DQConfig) -> CheckResult:
    """Validity: Flag castable voltage readings outside [voltage_min, voltage_max]."""
    cur.execute(
        f"""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (
                WHERE voltage::NUMERIC < %s OR voltage::NUMERIC > %s
            )
        FROM raw.household_power
        WHERE voltage ~ '{NUMERIC_REGEX}';
        """,
        (config.voltage_min, config.voltage_max),
    )
    rows_tested, rows_failed = (int(v) for v in cur.fetchone())
    return CheckResult(
        check_name="voltage_range",
        dimension="Validity",
        rows_tested=rows_tested,
        rows_failed=rows_failed,
        status=determine_status("voltage_range", rows_tested, rows_failed),
    )


def check_non_negative_power(cur: PgCursor) -> CheckResult:
    """Validity: Flag rows where power, intensity, or sub-metering values are < 0."""
    any_castable = " OR ".join(
        f"{col} ~ '{NUMERIC_REGEX}'" for col in NON_NEGATIVE_COLUMNS
    )
    any_negative = " OR ".join(
        f"({col} ~ '{NUMERIC_REGEX}' AND {col}::NUMERIC < 0)"
        for col in NON_NEGATIVE_COLUMNS
    )
    cur.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE {any_castable}),
            COUNT(*) FILTER (WHERE {any_negative})
        FROM raw.household_power;
        """
    )
    rows_tested, rows_failed = (int(v) for v in cur.fetchone())
    return CheckResult(
        check_name="non_negative_power",
        dimension="Validity",
        rows_tested=rows_tested,
        rows_failed=rows_failed,
        status=determine_status("non_negative_power", rows_tested, rows_failed),
    )


def check_sub_meter_consistency(cur: PgCursor, config: DQConfig) -> CheckResult:
    """Consistency: Flag rows where sum of sub-metering exceeds total active Wh/min."""
    required_cols = (
        "global_active_power",
        "sub_metering_1",
        "sub_metering_2",
        "sub_metering_3",
    )
    all_castable = " AND ".join(
        f"({col} ~ '{NUMERIC_REGEX}' AND {col}::NUMERIC >= 0)"
        for col in required_cols
    )
    cur.execute(
        f"""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (
                WHERE (
                    sub_metering_1::NUMERIC
                    + sub_metering_2::NUMERIC
                    + sub_metering_3::NUMERIC
                ) > (global_active_power::NUMERIC * 1000.0 / 60.0) + %s
            )
        FROM raw.household_power
        WHERE {all_castable};
        """,
        (config.sub_meter_tolerance,),
    )
    rows_tested, rows_failed = (int(v) for v in cur.fetchone())
    return CheckResult(
        check_name="sub_meter_consistency",
        dimension="Consistency",
        rows_tested=rows_tested,
        rows_failed=rows_failed,
        status=determine_status("sub_meter_consistency", rows_tested, rows_failed),
    )


def check_time_continuity(cur: PgCursor) -> CheckResult:
    """Timeliness: Detect and count gaps > 1 minute in the ordered timestamp series."""
    cur.execute(
        """
        WITH ordered_ts AS (
            SELECT DISTINCT
                (TO_DATE(date_str, 'DD/MM/YYYY') + time_str::TIME) AS reading_ts
            FROM raw.household_power
            WHERE date_str NOT IN ('?', '') AND time_str NOT IN ('?', '')
              AND date_str IS NOT NULL AND time_str IS NOT NULL
        ),
        intervals AS (
            SELECT
                reading_ts - LAG(reading_ts) OVER (ORDER BY reading_ts) AS gap
            FROM ordered_ts
        )
        SELECT
            COUNT(*) FILTER (WHERE gap IS NOT NULL),
            COUNT(*) FILTER (WHERE gap > INTERVAL '1 minute')
        FROM intervals;
        """
    )
    rows_tested, rows_failed = (int(v) for v in cur.fetchone())
    return CheckResult(
        check_name="time_continuity",
        dimension="Timeliness",
        rows_tested=rows_tested,
        rows_failed=rows_failed,
        status=determine_status("time_continuity", rows_tested, rows_failed),
    )


def persist_results(
    cur: PgCursor,
    run_id: str,
    results: Sequence[CheckResult],
    quality_score: float,
) -> None:
    """Write one row per check into dq.check_results."""
    insert_sql = """
        INSERT INTO dq.check_results (
            run_id,
            check_name,
            dimension,
            rows_tested,
            rows_failed,
            status,
            quality_score
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s);
    """
    for result in results:
        cur.execute(
            insert_sql,
            (
                run_id,
                result.check_name,
                result.dimension,
                result.rows_tested,
                result.rows_failed,
                result.status,
                quality_score,
            ),
        )


def format_summary(
    run_id: str,
    results: Sequence[CheckResult],
    quality_score: float,
) -> str:
    """Format check results into a human-readable table."""
    lines = [
        f"DQ Run ID: {run_id}",
        f"Weighted Quality Score: {quality_score:.4f} / 100.0000",
        "",
        f"{'Check Name':<24} {'Dimension':<13} {'Tested':>10} {'Failed':>10} {'Pass %':>9} {'Status':<6}",
        "-" * 77,
    ]
    for res in results:
        lines.append(
            f"{res.check_name:<24} {res.dimension:<13} "
            f"{res.rows_tested:>10,} {res.rows_failed:>10,} "
            f"{res.pass_rate * 100:>8.4f}% {res.status:<6}"
        )
    return "\n".join(lines)


def run_all_checks(
    conn: PgConnection | None = None,
    config: DQConfig | None = None,
    run_id: str | None = None,
) -> tuple[str, list[CheckResult], float]:
    """Execute all 7 DQ checks, score the run, and persist to dq.check_results."""
    active_config = config or DQConfig.from_env()
    active_run_id = run_id or str(uuid.uuid4())
    owns_conn = conn is None
    active_conn = conn or get_connection()

    try:
        with active_conn, active_conn.cursor() as cur:
            results = [
                check_schema_drift(cur, active_config),
                check_missing_values(cur),
                check_duplicate_timestamps(cur),
                check_voltage_range(cur, active_config),
                check_non_negative_power(cur),
                check_sub_meter_consistency(cur, active_config),
                check_time_continuity(cur),
            ]
            quality_score = compute_quality_score(results)
            persist_results(cur, active_run_id, results, quality_score)
    finally:
        if owns_conn:
            active_conn.close()

    return active_run_id, results, quality_score


def parse_args() -> argparse.Namespace:
    """Parse optional CLI threshold overrides."""
    parser = argparse.ArgumentParser(
        description="Run automated data quality checks on raw.household_power."
    )
    parser.add_argument("--voltage-min", type=float, default=None)
    parser.add_argument("--voltage-max", type=float, default=None)
    parser.add_argument("--tolerance", type=float, default=None)
    return parser.parse_args()


def main() -> None:
    """CLI entry point."""
    args = parse_args()
    base_cfg = DQConfig.from_env()
    config = DQConfig(
        voltage_min=(
            args.voltage_min if args.voltage_min is not None else base_cfg.voltage_min
        ),
        voltage_max=(
            args.voltage_max if args.voltage_max is not None else base_cfg.voltage_max
        ),
        sub_meter_tolerance=(
            args.tolerance if args.tolerance is not None else base_cfg.sub_meter_tolerance
        ),
    )

    run_id, results, quality_score = run_all_checks(config=config)
    logger.info("Persisted %d check results for run_id=%s.", len(results), run_id)
    print(format_summary(run_id, results, quality_score))


if __name__ == "__main__":
    main()
