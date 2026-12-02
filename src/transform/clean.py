"""Transform raw.household_power into clean.dim_date, clean.fact_power_reading, and dq.rejected_rows."""

from __future__ import annotations

import argparse
import logging
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from src.quality.checks import (
    MEASUREMENT_COLUMNS,
    NUMERIC_REGEX,
    DQConfig,
    get_connection,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TransformSummary:
    """Row count summary and reconciliation metrics for a transform run."""

    run_id: str
    raw_count: int
    clean_count: int
    rejected_count: int
    dim_date_count: int
    rejected_by_rule: dict[str, int]
    elapsed_seconds: float


def _build_classification_sql() -> str:
    """Build SQL that classifies every raw.household_power row into valid or a single failure rule."""
    missing_checks = " OR ".join(
        f"({col} IN ('?', '') OR {col} IS NULL)"
        for col in ("date_str", "time_str", *MEASUREMENT_COLUMNS)
    )
    numeric_format_checks = " AND ".join(
        f"{col} ~ '{NUMERIC_REGEX}'" for col in MEASUREMENT_COLUMNS
    )
    negative_checks = " OR ".join(
        f"{alias} < 0"
        for alias in ("gap_num", "grp_num", "gi_num", "sm1_num", "sm2_num", "sm3_num")
    )

    return f"""
        CREATE TEMP TABLE tmp_classified ON COMMIT DROP AS
        WITH parsed AS (
            SELECT
                ctid AS row_ctid,
                date_str,
                time_str,
                global_active_power,
                global_reactive_power,
                voltage,
                global_intensity,
                sub_metering_1,
                sub_metering_2,
                sub_metering_3,
                load_timestamp,
                source_file,
                ({missing_checks}) AS is_missing,
                (
                    date_str ~ '^[0-9]{{1,2}}/[0-9]{{1,2}}/[0-9]{{4}}$'
                    AND time_str ~ '^[0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}}$'
                    AND {numeric_format_checks}
                ) AS is_valid_format
            FROM raw.household_power
        ),
        typed AS (
            SELECT
                *,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN (TO_DATE(date_str, 'DD/MM/YYYY') + time_str::TIME)
                END AS reading_timestamp,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN global_active_power::NUMERIC
                END AS gap_num,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN global_reactive_power::NUMERIC
                END AS grp_num,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN voltage::NUMERIC
                END AS volt_num,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN global_intensity::NUMERIC
                END AS gi_num,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN sub_metering_1::NUMERIC
                END AS sm1_num,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN sub_metering_2::NUMERIC
                END AS sm2_num,
                CASE
                    WHEN NOT is_missing AND is_valid_format
                    THEN sub_metering_3::NUMERIC
                END AS sm3_num
            FROM parsed
        ),
        deduped AS (
            SELECT
                *,
                CASE
                    WHEN NOT is_missing AND reading_timestamp IS NOT NULL THEN
                        ROW_NUMBER() OVER (
                            PARTITION BY reading_timestamp
                            ORDER BY load_timestamp NULLS LAST, row_ctid
                        )
                    ELSE 1
                END AS ts_rn
            FROM typed
        )
        SELECT
            *,
            CASE
                WHEN is_missing THEN 'missing_values'
                WHEN NOT is_valid_format THEN 'invalid_format'
                WHEN ts_rn > 1 THEN 'duplicate_timestamps'
                WHEN volt_num < %s OR volt_num > %s THEN 'voltage_range'
                WHEN {negative_checks} THEN 'non_negative_power'
                WHEN (sm1_num + sm2_num + sm3_num) > (gap_num * 1000.0 / 60.0) + %s
                    THEN 'sub_meter_consistency'
                ELSE NULL
            END AS rule_name
        FROM deduped;
    """


def _insert_rejected_rows(cur: PgCursor, run_id: str) -> dict[str, int]:
    """Replace rejected rows for run_id and return counts grouped by rule_name."""
    cur.execute("DELETE FROM dq.rejected_rows WHERE run_id = %s;", (run_id,))
    cur.execute(
        """
        INSERT INTO dq.rejected_rows (run_id, rule_name, raw_payload)
        SELECT
            %s,
            rule_name,
            jsonb_build_object(
                'date_str', date_str,
                'time_str', time_str,
                'global_active_power', global_active_power,
                'global_reactive_power', global_reactive_power,
                'voltage', voltage,
                'global_intensity', global_intensity,
                'sub_metering_1', sub_metering_1,
                'sub_metering_2', sub_metering_2,
                'sub_metering_3', sub_metering_3,
                'load_timestamp', load_timestamp,
                'source_file', source_file
            )
        FROM tmp_classified
        WHERE rule_name IS NOT NULL;
        """,
        (run_id,),
    )

    cur.execute(
        """
        SELECT rule_name, COUNT(*)
        FROM dq.rejected_rows
        WHERE run_id = %s
        GROUP BY rule_name
        ORDER BY COUNT(*) DESC, rule_name;
        """,
        (run_id,),
    )
    return {rule: int(cnt) for rule, cnt in cur.fetchall()}


def _populate_clean_tables(cur: PgCursor) -> tuple[int, int]:
    """Idempotently reload clean.dim_date and clean.fact_power_reading."""
    cur.execute("TRUNCATE TABLE clean.fact_power_reading, clean.dim_date;")

    # Use ISO day-of-week (1=Monday .. 7=Sunday) so weekend is days 6 and 7.
    cur.execute(
        """
        INSERT INTO clean.dim_date (
            date_key,
            year,
            month,
            day,
            day_of_week,
            is_weekend,
            season
        )
        SELECT DISTINCT
            reading_timestamp::DATE AS date_key,
            EXTRACT(YEAR FROM reading_timestamp)::INT AS year,
            EXTRACT(MONTH FROM reading_timestamp)::INT AS month,
            EXTRACT(DAY FROM reading_timestamp)::INT AS day,
            EXTRACT(ISODOW FROM reading_timestamp)::INT AS day_of_week,
            EXTRACT(ISODOW FROM reading_timestamp)::INT IN (6, 7) AS is_weekend,
            CASE
                WHEN EXTRACT(MONTH FROM reading_timestamp)::INT IN (12, 1, 2) THEN 'Winter'
                WHEN EXTRACT(MONTH FROM reading_timestamp)::INT IN (3, 4, 5) THEN 'Spring'
                WHEN EXTRACT(MONTH FROM reading_timestamp)::INT IN (6, 7, 8) THEN 'Summer'
                ELSE 'Autumn'
            END AS season
        FROM tmp_classified
        WHERE rule_name IS NULL
        ON CONFLICT (date_key) DO NOTHING;
        """
    )

    cur.execute(
        """
        INSERT INTO clean.fact_power_reading (
            reading_timestamp,
            date_key,
            global_active_power,
            global_reactive_power,
            voltage,
            global_intensity,
            sub_metering_1,
            sub_metering_2,
            sub_metering_3
        )
        SELECT
            reading_timestamp,
            reading_timestamp::DATE AS date_key,
            gap_num,
            grp_num,
            volt_num,
            gi_num,
            sm1_num,
            sm2_num,
            sm3_num
        FROM tmp_classified
        WHERE rule_name IS NULL;
        """
    )

    cur.execute("SELECT COUNT(*) FROM clean.dim_date;")
    dim_date_count = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM clean.fact_power_reading;")
    clean_count = int(cur.fetchone()[0])
    return dim_date_count, clean_count


def _reconcile_counts(
    cur: PgCursor,
    run_id: str,
) -> tuple[int, int, int]:
    """Verify raw_count == clean_count + rejected_count for the run."""
    cur.execute("SELECT COUNT(*) FROM raw.household_power;")
    raw_count = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM clean.fact_power_reading;")
    clean_count = int(cur.fetchone()[0])
    cur.execute(
        "SELECT COUNT(*) FROM dq.rejected_rows WHERE run_id = %s;",
        (run_id,),
    )
    rejected_count = int(cur.fetchone()[0])

    logger.info(
        "Reconciliation check (run_id=%s): raw_count=%s, clean_count=%s, rejected_count=%s",
        run_id,
        f"{raw_count:,}",
        f"{clean_count:,}",
        f"{rejected_count:,}",
    )

    if raw_count != clean_count + rejected_count:
        raise ValueError(
            "Reconciliation mismatch: "
            f"raw_count ({raw_count}) != clean_count ({clean_count}) "
            f"+ rejected_count ({rejected_count})."
        )

    return raw_count, clean_count, rejected_count


def run_transform(
    conn: PgConnection | None = None,
    config: DQConfig | None = None,
    run_id: str | None = None,
) -> TransformSummary:
    """Execute set-based raw -> clean + rejected transformation inside a transaction."""
    active_config = config or DQConfig.from_env()
    active_run_id = run_id or str(uuid.uuid4())
    owns_conn = conn is None
    active_conn = conn or get_connection()
    start_time = time.perf_counter()

    logger.info(
        "Starting clean transform (run_id=%s, voltage=[%.2f, %.2f], tolerance=%.2e).",
        active_run_id,
        active_config.voltage_min,
        active_config.voltage_max,
        active_config.sub_meter_tolerance,
    )

    classification_sql = _build_classification_sql()

    try:
        with active_conn, active_conn.cursor() as cur:
            cur.execute(
                classification_sql,
                (
                    active_config.voltage_min,
                    active_config.voltage_max,
                    active_config.sub_meter_tolerance,
                ),
            )
            rejected_by_rule = _insert_rejected_rows(cur, active_run_id)
            dim_date_count, _ = _populate_clean_tables(cur)
            raw_count, clean_count, rejected_count = _reconcile_counts(
                cur, active_run_id
            )
    finally:
        if owns_conn:
            active_conn.close()

    elapsed = time.perf_counter() - start_time
    logger.info(
        "Transform complete in %.2fs: dim_date=%s, clean=%s, rejected=%s.",
        elapsed,
        f"{dim_date_count:,}",
        f"{clean_count:,}",
        f"{rejected_count:,}",
    )

    return TransformSummary(
        run_id=active_run_id,
        raw_count=raw_count,
        clean_count=clean_count,
        rejected_count=rejected_count,
        dim_date_count=dim_date_count,
        rejected_by_rule=rejected_by_rule,
        elapsed_seconds=elapsed,
    )


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Transform raw.household_power into clean.* and dq.rejected_rows."
    )
    parser.add_argument(
        "--run-id",
        type=str,
        default=None,
        help="Optional run UUID; generated automatically if omitted.",
    )
    return parser.parse_args()


def main() -> None:
    """CLI entry point."""
    args = parse_args()
    summary = run_transform(run_id=args.run_id)
    print(f"Run ID: {summary.run_id}")
    print(f"Raw rows:      {summary.raw_count:,}")
    print(f"Clean rows:    {summary.clean_count:,}")
    print(f"Rejected rows: {summary.rejected_count:,}")
    print(f"dim_date rows: {summary.dim_date_count:,}")
    print("Rejected breakdown:")
    for rule_name, count in summary.rejected_by_rule.items():
        print(f"  - {rule_name}: {count:,}")


if __name__ == "__main__":
    main()
