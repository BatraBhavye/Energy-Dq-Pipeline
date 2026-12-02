"""Profile raw.household_power in PostgreSQL and write docs/profiling_notes.md."""

from __future__ import annotations

import argparse
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg2
from psycopg2.extensions import connection as PgConnection

SOURCE_COLUMNS = (
    "date_str",
    "time_str",
    "global_active_power",
    "global_reactive_power",
    "voltage",
    "global_intensity",
    "sub_metering_1",
    "sub_metering_2",
    "sub_metering_3",
)

NUMERIC_COLUMNS = (
    "global_active_power",
    "global_reactive_power",
    "voltage",
    "global_intensity",
    "sub_metering_1",
    "sub_metering_2",
    "sub_metering_3",
)

DEFAULT_OUTPUT_PATH = Path("docs/profiling_notes.md")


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


def _fetch_overview(cur: psycopg2.extensions.cursor) -> tuple[int, str | None, str | None]:
    """Fetch total row count and min/max parsed timestamps."""
    cur.execute(
        """
        SELECT
            COUNT(*),
            MIN(TO_DATE(date_str, 'DD/MM/YYYY') + time_str::TIME)::TEXT,
            MAX(TO_DATE(date_str, 'DD/MM/YYYY') + time_str::TIME)::TEXT
        FROM raw.household_power
        WHERE date_str <> '?' AND time_str <> '?';
        """
    )
    valid_ts_count, min_ts, max_ts = cur.fetchone()
    cur.execute("SELECT COUNT(*) FROM raw.household_power;")
    total_rows = cur.fetchone()[0]
    _ = valid_ts_count
    return total_rows, min_ts, max_ts


def _missing_predicate(col: str) -> str:
    """Return SQL predicate identifying missing ('?' / empty / NULL) values."""
    return f"({col} = '?' OR {col} = '' OR {col} IS NULL)"


def _fetch_missing_per_column(
    cur: psycopg2.extensions.cursor,
) -> list[tuple[str, int, int, int]]:
    """Fetch missing ('?' and empty/NULL) counts per column in a single scan."""
    exprs = []
    for col in SOURCE_COLUMNS:
        exprs.append(f"COUNT(*) FILTER (WHERE {col} = '?')")
        exprs.append(f"COUNT(*) FILTER (WHERE {col} = '' OR {col} IS NULL)")
    cur.execute(f"SELECT {', '.join(exprs)} FROM raw.household_power;")
    row = cur.fetchone()
    results = []
    for idx, col in enumerate(SOURCE_COLUMNS):
        q_cnt = int(row[2 * idx])
        empty_cnt = int(row[2 * idx + 1])
        results.append((col, q_cnt + empty_cnt, q_cnt, empty_cnt))
    return results


def _fetch_missing_per_month(
    cur: psycopg2.extensions.cursor,
) -> list[tuple[str, int, int, int]]:
    """Fetch row counts and missing counts grouped by YYYY-MM."""
    any_missing_cond = " OR ".join(_missing_predicate(col) for col in NUMERIC_COLUMNS)
    missing_cell_sum = " + ".join(
        f"(CASE WHEN {_missing_predicate(col)} THEN 1 ELSE 0 END)"
        for col in NUMERIC_COLUMNS
    )
    cur.execute(
        f"""
        SELECT
            TO_CHAR(TO_DATE(date_str, 'DD/MM/YYYY'), 'YYYY-MM') AS month_key,
            COUNT(*) AS total_rows,
            COUNT(*) FILTER (WHERE {any_missing_cond}) AS rows_with_missing,
            SUM({missing_cell_sum}) AS missing_cells
        FROM raw.household_power
        WHERE NOT {_missing_predicate('date_str')}
        GROUP BY month_key
        ORDER BY month_key;
        """
    )
    return cur.fetchall()


def _fetch_duplicate_counts(cur: psycopg2.extensions.cursor) -> tuple[int, int]:
    """Fetch duplicate (date_str, time_str) key count and extra row count."""
    cur.execute(
        """
        SELECT
            COUNT(*) AS duplicate_keys,
            COALESCE(SUM(cnt - 1), 0)::BIGINT AS extra_rows
        FROM (
            SELECT COUNT(*) AS cnt
            FROM raw.household_power
            GROUP BY date_str, time_str
            HAVING COUNT(*) > 1
        ) dup;
        """
    )
    dup_keys, extra_rows = cur.fetchone()
    return int(dup_keys), int(extra_rows)


def _fetch_numeric_stats(
    cur: psycopg2.extensions.cursor,
) -> list[tuple[str, int, float | None, float | None, float | None, float | None]]:
    """Fetch valid count, min, p01, p99, and max for each numeric column."""
    stats = []
    for col in NUMERIC_COLUMNS:
        cur.execute(
            f"""
            SELECT
                COUNT(*),
                MIN({col}::NUMERIC)::DOUBLE PRECISION,
                PERCENTILE_CONT(0.01) WITHIN GROUP (ORDER BY {col}::NUMERIC),
                PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY {col}::NUMERIC),
                MAX({col}::NUMERIC)::DOUBLE PRECISION
            FROM raw.household_power
            WHERE {col} <> '?' AND {col} <> '';
            """
        )
        valid_count, min_val, p01, p99, max_val = cur.fetchone()
        stats.append((col, int(valid_count), min_val, p01, p99, max_val))
    return stats


def _fetch_timestamp_gaps(
    cur: psycopg2.extensions.cursor,
) -> tuple[int, str | None, list[tuple[str, str, str]]]:
    """Fetch count of gaps > 1 minute and top 5 largest gaps."""
    cur.execute(
        """
        WITH ordered_ts AS (
            SELECT DISTINCT
                (TO_DATE(date_str, 'DD/MM/YYYY') + time_str::TIME) AS reading_ts
            FROM raw.household_power
            WHERE date_str <> '?' AND time_str <> '?'
        ),
        gaps AS (
            SELECT
                LAG(reading_ts) OVER (ORDER BY reading_ts) AS prev_ts,
                reading_ts AS next_ts,
                reading_ts - LAG(reading_ts) OVER (ORDER BY reading_ts) AS gap
            FROM ordered_ts
        )
        SELECT
            COUNT(*) FILTER (WHERE gap > INTERVAL '1 minute'),
            MAX(gap) FILTER (WHERE gap > INTERVAL '1 minute')::TEXT
        FROM gaps;
        """
    )
    gap_count, max_gap = cur.fetchone()

    cur.execute(
        """
        WITH ordered_ts AS (
            SELECT DISTINCT
                (TO_DATE(date_str, 'DD/MM/YYYY') + time_str::TIME) AS reading_ts
            FROM raw.household_power
            WHERE date_str <> '?' AND time_str <> '?'
        ),
        gaps AS (
            SELECT
                LAG(reading_ts) OVER (ORDER BY reading_ts) AS prev_ts,
                reading_ts AS next_ts,
                reading_ts - LAG(reading_ts) OVER (ORDER BY reading_ts) AS gap
            FROM ordered_ts
        )
        SELECT prev_ts::TEXT, next_ts::TEXT, gap::TEXT
        FROM gaps
        WHERE gap > INTERVAL '1 minute'
        ORDER BY gap DESC
        LIMIT 5;
        """
    )
    top_gaps = cur.fetchall()
    return int(gap_count), max_gap, top_gaps


def _fmt_num(val: float | None) -> str:
    """Format floating-point metrics consistently."""
    if val is None:
        return "N/A"
    return f"{val:.3f}"


def generate_report() -> str:
    """Query raw.household_power and build a Markdown profiling report."""
    start_time = time.perf_counter()
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            total_rows, min_ts, max_ts = _fetch_overview(cur)
            if total_rows == 0:
                return (
                    "# Raw Data Profiling Report (`raw.household_power`)\n\n"
                    "No rows found in `raw.household_power`.\n"
                )

            missing_cols = _fetch_missing_per_column(cur)
            missing_months = _fetch_missing_per_month(cur)
            dup_keys, extra_rows = _fetch_duplicate_counts(cur)
            numeric_stats = _fetch_numeric_stats(cur)
            gap_count, max_gap, top_gaps = _fetch_timestamp_gaps(cur)
    finally:
        conn.close()

    elapsed = time.perf_counter() - start_time
    generated_at = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")

    lines = [
        "# Raw Data Profiling Report (`raw.household_power`)",
        "",
        f"- **Generated at**: {generated_at} (query time: {elapsed:.2f}s)",
        f"- **Total rows**: {total_rows:,}",
        f"- **Timestamp range**: {min_ts or 'N/A'} to {max_ts or 'N/A'}",
        f"- **Duplicate `(date_str, time_str)` keys**: {dup_keys:,} (extra rows: {extra_rows:,})",
        f"- **Timestamp gaps > 1 minute**: {gap_count:,}"
        + (f" (max gap: `{max_gap}`)" if max_gap else ""),
        "",
        "## Missing Values (`?` / Empty) by Column",
        "",
        "| Column | Missing Total | `?` Count | Empty/NULL Count | Missing % |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]

    for col, miss_cnt, q_cnt, empty_cnt in missing_cols:
        pct = (miss_cnt / total_rows) * 100.0
        lines.append(
            f"| `{col}` | {miss_cnt:,} | {q_cnt:,} | {empty_cnt:,} | {pct:.4f}% |"
        )

    lines.extend(
        [
            "",
            "## Numeric Column Distributions (Excluding `?`)",
            "",
            "| Column | Non-Missing Count | Min | 1st Pct (P01) | 99th Pct (P99) | Max |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ]
    )

    for col, valid_cnt, min_val, p01, p99, max_val in numeric_stats:
        lines.append(
            f"| `{col}` | {valid_cnt:,} | {_fmt_num(min_val)} | "
            f"{_fmt_num(p01)} | {_fmt_num(p99)} | {_fmt_num(max_val)} |"
        )

    if top_gaps:
        lines.extend(
            [
                "",
                "## Top Largest Timestamp Gaps (> 1 Minute)",
                "",
                "| Previous Timestamp | Next Timestamp | Gap Duration |",
                "| --- | --- | --- |",
            ]
        )
        for prev_ts, next_ts, gap in top_gaps:
            lines.append(f"| {prev_ts} | {next_ts} | `{gap}` |")

    lines.extend(
        [
            "",
            "## Missing Values (`?`) by Month",
            "",
            "| Month | Total Rows | Rows with `?` | Missing % | Missing Cells |",
            "| --- | ---: | ---: | ---: | ---: |",
        ]
    )

    for month_key, month_total, rows_missing, missing_cells in missing_months:
        pct = (rows_missing / month_total) * 100.0 if month_total else 0.0
        lines.append(
            f"| {month_key} | {month_total:,} | {rows_missing:,} | "
            f"{pct:.2f}% | {int(missing_cells):,} |"
        )

    lines.append("")
    return "\n".join(lines)


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Profile raw.household_power and write a markdown report."
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help=f"Output markdown path (default: {DEFAULT_OUTPUT_PATH}).",
    )
    return parser.parse_args()


def main() -> None:
    """CLI entry point."""
    args = parse_args()
    report = generate_report()
    print(report)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(report, encoding="utf-8")
    print(f"Saved profiling report to {args.output}")


if __name__ == "__main__":
    main()
