"""Apply analytics views and indexes, verify all views, and benchmark EXPLAIN (ANALYZE, BUFFERS)."""

from __future__ import annotations

import logging
import re
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from psycopg2.extensions import connection as PgConnection

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from src.quality.checks import get_connection

VIEWS_SQL_PATH = Path("sql/analytics/01_views.sql")
INDEXES_SQL_PATH = Path("sql/analytics/02_indexes.sql")
DEFAULT_BENCHMARK_DOC = Path("docs/query_benchmark.md")

ANALYTICS_VIEWS: tuple[str, ...] = (
    "analytics.v_monthly_mom_consumption",
    "analytics.v_rolling_7d_avg",
    "analytics.v_peak_hour_per_month",
    "analytics.v_anomalies_3sigma",
    "analytics.v_weekday_vs_weekend",
    "analytics.v_sub_meter_share",
    "analytics.v_dq_trends",
)

MANAGED_INDEXES: tuple[str, ...] = (
    "clean.idx_fact_power_date_key_incl",
    "clean.idx_fact_power_date_ts",
    "clean.idx_dim_date_year_month",
    "dq.idx_dq_check_results_run_id",
    "dq.idx_dq_rejected_rows_run_rule",
)

DATE_SLICED_QUERY = """
SELECT
    d.date_key,
    COUNT(*) AS reading_count,
    ROUND(SUM(f.global_active_power / 60.0), 3) AS daily_kwh
FROM clean.fact_power_reading f
JOIN clean.dim_date d ON f.date_key = d.date_key
WHERE d.year = 2009 AND d.month = 6
GROUP BY d.date_key
ORDER BY d.date_key;
""".strip()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _execute_sql_file(conn: PgConnection, sql_path: Path) -> None:
    """Execute a SQL file inside a transaction."""
    sql_text = sql_path.read_text(encoding="utf-8")
    with conn, conn.cursor() as cur:
        cur.execute(sql_text)


def _drop_managed_indexes(conn: PgConnection) -> None:
    """Drop managed analytics indexes so before-index baseline is clean."""
    with conn, conn.cursor() as cur:
        for index_name in MANAGED_INDEXES:
            cur.execute(f"DROP INDEX IF EXISTS {index_name};")


def _vacuum_analyze_tables(conn: PgConnection) -> None:
    """Run VACUUM ANALYZE on core tables (requires autocommit outside transaction)."""
    prev_autocommit = conn.autocommit
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for table in (
                "clean.dim_date",
                "clean.fact_power_reading",
                "dq.check_results",
                "dq.rejected_rows",
            ):
                cur.execute(f"VACUUM ANALYZE {table};")
    finally:
        conn.autocommit = prev_autocommit


def _verify_and_time_views(conn: PgConnection) -> list[tuple[str, int, float]]:
    """Query all 7 analytics views, assert non-empty results, and record timings."""
    timings: list[tuple[str, int, float]] = []
    with conn.cursor() as cur:
        for view_name in ANALYTICS_VIEWS:
            start = time.perf_counter()
            cur.execute(f"SELECT * FROM {view_name};")
            rows = cur.fetchall()
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            row_count = len(rows)
            if row_count == 0:
                raise AssertionError(f"View {view_name} returned 0 rows.")
            logger.info(
                "Verified %-38s -> %8s rows in %8.2f ms",
                view_name,
                f"{row_count:,}",
                elapsed_ms,
            )
            timings.append((view_name, row_count, elapsed_ms))
    return timings


def _explain_analyze_buffers(conn: PgConnection, query_sql: str) -> tuple[str, float]:
    """Run EXPLAIN (ANALYZE, BUFFERS) and return (plan_text, execution_time_ms)."""
    with conn.cursor() as cur:
        cur.execute(f"EXPLAIN (ANALYZE, BUFFERS)\n{query_sql}")
        plan_lines = [row[0] for row in cur.fetchall()]
    plan_text = "\n".join(plan_lines)

    match = re.search(r"Execution Time:\s*([0-9.]+)\s*ms", plan_text)
    if not match:
        raise RuntimeError(f"Could not parse Execution Time from plan:\n{plan_text}")
    return plan_text, float(match.group(1))


def _format_speedup(before_ms: float, after_ms: float) -> str:
    """Compute human-readable speedup ratio."""
    if after_ms <= 0:
        return "N/A"
    return f"{before_ms / after_ms:.2f}x"


def run_benchmark(output_path: Path = DEFAULT_BENCHMARK_DOC) -> str:
    """Run full before/after index benchmark and write docs/query_benchmark.md."""
    conn = get_connection()
    try:
        logger.info("Applying %s...", VIEWS_SQL_PATH)
        _execute_sql_file(conn, VIEWS_SQL_PATH)

        logger.info("Dropping managed indexes for baseline measurement...")
        _drop_managed_indexes(conn)
        _vacuum_analyze_tables(conn)

        logger.info("Verifying and timing all 7 analytics views (before indexes)...")
        before_view_timings = _verify_and_time_views(conn)
        slowest_view, slowest_rows, _ = max(
            before_view_timings, key=lambda item: item[2]
        )
        slowest_sql = f"SELECT * FROM {slowest_view};"
        logger.info("Slowest view before indexes: %s (%d rows)", slowest_view, slowest_rows)

        slowest_before_plan, slowest_before_ms = _explain_analyze_buffers(
            conn, slowest_sql
        )
        sliced_before_plan, sliced_before_ms = _explain_analyze_buffers(
            conn, DATE_SLICED_QUERY
        )

        logger.info("Applying %s and running VACUUM ANALYZE...", INDEXES_SQL_PATH)
        _execute_sql_file(conn, INDEXES_SQL_PATH)
        _vacuum_analyze_tables(conn)

        logger.info("Re-running EXPLAIN (ANALYZE, BUFFERS) after indexes...")
        slowest_after_plan, slowest_after_ms = _explain_analyze_buffers(
            conn, slowest_sql
        )
        sliced_after_plan, sliced_after_ms = _explain_analyze_buffers(
            conn, DATE_SLICED_QUERY
        )
        after_view_timings = _verify_and_time_views(conn)
    finally:
        conn.close()

    generated_at = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
    before_map = {name: ms for name, _, ms in before_view_timings}

    lines = [
        "# Analytics Query Benchmark",
        "",
        f"- **Generated at**: {generated_at}",
        f"- **Slowest view identified**: `{slowest_view}`",
        "",
        "## View Execution Timings (Before vs. After Indexes)",
        "",
        "| View | Rows Returned | Before Indexes (ms) | After Indexes (ms) | Speedup |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]

    for view_name, row_count, after_ms in after_view_timings:
        before_ms = before_map[view_name]
        lines.append(
            f"| `{view_name}` | {row_count:,} | {before_ms:.2f} | "
            f"{after_ms:.2f} | {_format_speedup(before_ms, after_ms)} |"
        )

    slowest_speedup = _format_speedup(slowest_before_ms, slowest_after_ms)
    sliced_speedup = _format_speedup(sliced_before_ms, sliced_after_ms)

    lines.extend(
        [
            "",
            f"## 1. Slowest Full-View Query (`{slowest_view}`)",
            "",
            f"- **Before indexes**: `{slowest_before_ms:.2f} ms`",
            f"- **After indexes + ANALYZE**: `{slowest_after_ms:.2f} ms` ({slowest_speedup})",
            "",
            "### Before Indexes (`EXPLAIN (ANALYZE, BUFFERS)`)",
            "",
            "```text",
            slowest_before_plan,
            "```",
            "",
            "### After Indexes + ANALYZE (`EXPLAIN (ANALYZE, BUFFERS)`)",
            "",
            "```text",
            slowest_after_plan,
            "```",
            "",
            "## 2. Targeted Date-Filtered Aggregation (Covering Index Benefit)",
            "",
            "```sql",
            DATE_SLICED_QUERY,
            "```",
            "",
            f"- **Before indexes**: `{sliced_before_ms:.2f} ms`",
            f"- **After indexes + ANALYZE**: `{sliced_after_ms:.2f} ms` ({sliced_speedup})",
            "",
            "### Before Indexes (`EXPLAIN (ANALYZE, BUFFERS)`)",
            "",
            "```text",
            sliced_before_plan,
            "```",
            "",
            "### After Indexes + ANALYZE (`EXPLAIN (ANALYZE, BUFFERS)`)",
            "",
            "```text",
            sliced_after_plan,
            "```",
            "",
        ]
    )

    report = "\n".join(lines)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(report, encoding="utf-8")
    logger.info("Saved query benchmark report to %s.", output_path)
    return report


def main() -> None:
    """CLI entry point."""
    report = run_benchmark()
    print(report)


if __name__ == "__main__":
    main()
