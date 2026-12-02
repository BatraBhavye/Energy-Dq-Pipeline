"""Load the UCI Household Electric Power Consumption dataset into raw.household_power."""

from __future__ import annotations

import argparse
import csv
import io
import logging
import os
import time
from pathlib import Path

import psycopg2
from psycopg2.extensions import connection as PgConnection

CHUNK_SIZE = 100_000
TARGET_COLUMNS = (
    "date_str",
    "time_str",
    "global_active_power",
    "global_reactive_power",
    "voltage",
    "global_intensity",
    "sub_metering_1",
    "sub_metering_2",
    "sub_metering_3",
    "source_file",
)
COPY_SQL = (
    "COPY raw.household_power ("
    + ", ".join(TARGET_COLUMNS)
    + ") FROM STDIN WITH (FORMAT CSV, HEADER FALSE, NULL '\\N')"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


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


def _flush_chunk(
    cur: psycopg2.extensions.cursor,
    buffer: io.StringIO,
) -> None:
    """Stream an in-memory CSV chunk into PostgreSQL via COPY."""
    buffer.seek(0)
    cur.copy_expert(COPY_SQL, buffer)


def _clear_existing_rows(
    cur: psycopg2.extensions.cursor,
    source_file: str,
    is_full_reload: bool,
) -> None:
    """Remove prior rows idempotently within the active transaction."""
    if is_full_reload:
        cur.execute(
            "SELECT EXISTS (SELECT 1 FROM raw.household_power WHERE source_file <> %s)",
            (source_file,),
        )
        has_other_sources = cur.fetchone()[0]
        if not has_other_sources:
            logger.info("Truncating raw.household_power for full reload.")
            cur.execute("TRUNCATE TABLE raw.household_power;")
            return

    cur.execute(
        "DELETE FROM raw.household_power WHERE source_file = %s;",
        (source_file,),
    )
    logger.info(
        "Deleted %d existing row(s) for source_file=%s.",
        cur.rowcount,
        source_file,
    )


def load_raw_file(
    file_path: Path,
    limit: int | None = None,
    chunk_size: int = CHUNK_SIZE,
) -> int:
    """Load raw semicolon-delimited rows into raw.household_power idempotently.

    Args:
        file_path: Path to the source `.txt` file.
        limit: Optional maximum number of data rows to load.
        chunk_size: Number of rows buffered per PostgreSQL COPY call.

    Returns:
        Total number of rows loaded.
    """
    if not file_path.is_file():
        raise FileNotFoundError(f"Source file not found: {file_path}")
    if limit is not None and limit < 0:
        raise ValueError("--limit must be a non-negative integer.")

    source_file = file_path.name
    start_time = time.perf_counter()
    total_loaded = 0

    logger.info(
        "Starting load for %s (source_file=%s, limit=%s, chunk_size=%d).",
        file_path,
        source_file,
        limit if limit is not None else "ALL",
        chunk_size,
    )

    conn = get_connection()
    try:
        with conn, conn.cursor() as cur:
            _clear_existing_rows(
                cur=cur,
                source_file=source_file,
                is_full_reload=(limit is None),
            )

            if limit == 0:
                elapsed = time.perf_counter() - start_time
                logger.info("Loaded 0 rows in %.2fs.", elapsed)
                return 0

            with file_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.reader(fh, delimiter=";")
                header = next(reader, None)
                if header is None:
                    raise ValueError(f"Source file is empty: {file_path}")
                if len(header) != 9:
                    raise ValueError(
                        f"Expected 9 columns in header, found {len(header)}: {header}"
                    )

                buffer = io.StringIO()
                writer = csv.writer(buffer, lineterminator="\n")
                chunk_rows = 0

                for line_num, row in enumerate(reader, start=2):
                    if not row:
                        continue
                    if len(row) != 9:
                        raise ValueError(
                            f"Line {line_num}: expected 9 fields, got {len(row)}"
                        )

                    writer.writerow((*row, source_file))
                    chunk_rows += 1
                    total_loaded += 1

                    if chunk_rows >= chunk_size:
                        _flush_chunk(cur, buffer)
                        logger.info("Loaded %s rows...", f"{total_loaded:,}")
                        buffer = io.StringIO()
                        writer = csv.writer(buffer, lineterminator="\n")
                        chunk_rows = 0

                    if limit is not None and total_loaded >= limit:
                        break

                if chunk_rows > 0:
                    _flush_chunk(cur, buffer)
    finally:
        conn.close()

    elapsed = time.perf_counter() - start_time
    logger.info(
        "Completed load: %s rows loaded from %s in %.2fs.",
        f"{total_loaded:,}",
        source_file,
        elapsed,
    )
    return total_loaded


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Load UCI household electric power consumption text file into raw.household_power."
    )
    parser.add_argument(
        "file_path",
        type=Path,
        help="Path to the semicolon-delimited household power consumption .txt file.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional maximum number of data rows to load (for fast dev runs).",
    )
    return parser.parse_args()


def main() -> None:
    """CLI entry point."""
    args = parse_args()
    load_raw_file(file_path=args.file_path, limit=args.limit)


if __name__ == "__main__":
    main()
