"""Generate a clean baseline sample and a synthetic corrupted sample for DQ testing."""

from __future__ import annotations

import argparse
import csv
import logging
from datetime import datetime, timedelta
from pathlib import Path

DEFAULT_SOURCE = Path("data/household_power_consumption.txt")
DEFAULT_CLEAN_OUTPUT = Path("data/sample_clean.txt")
DEFAULT_CORRUPTED_OUTPUT = Path("data/synthetic_corrupted.txt")
DEFAULT_SAMPLE_SIZE = 10_000

VOLTAGE_MIN = 210.0
VOLTAGE_MAX = 260.0
SUB_METER_TOLERANCE = 1e-6

# Fault counts and non-overlapping row index ranges inside the 10,000-row sample.
FAULT_COUNT = 50
GAP_DELETE_COUNT = 10

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _is_clean_row(row: list[str]) -> bool:
    """Return True if a raw 9-column row is complete and passes all value rules."""
    if len(row) != 9:
        return False
    if any(val in ("?", "") for val in row):
        return False

    try:
        datetime.strptime(f"{row[0]} {row[1]}", "%d/%m/%Y %H:%M:%S")
        gap = float(row[2])
        grp = float(row[3])
        voltage = float(row[4])
        intensity = float(row[5])
        sm1 = float(row[6])
        sm2 = float(row[7])
        sm3 = float(row[8])
    except ValueError:
        return False

    if not (VOLTAGE_MIN <= voltage <= VOLTAGE_MAX):
        return False
    if min(gap, grp, intensity, sm1, sm2, sm3) < 0:
        return False
    return (sm1 + sm2 + sm3) <= (gap * 1000.0 / 60.0) + SUB_METER_TOLERANCE


def extract_clean_contiguous_sample(
    source_path: Path,
    sample_size: int = DEFAULT_SAMPLE_SIZE,
) -> tuple[list[str], list[list[str]]]:
    """Return header and a contiguous sample_size block of clean 1-minute rows."""
    if not source_path.is_file():
        raise FileNotFoundError(f"Source file not found: {source_path}")

    with source_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh, delimiter=";")
        header = next(reader, None)
        if header is None:
            raise ValueError(f"Source file is empty: {source_path}")

        buffer: list[list[str]] = []
        prev_ts: datetime | None = None

        for row in reader:
            if not _is_clean_row(row):
                buffer.clear()
                prev_ts = None
                continue

            current_ts = datetime.strptime(f"{row[0]} {row[1]}", "%d/%m/%Y %H:%M:%S")
            if prev_ts is not None and (current_ts - prev_ts) != timedelta(minutes=1):
                buffer = [row]
                prev_ts = current_ts
                continue

            buffer.append(row)
            prev_ts = current_ts

            if len(buffer) >= sample_size:
                return header, buffer

    raise ValueError(
        f"Could not find {sample_size} contiguous clean rows in {source_path}."
    )


def inject_synthetic_faults(clean_rows: list[list[str]]) -> list[list[str]]:
    """Inject distinct, non-overlapping synthetic faults into a copy of clean_rows.

    Fault allocation by original clean row index (requires >= 1,000 rows):
    - [100..149]: 50 rows duplicated (appended) -> 50 duplicate_timestamps
    - [200..249]: 50 rows modified -> 25 with 500.000V, 25 with 10.000V -> 50 voltage_range
    - [300..349]: 50 rows modified -> -1.500 global_active_power -> 50 non_negative_power
    - [400..449]: 50 rows modified -> '?' in measurement columns -> 50 missing_values
    - [500..509]: 10 consecutive rows deleted -> 1 time_continuity gap (11 minutes)
    """
    if len(clean_rows) < 600:
        raise ValueError("Need at least 600 clean rows to inject non-overlapping faults.")

    rows = [list(row) for row in clean_rows]

    # 1. 50 duplicate timestamps (copied before mutating other ranges, appended at end)
    duplicate_rows = [list(rows[idx]) for idx in range(100, 100 + FAULT_COUNT)]

    # 2. 50 out-of-range voltages (25 high @ 500V, 25 low @ 10V)
    for offset in range(FAULT_COUNT):
        idx = 200 + offset
        rows[idx][4] = "500.000" if offset < FAULT_COUNT // 2 else "10.000"

    # 3. 50 negative active power values
    for offset in range(FAULT_COUNT):
        idx = 300 + offset
        rows[idx][2] = "-1.500"

    # 4. 50 missing ('?') values (preserve date_str/time_str so no unintended time gap)
    for offset in range(FAULT_COUNT):
        idx = 400 + offset
        rows[idx][2] = "?"

    # 5. Delete 10 consecutive rows [500..509] to create 1 time continuity gap > 1 minute
    del rows[500 : 500 + GAP_DELETE_COUNT]

    rows.extend(duplicate_rows)
    return rows


def _write_semicolon_csv(
    output_path: Path,
    header: list[str],
    rows: list[list[str]],
) -> None:
    """Write header and rows to a semicolon-delimited text file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, delimiter=";", lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def generate_fault_datasets(
    source_path: Path = DEFAULT_SOURCE,
    clean_output: Path = DEFAULT_CLEAN_OUTPUT,
    corrupted_output: Path = DEFAULT_CORRUPTED_OUTPUT,
    sample_size: int = DEFAULT_SAMPLE_SIZE,
) -> tuple[int, int]:
    """Generate clean baseline and synthetic corrupted datasets; return row counts."""
    header, clean_rows = extract_clean_contiguous_sample(
        source_path=source_path,
        sample_size=sample_size,
    )
    _write_semicolon_csv(clean_output, header, clean_rows)
    logger.info("Wrote %d clean rows to %s.", len(clean_rows), clean_output)

    corrupted_rows = inject_synthetic_faults(clean_rows)
    _write_semicolon_csv(corrupted_output, header, corrupted_rows)
    logger.info(
        "Wrote %d corrupted rows to %s (50 duplicates, 50 bad voltages, "
        "50 negative power, 50 missing '?', 10 consecutive deleted).",
        len(corrupted_rows),
        corrupted_output,
    )
    return len(clean_rows), len(corrupted_rows)


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Extract a clean sample and generate a synthetic corrupted dataset."
    )
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--clean-output", type=Path, default=DEFAULT_CLEAN_OUTPUT)
    parser.add_argument(
        "--corrupted-output", type=Path, default=DEFAULT_CORRUPTED_OUTPUT
    )
    parser.add_argument("--sample-size", type=int, default=DEFAULT_SAMPLE_SIZE)
    return parser.parse_args()


def main() -> None:
    """CLI entry point."""
    args = parse_args()
    generate_fault_datasets(
        source_path=args.source,
        clean_output=args.clean_output,
        corrupted_output=args.corrupted_output,
        sample_size=args.sample_size,
    )


if __name__ == "__main__":
    main()
