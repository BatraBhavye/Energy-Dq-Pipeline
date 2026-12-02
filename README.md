# Energy Data Quality & Analytics Pipeline

An end-to-end PostgreSQL, Python, and Apache Airflow data engineering pipeline for ingesting, validating, cleansing, and analyzing household electric power consumption telemetry. Every pipeline stage enforces idempotency, row-level reconciliation, and quantitative data quality scoring across 2.07M+ minute-level readings.

---

## Architecture

```mermaid
flowchart TD
    A["Raw CSV (2.07M rows)"] --> B["load_raw.py (PostgreSQL COPY)"]
    B --> C["raw.household_power"]
    C --> D["checks.py -> dq.check_results (7 checks)"]
    C --> E["clean.py (Set-based SQL Transform)"]
    D -- "run_id via XCom" --> E
    E --> F["clean.fact_power_reading & clean.dim_date"]
    E --> G["dq.rejected_rows (JSONB audit log)"]
    F --> H["analytics.* views (7 views)"]
    G --> H
    D --> H
    H --> I["Power BI Dashboard"]

    subgraph Orchestration["Apache Airflow (energy_dq_pipeline)"]
        B
        D
        E
        H
    end
```

### Warehouse Layers

| Schema | Objects | Purpose |
| --- | --- | --- |
| `raw` | `raw.household_power` | Verbatim `TEXT` landing table preserving missing tokens (`?`, `''`) and load lineage (`load_timestamp`, `source_file`) |
| `dq` | `dq.check_results`, `dq.rejected_rows` | Automated check telemetry (`run_id`, weighted `quality_score`) and quarantined row payloads (`JSONB`) |
| `clean` | `clean.dim_date`, `clean.fact_power_reading` | Typed dimensional star schema with parsed `TIMESTAMP` primary keys and date attributes |
| `analytics` | 7 SQL views (`v_monthly_mom_consumption`, `v_rolling_7d_avg`, `v_peak_hour_per_month`, `v_anomalies_3sigma`, `v_weekday_vs_weekend`, `v_sub_meter_share`, `v_dq_trends`) | Consumption trends, anomaly detection, sub-meter attribution, and DQ observability |

---

## Dataset & Attribution

- **Source**: [UCI Individual Household Electric Power Consumption Dataset](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption) (`household_power_consumption.txt`, semicolon-delimited, 2,075,259 minute-level measurements spanning `2006-12-16 17:24:00` to `2010-11-26 21:02:00`).
- **Missing Value Representation**: Profiling (`src/tools/profile_raw.py`) documented in [docs/profiling_notes.md](docs/profiling_notes.md) identified `25,979` missing rows (`1.2518%`) encoded as `?` in the first six measurement columns and as an empty string (`''`) in `sub_metering_3`.
- **Synthetic Test Data**: `data/synthetic_corrupted.txt` is synthetic fault-injection test data generated from a clean 10,000-row baseline (`data/sample_clean.txt`) by `src/tools/inject_faults.py` to deterministically test all quality rules and pipeline reconciliation.

---

## Key Verified Results

- **Raw Ingestion**: `2,075,259` rows loaded into `raw.household_power` in ~8.5s (7.87s–8.89s across runs) using chunked 100,000-row PostgreSQL `COPY` via `psycopg2`, with transactional truncate/delete idempotency.
- **Data Quality Score**: **`99.7445 / 100`** across 7 automated checks:
  - `schema_drift` (Integrity): `11` columns tested, `0` failed (`PASS`)
  - `missing_values` (Completeness): `2,075,259` tested, `25,979` failed (`WARN`)
  - `duplicate_timestamps` (Uniqueness): `2,075,259` tested, `0` failed (`PASS`)
  - `voltage_range` (Validity, `210V–260V`): `2,049,280` tested, `0` failed (`PASS`)
  - `non_negative_power` (Validity): `2,049,280` tested, `0` failed (`PASS`)
  - `sub_meter_consistency` (Consistency): `2,049,280` tested, `1,050` failed (`WARN`)
  - `time_continuity` (Timeliness): `2,075,258` intervals tested, `0` failed (`PASS`)
- **Row Reconciliation**: **`2,048,230` clean rows + `27,029` rejected rows (`1.30%`: `25,979` missing values + `1,050` sub-meter consistency violations) == `2,075,259` raw rows**, alongside `1,433` distinct dates in `clean.dim_date`.
- **Query Optimization** (see [docs/query_benchmark.md](docs/query_benchmark.md)): Adding covering index `idx_fact_power_date_key_incl` (`(date_key) INCLUDE (global_active_power)`) and `idx_dim_date_year_month` reduced a June 2009 daily kWh aggregation from **`125.70 ms`** (`19,910` buffers, `Parallel Seq Scan`) to **`14.03 ms`** (`244` buffers, `Index Only Scan`, `Heap Fetches: 0`) — an **`8.96x` speedup**.
- **Testing & CI**: `13` pytest unit and fault-injection integration tests running against an isolated `energy_test_db`, `ruff` linting, Airflow DAG syntax validation, and an end-to-end smoke pipeline in `.github/workflows/ci.yml`.

---

## Quickstart

### 1. Clone and Install Python Dependencies

```bash
git clone https://github.com/<your-org>/energy-dq-pipeline.git
cd energy-dq-pipeline
python -m venv .venv
source .venv/bin/activate  # On Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Start PostgreSQL (and Airflow) via Docker Compose

```bash
docker compose up -d
```

- PostgreSQL 15 initializes `raw`, `clean`, `dq`, and `analytics` schemas and tables automatically from `sql/ddl/` on first startup (`energy_db` on `localhost:5432`).
- Apache Airflow (`2.9.3`, standalone mode) serves the UI on `http://localhost:8080` with the `energy_dq_pipeline` DAG (`@daily`).

### 3. Run the Pipeline Manually

Place `household_power_consumption.txt` inside `data/`, then execute:

```bash
# 1. Load raw data (add --limit 10000 for quick dev runs)
python src/extract/load_raw.py data/household_power_consumption.txt

# 2. Profile raw data -> docs/profiling_notes.md
python src/tools/profile_raw.py

# 3. Run 7 automated DQ checks -> dq.check_results
python src/quality/checks.py

# 4. Clean, deduplicate, quarantine failures, and reconcile counts
python src/transform/clean.py

# 5. Apply analytics views/indexes and run EXPLAIN (ANALYZE, BUFFERS) benchmark
python src/tools/benchmark_queries.py
```

### 4. Run Tests and Linting

```bash
# Generate synthetic clean/corrupted test datasets
python src/tools/inject_faults.py

# Run pytest against isolated energy_test_db (leaves energy_db untouched)
pytest -v

# Validate linting and Airflow DAG syntax
ruff check .
python airflow/dags/energy_pipeline.py
```

---

## Dashboard (Power BI)

Connect Power BI Desktop to `localhost:5432` (`energy_db`) using the `analytics.*` views to populate the three reporting pages. Exported screenshots can be placed at the paths below:

1. **Overview (`docs/dashboard_overview.png`)**: KPI cards for total active consumption (kWh), latest DQ score (`99.7445`), clean vs. rejected row counts, and sub-meter share (`analytics.v_sub_meter_share`).
2. **Consumption Trends (`docs/dashboard_trends.png`)**: Monthly MoM consumption (`analytics.v_monthly_mom_consumption`), 7-day rolling average (`analytics.v_rolling_7d_avg`), weekday vs. weekend hourly profiles (`analytics.v_weekday_vs_weekend`), peak hours (`analytics.v_peak_hour_per_month`), and 3-sigma anomalies (`analytics.v_anomalies_3sigma`).
3. **Data Quality (`docs/dashboard_data_quality.png`)**: Per-run quality scores, check status breakdown (`dq.check_results`), rejection rule distribution (`dq.rejected_rows`), and monthly missing-data rates (`analytics.v_dq_trends`).

---

## Repository Layout

```text
.
├── .github/workflows/ci.yml      # GitHub Actions lint, pytest, and smoke pipeline
├── airflow/dags/
│   └── energy_pipeline.py        # Daily Airflow DAG (load -> checks -> clean -> views)
├── docker-compose.yml            # PostgreSQL 15 + lightweight Airflow 2.9.3 standalone
├── docs/
│   ├── profiling_notes.md        # Raw dataset profiling report
│   └── query_benchmark.md        # Before/after EXPLAIN (ANALYZE, BUFFERS) benchmark
├── requirements.txt              # Python 3.11 dependencies
├── sql/
│   ├── analytics/
│   │   ├── 01_views.sql          # 7 analytics views
│   │   └── 02_indexes.sql        # Covering, composite, and DQ audit indexes
│   └── ddl/
│       ├── 01_init_schemas.sql   # raw, clean, dq, analytics schemas
│       └── 02_tables.sql         # Core warehouse and DQ tables
├── src/
│   ├── extract/load_raw.py       # Idempotent chunked PostgreSQL COPY loader
│   ├── quality/checks.py         # 7 modular DQ checks and weighted scoring
│   ├── tools/
│   │   ├── benchmark_queries.py  # Automated index benchmarking utility
│   │   ├── inject_faults.py      # Clean sample & synthetic fault generator
│   │   └── profile_raw.py        # Raw table profiler
│   └── transform/clean.py        # Set-based transform, quarantine, and reconciliation
└── tests/
    ├── conftest.py               # Isolated energy_test_db session fixture
    ├── test_checks.py            # Unit tests for all 7 checks and scoring
    └── test_fault_injection.py   # End-to-end clean vs. corrupted integration tests
```
