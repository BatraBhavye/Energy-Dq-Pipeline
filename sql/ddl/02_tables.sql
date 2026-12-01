CREATE TABLE IF NOT EXISTS raw.household_power (
    date_str TEXT,
    time_str TEXT,
    global_active_power TEXT,
    global_reactive_power TEXT,
    voltage TEXT,
    global_intensity TEXT,
    sub_metering_1 TEXT,
    sub_metering_2 TEXT,
    sub_metering_3 TEXT,
    load_timestamp TIMESTAMP DEFAULT NOW(),
    source_file TEXT
);

CREATE TABLE IF NOT EXISTS clean.dim_date (
    date_key DATE PRIMARY KEY,
    year INT,
    month INT,
    day INT,
    day_of_week INT,
    is_weekend BOOLEAN,
    season TEXT
);

CREATE TABLE IF NOT EXISTS clean.fact_power_reading (
    reading_timestamp TIMESTAMP PRIMARY KEY,
    date_key DATE REFERENCES clean.dim_date(date_key),
    global_active_power NUMERIC,
    global_reactive_power NUMERIC,
    voltage NUMERIC,
    global_intensity NUMERIC,
    sub_metering_1 NUMERIC,
    sub_metering_2 NUMERIC,
    sub_metering_3 NUMERIC
);

CREATE TABLE IF NOT EXISTS dq.check_results (
    id SERIAL PRIMARY KEY,
    run_id TEXT,
    run_timestamp TIMESTAMP DEFAULT NOW(),
    check_name TEXT,
    dimension TEXT,
    rows_tested BIGINT,
    rows_failed BIGINT,
    status TEXT,
    quality_score NUMERIC
);

CREATE TABLE IF NOT EXISTS dq.rejected_rows (
    id SERIAL PRIMARY KEY,
    run_id TEXT,
    rule_name TEXT,
    raw_payload JSONB,
    rejected_at TIMESTAMP DEFAULT NOW()
);

