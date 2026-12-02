-- Targeted indexes supporting analytics views and DQ tables

-- Covering index on clean.fact_power_reading(date_key) to accelerate date-grouped
-- and date-filtered aggregations (enables Index Only Scan for power-only queries).
CREATE INDEX IF NOT EXISTS idx_fact_power_date_key_incl
    ON clean.fact_power_reading (date_key)
    INCLUDE (global_active_power);

-- Composite index on (date_key, reading_timestamp) for date + hour grouping.
CREATE INDEX IF NOT EXISTS idx_fact_power_date_ts
    ON clean.fact_power_reading (date_key, reading_timestamp);

-- Calendar lookup index on clean.dim_date(year, month, date_key).
CREATE INDEX IF NOT EXISTS idx_dim_date_year_month
    ON clean.dim_date (year, month, date_key);

-- DQ audit table indexes for run-level and rule-level filtering/aggregation.
CREATE INDEX IF NOT EXISTS idx_dq_check_results_run_id
    ON dq.check_results (run_id, run_timestamp);

CREATE INDEX IF NOT EXISTS idx_dq_rejected_rows_run_rule
    ON dq.rejected_rows (run_id, rule_name);
