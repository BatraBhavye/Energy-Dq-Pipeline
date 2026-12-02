-- Analytics views over clean.* and dq.* tables

-- 1. Total monthly active energy (kWh) and month-over-month % change using LAG()
CREATE OR REPLACE VIEW analytics.v_monthly_mom_consumption AS
WITH monthly AS (
    SELECT
        d.year,
        d.month,
        MAKE_DATE(d.year, d.month, 1) AS month_start,
        TO_CHAR(MAKE_DATE(d.year, d.month, 1), 'YYYY-MM') AS year_month,
        COUNT(*) AS reading_count,
        ROUND(SUM(f.global_active_power / 60.0), 3) AS total_kwh
    FROM clean.fact_power_reading f
    JOIN clean.dim_date d ON f.date_key = d.date_key
    GROUP BY d.year, d.month
)
SELECT
    year,
    month,
    month_start,
    year_month,
    reading_count,
    total_kwh,
    LAG(total_kwh) OVER (ORDER BY year, month) AS prev_month_kwh,
    ROUND(
        ((total_kwh - LAG(total_kwh) OVER (ORDER BY year, month))
         / NULLIF(LAG(total_kwh) OVER (ORDER BY year, month), 0)) * 100.0,
        2
    ) AS mom_pct_change
FROM monthly
ORDER BY year, month;

-- 2. Daily consumption with a 7-day rolling average
CREATE OR REPLACE VIEW analytics.v_rolling_7d_avg AS
WITH daily AS (
    SELECT
        d.date_key,
        d.year,
        d.month,
        d.is_weekend,
        d.season,
        COUNT(*) AS reading_count,
        ROUND(SUM(f.global_active_power / 60.0), 3) AS daily_kwh,
        ROUND(AVG(f.global_active_power), 3) AS avg_active_power_kw
    FROM clean.fact_power_reading f
    JOIN clean.dim_date d ON f.date_key = d.date_key
    GROUP BY d.date_key, d.year, d.month, d.is_weekend, d.season
)
SELECT
    date_key,
    year,
    month,
    is_weekend,
    season,
    reading_count,
    daily_kwh,
    avg_active_power_kw,
    ROUND(
        AVG(daily_kwh) OVER (
            ORDER BY date_key
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ),
        3
    ) AS rolling_7d_avg_kwh
FROM daily
ORDER BY date_key;

-- 3. Peak consumption hour for each month using ROW_NUMBER()
CREATE OR REPLACE VIEW analytics.v_peak_hour_per_month AS
WITH hourly_month AS (
    SELECT
        d.year,
        d.month,
        TO_CHAR(MAKE_DATE(d.year, d.month, 1), 'YYYY-MM') AS year_month,
        EXTRACT(HOUR FROM f.reading_timestamp)::INT AS hour_of_day,
        COUNT(*) AS reading_count,
        ROUND(AVG(f.global_active_power), 4) AS avg_active_power_kw,
        ROUND(SUM(f.global_active_power / 60.0), 3) AS total_kwh
    FROM clean.fact_power_reading f
    JOIN clean.dim_date d ON f.date_key = d.date_key
    GROUP BY d.year, d.month, EXTRACT(HOUR FROM f.reading_timestamp)::INT
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY year, month
            ORDER BY avg_active_power_kw DESC, total_kwh DESC, hour_of_day ASC
        ) AS hour_rank
    FROM hourly_month
)
SELECT
    year,
    month,
    year_month,
    hour_of_day AS peak_hour,
    reading_count,
    avg_active_power_kw,
    total_kwh
FROM ranked
WHERE hour_rank = 1
ORDER BY year, month;

-- 4. Readings exceeding 3 standard deviations from a 60-minute rolling mean
CREATE OR REPLACE VIEW analytics.v_anomalies_3sigma AS
WITH rolling_stats AS (
    SELECT
        f.reading_timestamp,
        f.date_key,
        f.global_active_power,
        f.voltage,
        COUNT(*) OVER (
            ORDER BY f.reading_timestamp
            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
        ) AS window_size,
        AVG(f.global_active_power) OVER (
            ORDER BY f.reading_timestamp
            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
        ) AS rolling_mean_kw,
        STDDEV_SAMP(f.global_active_power) OVER (
            ORDER BY f.reading_timestamp
            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
        ) AS rolling_stddev_kw
    FROM clean.fact_power_reading f
)
SELECT
    reading_timestamp,
    date_key,
    global_active_power,
    voltage,
    ROUND(rolling_mean_kw, 4) AS rolling_mean_kw,
    ROUND(rolling_stddev_kw, 4) AS rolling_stddev_kw,
    ROUND(
        (global_active_power - rolling_mean_kw) / NULLIF(rolling_stddev_kw, 0),
        3
    ) AS z_score
FROM rolling_stats
WHERE window_size >= 30
  AND rolling_stddev_kw > 0
  AND ABS(global_active_power - rolling_mean_kw) > 3.0 * rolling_stddev_kw
ORDER BY reading_timestamp;

-- 5. Average hourly load profile comparing weekdays vs. weekends
CREATE OR REPLACE VIEW analytics.v_weekday_vs_weekend AS
SELECT
    CASE WHEN d.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    d.is_weekend,
    EXTRACT(HOUR FROM f.reading_timestamp)::INT AS hour_of_day,
    COUNT(*) AS reading_count,
    ROUND(AVG(f.global_active_power), 4) AS avg_active_power_kw,
    ROUND(AVG(f.global_reactive_power), 4) AS avg_reactive_power_kw,
    ROUND(AVG(f.voltage), 3) AS avg_voltage,
    ROUND(AVG(f.sub_metering_1), 3) AS avg_sub_metering_1_wh,
    ROUND(AVG(f.sub_metering_2), 3) AS avg_sub_metering_2_wh,
    ROUND(AVG(f.sub_metering_3), 3) AS avg_sub_metering_3_wh
FROM clean.fact_power_reading f
JOIN clean.dim_date d ON f.date_key = d.date_key
GROUP BY d.is_weekend, EXTRACT(HOUR FROM f.reading_timestamp)::INT
ORDER BY hour_of_day, d.is_weekend;

-- 6. Percentage share of total energy by sub-meter and unmetered remainder
CREATE OR REPLACE VIEW analytics.v_sub_meter_share AS
WITH energy_totals AS (
    SELECT
        SUM(global_active_power * 1000.0 / 60.0) AS total_wh,
        SUM(sub_metering_1) AS kitchen_wh,
        SUM(sub_metering_2) AS laundry_wh,
        SUM(sub_metering_3) AS hvac_wh,
        GREATEST(
            0,
            SUM((global_active_power * 1000.0 / 60.0) - (sub_metering_1 + sub_metering_2 + sub_metering_3))
        ) AS unmetered_wh
    FROM clean.fact_power_reading
),
categories AS (
    SELECT 'Kitchen (Sub-metering 1)' AS category, kitchen_wh AS wh, total_wh FROM energy_totals
    UNION ALL
    SELECT 'Laundry (Sub-metering 2)' AS category, laundry_wh AS wh, total_wh FROM energy_totals
    UNION ALL
    SELECT 'HVAC & Water Heater (Sub-metering 3)' AS category, hvac_wh AS wh, total_wh FROM energy_totals
    UNION ALL
    SELECT 'Unmetered Remainder' AS category, unmetered_wh AS wh, total_wh FROM energy_totals
)
SELECT
    category,
    ROUND(wh / 1000.0, 3) AS total_kwh,
    ROUND((wh / NULLIF(total_wh, 0)) * 100.0, 2) AS share_pct
FROM categories
ORDER BY total_kwh DESC;

-- 7. Monthly missing-data rate and per-run quality scores from dq.*
CREATE OR REPLACE VIEW analytics.v_dq_trends AS
WITH run_scores AS (
    SELECT
        run_id,
        MAX(run_timestamp) AS run_timestamp,
        MAX(quality_score) AS quality_score,
        COUNT(*) AS total_checks,
        COUNT(*) FILTER (WHERE status = 'PASS') AS checks_passed
    FROM dq.check_results
    GROUP BY run_id
),
monthly_rejected AS (
    SELECT
        run_id,
        TO_CHAR(TO_DATE(raw_payload ->> 'date_str', 'DD/MM/YYYY'), 'YYYY-MM') AS year_month,
        COUNT(*) FILTER (WHERE rule_name = 'missing_values') AS missing_rows,
        COUNT(*) AS rejected_rows
    FROM dq.rejected_rows
    WHERE raw_payload ->> 'date_str' ~ '^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}$'
    GROUP BY run_id, TO_CHAR(TO_DATE(raw_payload ->> 'date_str', 'DD/MM/YYYY'), 'YYYY-MM')
),
monthly_clean AS (
    SELECT
        TO_CHAR(MAKE_DATE(d.year, d.month, 1), 'YYYY-MM') AS year_month,
        COUNT(*) AS clean_rows
    FROM clean.fact_power_reading f
    JOIN clean.dim_date d ON f.date_key = d.date_key
    GROUP BY d.year, d.month
),
all_runs AS (
    SELECT run_id FROM run_scores
    UNION
    SELECT DISTINCT run_id FROM monthly_rejected
)
SELECT
    ar.run_id,
    rs.run_timestamp,
    rs.quality_score,
    COALESCE(rs.checks_passed, 0) AS checks_passed,
    COALESCE(rs.total_checks, 0) AS total_checks,
    mc.year_month,
    mc.clean_rows,
    COALESCE(mr.missing_rows, 0) AS missing_rows,
    COALESCE(mr.rejected_rows, 0) AS rejected_rows,
    mc.clean_rows + COALESCE(mr.rejected_rows, 0) AS total_month_rows,
    ROUND(
        (COALESCE(mr.missing_rows, 0)::NUMERIC
         / NULLIF(mc.clean_rows + COALESCE(mr.rejected_rows, 0), 0)) * 100.0,
        4
    ) AS missing_rate_pct
FROM all_runs ar
CROSS JOIN monthly_clean mc
LEFT JOIN run_scores rs ON ar.run_id = rs.run_id
LEFT JOIN monthly_rejected mr ON ar.run_id = mr.run_id AND mc.year_month = mr.year_month
ORDER BY rs.run_timestamp DESC NULLS LAST, mc.year_month;
