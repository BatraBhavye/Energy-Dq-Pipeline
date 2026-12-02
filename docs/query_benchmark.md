# Analytics Query Benchmark

- **Generated at**: 2026-12-02 07:57:17 UTC
- **Slowest view identified**: `analytics.v_anomalies_3sigma`

## View Execution Timings (Before vs. After Indexes)

| View | Rows Returned | Before Indexes (ms) | After Indexes (ms) | Speedup |
| --- | ---: | ---: | ---: | ---: |
| `analytics.v_monthly_mom_consumption` | 48 | 299.83 | 315.77 | 0.95x |
| `analytics.v_rolling_7d_avg` | 1,433 | 320.65 | 373.06 | 0.86x |
| `analytics.v_peak_hour_per_month` | 48 | 1764.64 | 1860.49 | 0.95x |
| `analytics.v_anomalies_3sigma` | 75,830 | 4523.65 | 4679.21 | 0.97x |
| `analytics.v_weekday_vs_weekend` | 48 | 1801.56 | 1931.40 | 0.93x |
| `analytics.v_sub_meter_share` | 4 | 652.96 | 631.21 | 1.03x |
| `analytics.v_dq_trends` | 48 | 262.33 | 237.27 | 1.11x |

## 1. Slowest Full-View Query (`analytics.v_anomalies_3sigma`)

- **Before indexes**: `4713.93 ms`
- **After indexes + ANALYZE**: `4588.72 ms` (1.03x)

### Before Indexes (`EXPLAIN (ANALYZE, BUFFERS)`)

```text
Subquery Scan on rolling_stats  (cost=0.43..166366.13 rows=75860 width=119) (actual time=7.170..4708.176 rows=75830 loops=1)
  Filter: ((rolling_stats.window_size >= 30) AND (rolling_stats.rolling_stddev_kw > '0'::numeric) AND (abs((rolling_stats.global_active_power - rolling_stats.rolling_mean_kw)) > (3.0 * rolling_stats.rolling_stddev_kw)))
  Rows Removed by Filter: 1972400
  Buffers: shared hit=2983 read=22478
  ->  WindowAgg  (cost=0.43..114022.48 rows=2048230 width=95) (actual time=6.707..3991.298 rows=2048230 loops=1)
        Buffers: shared hit=2983 read=22478
        ->  Index Scan using fact_power_reading_pkey on fact_power_reading f  (cost=0.43..73057.88 rows=2048230 width=23) (actual time=0.057..453.892 rows=2048230 loops=1)
              Buffers: shared hit=2983 read=22478
Planning Time: 0.158 ms
JIT:
  Functions: 12
  Options: Inlining false, Optimization false, Expressions true, Deforming true
  Timing: Generation 0.981 ms, Inlining 0.000 ms, Optimization 0.458 ms, Emission 6.143 ms, Total 7.582 ms
Execution Time: 4713.929 ms
```

### After Indexes + ANALYZE (`EXPLAIN (ANALYZE, BUFFERS)`)

```text
Subquery Scan on rolling_stats  (cost=0.43..166366.13 rows=75860 width=119) (actual time=6.826..4583.382 rows=75830 loops=1)
  Filter: ((rolling_stats.window_size >= 30) AND (rolling_stats.rolling_stddev_kw > '0'::numeric) AND (abs((rolling_stats.global_active_power - rolling_stats.rolling_mean_kw)) > (3.0 * rolling_stats.rolling_stddev_kw)))
  Rows Removed by Filter: 1972400
  Buffers: shared hit=39 read=25422
  ->  WindowAgg  (cost=0.43..114022.48 rows=2048230 width=95) (actual time=6.390..3887.889 rows=2048230 loops=1)
        Buffers: shared hit=39 read=25422
        ->  Index Scan using fact_power_reading_pkey on fact_power_reading f  (cost=0.43..73057.88 rows=2048230 width=23) (actual time=0.093..444.635 rows=2048230 loops=1)
              Buffers: shared hit=39 read=25422
Planning:
  Buffers: shared hit=16
Planning Time: 0.295 ms
JIT:
  Functions: 12
  Options: Inlining false, Optimization false, Expressions true, Deforming true
  Timing: Generation 0.817 ms, Inlining 0.000 ms, Optimization 0.425 ms, Emission 5.849 ms, Total 7.091 ms
Execution Time: 4588.724 ms
```

## 2. Targeted Date-Filtered Aggregation (Covering Index Benefit)

```sql
SELECT
    d.date_key,
    COUNT(*) AS reading_count,
    ROUND(SUM(f.global_active_power / 60.0), 3) AS daily_kwh
FROM clean.fact_power_reading f
JOIN clean.dim_date d ON f.date_key = d.date_key
WHERE d.year = 2009 AND d.month = 6
GROUP BY d.date_key
ORDER BY d.date_key;
```

- **Before indexes**: `125.70 ms`
- **After indexes + ANALYZE**: `14.03 ms` (8.96x)

### Before Indexes (`EXPLAIN (ANALYZE, BUFFERS)`)

```text
Finalize GroupAggregate  (cost=31848.85..31856.90 rows=30 width=44) (actual time=121.200..125.645 rows=29 loops=1)
  Group Key: d.date_key
  Buffers: shared hit=12553 read=7357
  ->  Gather Merge  (cost=31848.85..31855.85 rows=60 width=44) (actual time=121.185..125.602 rows=54 loops=1)
        Workers Planned: 2
        Workers Launched: 2
        Buffers: shared hit=12553 read=7357
        ->  Sort  (cost=30848.82..30848.90 rows=30 width=44) (actual time=108.517..108.521 rows=18 loops=3)
              Sort Key: d.date_key
              Sort Method: quicksort  Memory: 27kB
              Buffers: shared hit=12553 read=7357
              Worker 0:  Sort Method: quicksort  Memory: 27kB
              Worker 1:  Sort Method: quicksort  Memory: 27kB
              ->  Partial HashAggregate  (cost=30847.71..30848.09 rows=30 width=44) (actual time=108.475..108.485 rows=18 loops=3)
                    Group Key: d.date_key
                    Batches: 1  Memory Usage: 32kB
                    Buffers: shared hit=12537 read=7357
                    Worker 0:  Batches: 1  Memory Usage: 32kB
                    Worker 1:  Batches: 1  Memory Usage: 32kB
                    ->  Hash Join  (cost=32.87..30669.04 rows=17867 width=9) (actual time=65.118..103.215 rows=13298 loops=3)
                          Hash Cond: (f.date_key = d.date_key)
                          Buffers: shared hit=12537 read=7357
                          ->  Parallel Seq Scan on fact_power_reading f  (cost=0.00..28389.29 rows=853429 width=9) (actual time=0.033..48.497 rows=682743 loops=3)
                                Buffers: shared hit=12498 read=7357
                          ->  Hash  (cost=32.49..32.49 rows=30 width=4) (actual time=0.125..0.126 rows=29 loops=3)
                                Buckets: 1024  Batches: 1  Memory Usage: 10kB
                                Buffers: shared hit=33
                                ->  Seq Scan on dim_date d  (cost=0.00..32.49 rows=30 width=4) (actual time=0.088..0.116 rows=29 loops=3)
                                      Filter: ((year = 2009) AND (month = 6))
                                      Rows Removed by Filter: 1404
                                      Buffers: shared hit=33
Planning:
  Buffers: shared hit=6
Planning Time: 0.209 ms
Execution Time: 125.701 ms
```

### After Indexes + ANALYZE (`EXPLAIN (ANALYZE, BUFFERS)`)

```text
GroupAggregate  (cost=0.71..2340.35 rows=30 width=44) (actual time=0.565..13.988 rows=29 loops=1)
  Group Key: d.date_key
  Buffers: shared hit=85 read=159
  ->  Nested Loop  (cost=0.71..1911.10 rows=42880 width=9) (actual time=0.036..6.819 rows=39893 loops=1)
        Buffers: shared hit=85 read=159
        ->  Index Only Scan using idx_dim_date_year_month on dim_date d  (cost=0.28..4.88 rows=30 width=4) (actual time=0.015..0.019 rows=29 loops=1)
              Index Cond: ((year = 2009) AND (month = 6))
              Heap Fetches: 0
              Buffers: shared hit=1 read=2
        ->  Index Only Scan using idx_fact_power_date_key_incl on fact_power_reading f  (cost=0.43..49.22 rows=1432 width=9) (actual time=0.005..0.128 rows=1376 loops=29)
              Index Cond: (date_key = d.date_key)
              Heap Fetches: 0
              Buffers: shared hit=84 read=157
Planning:
  Buffers: shared hit=19 read=11
Planning Time: 0.457 ms
Execution Time: 14.028 ms
```
