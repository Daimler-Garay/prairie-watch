WITH intervals AS (
    SELECT
        station_number,
        observed_at,
        lag(observed_at) OVER (
            PARTITION BY station_number
            ORDER BY observed_at
        ) AS previous_observation
    FROM read_parquet(
        'data/processed/observations/**/*.parquet',
        hive_partitioning = true
    )
)
SELECT
    station_number,
    count(previous_observation) AS interval_count,
    median(epoch(observed_at - previous_observation) / 60.0) AS median_minutes
FROM intervals
GROUP BY station_number
ORDER BY station_number;
