SELECT
    station_number,
    max(observed_at) AS latest_observation,
    current_timestamp - max(observed_at) AS observation_age
FROM read_parquet(
    'data/processed/observations/**/*.parquet',
    hive_partitioning = true
)
GROUP BY station_number
HAVING max(observed_at) < current_timestamp - INTERVAL '1 hour'
ORDER BY station_number;
