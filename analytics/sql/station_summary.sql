SELECT
    count(*) AS observation_count,
    count(DISTINCT station_number) AS station_count,
    max(observed_at) AS latest_observation
FROM read_parquet(
    'data/processed/observations/**/*.parquet',
    hive_partitioning = true
);
