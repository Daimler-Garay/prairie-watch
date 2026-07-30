SELECT
    station_number,
    count(*) FILTER (WHERE water_level IS NULL) AS null_water_levels,
    count(water_level) AS reported_water_levels,
    count(*) FILTER (WHERE discharge IS NULL) AS null_discharges,
    count(discharge) AS reported_discharges
FROM read_parquet(
    'data/processed/observations/**/*.parquet',
    hive_partitioning = true
)
GROUP BY station_number
ORDER BY station_number;
