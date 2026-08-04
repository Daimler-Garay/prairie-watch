WITH changes AS (
    SELECT
        station_number,
        observed_at,
        water_level,
        lag(water_level) OVER (
            PARTITION BY station_number
            ORDER BY observed_at
        ) AS previous_water_level
    FROM read_parquet(
        'data/processed/observations/**/*.parquet',
        hive_partitioning = true
    )
    WHERE water_level IS NOT NULL
),
latest AS (
    SELECT
        *,
        row_number() OVER (
            PARTITION BY station_number
            ORDER BY observed_at DESC
        ) AS recency
    FROM changes
)
SELECT
    station_number,
    observed_at,
    previous_water_level,
    water_level,
    water_level - previous_water_level AS change
FROM latest
WHERE recency = 1
  AND water_level > previous_water_level
ORDER BY change DESC;
