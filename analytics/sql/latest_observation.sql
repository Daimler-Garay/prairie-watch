WITH ranked AS (
    SELECT
        *,
        row_number() OVER (
            PARTITION BY station_number
            ORDER BY observed_at DESC
        ) AS recency
    FROM read_parquet(
        'data/processed/observations/**/*.parquet',
        hive_partitioning = true
    )
)
SELECT * EXCLUDE (recency)
FROM ranked
WHERE recency = 1
ORDER BY station_number;
