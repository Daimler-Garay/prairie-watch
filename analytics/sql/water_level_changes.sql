-- rising water levels
-- this is flawed as it only compares the two LATEST non-null records
WITH change as (
    SELECT
    station_number,
    observed_at,
    water_level,
    lag(water_level) over (
        partition by station_number
        order by observed_at
    ) as previous water_level
    from observations
    where water_level is not null
),
latest as (
    select
    *
    row_number() over (
        partition by station_number
        order by observed_at desc
    ) as row_number
    from changes
)
select
station_number,
observed_at,
previous_water_level,
water_level,
water_level - previous_water_level as change
from latest
where row_number = 1
and water_level > previous_water_level;
