select
    city || '_' || cast(observed_date as varchar) as daily_id,
    city,
    observed_date,
    round(min(temperature_c), 1)    as min_temp_c,
    round(max(temperature_c), 1)    as max_temp_c,
    round(avg(temperature_c), 1)    as avg_temp_c,
    round(sum(precipitation_mm), 1) as total_precip_mm,
    round(max(wind_speed_kmh), 1)   as max_wind_kmh,
    count(*)                        as hours_recorded
from {{ ref('stg_weather_hourly') }}
group by city, observed_date