-- Fails if any temperature reading is physically unrealistic
select *
from {{ ref('stg_weather_hourly') }}
where temperature_c < -60
   or temperature_c > 60