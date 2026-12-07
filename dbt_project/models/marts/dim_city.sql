select
    city,
    max(latitude)  as latitude,
    max(longitude) as longitude,
    case
        when max(latitude) >= 0 then 'Northern'
        else 'Southern'
    end as hemisphere
from {{ ref('stg_weather_hourly') }}
group by city