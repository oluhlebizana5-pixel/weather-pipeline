with source as (

    select * from {{ source('raw', 'weather_hourly') }}

),

cleaned as (

    select
        city || '_' || strftime(cast(time as timestamp), '%Y-%m-%d %H:%M') as weather_id,
        city,
        latitude,
        longitude,
        cast(time as timestamp)        as observed_at,
        cast(time as date)             as observed_date,
        temperature_2m                 as temperature_c,
        relative_humidity_2m           as humidity_pct,
        precipitation                  as precipitation_mm,
        wind_speed_10m                 as wind_speed_kmh,
        ingested_at
    from source

)

select * from cleaned