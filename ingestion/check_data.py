import duckdb

duckdb.sql("""
    SELECT city,
           COUNT(*)          AS hourly_rows,
           MIN(time)         AS first_hour,
           MAX(time)         AS last_hour,
           ROUND(AVG(temperature_2m), 1) AS avg_temp_c
    FROM read_parquet('data/raw/weather/*/*.parquet', hive_partitioning = true)
    GROUP BY city
    ORDER BY city
""").show()