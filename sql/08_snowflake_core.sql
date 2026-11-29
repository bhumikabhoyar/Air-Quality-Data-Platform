-- Step 7: reference data load + CORE star schema (run in a Snowflake worksheet)
-- Replace <BUCKET> with your S3 bucket name

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE aq_wh;
USE DATABASE air_quality;
USE SCHEMA air_quality.staging;

-- ---------- 1. Reference stage ----------
CREATE FILE FORMAT IF NOT EXISTS ff_csv
  TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  NULL_IF = ('') EMPTY_FIELD_AS_NULL = TRUE;

CREATE OR REPLACE STAGE stg_reference
  URL = 's3://<BUCKET>/curated/reference/'
  STORAGE_INTEGRATION = aq_s3_int
  FILE_FORMAT = ff_csv;

-- ---------- 2. Staging tables for reference data ----------
CREATE OR REPLACE TABLE stg_cities (
  city_id NUMBER, city_name STRING, state STRING, population NUMBER);

CREATE OR REPLACE TABLE stg_stations (
  station_id NUMBER, station_name STRING, city_id NUMBER,
  latitude FLOAT, longitude FLOAT, installed_on DATE,
  is_active BOOLEAN, openaq_location_id NUMBER);

CREATE OR REPLACE TABLE stg_sensors (
  sensor_id NUMBER, station_id NUMBER, parameter STRING, unit STRING);

CREATE OR REPLACE TABLE stg_aqi_thresholds (
  threshold_id NUMBER, pollutant STRING, category STRING,
  min_value NUMBER(8,2), max_value NUMBER(8,2));

-- Full refresh: reference files are re-exported each run
COPY INTO stg_cities FROM @stg_reference/cities/ FORCE = TRUE;
COPY INTO stg_stations FROM @stg_reference/stations/ FORCE = TRUE;
COPY INTO stg_sensors FROM @stg_reference/sensors/ FORCE = TRUE;
COPY INTO stg_aqi_thresholds FROM @stg_reference/aqi_thresholds/ FORCE = TRUE;

-- ---------- 3. CORE star schema ----------
USE SCHEMA air_quality.core;

CREATE OR REPLACE TABLE dim_city AS
SELECT ROW_NUMBER() OVER (ORDER BY city_id) AS city_key,
       city_id, city_name, state, population
FROM air_quality.staging.stg_cities;

CREATE OR REPLACE TABLE dim_station AS
SELECT ROW_NUMBER() OVER (ORDER BY s.station_id) AS station_key,
       s.station_id, s.openaq_location_id, s.station_name,
       c.city_key, s.latitude, s.longitude
FROM air_quality.staging.stg_stations s
JOIN dim_city c ON c.city_id = s.city_id;

CREATE OR REPLACE TABLE dim_sensor AS
SELECT se.sensor_id, st.station_key, se.parameter, se.unit
FROM air_quality.staging.stg_sensors se
JOIN dim_station st ON st.station_id = se.station_id;

CREATE OR REPLACE TABLE dim_date AS
SELECT TO_NUMBER(TO_CHAR(d, 'YYYYMMDD')) AS date_key, d AS date_value,
       YEAR(d) AS cal_year, MONTH(d) AS cal_month,
       MONTHNAME(d) AS month_name, DAYNAME(d) AS day_name,
       DAYOFWEEKISO(d) IN (6, 7) AS is_weekend
FROM (SELECT DATEADD(day, SEQ4(), DATE '2026-01-01') AS d
      FROM TABLE(GENERATOR(ROWCOUNT => 365)));

-- Grain: one sensor, one hour, one reading
CREATE OR REPLACE TABLE fact_readings AS
SELECT s.sensor_id, d.station_key,
       TO_NUMBER(TO_CHAR(s.date_local, 'YYYYMMDD')) AS date_key,
       s.hour_local, s.hour_start_utc, s.pollutant,
       s.value, s.unit, s.pct_complete
FROM air_quality.staging.stg_air_quality_hourly s
JOIN dim_sensor d ON d.sensor_id = s.sensor_id;

-- ---------- 4. Mart ----------
-- Date range excludes partial boundary days (1 May and 1 Nov IST)
CREATE OR REPLACE VIEW mart_daily_city_pm25 AS
WITH daily AS (
  SELECT c.city_name, dt.date_value AS day,
         ROUND(AVG(f.value), 2) AS avg_pm25,
         COUNT(*) AS readings, COUNT(DISTINCT f.station_key) AS stations
  FROM fact_readings f
  JOIN dim_station s ON s.station_key = f.station_key
  JOIN dim_city c ON c.city_key = s.city_key
  JOIN dim_date dt ON dt.date_key = f.date_key
  WHERE f.pollutant = 'pm25'
    AND dt.date_value BETWEEN '2026-05-02' AND '2026-10-31'
  GROUP BY c.city_name, dt.date_value
)
SELECT daily.*, t.category AS aqi_category
FROM daily
LEFT JOIN air_quality.staging.stg_aqi_thresholds t
  ON t.pollutant = 'PM2.5'
 AND daily.avg_pm25 BETWEEN t.min_value AND t.max_value;

-- ---------- 5. Verification ----------
-- Expected: 5, 130, 1081, 557475
SELECT 'dim_city' AS t, COUNT(*) AS n FROM dim_city
UNION ALL SELECT 'dim_station', COUNT(*) FROM dim_station
UNION ALL SELECT 'dim_sensor', COUNT(*) FROM dim_sensor
UNION ALL SELECT 'fact_readings', COUNT(*) FROM fact_readings;

-- Expected: 0 (every staged reading matched a sensor)
SELECT COUNT(*) AS orphan_rows
FROM air_quality.staging.stg_air_quality_hourly s
LEFT JOIN dim_sensor d ON d.sensor_id = s.sensor_id
WHERE d.sensor_id IS NULL;

-- AQI category spread
SELECT aqi_category, COUNT(*) AS city_days
FROM mart_daily_city_pm25 GROUP BY 1 ORDER BY 2 DESC;

-- Known limitation: some city-days rest on 1 station
-- (e.g. Mumbai 2026-10-24 'Severe' came from a single station)