-- Run in a Snowflake worksheet
-- Step 6: Snowflake setup and staging load
-- Replace <BUCKET> with your S3 bucket name and <ACCOUNT_ID> with your AWS account id

USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS aq_wh
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;
ALTER WAREHOUSE aq_wh SET ENABLE_QUERY_ACCELERATION = FALSE;

CREATE DATABASE IF NOT EXISTS air_quality;
CREATE SCHEMA IF NOT EXISTS air_quality.staging;
CREATE SCHEMA IF NOT EXISTS air_quality.core;

USE WAREHOUSE aq_wh;
USE DATABASE air_quality;
USE SCHEMA air_quality.staging;

-- S3 access without access keys (IAM role + trust policy).
-- Do not use CREATE OR REPLACE here: it generates a new external id
-- and breaks the trust policy on the AWS side.
CREATE STORAGE INTEGRATION IF NOT EXISTS aq_s3_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<ACCOUNT_ID>:role/aq-snowflake-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<BUCKET>/curated/');

-- After creating the integration, run the statement below and copy
-- STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID into the trust policy
-- of the IAM role aq-snowflake-role (AWS console: IAM > Roles > Trust relationships).
DESC INTEGRATION aq_s3_int;

CREATE FILE FORMAT IF NOT EXISTS ff_parquet TYPE = PARQUET;

CREATE OR REPLACE STAGE stg_curated
  URL = 's3://<BUCKET>/curated/air_quality_hourly/'
  STORAGE_INTEGRATION = aq_s3_int
  FILE_FORMAT = ff_parquet;

-- Sanity check: should list the Parquet files
LIST @stg_curated;

CREATE OR REPLACE TABLE stg_air_quality_hourly (
  sensor_id      NUMBER,
  city           STRING,
  pollutant      STRING,
  year_month     STRING,
  value          FLOAT,
  unit           STRING,
  hour_start_utc TIMESTAMP_NTZ,
  date_local     DATE,
  hour_local     NUMBER,
  pct_complete   FLOAT,
  has_flags      BOOLEAN,
  source_file    STRING,
  loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- COPY INTO skips files already loaded into this table
-- (re-running only the COPY loads 0 files)
COPY INTO stg_air_quality_hourly
  (sensor_id, city, pollutant, year_month, value, unit,
   hour_start_utc, date_local, hour_local, pct_complete, has_flags, source_file)
FROM (
  SELECT
    $1:sensor_id::NUMBER,
    REGEXP_SUBSTR(METADATA$FILENAME, 'city=([^/]+)', 1, 1, 'e', 1),
    REGEXP_SUBSTR(METADATA$FILENAME, 'pollutant=([^/]+)', 1, 1, 'e', 1),
    REGEXP_SUBSTR(METADATA$FILENAME, 'year_month=([^/]+)', 1, 1, 'e', 1),
    $1:value::FLOAT,
    $1:unit::STRING,
    $1:hour_start_utc::TIMESTAMP_NTZ,
    $1:date_local::DATE,
    $1:hour_local::NUMBER,
    $1:pct_complete::FLOAT,
    $1:has_flags::BOOLEAN,
    METADATA$FILENAME
  FROM @stg_curated
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = 'ABORT_STATEMENT';

-- Verification
-- Expected: 557475 rows
SELECT COUNT(*) FROM stg_air_quality_hourly;

-- Expected: one unit per pollutant (no2 ppb, pm10 and pm25 ug/m3)
SELECT pollutant, unit, COUNT(*) FROM stg_air_quality_hourly GROUP BY 1, 2;

-- Expected: Mumbai 2026-05 avg PM2.5 = 21.4
SELECT city, year_month, ROUND(AVG(value), 1) AS avg_pm25, COUNT(*) AS readings
FROM stg_air_quality_hourly
WHERE pollutant = 'pm25' AND city = 'Mumbai'
GROUP BY 1, 2
ORDER BY 2;