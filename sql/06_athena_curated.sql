CREATE EXTERNAL TABLE air_quality.curated_hours (
  sensor_id bigint,
  value double,
  unit string,
  hour_start_utc timestamp,
  pct_complete double,
  has_flags boolean,
  date_local date,
  hour_local int
)
PARTITIONED BY (city string, pollutant string, year_month string)
STORED AS PARQUET
LOCATION '<BUCKET>';

MSCK REPAIR TABLE air_quality.curated_hours;

CREATE EXTERNAL TABLE air_quality.rejected_hours (
  sensor_id bigint,
  city string,
  pollutant string,
  value double,
  unit string,
  hour_start_utc timestamp,
  pct_complete double,
  has_flags boolean,
  date_local date,
  hour_local int,
  year_month string
)
PARTITIONED BY (reject_reason string)
STORED AS PARQUET
LOCATION '<BUCKET>';

MSCK REPAIR TABLE air_quality.rejected_hours;

SELECT city, year_month,
       round(avg(value), 1) AS avg_pm25,
       count(*) AS readings
FROM air_quality.curated_hours
WHERE pollutant = 'pm25'
GROUP BY 1, 2
ORDER BY 1, 2;

SELECT
  (SELECT count(*) FROM air_quality.curated_hours) AS clean_rows,
  (SELECT count(*) FROM air_quality.rejected_hours) AS rejected_rows;
  
SELECT reject_reason, pollutant, count(*) AS n
FROM air_quality.rejected_hours
GROUP BY 1, 2
ORDER BY 1, 2;