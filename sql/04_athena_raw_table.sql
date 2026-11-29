CREATE DATABASE IF NOT EXISTS air_quality;

CREATE EXTERNAL TABLE air_quality.raw_hours (
  sensor_id int,
  results array<struct<
    value: double,
    parameter: struct<name: string, units: string>,
    period: struct<
      datetimefrom: struct<utc: string, local: string>,
      datetimeto: struct<utc: string, local: string>
    >,
    coverage: struct<expectedcount: int, observedcount: int, percentcomplete: double>,
    flaginfo: struct<hasflags: boolean>
  >>
)
PARTITIONED BY (city string, parameter string, `month` string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION '<BUCKET>';

MSCK REPAIR TABLE air_quality.raw_hours;