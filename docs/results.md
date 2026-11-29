# Verified results

Every stage was run on real data and checked before moving on. The AWS and Snowflake resources were deleted after the work was finished to avoid cost, so these are the recorded outputs.

## Ingestion (Python to S3 raw)

| Check | Result |
|---|---|
| Stations loaded to PostgreSQL | 130 active (Bengaluru 14, Pune 14, Mumbai 33, Delhi 64, Nagpur 5) |
| Sensors requested | 367 sensors x 6 months = 2,202 requests |
| Result | 2,202 objects in S3, about 511 MB, 0 failed |
| Resilience | HTTP 500 responses were retried with backoff and recovered |
| Resume | A second run skipped files already in S3 |

## Raw layer in Athena

- Raw hourly rows: no2 179,652, pm10 179,943, pm25 215,130 (574,725 total).
- One Nagpur sensor had 610 of 744 expected hours in October.
- A stuck Mumbai sensor (id 12238375) reported 100,000 to 418,000 ug/m3 PM2.5 on 1-2 May. Mumbai's May average was 305.2 before cleaning.

## Glue PySpark job (raw to curated)

| Check | Result |
|---|---|
| Run | Succeeded, 3 min 45 s, 2 DPUs (G.1X), 0.125 DPU-hours |
| Clean rows | 557,475 |
| Rejected rows | 17,250 |
| Reconciliation | 557,475 + 17,250 = 574,725 raw rows |
| Mumbai May avg PM2.5 | 305.2 before, 21.4 after |

Rejected by reason: low_coverage 16,960, negative_value 131, null_value 122, out_of_range 37. No duplicates were found.

## Snowflake

| Check | Result |
|---|---|
| Staging load | 557,475 rows, 0 errors, matches Athena |
| Units | one unit per pollutant (no2 ppb, pm10 and pm25 ug/m3) |
| dim_city / dim_station / dim_sensor | 5 / 130 / 1,081 |
| fact_readings | 557,475 |
| Orphan rows (fact vs dimensions) | 0 |
| Mumbai May avg PM2.5 from the star schema | 21.4 (matches Athena) |

Daily city PM2.5 mart, AQI categories across 908 city-days: Good 551, Satisfactory 304, Moderate 44, Poor 7, Very Poor 1, Severe 1.

## Databricks (Free Edition, serverless)

The same PySpark logic was run as a notebook on a Nagpur sample (3 months, 13 sensors, 39 sensor-month records).

Clean rows by month, compared with the AWS run:

| Pollutant | 2026-09 | 2026-10 | 2026-11 (partial) | 2026-08 |
|---|---|---|---|---|
| pm25 | 2030 | 2519 | 20 | 1803 |
| pm10 | 1973 | 1801 | 15 | 1753 |
| no2 | 2020 | 1809 | 15 | 1844 |

Totals for the sample: 17,602 clean rows and 429 rejected rows (2.4%). All rejected rows were `low_coverage` (no2 114, pm10 155, pm25 160). The Nagpur sample had no negative, null, out-of-range or duplicate rows. The notebook also computes a 7-day moving average of daily PM2.5 with a window function.

September, October and November match the AWS run exactly. August is 12 to 13 rows lower than the full AWS run because the first hours of 1 August IST belong to the July file, which the sample does not include.

## Athena query cost

- The city-wise monthly PM2.5 average query over the curated Parquet table scanned 385 KB in Athena.

## Known issues found

- Mumbai on 2026-10-24 shows "Severe" from a single station, so very low station counts can inflate a city-level AQI.
- The idempotent re-run of the Snowflake `COPY INTO` was not recorded.
- An end-to-end script (`run_pipeline.py`) was written but never run, so it is not part of the verified results.
