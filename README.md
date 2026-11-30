# India Air Quality Data Platform

An end-to-end data pipeline that ingests real hourly air-quality readings for five Indian cities, cleans them with PySpark on AWS Glue, and models them into a star schema in Snowflake.

**Stack:** Python · SQL · PySpark · AWS (S3, IAM, Glue, Athena) · Snowflake · Databricks · PostgreSQL

## Status

Each stage was built and run on real data, and its output was checked before moving on (details in [`docs/results.md`](docs/results.md)). The stages are run one after another, not by a scheduler. The AWS and Snowflake resources were deleted after the work was finished to avoid cost. The same PySpark transformation was also run on Databricks (Free Edition) on a Nagpur sample of 3 months. Its monthly clean row counts for September and October match the AWS run exactly.

## Architecture

```mermaid
flowchart LR
    A[OpenAQ API<br/>hourly readings] -->|Python, retries| B[(S3 raw<br/>JSON)]
    P[(PostgreSQL<br/>cities, stations,<br/>sensors, AQI thresholds)] -->|Python export| R[(S3 reference<br/>CSV)]
    B --> G[AWS Glue<br/>PySpark job]
    G -->|clean rows| C[(S3 curated<br/>Parquet)]
    G -->|bad rows + reason| X[(S3 rejected<br/>Parquet)]
    C -->|COPY INTO| S[Snowflake STAGING]
    R -->|COPY INTO| S
    S --> D[Snowflake CORE<br/>star schema]
    D --> M[mart_daily_city_pm25]
    B -.-> Q[Athena<br/>exploration and QA]
    C -.-> Q
    X -.-> Q
```

Layers: `raw` (untouched API responses) → `curated` (cleaned Parquet) → `core` (modeled for analysis). Raw is never edited, so any step can be reprocessed.

## Data

| Item | Value |
|---|---|
| Source | OpenAQ API v3 (real government monitor data) plus a PostgreSQL master database |
| Cities | Bengaluru, Delhi, Mumbai, Nagpur, Pune |
| Stations | 130 active stations (active = reported within the last 30 days) |
| Pollutants | PM2.5, PM10, NO2 |
| Window | May to October 2026 (6 months, hourly) |
| Raw volume | 2,202 JSON files, about 511 MB, 574,725 hourly readings |
| Curated volume | 557,475 rows in 103 Parquet files |

## Pipeline steps

1. **Source database (PostgreSQL):** `cities`, `stations`, `sensors`, `aqi_thresholds` with primary and foreign keys.
2. **Ingestion (Python):** pulls stations and sensors, then one request per sensor per month. Retries with exponential backoff on HTTP 429 and 5xx. Resumable: files already in S3 are skipped, so a rerun does not refetch or duplicate.
3. **Raw layer (S3):** API responses stored unchanged, partitioned by `city/parameter/month`.
4. **Transform (AWS Glue, PySpark):** flattens the JSON, derives IST date and hour, applies quality rules, removes duplicates, writes partitioned Parquet. Bad rows are quarantined with a reason instead of being deleted.
5. **Load (Snowflake):** external stage over S3 through a storage integration, then `COPY INTO` into `STAGING`. Snowflake tracks loaded files, so a rerun skips them.
6. **Model (SQL):** star schema in `CORE` with a daily city PM2.5 mart.

## Star schema

Grain of the fact table: one sensor, one hour, one reading.

- `fact_readings`: sensor, station, date, hour, pollutant, value, unit, coverage
- `dim_city`, `dim_station`, `dim_sensor`, `dim_date`
- `mart_daily_city_pm25` (view): daily city average PM2.5 with AQI category

## Data quality

Rules applied in the Glue job (thresholds are my assumptions, tuned after inspecting the data):

| Rule | Action |
|---|---|
| value is NULL | reject |
| value < 0 | reject |
| PM2.5 > 1000, PM10 > 2000, NO2 > 500 | reject (outside plausible sensor range) |
| duplicate (sensor, hour) | keep one |
| less than 50% of the hour covered by readings | reject |

Reconciliation: 574,725 raw rows = 557,475 clean + 17,250 rejected. Row counts match between Athena and Snowflake, and `fact_readings` has zero orphan rows against the dimensions.

| Reject reason | Rows |
|---|---|
| low_coverage | 16,960 |
| negative_value | 131 |
| null_value | 122 |
| out_of_range | 37 |
| duplicate | 0 (none found in this dataset) |

### Findings from the data

- **Stuck sensor skewed a city average.** One Mumbai sensor reported 100,000 to 418,000 µg/m³ PM2.5 on 1-2 May, which pushed Mumbai's May average to 305.2. After the quality rules it is 21.4.
- **Hours are missing in real data.** For one Nagpur sensor in October, 610 of 744 expected hours were present.
- **Hour buckets start at :30 UTC** (IST offset), so local date and hour are derived from the timestamp rather than stored as a shifted value.
- **Single-station days exist.** Some city-days rest on one station (for example, Mumbai on 2026-10-24), which can inflate a city-level AQI category.
- **JSON to Parquet:** about 511 MB of raw JSON became about 3 MB of Parquet. This is not a like-for-like comparison, since Parquet keeps only the columns used.

## Design decisions

- **Quarantine, not delete:** rejected rows go to a separate S3 prefix with a `reject_reason`, so every drop is auditable.
- **Explicit schema in Spark:** faster than inference and fails loudly if the API shape changes.
- **Local time derived, UTC stored:** the Parquet keeps the true UTC instant plus `date_local` and `hour_local`, avoiding shifted-timestamp bugs.
- **No stored credentials for Snowflake to S3:** a storage integration with an IAM role and external ID, limited to the `curated/` prefix (least privilege).
- **Idempotent steps:** ingestion skips existing files, the Glue job overwrites only the partitions it writes, Snowflake `COPY` skips loaded files, and the CORE build uses `CREATE OR REPLACE`.
- **Cost control:** XSMALL warehouse with 60 second auto-suspend, a small Glue job (2 workers), and an AWS budget alert.

## How to run

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt
cp .env.example .env            # fill in your values
```

Prerequisites: an AWS account (S3 bucket, an IAM user with S3 access, a Glue service role), a Snowflake account, and a local PostgreSQL.

1. Run `sql/01_postgres_schema.sql`, `02_seed.sql`, `03_schema_update.sql` in PostgreSQL.
2. `python src/ingestion/load_stations.py`
3. `python src/ingestion/load_measurements.py --months 6`
4. In Athena, run `sql/04_athena_raw_table.sql` and `sql/05_quality_investigation.sql` to explore the raw data. After the Glue job, run `sql/06_athena_curated.sql` to query the curated and rejected tables.
5. Upload `src/transform/raw_to_curated.py` as an AWS Glue job (G.1X, 2 workers) and run it with the argument `--BUCKET <your-bucket>`.
6. `python src/ingestion/export_reference.py`
7. Run `sql/07_snowflake_setup.sql` (warehouse, storage integration, stage, staging load), then `sql/08_snowflake_core.sql` (reference load, dimensions, fact, mart). Replace the `<BUCKET>` and `<ACCOUNT_ID>` placeholders first.
8. Optional, Databricks: run `python src/ingestion/fetch_sample.py --city Nagpur --months 3`, upload `data/sample/nagpur_hours.jsonl` to a Unity Catalog volume named `air_quality`, import `src/transform/databricks_raw_to_curated.py` as a notebook and run all cells.

## Repository layout

```
src/ingestion/   API client, station and measurement loaders, reference export,
                 fetch_sample.py (local sample for the Databricks run)
src/transform/   Glue PySpark job (raw to curated) and the Databricks notebook
sql/             PostgreSQL, Athena and Snowflake scripts
docs/            Verified results
```

## Evidence

Screenshots of the runs are in [`docs/screenshots`](docs/screenshots). Verified numbers are in [`docs/results.md`](docs/results.md).

**AWS Glue job run** (3 min 45 s, 2 DPUs)

![Glue job succeeded](docs/screenshots/01_glue_job_succeeded.png)

**S3 data lake layers** (raw, curated, rejected, quality_reports)

![S3 layers](docs/screenshots/02_s3_layers.png)

**Athena queries over the curated and rejected tables**

![Athena queries](docs/screenshots/03_athena_queries.png)

**Snowflake star schema** (row counts, zero orphan rows, daily city AQI mart)

![Snowflake table counts](docs/screenshots/08_snowflake_counts.png)

![Snowflake orphan check](docs/screenshots/09_snowflake_orphans.png)

![Snowflake AQI mart](docs/screenshots/10_snowflake_aqi_mart.png)

**Databricks run on the Nagpur sample**

![Databricks clean rows by month](docs/screenshots/04_databricks_clean_by_month.png)

![Databricks quality summary](docs/screenshots/05_databricks_quality_summary.png)

![Databricks clean vs rejected rows](docs/screenshots/06_databricks_clean_vs_rejected.png)

![Databricks 7-day moving average](docs/screenshots/07_databricks_7day_avg.png)

## Limitations and future work

- The mart covers PM2.5 only, since AQI breakpoints are loaded only for PM2.5. NO2 is reported in ppb, so an NO2 AQI would need a unit conversion.
- Low-coverage days (very few stations) are not yet flagged in the mart.
- Boundary days (1 May and 1 Nov IST) are partial because ingestion used UTC month ranges. The mart excludes them.
- The active-station filter is relative to the run date, so the station set can change slightly between runs.
- City population values in `dim_city` are approximate placeholders.
- Databricks was run only on a small Nagpur sample, not on the full dataset.
- No scheduler or alerting yet. A Glue Workflow or EventBridge schedule with failure notifications is the natural next step.
- Automated tests for the data quality rules are not included yet.
