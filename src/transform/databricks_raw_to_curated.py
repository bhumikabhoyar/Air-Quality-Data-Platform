# Databricks notebook source
# MAGIC %md
# MAGIC # India Air Quality: raw to curated on Databricks
# MAGIC
# MAGIC The same PySpark logic as the AWS Glue job (`raw_to_curated.py`), run on a Nagpur sample (3 months) in Databricks Free Edition.
# MAGIC
# MAGIC - **Input:** `nagpur_hours.jsonl` in a Unity Catalog volume. Each line is one sensor-month API response.
# MAGIC - **Output:** Delta tables `aq_curated_hours` (clean rows) and `aq_rejected_hours` (quarantined rows with a reason).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DoubleType, IntegerType, BooleanType, ArrayType)

# Change these if your volume or schema is named differently
RAW_FILE = "/Volumes/workspace/default/air_quality/nagpur_hours.jsonl"
SCHEMA_NAME = "workspace.default"

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read with an explicit schema

# COMMAND ----------

ts = StructType([StructField("utc", StringType()), StructField("local", StringType())])
schema = StructType([
    StructField("sensor_id", LongType()),
    StructField("parameter", StringType()),
    StructField("city", StringType()),
    StructField("month", StringType()),
    StructField("results", ArrayType(StructType([
        StructField("value", DoubleType()),
        StructField("parameter", StructType([StructField("name", StringType()),
                                             StructField("units", StringType())])),
        StructField("period", StructType([StructField("datetimeFrom", ts),
                                          StructField("datetimeTo", ts)])),
        StructField("coverage", StructType([StructField("expectedCount", IntegerType()),
                                            StructField("observedCount", IntegerType()),
                                            StructField("percentComplete", DoubleType())])),
        StructField("flagInfo", StructType([StructField("hasFlags", BooleanType())])),
    ]))),
])

raw = spark.read.schema(schema).json(RAW_FILE)
print("sensor-month records:", raw.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Flatten and derive IST date and hour

# COMMAND ----------

flat = (raw
        .select("sensor_id", "city", F.col("parameter").alias("pollutant"),
                F.explode("results").alias("r"))
        .select("sensor_id", "city", "pollutant",
                F.col("r.value").alias("value"),
                F.col("r.parameter.units").alias("unit"),
                F.to_timestamp(F.col("r.period.datetimeFrom.utc")).alias("hour_start_utc"),
                F.col("r.coverage.percentComplete").alias("pct_complete"),
                F.col("r.flagInfo.hasFlags").alias("has_flags")))

local_ts = F.from_utc_timestamp("hour_start_utc", "Asia/Kolkata")
flat = (flat
        .withColumn("date_local", F.to_date(local_ts))
        .withColumn("hour_local", F.hour(local_ts))
        .withColumn("year_month", F.date_format(local_ts, "yyyy-MM")))

print("hourly rows:", flat.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Quality rules and duplicate handling
# MAGIC
# MAGIC Same assumptions as the Glue job: reject NULL, negative, out-of-range (PM2.5 > 1000, PM10 > 2000, NO2 > 500) and low coverage (< 50%). Duplicates on (sensor, hour) keep the most complete row.

# COMMAND ----------

max_val = (F.when(F.col("pollutant") == "pm25", 1000.0)
            .when(F.col("pollutant") == "pm10", 2000.0)
            .when(F.col("pollutant") == "no2", 500.0))

reason = (F.when(F.col("hour_start_utc").isNull(), "bad_timestamp")
           .when(F.col("value").isNull(), "null_value")
           .when(F.col("value") < 0, "negative_value")
           .when(F.col("value") > max_val, "out_of_range")
           .when(F.col("pct_complete") < 50, "low_coverage"))
flat = flat.withColumn("reject_reason", reason)

w = (Window.partitionBy("sensor_id", "hour_start_utc", F.col("reject_reason").isNull())
           .orderBy(F.col("pct_complete").desc_nulls_last()))
flat = (flat.withColumn("rn", F.row_number().over(w))
            .withColumn("reject_reason",
                        F.when(F.col("reject_reason").isNull() & (F.col("rn") > 1), "duplicate")
                         .otherwise(F.col("reject_reason")))
            .drop("rn"))

clean = flat.filter(F.col("reject_reason").isNull()).drop("reject_reason")
rejected = flat.filter(F.col("reject_reason").isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write Delta tables

# COMMAND ----------

(clean.write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{SCHEMA_NAME}.aq_curated_hours"))
(rejected.write.mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable(f"{SCHEMA_NAME}.aq_rejected_hours"))

summary = (flat.groupBy("pollutant", F.coalesce("reject_reason", F.lit("ok")).alias("status"))
               .count().orderBy("pollutant", "status"))
display(summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verify with SQL
# MAGIC
# MAGIC Reconciliation: clean rows + rejected rows must equal the hourly rows printed above.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT COUNT(*) FROM workspace.default.aq_curated_hours) AS clean_rows,
# MAGIC        (SELECT COUNT(*) FROM workspace.default.aq_rejected_hours) AS rejected_rows

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT reject_reason, pollutant, COUNT(*) AS n
# MAGIC FROM workspace.default.aq_rejected_hours
# MAGIC GROUP BY reject_reason, pollutant
# MAGIC ORDER BY reject_reason, pollutant

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT pollutant, year_month, COUNT(*) AS clean_rows
# MAGIC FROM workspace.default.aq_curated_hours
# MAGIC GROUP BY pollutant, year_month
# MAGIC ORDER BY pollutant, year_month

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Daily average PM2.5 with a 7-day moving average (window function)
# MAGIC WITH daily AS (
# MAGIC   SELECT date_local, ROUND(AVG(value), 1) AS avg_pm25
# MAGIC   FROM workspace.default.aq_curated_hours
# MAGIC   WHERE pollutant = 'pm25'
# MAGIC   GROUP BY date_local
# MAGIC )
# MAGIC SELECT date_local, avg_pm25,
# MAGIC        ROUND(AVG(avg_pm25) OVER (ORDER BY date_local
# MAGIC                                  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 1) AS pm25_7day_avg
# MAGIC FROM daily
# MAGIC ORDER BY date_local

# COMMAND ----------

# MAGIC %md
# MAGIC ## Expected cross-check against the AWS run (Nagpur, clean rows)
# MAGIC
# MAGIC | Pollutant | 2026-09 | 2026-10 |
# MAGIC |---|---|---|
# MAGIC | pm25 | 2030 | 2519 |
# MAGIC | pm10 | 1973 | 1801 |
# MAGIC | no2 | 2020 | 1809 |
# MAGIC
# MAGIC The August count can be slightly lower, because the first hours of 1 August IST sit in the July file, which this sample does not include. Late-arriving API data can also shift counts by a few rows.