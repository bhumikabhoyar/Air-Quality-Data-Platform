import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DoubleType, IntegerType, BooleanType, ArrayType)

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
glue_context = GlueContext(SparkContext.getOrCreate())
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.session.timeZone", "UTC")
# only the partitions being written are overwritten (safe to re-run)
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

BASE = f"s3://{args['BUCKET']}"

# ---------- 1. READ (explicit schema, faster and safer than inference) ----------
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

# recursiveFileLookup avoids a clash between partition folder names (city=...)
# and the same field names inside the JSON
raw = (spark.read.schema(schema)
       .option("recursiveFileLookup", "true")
       .json(f"{BASE}/raw/openaq/hours/"))

# ---------- 2. FLATTEN ----------
flat = (raw
        .select("sensor_id", "city", F.col("parameter").alias("pollutant"),
                F.explode("results").alias("r"))
        .select("sensor_id", "city", "pollutant",
                F.col("r.value").alias("value"),
                F.col("r.parameter.units").alias("unit"),
                F.to_timestamp(F.col("r.period.datetimeFrom.utc")).alias("hour_start_utc"),
                F.col("r.coverage.percentComplete").alias("pct_complete"),
                F.col("r.flagInfo.hasFlags").alias("has_flags")))

# ---------- 3. IST date/hour (the stored timestamp stays in UTC) ----------
local_ts = F.from_utc_timestamp("hour_start_utc", "Asia/Kolkata")
flat = (flat
        .withColumn("date_local", F.to_date(local_ts))
        .withColumn("hour_local", F.hour(local_ts))
        .withColumn("year_month", F.date_format(local_ts, "yyyy-MM")))

# ---------- 4. QUALITY RULES ----------
max_val = (F.when(F.col("pollutant") == "pm25", 1000.0)
            .when(F.col("pollutant") == "pm10", 2000.0)
            .when(F.col("pollutant") == "no2", 500.0))

reason = (F.when(F.col("hour_start_utc").isNull(), "bad_timestamp")
           .when(F.col("value").isNull(), "null_value")
           .when(F.col("value") < 0, "negative_value")
           .when(F.col("value") > max_val, "out_of_range")
           .when(F.col("pct_complete") < 50, "low_coverage"))
flat = flat.withColumn("reject_reason", reason)

# duplicates: among valid rows only, keep the most complete row per (sensor, hour)
w = (Window.partitionBy("sensor_id", "hour_start_utc", F.col("reject_reason").isNull())
           .orderBy(F.col("pct_complete").desc_nulls_last()))
flat = (flat.withColumn("rn", F.row_number().over(w))
            .withColumn("reject_reason",
                        F.when(F.col("reject_reason").isNull() & (F.col("rn") > 1), "duplicate")
                         .otherwise(F.col("reject_reason")))
            .drop("rn")
            .cache())

clean = flat.filter(F.col("reject_reason").isNull()).drop("reject_reason")
rejected = flat.filter(F.col("reject_reason").isNotNull())

# ---------- 5. WRITE ----------
(clean.repartition("city", "pollutant", "year_month")
      .write.mode("overwrite")
      .partitionBy("city", "pollutant", "year_month")
      .parquet(f"{BASE}/curated/air_quality_hourly/"))

(rejected.repartition("reject_reason")
         .write.mode("overwrite")
         .partitionBy("reject_reason")
         .parquet(f"{BASE}/rejected/air_quality_hourly/"))

# ---------- 6. QUALITY REPORT ----------
summary = (flat.groupBy("city", "pollutant",
                        F.coalesce("reject_reason", F.lit("ok")).alias("status"))
               .count().orderBy("city", "pollutant", "status"))
summary.show(200, truncate=False)
(summary.coalesce(1).write.mode("overwrite").option("header", "true")
        .csv(f"{BASE}/quality_reports/latest/"))

job.commit()