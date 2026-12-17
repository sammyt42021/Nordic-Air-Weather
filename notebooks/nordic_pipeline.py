# Databricks notebook source
# The location of my uploaded files in Databricks
volume_path = "/Volumes/workspace/nordic_thesis/input"

# Build the full path to each file
weather_path = f"{volume_path}/stockholm_weather_2024-01-01.json"
air_path = f"{volume_path}/stockholm_air_quality_2024-01-01.json"

# Read the JSON files into Spark DataFrames
weather_df = spark.read.option("multiline", "true").json(weather_path)
air_df = spark.read.option("multiline", "true").json(air_path)

# Inspect the structure of each DataFrame
print("Weather schema:")
weather_df.printSchema()

print("\nAir-quality schema:")
air_df.printSchema()

# COMMAND ----------

# Names of the Bronze tables we want to create
bronze_weather_table = "workspace.nordic_thesis.bronze_weather_raw"
bronze_air_table = "workspace.nordic_thesis.bronze_air_raw"

# Save the source DataFrames as Delta tables
weather_df.write.format("delta").mode("error").saveAsTable(
    bronze_weather_table
)

air_df.write.format("delta").mode("error").saveAsTable(
    bronze_air_table
)

print("Created:", bronze_weather_table)
print("Created:", bronze_air_table)

# COMMAND ----------

display(spark.sql("SHOW TABLES IN workspace.nordic_thesis"))

# COMMAND ----------

from pyspark.sql import functions as F

# Read the saved Bronze Delta tables
bronze_weather = spark.read.table(
    "workspace.nordic_thesis.bronze_weather_raw"
)
bronze_air = spark.read.table(
    "workspace.nordic_thesis.bronze_air_raw"
)

# Check that the values within each source have matching lengths.
weather_sizes = bronze_weather.select(
    "utc_offset_seconds",
    F.size("hourly.time").alias("times"),
    F.size("hourly.temperature_2m").alias("temperatures"),
    F.size("hourly.precipitation").alias("precipitation"),
    F.size("hourly.wind_speed_10m").alias("wind"),
).first()

air_sizes = bronze_air.select(
    "utc_offset_seconds",
    F.size("hourly.time").alias("times"),
    F.size("hourly.pm2_5").alias("pm2_5"),
    F.size("hourly.nitrogen_dioxide").alias("nitrogen_dioxide"),
).first()

if weather_sizes is None or air_sizes is None:
    raise ValueError("A Bronze table is empty.")

if weather_sizes.utc_offset_seconds != 0 or air_sizes.utc_offset_seconds != 0:
    raise ValueError("Both sources must use UTC.")

if not (
    weather_sizes.times
    == weather_sizes.temperatures
    == weather_sizes.precipitation
    == weather_sizes.wind
    == 24
):
    raise ValueError(f"Unexpected weather array lengths: {weather_sizes}")

if not (
    air_sizes.times
    == air_sizes.pm2_5
    == air_sizes.nitrogen_dioxide
    == 24
):
    raise ValueError(f"Unexpected air-quality array lengths: {air_sizes}")

# Pair values at the same position, then create one row per hour.
weather_hourly = (
    bronze_weather
    .select(
        F.explode(
            F.arrays_zip(
                F.col("hourly.time").alias("time"),
                F.col("hourly.temperature_2m").alias("temperature"),
                F.col("hourly.precipitation").alias("precipitation"),
                F.col("hourly.wind_speed_10m").alias("wind_speed"),
            )
        ).alias("hour")
    )
    .select("hour.*")
)

air_hourly = (
    bronze_air
    .select(
        F.explode(
            F.arrays_zip(
                F.col("hourly.time").alias("time"),
                F.col("hourly.pm2_5").alias("pm2_5"),
                F.col("hourly.nitrogen_dioxide").alias("nitrogen_dioxide"),
            )
        ).alias("hour")
    )
    .select("hour.*")
)

print("Weather rows:", weather_hourly.count())
print("Air-quality rows:", air_hourly.count())

display(weather_hourly.orderBy("time"))
display(air_hourly.orderBy("time"))

# COMMAND ----------

# Check for duplicate or missing timestamps in each source
for name, df in [
    ("weather", weather_hourly),
    ("air quality", air_hourly),
]:
    if df.filter(F.col("time").isNull()).count() > 0:
        raise ValueError(f"{name} contains a missing timestamp.")

    duplicates = df.groupBy("time").count().filter(F.col("count") > 1)

    if duplicates.count() > 0:
        raise ValueError(f"{name} contains duplicate timestamps.")

# Check whether either source has hours absent from the other
weather_only = weather_hourly.join(
    air_hourly, on="time", how="left_anti"
)

air_only = air_hourly.join(
    weather_hourly, on="time", how="left_anti"
)

print("Hours only in weather:", weather_only.count())
print("Hours only in air quality:", air_only.count())

# Stop if there are unmatched hours in this first sample
if weather_only.count() > 0 or air_only.count() > 0:
    raise ValueError("The sources have different timestamps.")

# Join matching hours and label the city
silver_hourly = (
    weather_hourly
    .join(air_hourly, on="time", how="inner")
    .withColumn("city", F.lit("stockholm"))
    .select(
        "city",
        "time",
        "temperature",
        "precipitation",
        "wind_speed",
        "pm2_5",
        "nitrogen_dioxide",
    )
)

print("Joined rows:", silver_hourly.count())
display(silver_hourly.orderBy("time"))

# COMMAND ----------

# Save the joined hourly DataFrame as a Silver Delta table
silver_table = "workspace.nordic_thesis.silver_hourly"

silver_hourly.write.format("delta").mode("error").saveAsTable(
    silver_table
)

print("Created:", silver_table)

# COMMAND ----------

from pyspark.sql import functions as F

# Read the saved Silver table
silver = spark.read.table("workspace.nordic_thesis.silver_hourly")

# Extract the date from the UTC time string
silver_with_date = silver.withColumn(
    "date",
    F.substring("time", 1, 10)
)

# Calculate one summary per city and day
gold_daily = (
    silver_with_date
    .groupBy("city", "date")
    .agg(
        F.count("*").alias("hourly_rows"),
        F.count("temperature").alias("temperature_valid_hours"),
        F.count("pm2_5").alias("pm2_5_valid_hours"),
        F.count("precipitation").alias("precipitation_valid_hours"),
        F.avg("temperature").alias("temperature_mean_c"),
        F.avg("pm2_5").alias("pm2_5_mean_ugm3"),
        F.avg("wind_speed").alias("wind_mean_ms"),
        F.avg("nitrogen_dioxide").alias("no2_mean_ugm3"),
        F.when(
            F.count("precipitation") == 24,
            F.sum("precipitation")
        ).alias("precipitation_total_mm"),
    )
)

display(gold_daily)

# COMMAND ----------

import math

# Read the single summary row for our one-day sample
result = gold_daily.first()

# Compare Spark's calculations with our earlier local Python result
assert result is not None, "No Gold result was produced."
assert result["hourly_rows"] == 24, "Expected 24 hourly rows."

assert math.isclose(
    result["temperature_mean_c"], -3.1, abs_tol=0.000001
), "Temperature average does not match."

assert math.isclose(
    result["pm2_5_mean_ugm3"], 2.125, abs_tol=0.000001
), "PM2.5 average does not match."

assert math.isclose(
    result["precipitation_total_mm"], 0.6, abs_tol=0.000001
), "Precipitation total does not match."

print("The Gold values match the local sample calculation.")

# Save the verified result as a Gold Delta table
gold_table = "workspace.nordic_thesis.gold_daily"

gold_daily.write.format("delta").mode("error").saveAsTable(gold_table)

print("Created:", gold_table)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.nordic_thesis.gold_daily;