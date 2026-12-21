# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Nordic weather and air quality — Bronze, Silver, Gold
# MAGIC Import this notebook, then upload `data/databricks-input.zip` to a
# MAGIC Unity Catalog Volume. See docs/DATABRICKS.md first.
# MAGIC This notebook writes only to a dedicated `nordic_thesis` schema.
# MAGIC Creates separate full-scope tables. Existing tables cause an error; no tables are overwritten.

# COMMAND ----------

# Edit these two settings. Use your actual writable catalog and volume.
CATALOG = 'workspace'
INPUT_ZIP = '/Volumes/workspace/nordic_thesis/input/databricks-input.zip'

# COMMAND ----------

import sys
from pathlib import Path
import re
import tempfile
import zipfile

if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', CATALOG):
    raise ValueError('Use a simple catalog identifier.')
if not INPUT_ZIP.startswith('/Volumes/'):
    raise ValueError('INPUT_ZIP must be the uploaded archive in your Unity Catalog Volume.')
# The archive contains project source and public source data; no credentials.
# Extraction uses temporary driver storage. Delta tables remain in the catalog.
_bundle_dir = tempfile.TemporaryDirectory(prefix='nordic_thesis_')
repo_root = Path(_bundle_dir.name)
with zipfile.ZipFile(INPUT_ZIP) as bundle:
    for member in bundle.infolist():
        target=(repo_root/member.filename).resolve()
        if not target.is_relative_to(repo_root) or member.file_size > 20_000_000:
            raise ValueError('Unexpected archive member.')
    bundle.extractall(repo_root)
sys.path.insert(0, str(repo_root / 'src'))
RAW_ROOT = repo_root / 'raw'
from nordic_pipeline.transform import bronze_records, silver_records, daily_records
from nordic_pipeline.spark_transform import build_spark_frames
from nordic_pipeline.storage import COLUMNS

spark.conf.set('spark.sql.session.timeZone','UTC')
raw_records, coverage = bronze_records(Path(RAW_ROOT))
bronze, silver, gold = build_spark_frames(spark, raw_records, coverage)
print(f'Raw rows: {len(raw_records)}; expected hourly city keys: {len(coverage)}')

# COMMAND ----------

# Confirm Spark's output agrees with the independently implemented local reference.
# Comparison is bounded to 2,924 daily records for the full thesis scope.
import math
reference = {(r['city'],r['date']):r for r in daily_records(silver_records(raw_records,coverage))}
actual = {(r['city'],r['date']):r.asDict() for r in gold.collect()}
assert actual.keys() == reference.keys(), 'Daily key sets differ'
for key, expected in reference.items():
    for column in COLUMNS:
        a, b = actual[key][column], expected[column]
        if isinstance(b,float):
            assert a is not None and math.isclose(a,b,rel_tol=1e-9,abs_tol=1e-9),(key,column,a,b)
        else:
            assert a == b,(key,column,a,b)
assert silver.count() == len(coverage)
assert gold.select('city','date').distinct().count() == gold.count()
print('Spark/reference values and unique-key checks passed.')

# COMMAND ----------

# Materialize the project lakehouse layers. This uses a full-snapshot rebuild;
# rerunning does not append duplicate records.
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {CATALOG}.nordic_thesis')
for name, frame in [('bronze_hourly_full',bronze),('silver_hourly_full',silver),('gold_daily_full',gold)]:
    (frame.write.format('delta').mode('error')
     .saveAsTable(f'{CATALOG}.nordic_thesis.{name}'))
print('Three Delta tables written.')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export the verified Gold snapshot
# MAGIC Download this result as CSV from the result table. On your laptop run:
# MAGIC `nordic import-gold /path/to/downloaded.csv`
# MAGIC Restart or refresh the dashboard after importing. The API will then report
# MAGIC `databricks-export` as its provenance. No access token is needed for this path.

# COMMAND ----------

display(spark.table(f'{CATALOG}.nordic_thesis.gold_daily_full').select(*COLUMNS).orderBy('city','date'))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     city,
# MAGIC     COUNT(*) AS days,
# MAGIC     MIN(date) AS first_day,
# MAGIC     MAX(date) AS last_day,
# MAGIC     SUM(expected_hours) AS expected_hours,
# MAGIC     SUM(matched_hours) AS matched_hours
# MAGIC FROM workspace.nordic_thesis.gold_daily_full
# MAGIC GROUP BY city
# MAGIC ORDER BY city;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.nordic_thesis;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM workspace.nordic_thesis.bronze_hourly_full)
# MAGIC         AS bronze_rows,
# MAGIC
# MAGIC     (SELECT COUNT(*) FROM workspace.nordic_thesis.silver_hourly_full)
# MAGIC         AS silver_rows,
# MAGIC
# MAGIC     (SELECT COUNT(*) FROM workspace.nordic_thesis.gold_daily_full)
# MAGIC         AS gold_rows;

# COMMAND ----------

# Read the Gold table saved during the earlier run
saved_gold = spark.table("workspace.nordic_thesis.gold_daily_full")

# Compare the newly calculated Gold data with the saved table
new_rows = gold.exceptAll(saved_gold).count()
missing_rows = saved_gold.exceptAll(gold).count()

print("New or changed rows:", new_rows)
print("Missing or changed rows:", missing_rows)

# COMMAND ----------

# A separate table for testing repeatable writes
test_table = "workspace.nordic_thesis.gold_daily_rerun_test"

# Replace the test table with the current Gold result
gold.write.format("delta").mode("overwrite").saveAsTable(test_table)

# Read the saved test table and count its rows
test_gold = spark.table(test_table)

print("Gold test table rows:", test_gold.count())
print(
    "Unique city-and-date combinations:",
    test_gold.select("city", "date").distinct().count()
)

# COMMAND ----------

# Write each layer to a separate test table
test_layers = [
    ("bronze_hourly_rerun_test", bronze),
    ("silver_hourly_rerun_test", silver),
    ("gold_daily_rerun_test", gold),
]

for table_name, dataframe in test_layers:
    full_name = f"workspace.nordic_thesis.{table_name}"

    dataframe.write.format("delta").mode("overwrite").saveAsTable(full_name)

    row_count = spark.table(full_name).count()
    print(f"{table_name}: {row_count} rows")
