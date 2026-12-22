# Databricks notebook source
# MAGIC %md
# MAGIC # Nordic weather and air quality — Bronze, Silver, Gold
# MAGIC Import this notebook, then upload `data/databricks-input.zip` to a
# MAGIC Unity Catalog Volume. See docs/DATABRICKS.md first.
# MAGIC This notebook writes only to a dedicated `nordic_thesis` schema.
# MAGIC Rerun exercise: writes only the three *_rerun_test tables using full-snapshot overwrite.
# MAGIC Existing *_full tables remain unchanged; writes are separate, not one transaction.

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
# Replace ONLY the explicitly named test tables with this complete snapshot.
# Each write is separate: a failure can leave tables from different runs.
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {CATALOG}.nordic_thesis')
test_layers = [
    ('bronze_hourly_rerun_test', bronze),
    ('silver_hourly_rerun_test', silver),
    ('gold_daily_rerun_test', gold),
]
for name, frame in test_layers:
    full_name = f'{CATALOG}.nordic_thesis.{name}'
    expected_rows = frame.count()
    frame.write.format('delta').mode('overwrite').saveAsTable(full_name)
    actual_rows = spark.table(full_name).count()
    if actual_rows != expected_rows:
        raise ValueError(f'{name}: expected {expected_rows} rows, found {actual_rows}')
    print(f'{name}: {actual_rows} rows')

saved_gold = spark.table(f'{CATALOG}.nordic_thesis.gold_daily_rerun_test')
if saved_gold.select('city', 'date').distinct().count() != saved_gold.count():
    raise ValueError('Gold test table contains duplicate city/date keys')
if gold.exceptAll(saved_gold).count() or saved_gold.exceptAll(gold).count():
    raise ValueError('Saved Gold test table differs from the current calculation')
print('Test-table counts, Gold unique keys and Gold contents verified.')

# COMMAND ----------
# MAGIC %md
# MAGIC ## Inspect the test Gold snapshot
# MAGIC This displays the test table. The dashboard snapshot is unchanged.

# COMMAND ----------
display(spark.table(f'{CATALOG}.nordic_thesis.gold_daily_rerun_test').select(*COLUMNS).orderBy('city','date'))
