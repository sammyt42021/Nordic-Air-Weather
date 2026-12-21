"""Optional parity test: RUN_SPARK_TESTS=1; requires PySpark and Java."""
import os
import math
from copy import deepcopy
import pytest
from test_pipeline import fixture_raw
from nordic_pipeline.transform import bronze_records, silver_records, daily_records
from nordic_pipeline.spark_transform import build_spark_frames
from nordic_pipeline.storage import COLUMNS


@pytest.mark.skipif(os.environ.get('RUN_SPARK_TESTS') != '1', reason='Optional local Spark integration test')
def test_spark_matches_reference_with_missing_invalid_and_duplicate_rows(tmp_path):
    from pyspark.sql import SparkSession
    fixture_raw(tmp_path,'weather')
    fixture_raw(tmp_path,'air',drop_hour=3)
    records,coverage=bronze_records(tmp_path/'raw')
    weather=next(r for r in records if r['source']=='weather')
    weather['temperature_2m']='2'
    weather['precipitation']=None
    newer=deepcopy(next(r for r in records if r['source']=='air'))
    newer['pm2_5']=30
    newer['retrieved_at']='2026-11-17T00:00:00+00:00'
    records.append(newer)
    expected=daily_records(silver_records(records,coverage))[0]
    spark=(SparkSession.builder.master('local[2]').appName('Nordic parity test')
           .config('spark.sql.shuffle.partitions','2').getOrCreate())
    try:
        _,silver,gold=build_spark_frames(spark,records,coverage)
        assert silver.count()==24
        actual=gold.collect()[0].asDict()
        for column in COLUMNS:
            a,b=actual[column],expected[column]
            assert math.isclose(a,b,abs_tol=1e-9) if isinstance(b,float) else a==b, column
    finally:
        spark.stop()
