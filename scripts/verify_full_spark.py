"""Optional full local Spark parity check. Does not test Databricks or Delta writes."""
import json
import math
from pyspark.sql import SparkSession
from nordic_pipeline.config import data_dir
from nordic_pipeline.transform import bronze_records, silver_records, daily_records
from nordic_pipeline.spark_transform import build_spark_frames
from nordic_pipeline.storage import COLUMNS

root=data_dir()
records,coverage=bronze_records(root/'raw')
expected={(r['city'],r['date']):r for r in daily_records(silver_records(records,coverage))}
spark=(SparkSession.builder.master('local[2]').appName('Nordic full verification')
       .config('spark.sql.shuffle.partitions','8').getOrCreate())
try:
    bronze,silver,gold=build_spark_frames(spark,records,coverage)
    actual_rows=gold.collect()
    actual={(r['city'],r['date']):r.asDict() for r in actual_rows}
    assert len(actual_rows)==len(actual)==len(expected)
    assert actual.keys()==expected.keys()
    for key,row in expected.items():
        for column in COLUMNS:
            a,b=actual[key][column],row[column]
            assert (a is not None and math.isclose(a,b,rel_tol=1e-9,abs_tol=1e-9)) if isinstance(b,float) else a==b,(key,column,a,b)
    result={'scope':'local Spark; no Databricks/Delta execution','raw_rows':len(records),'hourly_rows':silver.count(),'daily_rows':len(actual),'all_daily_values_match':True}
    (root/'spark-verification.json').write_text(json.dumps(result,indent=2))
    print(json.dumps(result,indent=2))
finally:
    spark.stop()
