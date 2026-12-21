"""Spark implementation of the same contract; imported only inside Databricks.

The raw sample is parsed in Python on the notebook driver, then Spark performs
cleaning, deduplication, joins and aggregation. This bounded thesis dataset fits
that ingestion strategy; it is not a general large-scale ingestion design.
"""
import json
from .config import BOUNDS, VARIABLES


def build_spark_frames(spark, records, coverage):
    from pyspark.sql import functions as F, Window
    from pyspark.sql.types import StructType, StructField, StringType, LongType
    fields=['city','timestamp','source','retrieved_at','source_file']
    schema=StructType([StructField(k,StringType(),False) for k in fields]+[StructField('row_index',LongType(),False)]+[StructField(k,StringType(),True) for k in BOUNDS])
    inputs=[]
    for r in records:
        inputs.append(tuple(r[k] for k in fields)+(r['row_index'],)+tuple(None if r.get(k) is None else json.dumps(r[k]) for k in BOUNDS))
    bronze=spark.createDataFrame(inputs,schema)
    key=['city','timestamp','source']
    rank=Window.partitionBy(*key).orderBy(F.col('retrieved_at').desc(),F.col('source_file').desc(),F.col('row_index').desc())
    counts=Window.partitionBy(*key)
    unique=(bronze.withColumn('duplicate_rows_removed',F.count('*').over(counts)-1)
            .withColumn('_rank',F.row_number().over(rank)).filter('_rank = 1').drop('_rank'))
    invalid=[]
    for name,(low,high) in BOUNDS.items():
        value=F.col(name).try_cast('double')
        valid=value.isNotNull() & ~F.isnan(value) & value.between(low,high)
        bad=F.when(F.col(name).isNotNull() & ~valid,1).otherwise(0)
        unique=unique.withColumn(f'_invalid_{name}',bad).withColumn(name,F.when(valid,value))
        invalid.append(F.col(f'_invalid_{name}'))
    unique=unique.withColumn('invalid_values',sum(invalid))
    calendar=spark.createDataFrame(coverage,'city string, timestamp string')
    silver=calendar
    for source,names in VARIABLES.items():
        part=unique.filter(F.col('source')==source).select('city','timestamp',*names,
            F.lit(1).alias(f'{source}_present'),F.col('invalid_values').alias(f'_{source}_invalid'),
            F.col('duplicate_rows_removed').alias(f'_{source}_duplicates'))
        silver=silver.join(part,['city','timestamp'],'left')
    silver=(silver.fillna(0,subset=['weather_present','air_present','_weather_invalid','_air_invalid','_weather_duplicates','_air_duplicates'])
            .withColumn('date',F.substring('timestamp',1,10))
            .withColumn('invalid_values',F.col('_weather_invalid')+F.col('_air_invalid'))
            .withColumn('duplicate_rows_removed',F.col('_weather_duplicates')+F.col('_air_duplicates'))
            .drop('_weather_invalid','_air_invalid','_weather_duplicates','_air_duplicates'))
    expressions=[F.count('*').alias('expected_hours'),F.sum('weather_present').alias('weather_hours'),
                 F.sum('air_present').alias('air_hours'),
                 F.sum(F.col('weather_present')*F.col('air_present')).alias('matched_hours'),
                 F.sum('invalid_values').alias('invalid_values'),F.sum('duplicate_rows_removed').alias('duplicate_rows_removed')]
    expressions += [F.count(k).alias(f'{k}_valid_hours') for k in BOUNDS]
    expressions += [F.avg('temperature_2m').alias('temperature_mean_c'),F.avg('wind_speed_10m').alias('wind_mean_ms'),
                    F.avg('pm2_5').alias('pm25_mean_ugm3'),F.avg('nitrogen_dioxide').alias('no2_mean_ugm3'),
                    F.when(F.count('precipitation')==24,F.sum('precipitation')).alias('precipitation_total_mm')]
    gold=silver.groupBy('city','date').agg(*expressions)
    return bronze,silver,gold
