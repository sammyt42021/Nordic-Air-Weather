"""Two read endpoints, both using the same validated city/date filters."""
from datetime import date
from enum import Enum
from fastapi import FastAPI, Depends, HTTPException
from .config import BOUNDS, database_path, validate_range
from .storage import read_daily

class City(str, Enum):
    stockholm='stockholm'
    oslo='oslo'
    copenhagen='copenhagen'
    helsinki='helsinki'

app = FastAPI(title='Nordic Weather & Air Quality',version='0.1.0',
              description='Modelled hourly sources aggregated into UTC days. Not a health-advice service.')

def selection(city:City, start_date:date, end_date:date):
    try:
        validate_range(start_date,end_date)
    except ValueError as error:
        raise HTTPException(status_code=422,detail=str(error)) from error
    try:
        rows, provenance = read_daily(database_path(),city.value,str(start_date),str(end_date))
    except FileNotFoundError as error:
        raise HTTPException(status_code=503,detail=str(error)) from error
    return city.value, start_date, end_date, rows, provenance

@app.get('/daily')
def daily(selected=Depends(selection)):
    city,start,end,rows,provenance = selected
    return dict(city=city,start_date=str(start),end_date=str(end),timezone='UTC',
                data=rows,provenance=provenance)

@app.get('/quality')
def quality(selected=Depends(selection)):
    city,start,end,rows,provenance = selected
    days = (end-start).days+1
    expected_loaded = sum(r['expected_hours'] for r in rows)
    return dict(city=city,start_date=str(start),end_date=str(end),timezone='UTC',
                requested_days=days,available_days=len(rows),unloaded_days=days-len(rows),
                expected_hours_requested=days*24,expected_hours_in_loaded_days=expected_loaded,
                missing_weather_hours=sum(r['expected_hours']-r['weather_hours'] for r in rows),
                missing_air_hours=sum(r['expected_hours']-r['air_hours'] for r in rows),
                matched_hours=sum(r['matched_hours'] for r in rows),
                invalid_values=sum(r['invalid_values'] for r in rows),
                duplicate_rows_removed=sum(r['duplicate_rows_removed'] for r in rows),
                missing_or_invalid_values={name:expected_loaded-sum(r[f'{name}_valid_hours'] for r in rows) for name in BOUNDS},
                provenance=provenance)
