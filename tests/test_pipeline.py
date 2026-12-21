from copy import deepcopy
from datetime import date
import json
import sqlite3
import pytest
from fastapi.testclient import TestClient
from nordic_pipeline.config import VARIABLES, UNITS
from nordic_pipeline.ingest import months, validate_payload
from nordic_pipeline.transform import clean_value, bronze_records, silver_records, daily_records
from nordic_pipeline.cli import build, import_gold
from nordic_pipeline.api import app
from nordic_pipeline.storage import COLUMNS


def fixture_raw(root, source, drop_hour=None):
    hours=[h for h in range(24) if h!=drop_hour]
    hourly={'time':[f'2024-01-01T{h:02}:00' for h in hours]}
    for name in VARIABLES[source]:
        hourly[name]=[2.0 for _ in hours]
    payload=dict(utc_offset_seconds=0,hourly_units={k:UNITS[k] for k in VARIABLES[source]},hourly=hourly)
    obj=dict(city='stockholm',source=source,start_date='2024-01-01',end_date='2024-01-01',retrieved_at='2026-11-16T10:00:00+00:00',payload=payload)
    path=root/'raw'/'stockholm'/source/'sample.json'
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(obj))
    return path,obj

@pytest.fixture
def raw(tmp_path):
    fixture_raw(tmp_path,'weather')
    fixture_raw(tmp_path,'air')
    return tmp_path

@pytest.mark.parametrize('value,expected',[(None,(None,0)),('2',(None,1)),(True,(None,1)),(float('nan'),(None,1)),(float('inf'),(None,1)),(-100,(None,1)),(5,(5.0,0))])
def test_validation(value,expected):
    assert clean_value(value,'temperature_2m')==expected


def test_leap_year_batches():
    assert list(months(date(2024,2,15),date(2024,3,2)))==[(date(2024,2,15),date(2024,2,29)),(date(2024,3,1),date(2024,3,2))]


def test_invalid_date_order():
    with pytest.raises(ValueError):list(months(date(2025,1,1),date(2024,1,1)))


def test_daily_known_values(raw):
    records,coverage=bronze_records(raw/'raw')
    result=daily_records(silver_records(records,coverage))[0]
    assert result['expected_hours']==24
    assert result['temperature_mean_c']==2
    assert result['pm25_mean_ugm3']==2
    assert result['precipitation_total_mm']==48
    assert result['matched_hours']==24


def test_missing_hour_retained_in_calendar(raw):
    fixture_raw(raw,'air',drop_hour=3)
    records,coverage=bronze_records(raw/'raw')
    result=daily_records(silver_records(records,coverage))[0]
    assert result['expected_hours']==24
    assert result['air_hours']==23
    assert result['pm2_5_valid_hours']==23
    assert result['weather_hours']==24


def test_null_invalid_and_partial_rain(raw):
    path,obj=fixture_raw(raw,'weather')
    obj['payload']['hourly']['temperature_2m'][0]=None
    obj['payload']['hourly']['temperature_2m'][1]=200
    obj['payload']['hourly']['precipitation'][0]=None
    path.write_text(json.dumps(obj))
    records,coverage=bronze_records(raw/'raw')
    result=daily_records(silver_records(records,coverage))[0]
    assert result['temperature_2m_valid_hours']==22
    assert result['invalid_values']==1
    assert result['temperature_mean_c']==2
    assert result['precipitation_total_mm'] is None


def test_duplicate_latest_wins(raw):
    records,coverage=bronze_records(raw/'raw')
    another=deepcopy(next(r for r in records if r['source']=='weather'))
    another['temperature_2m']=26
    another['retrieved_at']='2026-11-17T10:00:00+00:00'
    result=daily_records(silver_records(records+[another],coverage))[0]
    assert result['duplicate_rows_removed']==1
    assert result['temperature_mean_c']==3


def test_no_silent_array_mismatch(raw):
    _,obj=fixture_raw(raw,'weather')
    obj['payload']['hourly']['temperature_2m'].pop()
    with pytest.raises(ValueError,match='length'):validate_payload(obj['payload'],'weather')


def test_units_checked(raw):
    _,obj=fixture_raw(raw,'weather')
    obj['payload']['hourly_units']['wind_speed_10m']='km/h'
    with pytest.raises(ValueError,match='unit'):validate_payload(obj['payload'],'weather')


def test_safe_reruns(raw):
    build(raw)
    with sqlite3.connect(raw/'gold.sqlite') as db: before=db.execute('SELECT * FROM daily').fetchall()
    build(raw)
    with sqlite3.connect(raw/'gold.sqlite') as db: after=db.execute('SELECT * FROM daily').fetchall()
    assert before==after
    assert len(after)==1

@pytest.fixture
def client(raw,monkeypatch):
    build(raw)
    monkeypatch.setenv('NORDIC_DATA_DIR',str(raw))
    return TestClient(app)


def test_daily_and_quality(client):
    params=dict(city='stockholm',start_date='2024-01-01',end_date='2024-01-02')
    r=client.get('/daily',params=params)
    assert r.status_code==200
    assert len(r.json()['data'])==1
    q=client.get('/quality',params=params).json()
    assert q['requested_days']==2 and q['unloaded_days']==1
    assert q['expected_hours_requested']==48
    assert q['matched_hours']==24 and q['missing_air_hours']==0

@pytest.mark.parametrize('params',[
    dict(city='invalid',start_date='2024-01-01',end_date='2024-01-02'),
    dict(city='stockholm',start_date='bad',end_date='2024-01-02'),
    dict(city='stockholm',start_date='2025-01-01',end_date='2024-01-02'),
    dict(city='stockholm',start_date='2023-01-01',end_date='2024-01-02'),
])
def test_bad_api_input(client,params):
    assert client.get('/daily',params=params).status_code==422


def test_empty_selection(client):
    params=dict(city='oslo',start_date='2024-01-01',end_date='2024-01-02')
    assert client.get('/daily',params=params).json()['data']==[]
    assert client.get('/quality',params=params).json()['unloaded_days']==2


def test_missing_database(monkeypatch,tmp_path):
    monkeypatch.setenv('NORDIC_DATA_DIR',str(tmp_path/'absent'))
    r=TestClient(app).get('/daily',params=dict(city='oslo',start_date='2024-01-01',end_date='2024-01-02'))
    assert r.status_code==503


def test_csv_import_roundtrip(raw):
    import csv
    build(raw)
    rows=[json.loads(line) for line in (raw/'gold/daily.jsonl').read_text().splitlines()]
    path=raw/'export.csv'
    with path.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=COLUMNS)
        writer.writeheader();writer.writerows(rows)
    result=import_gold(path,raw)
    assert result['daily_rows']==1
    with sqlite3.connect(raw/'gold.sqlite') as db:
        assert db.execute('SELECT temperature_mean_c FROM daily').fetchone()[0]==2
