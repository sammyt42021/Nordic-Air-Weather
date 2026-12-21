"""Atomic local Gold snapshot. Never expose raw source SQL to the API."""
from pathlib import Path
import json
import sqlite3
import os
import tempfile
from .config import BOUNDS

COLUMNS = ['city','date','expected_hours','weather_hours','air_hours','matched_hours',
           'invalid_values','duplicate_rows_removed'] + [f'{k}_valid_hours' for k in BOUNDS] + [
           'temperature_mean_c','wind_mean_ms','pm25_mean_ugm3','no2_mean_ugm3','precipitation_total_mm']
INTEGER_COLUMNS = COLUMNS[2:13]


def save_gold(rows, path, provenance):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix='.gold-', suffix='.sqlite', dir=path.parent)
    os.close(fd)
    try:
        with sqlite3.connect(temporary) as db:
            definitions = ','.join(f'{c} '+('TEXT' if c in ('city','date') else 'INTEGER' if c in INTEGER_COLUMNS else 'REAL') for c in COLUMNS)
            db.execute(f'CREATE TABLE daily ({definitions}, PRIMARY KEY(city,date))')
            db.executemany(f"INSERT INTO daily VALUES ({','.join('?' for _ in COLUMNS)})",[[r[c] for c in COLUMNS] for r in rows])
            db.execute('CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
            db.execute('INSERT INTO metadata VALUES (?,?)',('provenance',json.dumps(provenance)))
            db.commit()
        os.replace(temporary,path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def read_daily(path, city, start, end):
    if not Path(path).is_file():
        raise FileNotFoundError('Gold snapshot is missing. Run nordic build or import-gold.')
    with sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True) as db:
        db.row_factory = sqlite3.Row
        rows = [dict(r) for r in db.execute('SELECT * FROM daily WHERE city=? AND date BETWEEN ? AND ? ORDER BY date',(city,start,end))]
        provenance = json.loads(db.execute("SELECT value FROM metadata WHERE key='provenance'").fetchone()[0])
    return rows, provenance
