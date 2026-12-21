"""Deterministic local reference transformation used to verify the Spark version."""
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
import json
import math
from .config import BOUNDS, CITIES, VARIABLES, validate_range
from .ingest import validate_payload


def clean_value(value, name):
    if value is None:
        return None, 0
    if isinstance(value, bool) or not isinstance(value, (float, int)):
        return None, 1
    low, high = BOUNDS[name]
    if not math.isfinite(value) or not low <= value <= high:
        return None, 1
    return float(value), 0


def bronze_records(raw_dir):
    """Keep every source record, including duplicates; add declared coverage."""
    records, coverage = [], set()
    files = sorted(Path(raw_dir).glob('*/*/*.json'))
    if not files:
        raise ValueError('No raw files found. Run the fetch command first.')
    for path in files:
        item = json.loads(path.read_text())
        city, source = item['city'], item['source']
        if city not in CITIES or source not in VARIABLES:
            raise ValueError(f'Unknown city or source in {path}')
        start, end = date.fromisoformat(item['start_date']), date.fromisoformat(item['end_date'])
        validate_range(start, end)
        payload = item['payload']
        validate_payload(payload, source)
        day = start
        while day <= end:
            for hour in range(24):
                coverage.add((city, f'{day}T{hour:02}:00:00'))
            day += timedelta(days=1)
        for i, raw_time in enumerate(payload['hourly']['time']):
            stamp = datetime.fromisoformat(raw_time)
            if stamp.tzinfo is not None or stamp.minute or stamp.second or stamp.microsecond:
                raise ValueError(f'Expected naive, whole-hour UTC source time: {raw_time}')
            if not start <= stamp.date() <= end:
                raise ValueError('Source timestamp is outside requested coverage.')
            values = {name: payload['hourly'][name][i] for name in VARIABLES[source]}
            records.append(dict(city=city, timestamp=stamp.isoformat(), source=source,
                                retrieved_at=item['retrieved_at'], source_file=str(path), row_index=i,
                                **values))
    return records, sorted(coverage)


def silver_records(records, coverage):
    """Choose latest retrieval, then source file/index, for duplicate source keys."""
    grouped = defaultdict(list)
    for row in records:
        grouped[(row['city'], row['timestamp'], row['source'])].append(row)
    cleaned = []
    for city, stamp in coverage:
        row = dict(city=city, timestamp=stamp, date=stamp[:10], invalid_values=0, duplicate_rows_removed=0)
        for source, variables in VARIABLES.items():
            candidates = grouped.get((city, stamp, source), [])
            row[f'{source}_present'] = int(bool(candidates))
            row['duplicate_rows_removed'] += max(0,len(candidates)-1)
            latest = max(candidates, key=lambda r:(r['retrieved_at'],r['source_file'],r['row_index'])) if candidates else {}
            for name in variables:
                value, invalid = clean_value(latest.get(name), name)
                row[name] = value
                row['invalid_values'] += invalid
        cleaned.append(row)
    return cleaned


def daily_records(silver):
    groups = defaultdict(list)
    for row in silver:
        groups[(row['city'],row['date'])].append(row)
    results = []
    for (city, day), rows in sorted(groups.items()):
        result = dict(city=city,date=day,expected_hours=len(rows),
                      weather_hours=sum(r['weather_present'] for r in rows),
                      air_hours=sum(r['air_present'] for r in rows),
                      matched_hours=sum(r['weather_present']*r['air_present'] for r in rows),
                      invalid_values=sum(r['invalid_values'] for r in rows),
                      duplicate_rows_removed=sum(r['duplicate_rows_removed'] for r in rows))
        for name in BOUNDS:
            values = [r[name] for r in rows if r[name] is not None]
            result[f'{name}_valid_hours'] = len(values)
            average_name = {'temperature_2m':'temperature_mean_c','wind_speed_10m':'wind_mean_ms',
                            'pm2_5':'pm25_mean_ugm3','nitrogen_dioxide':'no2_mean_ugm3'}.get(name)
            if average_name:
                result[average_name] = sum(values)/len(values) if values else None
            else:
                # A partial precipitation total is misleading: require a full UTC day.
                result['precipitation_total_mm'] = sum(values) if len(values)==24 else None
        results.append(result)
    return results
