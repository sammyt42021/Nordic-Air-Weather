"""Fetch monthly public API batches; retain raw values and provenance."""
from calendar import monthrange
from datetime import date, datetime, timezone
from pathlib import Path
import hashlib
import json
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from .config import CITIES, VARIABLES, ENDPOINTS, UNITS, validate_range


def months(start, end):
    validate_range(start, end)
    cursor = start.replace(day=1)
    while cursor <= end:
        last = date(cursor.year, cursor.month, monthrange(cursor.year, cursor.month)[1])
        yield max(start, cursor), min(end, last)
        cursor = date(cursor.year + (cursor.month == 12), cursor.month % 12 + 1, 1)


def session():
    client = requests.Session()
    retry = Retry(total=4, backoff_factor=1, status_forcelist=[429,500,502,503,504], allowed_methods=['GET'])
    client.mount('https://', HTTPAdapter(max_retries=retry))
    client.headers['User-Agent'] = 'NordicThesisReference/0.1 (educational non-commercial project)'
    return client


def validate_payload(payload, source):
    if payload.get('error'):
        raise ValueError(f"Source rejected request: {payload.get('reason')}")
    if payload.get('utc_offset_seconds') != 0:
        raise ValueError('Source response must use UTC.')
    hourly = payload.get('hourly', {})
    times = hourly.get('time')
    if not isinstance(times, list) or not times:
        raise ValueError('Source returned no hourly timestamps.')
    for name in VARIABLES[source]:
        if not isinstance(hourly.get(name), list) or len(hourly[name]) != len(times):
            raise ValueError(f'Hourly array length mismatch: {name}')
        if payload.get('hourly_units', {}).get(name) != UNITS[name]:
            raise ValueError(f'Unexpected unit for {name}')


def ingest(root, cities, start, end, refresh=False):
    validate_range(start, end)
    files = []
    with session() as client:
        for city in cities:
            lat, lon = CITIES[city]
            for first, last in months(start, end):
                for source in VARIABLES:
                    target = Path(root) / 'raw' / city / source / f'{first}_{last}.json'
                    if target.exists() and not refresh:
                        existing = json.loads(target.read_text())
                        validate_payload(existing['payload'], source)
                        files.append(target)
                        continue
                    params = dict(latitude=lat, longitude=lon, start_date=str(first), end_date=str(last),
                                  timezone='UTC', hourly=','.join(VARIABLES[source]))
                    params.update({'models':'era5','wind_speed_unit':'ms'} if source=='weather' else {'domains':'cams_europe'})
                    response = client.get(ENDPOINTS[source], params=params, timeout=(10,90))
                    response.raise_for_status()
                    payload = response.json()
                    validate_payload(payload, source)
                    envelope = {'schema_version':1, 'city':city, 'source':source,
                                'start_date':str(first), 'end_date':str(last),
                                'retrieved_at':datetime.now(timezone.utc).isoformat(),
                                'request_url':response.url, 'request_parameters':params,
                                'response_sha256':hashlib.sha256(response.content).hexdigest(),
                                'payload':payload}
                    target.parent.mkdir(parents=True, exist_ok=True)
                    temporary = target.with_suffix('.tmp')
                    temporary.write_text(json.dumps(envelope, ensure_ascii=False))
                    temporary.replace(target)
                    files.append(target)
                    print(f'Fetched {city} {source}: {first} to {last}', flush=True)
    return files
