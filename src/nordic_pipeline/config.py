"""Explicit data contract. All timestamps and daily buckets are UTC."""
from datetime import date
from pathlib import Path
import os

CITIES = {
    'stockholm': (59.3293, 18.0686),
    'oslo': (59.9139, 10.7522),
    'copenhagen': (55.6761, 12.5683),
    'helsinki': (60.1699, 24.9384),
}
# Wide plausibility limits for this prototype, not regulatory thresholds.
BOUNDS = {'temperature_2m': (-90, 60), 'precipitation': (0, 500),
          'wind_speed_10m': (0, 120), 'pm2_5': (0, 2000), 'nitrogen_dioxide': (0, 3000)}
VARIABLES = {'weather': ('temperature_2m', 'precipitation', 'wind_speed_10m'),
             'air': ('pm2_5', 'nitrogen_dioxide')}
UNITS = {'temperature_2m': '°C', 'precipitation': 'mm', 'wind_speed_10m': 'm/s',
         'pm2_5': 'μg/m³', 'nitrogen_dioxide': 'μg/m³'}
ENDPOINTS = {'weather': 'https://archive-api.open-meteo.com/v1/archive',
             'air': 'https://air-quality-api.open-meteo.com/v1/air-quality'}
FIRST_DAY, LAST_DAY = date(2024, 1, 1), date(2025, 12, 31)

def data_dir():
    return Path(os.environ.get('NORDIC_DATA_DIR', 'data')).resolve()

def database_path():
    return data_dir() / 'gold.sqlite'

def validate_range(start, end):
    if not FIRST_DAY <= start <= end <= LAST_DAY:
        raise ValueError('Use an ordered date range within 2024-01-01 and 2025-12-31.')
