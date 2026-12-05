import json
from pathlib import Path

import requests


def fetch_stockholm_air_quality():
    """Fetch one day of hourly air-quality data for Stockholm."""

    url = "https://air-quality-api.open-meteo.com/v1/air-quality"

    parameters = {
        "latitude": 59.3293,
        "longitude": 18.0686,
        "start_date": "2024-01-01",
        "end_date": "2024-01-01",
        "hourly": "pm2_5,nitrogen_dioxide",
        "timezone": "UTC",
        "domains": "cams_europe",
    }

    response = requests.get(url, params=parameters, timeout=30)
    response.raise_for_status()
    air_data = response.json()

    output_folder = Path("data/raw")
    output_folder.mkdir(parents=True, exist_ok=True)

    output_file = output_folder / "stockholm_air_quality_2024-01-01.json"

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(air_data, file, indent=2, ensure_ascii=False)

    timestamps = air_data["hourly"]["time"]
    pm25_values = air_data["hourly"]["pm2_5"]

    print(f"Saved data to: {output_file}")
    print(f"Number of hourly records: {len(timestamps)}")
    print(f"First time: {timestamps[0]}")
    print(f"First PM2.5 value: {pm25_values[0]} µg/m³")


if __name__ == "__main__":
    fetch_stockholm_air_quality()