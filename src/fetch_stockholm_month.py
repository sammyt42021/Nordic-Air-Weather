import json
from pathlib import Path

import requests


# Settings shared by both API requests
START_DATE = "2024-01-01"
END_DATE = "2024-01-31"

COMMON_PARAMETERS = {
    "latitude": 59.3293,
    "longitude": 18.0686,
    "start_date": START_DATE,
    "end_date": END_DATE,
    "timezone": "UTC",
}

# Each source has its own endpoint and measurements
SOURCES = {
    "weather": {
        "url": "https://archive-api.open-meteo.com/v1/archive",
        "parameters": {
            "hourly": "temperature_2m,precipitation,wind_speed_10m",
            "models": "era5",
            "wind_speed_unit": "ms",
        },
        "file_name": "stockholm_weather_2024-01-01_to_2024-01-31.json",
    },
    "air_quality": {
        "url": "https://air-quality-api.open-meteo.com/v1/air-quality",
        "parameters": {
            "hourly": "pm2_5,nitrogen_dioxide",
            "domains": "cams_europe",
        },
        "file_name": "stockholm_air_quality_2024-01-01_to_2024-01-31.json",
    },
}


def fetch_source(source_name, source):
    """Fetch and save one source for the selected month."""

    # Combine the shared settings with this source's settings.
    parameters = {**COMMON_PARAMETERS, **source["parameters"]}

    response = requests.get(
        source["url"],
        params=parameters,
        timeout=90,
    )
    response.raise_for_status()
    data = response.json()

    # Check that the response contains hourly timestamps.
    timestamps = data.get("hourly", {}).get("time")

    if not isinstance(timestamps, list) or not timestamps:
        raise ValueError(f"{source_name}: no hourly timestamps returned.")

    if data.get("utc_offset_seconds") != 0:
        raise ValueError(f"{source_name}: response is not in UTC.")

    output_folder = Path("data/raw")
    output_folder.mkdir(parents=True, exist_ok=True)
    output_file = output_folder / source["file_name"]

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False)

    print(f"{source_name}: saved {len(timestamps)} hours to {output_file}")


def main():
    for source_name, source in SOURCES.items():
        fetch_source(source_name, source)


if __name__ == "__main__":
    main()