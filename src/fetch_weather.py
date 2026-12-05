import json
from pathlib import Path
import requests


def fetch_stockholm_weather():
    """Fetch one day of hourly weather data for Stockholm."""

    url = "https://archive-api.open-meteo.com/v1/archive"

    parameters = {
        "latitude": 59.3293,
        "longitude": 18.0686,
        "start_date": "2024-01-01",
        "end_date": "2024-01-01",
        "hourly": "temperature_2m,precipitation,wind_speed_10m",
        "timezone": "UTC",
        "models": "era5",
        "wind_speed_unit": "ms",
    }

    response = requests.get(url, params=parameters, timeout=30)
    response.raise_for_status()

    weather_data = response.json()
    output_folder = Path("data/raw")
    output_folder.mkdir(parents=True, exist_ok=True)

    output_file = output_folder / "stockholm_weather_2024-01-01.json"

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(weather_data, file, indent=2, ensure_ascii=False)

    print(f"Saved data to: {output_file}")

    timestamps = weather_data["hourly"]["time"]
    temperatures = weather_data["hourly"]["temperature_2m"]

    print(f"Number of hourly records: {len(timestamps)}")
    print(f"First time: {timestamps[0]}")
    print(f"First temperature: {temperatures[0]} °C")


if __name__ == "__main__":
    fetch_stockholm_weather()