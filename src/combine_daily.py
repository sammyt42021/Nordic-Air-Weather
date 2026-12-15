import json
from pathlib import Path


def load_json(file_path):
    """Read a JSON file and return its contents as Python data."""
    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def main():
    raw_folder = Path("data/raw")

    weather_path = raw_folder / "stockholm_weather_2024-01-01.json"
    air_path = raw_folder / "stockholm_air_quality_2024-01-01.json"

    weather_data = load_json(weather_path)
    air_data = load_json(air_path)

    weather_hourly = weather_data["hourly"]
    air_hourly = air_data["hourly"]

    weather_times = weather_hourly["time"]
    air_times = air_hourly["time"]

    if weather_data["utc_offset_seconds"] != 0:
        raise ValueError("Weather timestamps must be in UTC.")

    if air_data["utc_offset_seconds"] != 0:
        raise ValueError("Air-quality timestamps must be in UTC.")

    if weather_times != air_times:
        raise ValueError("Weather and air-quality timestamps do not match.")

    variables = {
        "temperature": weather_hourly["temperature_2m"],
        "precipitation": weather_hourly["precipitation"],
        "wind_speed": weather_hourly["wind_speed_10m"],
        "pm2_5": air_hourly["pm2_5"],
        "nitrogen_dioxide": air_hourly["nitrogen_dioxide"],
    }

    for name, values in variables.items():
        if len(values) != len(weather_times):
            raise ValueError(f"{name} has a different number of values.")

    print(f"Matching hourly timestamps: {len(weather_times)}")
    print()

    for index in range(min(5, len(weather_times))):
        print(
            weather_times[index],
            "| Temperature:", variables["temperature"][index], "°C",
            "| PM2.5:", variables["pm2_5"][index], "µg/m³",
        )

    # Remove missing values before calculating the averages.
    temperature_values = [
        value for value in variables["temperature"] if value is not None
    ]
    pm25_values = [
        value for value in variables["pm2_5"] if value is not None
    ]
    precipitation_values = [
        value for value in variables["precipitation"] if value is not None
    ]

    daily_summary = {
        "city": "stockholm",
        "date": "2024-01-01",
        "expected_hours": 24,
        "temperature_valid_hours": len(temperature_values),
        "pm2_5_valid_hours": len(pm25_values),
        "temperature_mean_c": (
            sum(temperature_values) / len(temperature_values)
            if temperature_values
            else None
        ),
        "pm2_5_mean_ugm3": (
            sum(pm25_values) / len(pm25_values)
            if pm25_values
            else None
        ),
        "precipitation_total_mm": (
            sum(precipitation_values)
            if len(precipitation_values) == 24
            else None
        ),
    }

    print("\nDaily summary:")
    print(json.dumps(daily_summary, indent=2))


if __name__ == "__main__":
    main()