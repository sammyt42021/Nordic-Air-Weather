# Nordic Air Quality and Weather

A data engineering prototype for exploring weather and air quality in Stockholm, Oslo, Copenhagen and Helsinki during 2024–2025. Open-Meteo data is processed as hourly observations and daily UTC summaries. The local dashboard requests results from a FastAPI service.

## Data flow

```text
Open-Meteo APIs → Python fetch → JSON → Databricks Volume
→ PySpark → Bronze / Silver / Gold Delta tables → CSV export
→ local SQLite snapshot → FastAPI → Streamlit
```

Weather uses ERA5 reanalysis; air quality uses CAMS Europe. Both are modelled grid values, not direct roadside measurements. This project does not establish a causal relationship between weather and pollution.

## Requirements and local setup

Python 3.12 is recommended. From the project folder:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock.txt
.venv/bin/python -m pip install --no-deps -e .
```

Raw API responses and the generated SQLite database are not included. The project includes `data/gold_databricks_complete.csv`, an exported Gold snapshot from the Databricks processing step. Import it:

```bash
.venv/bin/nordic import-gold data/gold_databricks_complete.csv
```

This validates the CSV and creates `data/gold.sqlite`; it replaces any existing local Gold snapshot. It requires the complete Gold export with all columns, not a rounded or partial display query.

In one terminal:

```bash
.venv/bin/python -m uvicorn nordic_pipeline.api:app --host 127.0.0.1 --port 8000
```

In another:

```bash
.venv/bin/python -m streamlit run src/nordic_pipeline/dashboard.py --server.address 127.0.0.1 --server.port 8501
```

Open http://127.0.0.1:8000/docs and http://127.0.0.1:8501. The dashboard reads the API, which reads a local SQLite snapshot; it is not a live Databricks connection. The app displays snapshot provenance in its processing details. To test: `.venv/bin/python -m pytest -q`.

## Fetch and process

To obtain the full 2024–2025 source data, the CLI fetches monthly batches, reuses cached files and may take some time:

```bash
.venv/bin/nordic fetch --cities stockholm oslo copenhagen helsinki --start 2024-01-01 --end 2025-12-31
.venv/bin/python scripts/package_databricks.py
```

Upload `data/databricks-input.zip` to the configured Databricks volume and import `notebooks/01_databricks_pipeline.py`. Read [Databricks instructions](docs/DATABRICKS.md) before executing. The notebook uses new `_full` table names and stops if they already exist; it does not support automated repeated writes as currently configured. Export the entire Gold result, not a partial preview. The earlier one-day and monthly learning scripts remain under `src/`.

Alternatively `.venv/bin/nordic build` creates a locally processed snapshot labelled `local-reference`, replacing the existing local snapshot. Do not describe that snapshot as a Databricks export.

## Verification and limitations

On 21 December 2026 the full Databricks Gold table returned 731 days and 17,544 matched hours for each city; Spark/reference and key uniqueness checks also passed. The exported snapshot contained 2,924 rows and was imported locally. Checks establish pipeline consistency and coverage, not scientific accuracy. The three table writes are not transactional as a group, and repeat execution stops if a table already exists. The app is a local prototype without public hosting or scheduled ingestion.

Further details: [data contract](docs/DATA_CONTRACT.md), [replication guide](docs/REPLICATE.md), [verification record](docs/VERIFICATION.md).

Sources: [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api). Credit Open-Meteo and CAMS for air-quality data.
