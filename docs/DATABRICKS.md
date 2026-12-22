# Run the cloud part

The full notebook was run on Databricks Free Edition and created separate `_full` Delta tables on 21 December 2026. Databricks displayed a restriction on automated console control, so these UI steps are manual. No password or access token is needed for this upload/export route.

## 1. Create the project's storage

In a Databricks notebook, run this SQL cell. First confirm `workspace` is a catalog you can write to. If your writable catalog has another name, substitute it consistently here and in the pipeline's configuration.

```sql
%sql
CREATE SCHEMA IF NOT EXISTS workspace.nordic_thesis;
CREATE VOLUME IF NOT EXISTS workspace.nordic_thesis.input;
```

If permission is denied, stop and record the actual error; do not assume another catalog is writable. This creates a dedicated project schema and managed Volume. It does not modify the course repositories or their tables.

## 2. Upload the input archive

The prepared local file is `data/databricks-input.zip`. Rebuild it after changing source code or raw files:

```bash
cd <project-directory>
.venv/bin/python scripts/package_databricks.py
```

In **Catalog**, navigate to **workspace → nordic_thesis → input** and upload the ZIP as a file. Do not upload it as a table. Copy its Volume path; the expected path is:

```text
/Volumes/workspace/nordic_thesis/input/databricks-input.zip
```

The archive contains the public cached responses and Python source, without `.venv`, credentials or personal documents. It does not require publishing code to GitHub.

## 3. Import and run the notebook

From a project folder in **Workspace**, choose **Import**, select the local file `notebooks/01_databricks_pipeline.py`, and open the imported notebook. Select serverless compute.

In its first code cell, verify `CATALOG` and `INPUT_ZIP`. Run cells in order. The notebook unpacks the archive into temporary driver storage, imports the source, validates raw data, builds the three Spark DataFrames, compares daily values to the local reference, and writes three Delta tables:

- `workspace.nordic_thesis.bronze_hourly_full`
- `workspace.nordic_thesis.silver_hourly_full`
- `workspace.nordic_thesis.gold_daily_full`

**The write cell uses error mode and stops if a table already exists; it does not overwrite existing tables.** The notebook may have created earlier tables if a later write fails, so check the catalog before retrying. For the full dataset, expect 140,352 Bronze source rows, 70,176 Silver city/hour rows and 2,924 Gold city/day rows. A sample archive will produce smaller counts. If any assertion or write fails, preserve the error and fix it before claiming cloud success. Source changes require rebuilding/uploading the ZIP and a fresh notebook Python session to avoid cached module imports.

## Repeatable test run

Import `notebooks/02_databricks_rerun_test.py` as a separate notebook. It uses the same input archive and writes only the three `_rerun_test` tables, replacing their existing contents; it does not change the `_full` tables. Run it twice in a fresh session and record counts, Gold key uniqueness, and its saved-versus-calculated Gold comparison. For the full input the expected counts are 140,352, 70,176 and 2,924. On 22 December 2026, two manual runs using the same uploaded input archive passed the count, Gold uniqueness and saved-versus-calculated Gold checks. A new fetch or changed input was not tested.

Each table is written independently, so interruption can leave a mixture of runs. This test does not implement an atomic refresh of `_full` tables, automatic scheduling, or incremental processing. Rebuild and upload the input archive before testing changed source data; check the results before using them.

## 4. Inspect with SQL

```sql
%sql
SELECT city, COUNT(*) AS days,
       SUM(expected_hours) AS expected_hours,
       SUM(matched_hours) AS matched_hours,
       SUM(invalid_values) AS invalid_values
FROM workspace.nordic_thesis.gold_daily_full
GROUP BY city
ORDER BY city;
```

The full snapshot should show 731 days and 17,544 expected hours per city. A second write run will stop because these tables already exist. Rerun safety and incremental ingestion still need a separately designed and tested update strategy.

## 5. Serve the cloud result locally

The last notebook cell displays Gold columns in the CSV contract's order. Download its **complete result** as CSV, verifying that it contains all 2,924 data rows for the full scope, then run:

```bash
cd <project-directory>
.venv/bin/nordic import-gold ~/Downloads/your-gold-export.csv
```

Start the API and dashboard in separate terminals using the commands in the repository README. If the dashboard is already running, allow its 30-second cache to expire and reload. Its processing-details section should now say `databricks-export`. Import replaces the serving snapshot; `nordic build` would replace it again with `local-reference`. The API uses a snapshot, not a live cloud query.

Keep screenshots of the notebook checks, Delta tables, SQL counts, test-table rerun and dashboard provenance as evidence. See `docs/VERIFICATION.md` for the checks observed and their limitations.

Official references: [notebook import](https://docs.databricks.com/aws/en/notebooks/notebook-export-import) and [files in Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/volume-files).
