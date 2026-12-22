# Verification record

## Databricks results observed on 21 December 2026

- In Databricks Free Edition, the full notebook created Bronze, Silver and Gold Delta tables under `workspace.nordic_thesis`. SQL counts were 140,352 Bronze source rows, 70,176 Silver city-hour rows and 2,924 Gold city-day rows.
- A Gold coverage query showed 731 days and 17,544 matched hours for each of the four cities. The notebook's comparison with the local reference and daily-key uniqueness checks passed.
- Gold was recalculated from the same input archive and compared both ways with the saved Gold table: both difference counts were zero.
- The in-session Bronze, Silver and Gold DataFrames were each written twice using overwrite to separate `_rerun_test` tables. After the second write their row counts remained 140,352, 70,176 and 2,924. The Gold test table had 2,924 distinct city/date keys. This verifies repeated test-table writes using the same DataFrames, not a fully automated end-to-end rerun or behavior for changed input.
- A complete Gold CSV was imported into a local SQLite snapshot, and dashboard screenshots showed `databricks-export` provenance and city/date filters. The dashboard reads this snapshot, not Databricks live.

## Full test-notebook rerun on 22 December 2026

- The separate `02_databricks_rerun_test` notebook ran twice from the same uploaded input archive. Both runs reported 140,352 Bronze, 70,176 Silver and 2,924 Gold rows. Each run checked Gold city/date uniqueness and equality of the newly saved Gold test table with the current calculation.
- The notebook replaces only the three `_rerun_test` tables. This is a repeatable full calculation and test-table write for the same archive; it is not a tested refresh of the `_full` tables, a new fetch of the APIs or a test of changed input. The table writes are separate operations.

## Earlier reference-implementation checks

- A separate reference implementation fetched 192 monthly source responses and produced the same full-scope row counts. A local PySpark comparison against its Python reference passed within a numeric tolerance of `1e-9`; its optional Spark fixture test was also run separately and passed. These were reference checks, not the student's own experiment log.
- Test fixtures cover invalid values, missing hours, duplicates, malformed inputs, API behavior and CSV import validation. These fixtures do not imply those defects occurred in the imported full snapshot.

## Local checks

- On 21 December 2026 the project test suite reported 27 passed, one skipped and one warning. The skipped optional Spark test is not counted as passed in that run. The warning concerns the Starlette test client.
- On 22 December 2026, a separate local clone of the committed project was checked using the existing project Python environment: the Gold CSV imported with 2,924 daily records, `/daily` and `/quality` returned HTTP 200 for a Stockholm January selection, and the tests again reported 27 passed and one skipped. This did not test a fresh dependency installation or a clean machine.

## Limitations and remaining work

- The `_full` table creation cell uses error mode and stops when the tables already exist. The three writes are separate operations and a partial failure may leave inconsistent versions. A safe end-to-end refresh with changed input remains to be designed and verified.
- The source values are modelled grid data; the checks do not prove their scientific accuracy or establish causation. No Azure integration, scheduled cloud job or public deployment has been demonstrated.
- Complete the report with actual screenshots, project decisions and personal reflection. Follow course rules for attribution of assistance.
