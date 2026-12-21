# Verification record — 16 November 2026

This records checks performed on the reference implementation, not the student's own experiment log.

## Verified locally

- Downloaded 192 monthly responses from both APIs for four cities, January 2024–December 2025. Raw envelopes retain parameters, retrieval times and response hashes.
- Local transformation produced 140,352 source rows, 70,176 hourly city rows and 2,924 daily city rows: 731 days and 17,544 hours per city.
- Full local PySpark 4.0.3 transformation matched every Gold field from the independent Python reference within numeric tolerance `1e-9`. It also produced the expected hourly count. Evidence: `data/spark-verification.json`.
- The standard test suite passes 27 cases, with one optional Spark test skipped by default. The optional Spark test was run separately and passed; it includes invalid values, a missing source hour and a duplicate with a later retrieval time.
- Tests cover known daily calculations, partial precipitation, leap-year batching, wrong units, malformed arrays, safe reruns, API filters/status codes and rejected CSV imports preserving the existing snapshot.
- Chrome check: both charts and the table rendered; changing Stockholm to Helsinki changed the results. Changing the date range to January 1–15 changed coverage to 15 days and 360 hours. Screenshot: `dashboard-preview.png`.
- The retrieved full dataset had no absent source hours, no rejected values and no duplicate source keys under the implemented checks. This does not establish scientific accuracy. Artificial test fixtures exercise defects that were not present in this snapshot.

The test environment emits a Starlette warning about future replacement of its `httpx` test-client integration. It does not cause a failed test; dependency versions are locked.

## Still to verify in Databricks

1. The selected catalog permits creation of the dedicated schema and Volume.
2. Upload/import and notebook execution succeed on the actual serverless runtime.
3. All three Delta tables are written and SQL counts agree.
4. Rerunning the notebook preserves counts and values.
5. The complete Gold export imports locally and dashboard provenance becomes `databricks-export`.

No successful Databricks Delta write, Azure integration, scheduled cloud job, production deployment or completed thesis report is claimed. The browser console's automation restriction was respected. Manual instructions are in `DATABRICKS.md`.
