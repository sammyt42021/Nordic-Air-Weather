# Rebuild it yourself, one working slice at a time

Keep this reference intact. Rebuild in a separate practice folder or Git branch. For each stage: inspect a small example, implement it yourself, test it, explain it aloud, then compare with the reference. Watching a video is useful only when it resolves a specific blocker before you return to coding.

| Stage | Build | Proof you understand it |
|---|---|---|
| 1. Python + HTTP | Fetch one Stockholm day and save JSON | Explain dictionary/list access, HTTP parameters, status codes, timestamps and file paths. Print five selected records without copying the reference. |
| 2. Data quality | Check units, nulls, duplicates and invalid types | Deliberately break a tiny fixture and show the check detecting it. Explain missing versus zero. |
| 3. SQL + modelling | Store one daily row per city/date in SQLite | Write a GROUP BY query, explain the primary key and show why a join can accidentally multiply rows. |
| 4. PySpark | Recreate cleaning, a join and daily aggregation in Databricks | Explain a DataFrame, lazy evaluation, an action, a window and the driver. Compare one day's values with a hand calculation. |
| 5. Delta + lakehouse | Write Bronze/Silver/Gold and rerun | Query the actual tables, explain each layer and prove a rerun does not double counts. |
| 6. FastAPI | Build /daily, then /quality | Explain query validation, JSON responses, status codes and why serving a snapshot is a deliberate tradeoff. |
| 7. Visualization | Build city/date filters, two charts and coverage | Change a selection, follow it through API parameters to SQL, and explain a partial-data day. |
| 8. Evidence + report | Record results, limitations and decisions | Reproduce a clean run and defend each major choice without reading generated text. |

Start with Stockholm, one day, then one month. Expand to four cities and two years only after that slice works. Use a small daily learning log: what you wrote, what failed, how you fixed it and what you can now explain. Record actual effort rather than inventing study hours.

For a five-hour study day, a reasonable starting pattern is two focused coding blocks, a short targeted reading/video block, and a test/explanation/log block, with breaks between them. Adjust to lectures and family commitments. Progress is measured by a working result you can explain, not hours at the screen.

This project practices Python, SQL, data modelling, warehouse layers, cloud Spark, data quality, API development, visualization and version control. It does not cover every course outcome. Machine learning/AIOps, NoSQL databases, advanced Azure networking/security and production orchestration need separate exercises if those skills are goals. Azure storage is an optional later extension after the approved Databricks MVP works; adding Snowflake too would duplicate scope.

The final report should describe the implementation you actually ran, your own decisions and limitations, and assistance according to your school's rules. This guide does not invent personal reflections, experiments or teacher approval.
