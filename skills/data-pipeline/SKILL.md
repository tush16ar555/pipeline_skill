---
name: data-pipeline
description: Build, run and debug config-driven ETL data pipelines (extract → transform → validate → load) over CSV, TSV, JSON, JSONL, Parquet, Excel and SQLite files. Use when the user wants to clean, reshape, join, aggregate or validate tabular data files, turn a one-off data-wrangling job into a repeatable pipeline, profile an unfamiliar dataset, add data-quality checks, or load results into CSV/Parquet/SQLite. Triggers on "data pipeline", "ETL", "ELT", "clean this CSV", "join these files", "load into SQLite", "data quality checks", "profile this dataset".
---

# Data pipeline

Pipelines are YAML files run by `scripts/pipeline.py` (pandas + pyyaml; Parquet needs pyarrow).
Prefer writing a pipeline YAML over ad-hoc pandas code: it is repeatable, reviewable and
produces a run report showing row counts at every step.

`SCRIPT` below means `<this skill's directory>/scripts/pipeline.py`.

## Workflow

1. **Profile every input first.** Never guess column names or types.
   ```bash
   python SCRIPT profile data/orders.csv
   ```
   Read the dtypes, null %, distinct counts and samples. Note keys, dirty values
   (whitespace, mixed case, numbers stored as strings), and duplicates.

2. **Write the pipeline YAML** next to the data (paths resolve relative to the YAML).
   Start from `assets/template.yaml`; the full op/check reference is in
   `references/config-reference.md` — read it before using an op you have not used yet.

3. **Check, then dry-run.**
   ```bash
   python SCRIPT check pipeline.yaml
   python SCRIPT run pipeline.yaml --dry-run
   ```
   Dry runs execute everything except writing targets and print the first 5 output rows'
   schema in the report. Look at the per-step row deltas: an unexpected drop means a
   filter or join is wrong; growth after a left join means duplicate keys (the runner
   fails on this unless `allow_fanout: true`).

4. **Run for real** and keep the report:
   ```bash
   python SCRIPT run pipeline.yaml --report out/report.json
   ```
   Exit code is non-zero on failure. Tell the user the final row count, which checks
   passed/warned, and where outputs were written.

## Rules

- Add validations to every pipeline: at minimum `row_count` (min > 0), `not_null` and
  `unique` on the primary key, and `columns` for the output contract.
- Cast types explicitly (`cast`) right after extracting; don't rely on inference for
  IDs (zip codes, account numbers lose leading zeros — cast to `str`, or set
  `options: {dtype: {zip: str}}` on the source).
- Dedupe the right side before a left join, or use `validate: many_to_one`.
- Use `mode: overwrite` unless the user explicitly asks to append; appending re-runs
  duplicates data.
- Don't silently drop bad rows. If you filter rows out, say how many and why.
- For logic the ops can't express, use the `sql` op (SQLite dialect) before writing Python.
- Large files (> a few GB) won't fit pandas in memory; say so and suggest DuckDB/Polars
  or chunking instead of running it.

## Example

`examples/orders/pipeline.yaml` joins orders to customers, cleans, aggregates revenue
per customer per month, validates, and writes CSV + SQLite. Run it to see the report format:

```bash
python SCRIPT run examples/orders/pipeline.yaml --dry-run
```
