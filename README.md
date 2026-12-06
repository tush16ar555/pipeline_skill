# pipeline_skill

A Claude Code skill for building config-driven ETL data pipelines:
**extract → transform → validate → load** over CSV, TSV, JSON, JSONL, Parquet, Excel and SQLite.

Claude profiles your inputs, writes a pipeline YAML, dry-runs it, checks the per-step row
counts, and then writes outputs along with a JSON run report.

## Install

Copy (or symlink) the skill into your user or project skills folder:

```bash
cp -r skills/data-pipeline ~/.claude/skills/
```

Or, for one project:

```bash
mkdir -p .claude/skills && cp -r skills/data-pipeline .claude/skills/
```

Install the Python dependencies:

```bash
pip install -r requirements.txt
```

Claude picks the skill up when you ask about ETL, cleaning or joining data files,
data-quality checks, and similar tasks.

## Use the runner directly

```bash
python skills/data-pipeline/scripts/pipeline.py profile data.csv
python skills/data-pipeline/scripts/pipeline.py check pipeline.yaml
python skills/data-pipeline/scripts/pipeline.py run pipeline.yaml --dry-run
python skills/data-pipeline/scripts/pipeline.py run pipeline.yaml --report out/report.json
```

A minimal pipeline:

```yaml
name: clean_orders
sources:
  orders: {path: orders.csv}
transforms:
  - op: strip
  - op: cast
    columns: {amount: float, order_date: datetime}
  - op: dedupe
    columns: [order_id]
  - op: filter
    expr: "amount > 0"
validations:
  - {check: row_count, min: 1}
  - {check: unique, column: order_id}
targets:
  - path: out/orders.parquet
```

Ops: `select`, `drop`, `rename`, `filter`, `derive`, `cast`, `strip`, `fill_null`,
`drop_null`, `dedupe`, `sort`, `join`, `aggregate`, `union`, `sql`.
Checks: `row_count`, `columns`, `not_null`, `unique`, `range`, `allowed_values`, `regex`, `expr`.
See [`skills/data-pipeline/references/config-reference.md`](skills/data-pipeline/references/config-reference.md)
for every option, and [`skills/data-pipeline/examples/orders`](skills/data-pipeline/examples/orders)
for a worked example.

## Layout

```
skills/data-pipeline/
  SKILL.md                     # instructions Claude follows
  scripts/pipeline.py          # the runner
  references/config-reference.md
  assets/template.yaml
  examples/orders/             # sample data + pipeline
tests/test_pipeline.py         # pytest
```

## Development

```bash
pip install pytest
python -m pytest tests
```
