# Pipeline config reference

```yaml
name: str                       # shown in the report
sources: {name: SourceSpec}     # required, at least one
input: str                      # source the transforms start from (default: first)
transforms: [TransformSpec]     # applied in order
validations: [CheckSpec]        # run on the final frame
on_validation_error: fail       # fail | continue
targets: [TargetSpec]
```

All paths are resolved relative to the pipeline YAML file.

## Sources

| key       | meaning |
|-----------|---------|
| `path`    | file path (required) |
| `format`  | `csv`, `tsv`, `json`, `jsonl`, `parquet`, `excel`, `sqlite`; inferred from the extension |
| `options` | kwargs passed to the pandas reader (`read_csv`, `read_json`, …) |
| `table`   | sqlite: table to read |
| `query`   | sqlite: SQL to run instead of reading a table; `params` binds `?` placeholders |

Every source is also available by name to `join`, `union` and `sql`.

## Transforms

Every step takes `op`, an optional `name` (label in the report) and an optional `as`
(save the frame at that point under a name, usable by later `join`/`union`/`sql`).

| op           | keys | notes |
|--------------|------|-------|
| `select`     | `columns: [..]` | keep and reorder |
| `drop`       | `columns: [..]`, `ignore_missing` | |
| `rename`     | `columns: {old: new}` | |
| `filter`     | `expr` | pandas `query` syntax: `"amount > 0 and status == 'ok'"`, `"col.notna()"`, `` "`col with space` > 1" `` |
| `derive`     | `columns: {new: expr}` | pandas `eval` syntax: `"price * qty"`, `"order_date.dt.year"` |
| `cast`       | `columns: {col: type}`, `errors: raise\|coerce`, `format` | types: `int`, `float`, `str`, `bool`, `datetime`, `date`, `category` (nullable dtypes) |
| `strip`      | `columns` (default: all text), `case: lower\|upper\|title` | trims whitespace |
| `fill_null`  | `values: {col: value}` | |
| `drop_null`  | `columns`, `how: any\|all` | |
| `dedupe`     | `columns`, `keep: first\|last\|false`, `order_by`, `ascending` | sort first with `order_by` to control which row wins |
| `sort`       | `by`, `ascending` | |
| `join`       | `with`, `on` or `left_on`/`right_on`, `how: left\|inner\|right\|outer`, `validate: one_to_one\|many_to_one\|…`, `suffixes`, `allow_fanout` | a left join that adds rows fails unless `allow_fanout: true` |
| `aggregate`  | `group_by`, `metrics: {out: "fn(col)"}` | fns: `sum`, `mean`/`avg`, `min`, `max`, `count()`, `nunique`/`count_distinct`, `median`, `std`, `first`, `last`. Long form: `{fn: sum, column: amount}` |
| `union`      | `with: [names]` | stacks rows (columns aligned by name) |
| `sql`        | `query` | SQLite over the current frame (table `df`) and every named source / `as` frame |

## Validations

Each check takes `severity: error` (default; fails the run) or `warn` (reported only).

| check            | keys |
|------------------|------|
| `row_count`      | `min`, `max` |
| `columns`        | `columns: [..]` must all exist |
| `not_null`       | `column` |
| `unique`         | `column` or `columns: [..]` (composite key) |
| `range`          | `column`, `min`, `max` |
| `allowed_values` | `column`, `values: [..]` |
| `regex`          | `column`, `pattern` (full match) |
| `expr`           | `expr` — every row must evaluate true, e.g. `"end_date >= start_date"` |

## Targets

| key       | meaning |
|-----------|---------|
| `path`    | output path (directories are created) |
| `format`  | as for sources (no excel output) |
| `mode`    | `overwrite` (default) or `append` (not for `json`; use `jsonl`) |
| `table`   | sqlite: table name (required for sqlite) |
| `options` | kwargs passed to the pandas writer |

## Run report

`run --report FILE` writes JSON with `status` (`success`, `success_with_errors`, `failed`),
`error`, per-step `rows`/`rows_in`/`columns`/`seconds`, `validations`, `targets`,
`output_schema` and a 5-row `output_preview`.
