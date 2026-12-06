#!/usr/bin/env python3
"""Config-driven data pipeline runner: extract -> transform -> validate -> load.

Usage:
    python pipeline.py run PIPELINE.yaml [--dry-run] [--report report.json]
    python pipeline.py check PIPELINE.yaml          # validate the config only
    python pipeline.py profile FILE [--format csv]  # quick profile of a source

Requires pandas and pyyaml. Parquet needs pyarrow.
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import pandas as pd
import yaml


class PipelineError(Exception):
    """Raised for config errors and failed validations."""


# --------------------------------------------------------------------------- #
# Formats
# --------------------------------------------------------------------------- #

def _infer_format(path: str, fmt: str | None) -> str:
    if fmt:
        return fmt.lower()
    suffix = Path(path).suffix.lower().lstrip(".")
    return {"jsonl": "jsonl", "ndjson": "jsonl", "db": "sqlite", "sqlite3": "sqlite",
            "pq": "parquet", "tsv": "tsv"}.get(suffix, suffix)


def read_source(spec: dict, base: Path) -> pd.DataFrame:
    path = str((base / spec["path"]).resolve()) if "path" in spec else None
    fmt = _infer_format(spec.get("path", ""), spec.get("format"))
    opts = dict(spec.get("options", {}))
    if fmt == "csv":
        return pd.read_csv(path, **opts)
    if fmt == "tsv":
        return pd.read_csv(path, sep="\t", **opts)
    if fmt == "json":
        return pd.read_json(path, **opts)
    if fmt == "jsonl":
        return pd.read_json(path, lines=True, **opts)
    if fmt == "parquet":
        return pd.read_parquet(path, **opts)
    if fmt in ("xlsx", "xls", "excel"):
        return pd.read_excel(path, **opts)
    if fmt == "sqlite":
        query = spec.get("query") or f'SELECT * FROM "{spec["table"]}"'
        with sqlite3.connect(path) as conn:
            return pd.read_sql_query(query, conn, params=spec.get("params"))
    raise PipelineError(f"Unsupported source format: {fmt!r}")


def write_target(df: pd.DataFrame, spec: dict, base: Path) -> str:
    path = (base / spec["path"]).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    fmt = _infer_format(spec["path"], spec.get("format"))
    mode = spec.get("mode", "overwrite")
    if mode not in ("overwrite", "append"):
        raise PipelineError(f"Target mode must be overwrite or append, got {mode!r}")
    opts = dict(spec.get("options", {}))
    if fmt in ("csv", "tsv"):
        sep = "\t" if fmt == "tsv" else ","
        append = mode == "append" and path.exists()
        df.to_csv(path, sep=sep, index=False, mode="a" if append else "w",
                  header=not append, **opts)
    elif fmt == "json":
        if mode == "append":
            raise PipelineError("append is not supported for json; use jsonl")
        df.to_json(path, orient="records", indent=2, date_format="iso", **opts)
    elif fmt == "jsonl":
        text = df.to_json(orient="records", lines=True, date_format="iso", **opts)
        if text and not text.endswith("\n"):
            text += "\n"
        with open(path, "a" if mode == "append" else "w", encoding="utf-8") as fh:
            fh.write(text)
    elif fmt == "parquet":
        if mode == "append" and path.exists():
            df = pd.concat([pd.read_parquet(path), df], ignore_index=True)
        df.to_parquet(path, index=False, **opts)
    elif fmt == "sqlite":
        with sqlite3.connect(path) as conn:
            df.to_sql(spec["table"], conn, index=False,
                      if_exists="append" if mode == "append" else "replace", **opts)
    else:
        raise PipelineError(f"Unsupported target format: {fmt!r}")
    return str(path)


# --------------------------------------------------------------------------- #
# Transforms
# --------------------------------------------------------------------------- #

def _cols(df: pd.DataFrame, cols: list[str], step: str) -> None:
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise PipelineError(f"{step}: unknown column(s) {missing}; have {list(df.columns)}")


def t_select(df, s, ctx):
    _cols(df, s["columns"], "select")
    return df[s["columns"]]


def t_drop(df, s, ctx):
    return df.drop(columns=s["columns"], errors="ignore" if s.get("ignore_missing") else "raise")


def t_rename(df, s, ctx):
    _cols(df, list(s["columns"]), "rename")
    return df.rename(columns=s["columns"])


def t_filter(df, s, ctx):
    return df.query(s["expr"], engine="python")


def t_derive(df, s, ctx):
    df = df.copy()
    for name, expr in s["columns"].items():
        df[name] = df.eval(expr, engine="python")
    return df


def t_cast(df, s, ctx):
    df = df.copy()
    _cols(df, list(s["columns"]), "cast")
    errors = s.get("errors", "raise")  # raise | coerce
    for col, typ in s["columns"].items():
        typ = str(typ).lower()
        if typ in ("datetime", "date", "timestamp"):
            df[col] = pd.to_datetime(df[col], errors=errors, format=s.get("format"))
            if typ == "date":
                df[col] = df[col].dt.date
        elif typ in ("float", "number", "numeric"):
            df[col] = pd.to_numeric(df[col], errors=errors).astype("Float64")
        elif typ in ("int", "integer"):
            df[col] = pd.to_numeric(df[col], errors=errors).astype("Int64")
        elif typ in ("str", "string"):
            df[col] = df[col].astype("string")
        elif typ in ("bool", "boolean"):
            mapping = {"true": True, "false": False, "1": True, "0": False,
                       "yes": True, "no": False, "y": True, "n": False}
            df[col] = df[col].map(lambda v: v if isinstance(v, bool) or pd.isna(v)
                                  else mapping.get(str(v).strip().lower(), pd.NA)).astype("boolean")
        elif typ == "category":
            df[col] = df[col].astype("category")
        else:
            raise PipelineError(f"cast: unknown type {typ!r} for column {col!r}")
    return df


def t_fill_null(df, s, ctx):
    return df.fillna(value=s["values"])


def t_drop_null(df, s, ctx):
    subset = s.get("columns")
    if subset:
        _cols(df, subset, "drop_null")
    return df.dropna(subset=subset, how=s.get("how", "any"))


def t_dedupe(df, s, ctx):
    subset = s.get("columns")
    if subset:
        _cols(df, subset, "dedupe")
    if "order_by" in s:
        df = df.sort_values(s["order_by"], ascending=s.get("ascending", True))
    return df.drop_duplicates(subset=subset, keep=s.get("keep", "first"))


def t_strip(df, s, ctx):
    df = df.copy()
    cols = s.get("columns") or [c for c in df.columns
                                if pd.api.types.is_string_dtype(df[c])
                                or pd.api.types.is_object_dtype(df[c])]
    for c in cols:
        df[c] = df[c].where(df[c].isna(), df[c].astype(str).str.strip())
        case = s.get("case")
        if case in ("lower", "upper", "title"):
            df[c] = getattr(df[c].str, case)()
    return df


def t_sort(df, s, ctx):
    by = s["by"] if isinstance(s["by"], list) else [s["by"]]
    _cols(df, by, "sort")
    return df.sort_values(by, ascending=s.get("ascending", True)).reset_index(drop=True)


def t_join(df, s, ctx):
    other = ctx.frames.get(s["with"])
    if other is None:
        raise PipelineError(f"join: unknown source {s['with']!r}; have {list(ctx.frames)}")
    before = len(df)
    out = df.merge(other, how=s.get("how", "left"), on=s.get("on"),
                   left_on=s.get("left_on"), right_on=s.get("right_on"),
                   suffixes=tuple(s.get("suffixes", ("", "_right"))),
                   validate=s.get("validate"))
    if s.get("how", "left") == "left" and len(out) != before and not s.get("allow_fanout"):
        raise PipelineError(
            f"join with {s['with']!r} changed row count {before} -> {len(out)} "
            "(duplicate keys on the right). Dedupe the right side or set allow_fanout: true.")
    return out


def t_aggregate(df, s, ctx):
    group_by = s["group_by"] if isinstance(s["group_by"], list) else [s["group_by"]]
    _cols(df, group_by, "aggregate")
    named = {}
    for out_col, spec in s["metrics"].items():
        if isinstance(spec, str):  # "sum(amount)" or "count()"
            m = re.fullmatch(r"\s*(\w+)\s*\(\s*(\w*)\s*\)\s*", spec)
            if not m:
                raise PipelineError(f"aggregate: cannot parse metric {spec!r}")
            fn, col = m.group(1), m.group(2) or group_by[0]
        else:
            fn, col = spec["fn"], spec.get("column", group_by[0])
        fn = {"avg": "mean", "count_distinct": "nunique", "distinct": "nunique",
              "count": "size"}.get(fn, fn)
        named[out_col] = (col, fn)
    return df.groupby(group_by, dropna=False).agg(**named).reset_index()


def t_union(df, s, ctx):
    others = [ctx.frames[n] for n in s["with"]]
    return pd.concat([df, *others], ignore_index=True)


def t_sql(df, s, ctx):
    """Run SQL over the current frame (as `df`) and all named sources, using in-memory SQLite."""
    with sqlite3.connect(":memory:") as conn:
        for name, frame in ctx.frames.items():
            frame.to_sql(name, conn, index=False)
        df.to_sql("df", conn, index=False, if_exists="replace")
        return pd.read_sql_query(s["query"], conn)


TRANSFORMS: dict[str, Callable] = {
    "select": t_select, "drop": t_drop, "rename": t_rename, "filter": t_filter,
    "derive": t_derive, "cast": t_cast, "fill_null": t_fill_null, "drop_null": t_drop_null,
    "dedupe": t_dedupe, "strip": t_strip, "sort": t_sort, "join": t_join,
    "aggregate": t_aggregate, "union": t_union, "sql": t_sql,
}


# --------------------------------------------------------------------------- #
# Validations
# --------------------------------------------------------------------------- #

def _check(df: pd.DataFrame, c: dict) -> tuple[bool, str]:
    kind = c["check"]
    col = c.get("column")
    if col is not None and col not in df.columns:
        return False, f"column {col!r} not found"
    if kind == "not_null":
        n = int(df[col].isna().sum())
        return n == 0, f"{n} null(s) in {col}"
    if kind == "unique":
        cols = c.get("columns") or [col]
        n = int(df.duplicated(subset=cols).sum())
        return n == 0, f"{n} duplicate(s) on {cols}"
    if kind == "range":
        s = pd.to_numeric(df[col], errors="coerce")
        bad = pd.Series(False, index=df.index)
        if "min" in c:
            bad |= s < c["min"]
        if "max" in c:
            bad |= s > c["max"]
        return int(bad.sum()) == 0, f"{int(bad.sum())} value(s) in {col} outside [{c.get('min')}, {c.get('max')}]"
    if kind == "allowed_values":
        bad = ~df[col].isna() & ~df[col].isin(c["values"])
        sample = df.loc[bad, col].astype(str).unique()[:5].tolist()
        return int(bad.sum()) == 0, f"{int(bad.sum())} value(s) in {col} not allowed, e.g. {sample}"
    if kind == "regex":
        vals = df[col].dropna().astype(str)
        bad = ~vals.str.fullmatch(c["pattern"])
        return int(bad.sum()) == 0, f"{int(bad.sum())} value(s) in {col} not matching {c['pattern']!r}"
    if kind == "row_count":
        n = len(df)
        ok = n >= c.get("min", 0) and (c.get("max") is None or n <= c["max"])
        return ok, f"row count {n} (expected {c.get('min', 0)}..{c.get('max', 'inf')})"
    if kind == "columns":
        missing = [x for x in c["columns"] if x not in df.columns]
        return not missing, f"missing columns {missing}" if missing else "all columns present"
    if kind == "expr":
        mask = df.eval(c["expr"], engine="python")
        n = int((~mask.astype(bool)).sum())
        return n == 0, f"{n} row(s) fail {c['expr']!r}"
    raise PipelineError(f"unknown check {kind!r}")


def run_validations(df: pd.DataFrame, checks: list[dict]) -> list[dict]:
    results = []
    for c in checks:
        ok, msg = _check(df, c)
        results.append({"check": c["check"], "severity": c.get("severity", "error"),
                        "passed": bool(ok), "detail": msg,
                        **({"column": c["column"]} if "column" in c else {})})
    return results


# --------------------------------------------------------------------------- #
# Runner
# --------------------------------------------------------------------------- #

@dataclass
class Context:
    frames: dict[str, pd.DataFrame] = field(default_factory=dict)


def load_config(path: Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}
    errors = []
    if not cfg.get("sources"):
        errors.append("'sources' must define at least one named source")
    for name, src in (cfg.get("sources") or {}).items():
        if "path" not in src:
            errors.append(f"source {name!r} needs a path")
    for i, step in enumerate(cfg.get("transforms") or []):
        if step.get("op") not in TRANSFORMS:
            errors.append(f"transform #{i + 1}: unknown op {step.get('op')!r} "
                          f"(valid: {sorted(TRANSFORMS)})")
    for t in cfg.get("targets") or []:
        if "path" not in t:
            errors.append("every target needs a path")
    if errors:
        raise PipelineError("Invalid config:\n  - " + "\n  - ".join(errors))
    return cfg


def run(cfg_path: Path, dry_run: bool = False) -> dict:
    cfg = load_config(cfg_path)
    base = cfg_path.parent
    ctx = Context()
    report: dict[str, Any] = {"pipeline": cfg.get("name", cfg_path.stem), "steps": [],
                              "validations": [], "targets": [], "status": "running"}
    t0 = time.perf_counter()

    def log(stage, name, df, started, **extra):
        report["steps"].append({"stage": stage, "name": name, "rows": len(df),
                                "columns": len(df.columns),
                                "seconds": round(time.perf_counter() - started, 4), **extra})

    try:
        for name, spec in cfg["sources"].items():
            st = time.perf_counter()
            ctx.frames[name] = read_source(spec, base)
            log("extract", name, ctx.frames[name], st)

        df = ctx.frames[cfg.get("input", next(iter(cfg["sources"])))]
        for i, step in enumerate(cfg.get("transforms") or []):
            st = time.perf_counter()
            rows_in = len(df)
            df = TRANSFORMS[step["op"]](df, step, ctx)
            label = step.get("name", f"{i + 1}:{step['op']}")
            log("transform", label, df, st, rows_in=rows_in)
            if step.get("as"):
                ctx.frames[step["as"]] = df

        results = run_validations(df, cfg.get("validations") or [])
        report["validations"] = results
        failed = [r for r in results if not r["passed"] and r["severity"] == "error"]
        if failed:
            if cfg.get("on_validation_error", "fail") == "fail":
                raise PipelineError("Validation failed:\n  - " +
                                    "\n  - ".join(f"{r['check']}: {r['detail']}" for r in failed))

        report["output_preview"] = json.loads(df.head(5).to_json(orient="records", date_format="iso"))
        report["output_schema"] = {c: str(t) for c, t in df.dtypes.items()}
        if not dry_run:
            for tgt in cfg.get("targets") or []:
                st = time.perf_counter()
                where = write_target(df, tgt, base)
                report["targets"].append({"path": where, "rows": len(df),
                                          "mode": tgt.get("mode", "overwrite"),
                                          "seconds": round(time.perf_counter() - st, 4)})
        report["status"] = "success" if not failed else "success_with_errors"
    except Exception as exc:  # report every failure the same way
        report["status"] = "failed"
        report["error"] = f"{type(exc).__name__}: {exc}"
    report["dry_run"] = dry_run
    report["seconds"] = round(time.perf_counter() - t0, 4)
    return report


def profile(path: Path, fmt: str | None) -> dict:
    df = read_source({"path": path.name, "format": fmt}, path.parent)
    cols = {}
    for c in df.columns:
        s = df[c]
        info = {"dtype": str(s.dtype), "nulls": int(s.isna().sum()),
                "null_pct": round(float(s.isna().mean()) * 100, 2) if len(s) else 0.0,
                "distinct": int(s.nunique(dropna=True)),
                "sample": s.dropna().astype(str).head(3).tolist()}
        if pd.api.types.is_numeric_dtype(s) and not pd.api.types.is_bool_dtype(s):
            info.update({"min": _num(s.min()), "max": _num(s.max()), "mean": _num(s.mean())})
        cols[c] = info
    return {"path": str(path), "rows": len(df), "columns": len(df.columns),
            "duplicate_rows": int(df.duplicated().sum()), "profile": cols}


def _num(v):
    return None if pd.isna(v) else round(float(v), 4)


def _print_report(report: dict) -> None:
    print(f"Pipeline: {report['pipeline']}  status={report['status']}  "
          f"({report['seconds']}s{', dry run' if report.get('dry_run') else ''})")
    for s in report["steps"]:
        delta = f" ({s['rows'] - s['rows_in']:+d})" if "rows_in" in s else ""
        print(f"  [{s['stage']:<9}] {s['name']:<28} rows={s['rows']}{delta} cols={s['columns']}")
    for v in report["validations"]:
        mark = "PASS" if v["passed"] else ("FAIL" if v["severity"] == "error" else "WARN")
        print(f"  [validate ] {mark} {v['check']}: {v['detail']}")
    for t in report["targets"]:
        print(f"  [load     ] {t['rows']} rows -> {t['path']} ({t['mode']})")
    if "error" in report:
        print(f"ERROR: {report['error']}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run a pipeline")
    r.add_argument("config", type=Path)
    r.add_argument("--dry-run", action="store_true", help="run everything except writing targets")
    r.add_argument("--report", type=Path, help="write a JSON run report here")
    c = sub.add_parser("check", help="validate a pipeline config")
    c.add_argument("config", type=Path)
    pr = sub.add_parser("profile", help="profile a data file")
    pr.add_argument("file", type=Path)
    pr.add_argument("--format")
    args = p.parse_args(argv)

    if args.cmd == "check":
        try:
            cfg = load_config(args.config)
        except PipelineError as e:
            print(e, file=sys.stderr)
            return 1
        print(f"OK: {len(cfg['sources'])} source(s), {len(cfg.get('transforms') or [])} "
              f"transform(s), {len(cfg.get('validations') or [])} check(s), "
              f"{len(cfg.get('targets') or [])} target(s)")
        return 0
    if args.cmd == "profile":
        print(json.dumps(profile(args.file, args.format), indent=2, default=str))
        return 0

    report = run(args.config, dry_run=args.dry_run)
    _print_report(report)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, default=str))
    return 0 if report["status"] != "failed" else 1


if __name__ == "__main__":
    sys.exit(main())
