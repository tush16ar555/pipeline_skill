import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "skills" / "data-pipeline"
sys.path.insert(0, str(SKILL / "scripts"))
import pipeline  # noqa: E402


def write_cfg(tmp_path, cfg):
    p = tmp_path / "pipeline.yaml"
    p.write_text(yaml.safe_dump(cfg))
    return p


@pytest.fixture
def data(tmp_path):
    pd.DataFrame({"id": ["1", "2", "2", "3"], "k": ["a", "b", "b", "z"],
                  "v": [" 10 ", "20", "20", None]}).to_csv(tmp_path / "a.csv", index=False)
    pd.DataFrame({"k": ["a", "b"], "label": ["A", "B"]}).to_csv(tmp_path / "b.csv", index=False)
    return tmp_path


def test_example_pipeline_runs(tmp_path):
    import shutil
    ex = tmp_path / "orders"
    shutil.copytree(SKILL / "examples" / "orders", ex)
    report = pipeline.run(ex / "pipeline.yaml")
    assert report["status"] == "success", report.get("error")
    out = pd.read_csv(ex / "out" / "monthly_revenue.csv")
    assert len(out) == 4
    assert out["name"].str.strip().eq(out["name"]).all()
    assert round(out["revenue"].sum(), 2) == 495.74
    with sqlite3.connect(ex / "out" / "warehouse.db") as c:
        assert c.execute("select count(*) from monthly_revenue").fetchone()[0] == 4


def test_transforms_and_join(data):
    cfg = {"sources": {"a": {"path": "a.csv", "options": {"dtype": {"id": "str"}}},
                       "b": {"path": "b.csv"}},
           "transforms": [{"op": "strip"},
                          {"op": "cast", "columns": {"v": "float"}},
                          {"op": "dedupe", "columns": ["id"]},
                          {"op": "join", "with": "b", "on": "k"},
                          {"op": "fill_null", "values": {"label": "?", "v": 0}},
                          {"op": "derive", "columns": {"v2": "v * 2"}}],
           "targets": [{"path": "out/o.jsonl"}]}
    report = pipeline.run(write_cfg(data, cfg))
    assert report["status"] == "success", report.get("error")
    rows = [json.loads(l) for l in (data / "out" / "o.jsonl").read_text().splitlines()]
    assert [r["label"] for r in rows] == ["A", "B", "?"]
    assert [r["v2"] for r in rows] == [20.0, 40.0, 0.0]


def test_join_fanout_is_rejected(data):
    pd.DataFrame({"k": ["a", "a"], "x": [1, 2]}).to_csv(data / "dup.csv", index=False)
    cfg = {"sources": {"a": {"path": "a.csv"}, "dup": {"path": "dup.csv"}},
           "transforms": [{"op": "join", "with": "dup", "on": "k"}]}
    report = pipeline.run(write_cfg(data, cfg))
    assert report["status"] == "failed"
    assert "row count" in report["error"]


def test_validation_failure_blocks_write(data):
    cfg = {"sources": {"a": {"path": "a.csv"}},
           "validations": [{"check": "unique", "column": "id"},
                           {"check": "not_null", "column": "v", "severity": "warn"}],
           "targets": [{"path": "out/o.csv"}]}
    report = pipeline.run(write_cfg(data, cfg))
    assert report["status"] == "failed"
    assert not (data / "out" / "o.csv").exists()
    cfg["on_validation_error"] = "continue"
    report = pipeline.run(write_cfg(data, cfg))
    assert report["status"] == "success_with_errors"
    assert (data / "out" / "o.csv").exists()


def test_aggregate_and_sql(data):
    cfg = {"sources": {"a": {"path": "a.csv"}, "b": {"path": "b.csv"}},
           "transforms": [{"op": "cast", "columns": {"v": "float"}, "errors": "coerce"},
                          {"op": "aggregate", "group_by": "k",
                           "metrics": {"n": "count()", "total": "sum(v)", "ids": "nunique(id)"}},
                          {"op": "sql", "query": "select df.*, b.label from df left join b using (k) order by k"}]}
    report = pipeline.run(write_cfg(data, cfg), dry_run=True)
    assert report["status"] == "success", report.get("error")
    prev = report["output_preview"]
    assert [r["k"] for r in prev] == ["a", "b", "z"]
    assert [r["n"] for r in prev] == [1, 2, 1]
    assert prev[1]["label"] == "B"


def test_dry_run_writes_nothing(data):
    cfg = {"sources": {"a": {"path": "a.csv"}}, "targets": [{"path": "out/o.csv"}]}
    assert pipeline.run(write_cfg(data, cfg), dry_run=True)["status"] == "success"
    assert not (data / "out").exists()


def test_append_csv(data):
    cfg = {"sources": {"a": {"path": "a.csv"}}, "targets": [{"path": "o.csv", "mode": "append"}]}
    p = write_cfg(data, cfg)
    pipeline.run(p)
    pipeline.run(p)
    assert len(pd.read_csv(data / "o.csv")) == 8


def test_check_rejects_bad_config(tmp_path):
    p = write_cfg(tmp_path, {"sources": {"a": {}}, "transforms": [{"op": "nope"}]})
    with pytest.raises(pipeline.PipelineError) as e:
        pipeline.load_config(p)
    assert "needs a path" in str(e.value) and "unknown op" in str(e.value)


def test_profile(data):
    prof = pipeline.profile(data / "a.csv", None)
    assert prof["rows"] == 4 and prof["duplicate_rows"] == 1
    assert prof["profile"]["v"]["nulls"] == 1
