"""Integration invariants for the single-company workflow and a fresh notebook kernel."""

import csv
import json
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

# Notebook extras are optional on an ingestion-only installation.
pytest.importorskip("nbclient")
pytest.importorskip("matplotlib")
import nbformat

from research_pipeline.notebook.analysis import coverage, diagnostics, integrate
from research_pipeline.notebook.workflow import CompanyStudy

PROJECT = Path(__file__).resolve().parents[1]
NOTEBOOK = "01_single_company_data_pipeline.ipynb"


def installation(root):
    for folder in ("notebooks", "config", "docs", "tests/fixtures"):
        shutil.copytree(PROJECT / folder, root / folder)
    return root


def open_study(root, mode, start="2022-02-10", end="2022-04-15"):
    return CompanyStudy(root, mode, "DAL", start, end, "America/New_York", "yahoo")


def test_fixture_notebook_from_fresh_kernel(tmp_path):
    installation(tmp_path)
    dest = tmp_path / "executed.ipynb"
    subprocess.run(
        [
            sys.executable,
            str(PROJECT / "scripts/run_notebook.py"),
            "--root",
            str(tmp_path),
            "--mode",
            "fixture",
            "--ticker",
            "DAL",
            "--start",
            "2022-02-10",
            "--end",
            "2022-04-15",
            "--output",
            str(dest),
        ],
        check=True,
        timeout=180,
    )
    nb = nbformat.read(dest, as_version=4)
    code = [c for c in nb.cells if c.cell_type == "code"]
    assert [c.execution_count for c in code] == list(range(1, len(code) + 1))
    assert any("image/png" in o.get("data", {}) for c in code for o in c.outputs)
    (out,) = (tmp_path / "outputs/exports/fixture/DAL").iterdir()
    with duckdb.connect() as db:
        data = db.execute(
            """SELECT day::VARCHAR,message_count,filing_count,close,close_return,adjusted_return
                    FROM read_parquet(?) ORDER BY day""",
            [str(out / "daily.parquet")],
        ).fetchall()
    assert [r[:4] for r in data] == [
        ("2022-02-10", 1, 1, 100),
        ("2022-02-11", 2, 2, 104),
        ("2022-02-14", 1, None, 102),
    ]
    assert data[0][4:] == (None, None) and data[1][4] == pytest.approx(0.04) and data[2][5] is None
    (review,) = (tmp_path / "outputs/supervisor_review/fixture/DAL").iterdir()
    sample = list(csv.DictReader((review / "sample_messages.csv").open()))
    assert len(sample) == 3 and all(len(r["author_hash"]) == 64 for r in sample)
    assert "demo_user" not in (review / "sample_messages.csv").read_text()
    report = json.loads((out / "integration_quality.json").read_bytes())
    assert report["evidence"] == "SYNTHETIC FIXTURE" and [
        v["records"] for v in report["coverage"]
    ] == [4, 1, 1, 1, 3]
    assert not (tmp_path / "data/processed").exists()


def test_unavailable_cached_source_is_not_measured_zero(tmp_path):
    installation(tmp_path)
    study = open_study(tmp_path, "cached")
    for p in ("stocktwits", "sec", "market"):
        study.load(p)
    assert integrate(study).empty
    assert coverage(study)["records"].isna().all()
    assert diagnostics(study).query("source=='market'").value.isna().all()
    study.db.close()


def test_filtered_empty_source_is_measured_zero(tmp_path):
    installation(tmp_path)
    study = open_study(tmp_path, "fixture", "2020-01-01", "2020-01-02")
    study.feasibility()
    for p in ("stocktwits", "sec", "market"):
        study.load(p)
    assert integrate(study).empty
    summary = coverage(study)
    assert summary["available"].all() and (summary["records"] == 0).all()
    study.db.close()
