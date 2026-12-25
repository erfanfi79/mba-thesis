"""Fresh-kernel and research contract tests for the notebook entry points."""

import json
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("nbclient")
pytest.importorskip("matplotlib")
import nbformat
import pandas as pd

from research_pipeline.config import StudyConfig
from research_pipeline.disclosure import (
    EVENT_FIELDS,
    LINK_FIELDS,
    prepare_disclosure_study,
)
from research_pipeline.notebook.diagnostics import disclosure_leads
from research_pipeline.notebook.workflow import read_table, run_data, source_summary

PROJECT = Path(__file__).resolve().parents[1]


def installation(root):
    for folder in ("notebooks", "config"):
        shutil.copytree(PROJECT / folder, root / folder)
    return root


def has_plot(notebook):
    return any(
        "image/png" in output.get("data", {})
        for cell in notebook.cells
        for output in cell.get("outputs", [])
    )


def test_fresh_notebooks_execute_for_two_synthetic_issuers(tmp_path):
    installation(tmp_path)
    subprocess.run(
        [
            sys.executable,
            str(PROJECT / "scripts/run_notebook.py"),
            "--root",
            str(tmp_path),
        ],
        check=True,
        timeout=180,
    )
    for name in ("01_data_and_coverage.ipynb", "02_disclosure_study.ipynb"):
        notebook = nbformat.read(tmp_path / "outputs/notebooks" / name, as_version=4)
        counts = [
            cell.execution_count for cell in notebook.cells if cell.cell_type == "code"
        ]
        assert counts == list(range(1, len(counts) + 1))
        assert has_plot(notebook)
    (run_path,) = (tmp_path / "outputs/runs").iterdir()
    manifest = json.loads((run_path / "manifest.json").read_text())
    assert manifest["evidence"] == "SYNTHETIC FIXTURE"
    summary = source_summary(manifest).query("source=='stocktwits'")
    assert summary.set_index("ticker").usable_messages.to_dict() == {
        "SYNTHA": 3,
        "SYNTHB": 2,
    }
    (study_path,) = (run_path / "disclosure").iterdir()
    with duckdb.connect() as db:
        rows = db.execute(
            "SELECT ticker, COUNT(*), COUNT(target_disclosure) FROM read_parquet(?) GROUP BY 1",
            [str(study_path / "company_days.parquet")],
        ).fetchall()
    assert {ticker: (days, known) for ticker, days, known in rows} == {
        "SYNTHA": (5, 2),
        "SYNTHB": (5, 1),
    }
    receipt = manifest["sources"]["SYNTHA"]["stocktwits"]["releases"][0]
    tags = read_table(tmp_path, receipt, "message_symbols")
    assert set(tags.loc[tags.message_id.eq("9007199254740993"), "ticker"]) == {
        "SYNTHA",
        "SYNTHB",
    }


def test_missing_sources_remain_unknown(tmp_path):
    installation(tmp_path)
    (tmp_path / "pins.json").write_text("{}")
    run = run_data(
        tmp_path, StudyConfig.load(tmp_path, mode="cached", cache_pins="pins.json")
    )
    assert source_summary(run).records.isna().all()
    data = prepare_disclosure_study(tmp_path, run["run_id"])["company_days"]
    assert data.stocktwits_coverage.eq("unknown").all()
    assert data.target_disclosure.isna().all()
    assert data.observed_messages.isna().all()


def test_census_fixture_notebook_displays_synthetic_plots(tmp_path):
    installation(tmp_path)
    fixture_path = Path("tests/fixtures/single_company/stocktwits")
    shutil.copytree(PROJECT / fixture_path, tmp_path / fixture_path)
    subprocess.run(
        [
            sys.executable,
            str(PROJECT / "scripts/run_notebook.py"),
            "--root",
            str(tmp_path),
            "--stage",
            "census",
        ],
        check=True,
        timeout=180,
    )
    notebook = nbformat.read(
        tmp_path / "outputs/notebooks/03_multicompany_2021_dataset.ipynb", as_version=4
    )
    assert has_plot(notebook)
    assert any(
        "SYNTHETIC FIXTURE" in output.get("text", "")
        for cell in notebook.cells
        for output in cell.get("outputs", [])
    )


def test_disclosure_plot_preserves_missing_public_lead():
    rows = pd.DataFrame(
        [
            {
                "ticker": "AAA",
                "event_id": "event",
                "message_id": "9007199254740993",
                "assessment": "same_event",
                "lead_days": 2.0,
                "message_at_utc": "2021-01-02T00:00:00Z",
                "first_public_at_utc": None,
            }
        ]
    )
    leads = disclosure_leads(rows)
    assert leads["Before SEC acceptance"].tolist() == [2.0]
    assert leads["Before public release"].isna().all()


def test_review_deduplicates_an_event_and_keeps_features_before_cutoff(tmp_path):
    installation(tmp_path)
    run = run_data(tmp_path, StudyConfig.load(tmp_path, tickers=["SYNTHA"]))
    baseline = prepare_disclosure_study(tmp_path, run["run_id"])["company_days"]
    filings = read_table(
        tmp_path, run["sources"]["SYNTHA"]["sec"]["releases"][0], "filings"
    )
    assert len(filings) == 2
    reviews = pd.DataFrame(
        [
            {
                "ticker": "SYNTHA",
                "accession_number": filing.accession_number,
                "event_id": "same-disruption",
                "assessment": "new",
                "risk_category": "supplier",
                "event_description": "Supplier disruption",
                "filing_evidence": "limit production and strain inventory",
                "filing_review_complete": "true",
                "reviewer": "fixture reviewer",
            }
            for filing in filings.itertuples()
        ],
        columns=EVENT_FIELDS,
    )
    reviews.to_csv(tmp_path / "events.csv", index=False)
    pd.DataFrame(columns=LINK_FIELDS).to_csv(tmp_path / "links.csv", index=False)
    news = tmp_path / "news.csv"
    news.write_text(
        "ticker,published_at_utc,source_url\nSYNTHA,2022-01-10T05:00:00Z,https://example.test/one\n"
    )
    result = prepare_disclosure_study(
        tmp_path, run["run_id"], review_dir=tmp_path, news_file=news
    )
    panel = result["company_days"]
    assert pd.read_csv(
        result["directory"] / "reviewed_events.csv"
    ).event_id.tolist() == ["same-disruption"]
    assert panel.target_disclosure.tolist() == [1, 1, 1, 0, 0]
    assert panel.observed_public_news.tolist() == [0, 1, 1, 1, 1]
    assert panel.stocktwits_messages.equals(baseline.stocktwits_messages)
    assert panel.stocktwits_messages.iloc[0] == 1
