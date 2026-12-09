"""Small, explicitly enabled live checks. No Firestream subscription is needed."""

import os
from contextlib import closing
from datetime import date
from pathlib import Path

import duckdb
import pytest

from research_pipeline.providers.market import MarketDataProvider
from research_pipeline.providers.remote_ticker import records
from research_pipeline.providers.s3_files import HistoricalS3Provider
from research_pipeline.providers.sec import SECProvider
from research_pipeline.settings import sec_agent

pytestmark = pytest.mark.skipif(
    os.getenv("LIVE_RESEARCH_DATA") != "1", reason="opt-in provider integration"
)
ROOT = Path(__file__).resolve().parents[1]


def test_live_s3_exact_logical_records(tmp_path):
    p = HistoricalS3Provider(tmp_path, "stocktwits-nyu", "dataset/v1/data/csv/")
    obj = next(o for o in p.s3.inventory() if o.group == "messages" and o.size > 8192)
    with closing(records(p, obj)) as lines:
        header, start, raw_header = next(lines)
        row, offset, raw_row = next(lines)
    assert header is None and start == 0 and offset == len(raw_header)
    assert row["message_id"] and "message_body" in row
    assert raw_header + raw_row == p.s3.read_prefix(obj, offset + len(raw_row))


def test_live_edgar(tmp_path):
    user_agent = sec_agent(ROOT)
    if not user_agent:
        pytest.skip("Set SEC_CONTACT_EMAIL for SEC integration")
    r = SECProvider(tmp_path, user_agent).download("DAL", "2022-02-11", "2022-02-11", ["10-K"])
    assert r["counts"]["filings"] >= 1
    with duckdb.connect(
        str(tmp_path / "data/processed/companies/DAL/research.duckdb"), read_only=True
    ) as db:
        cik, body, path = db.sql(
            "SELECT cik,filing_text,local_file_path FROM filings LIMIT 1"
        ).fetchone()
        assert cik == "0000027904" and len(body) > 1000 and (tmp_path / path).is_file()
        assert db.sql("select count(*) from filing_sections where item='1A'").fetchone()[0] >= 1


def test_live_public_market_demo(tmp_path):
    report = MarketDataProvider(tmp_path, "alphavantage").download(
        "IBM", "2000-01-01", date.today().isoformat()
    )
    assert report["counts"]["daily_prices"] > 0
    assert (tmp_path / report["directory"] / "daily_prices.parquet").is_file()
