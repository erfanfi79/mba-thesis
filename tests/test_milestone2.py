"""Offline regression and end-to-end provider contracts using explicitly synthetic source bytes."""

import csv
import gzip
import io
import json
from datetime import date
from pathlib import Path
from unittest.mock import patch

import duckdb
import pytest

from research_pipeline.acquisition import Archive, file_hash
from research_pipeline.providers.market import MarketDataProvider, yahoo_daily
from research_pipeline.providers.remote_ticker import scan_ticker
from research_pipeline.providers.s3_files import HistoricalS3Provider
from research_pipeline.providers.sec import TICKERS, SECProvider, filing_text
from research_pipeline.providers.stocktwits import HistoricalStockTwitsProvider
from research_pipeline.providers.stocktwits_api import StockTwitsAPIProvider
from research_pipeline.quality import EXPECTED
from research_pipeline.s3 import Object
from research_pipeline.settings import sec_agent

BIG = "009007199254740993"


def data_files():
    return {
        "symbols": [
            {
                "message_id": BIG,
                "symbol": "ABC",
                "symbol_list": "['ABC','DAL']",
                "sym_number": "2",
                "created_at": "2022-03-01",
            },
            {
                "message_id": "02",
                "symbol": "DAL",
                "symbol_list": "['DAL']",
                "sym_number": "1",
                "created_at": "2022-03-02",
            },
        ],
        "messages": [
            {"message_id": BIG, "message_body": 'A line\nwith a "quote"'},
            {"message_id": BIG, "message_body": 'A line\nwith a "quote"'},
            {"message_id": "99", "message_body": "unassigned body"},
        ],
        "feature_wo_messages": [
            {
                "message_id": BIG,
                "user_id": "0002",
                "created_at": "2022-02-28T20:01:00-05:00",
                "sentiment": "Bullish",
                "symbol_list": "['ABC','DAL']",
            }
        ],
        "msg_info": [{"message_id": BIG, "length": "31", "important_words": "[]"}],
        "sentiments": [
            {
                "message_id": BIG,
                "created_at": "2022-03-01",
                "sentiment": "1.0",
                "symbol_list": "['ABC','DAL']",
            }
        ],
    }


def csv_source(group, rows):
    f = io.StringIO(newline="")
    writer = csv.DictWriter(f, EXPECTED[group])
    writer.writeheader()
    writer.writerows(rows)
    return f.getvalue().encode()


def company(root, ticker="DAL"):
    return duckdb.connect(
        str(root / "data/processed/companies" / ticker / "research.duckdb"), read_only=True
    )


def test_historical_relations_orphans_provenance_and_dates(tmp_path):
    src = tmp_path / "local"
    for g, rows in data_files().items():
        folder = src / ("msg_infos" if g == "msg_info" else g)
        folder.mkdir(parents=True)
        (folder / "test.csv").write_bytes(csv_source(g, rows))
    raw = {p: file_hash(p) for p in src.rglob("*.csv")}
    provider = HistoricalStockTwitsProvider(tmp_path)
    r = provider.extract("dal", csv_root=src)
    assert r["counts"]["messages"] == 2 and r["counts"]["message_symbols"] == 3
    with company(tmp_path) as c:
        msg = c.execute(
            "SELECT message_body, (created_at_utc AT TIME ZONE 'UTC')::VARCHAR,sentiment_label,user_id FROM messages WHERE message_id=?",
            [BIG],
        ).fetchone()
        assert (
            msg[0] == 'A line\nwith a "quote"'
            and msg[1].startswith("2022-03-01 01:01")
            and msg[2:] == ("bullish", "0002")
        )
        assert c.execute(
            "SELECT message_body,created_at_utc,sentiment_label FROM messages WHERE message_id='02'"
        ).fetchone() == (None, None, "unlabeled")
        assert c.sql(
            "SELECT count(*) FROM stocktwits_orphans WHERE missing_group='messages'"
        ).fetchone() == (1,)
        assert c.sql(
            "SELECT payload->>'important_words' FROM stocktwits_records WHERE group_name='msg_info'"
        ).fetchone() == ("[]",)
    second = provider.extract("DAL", csv_root=src, start_date="2022-03-02", end_date="2022-03-02")
    assert second["counts"]["messages"] == 1 and raw == {p: file_hash(p) for p in raw}
    assert (tmp_path / r["directory"] / "messages.parquet").exists()
    (src / "symbols/test.csv").write_bytes(b"bad\na\n")
    with pytest.raises(ValueError):
        provider.extract("DAL", csv_root=src)
    with company(tmp_path) as c:
        assert c.sql("select count(*) from runs").fetchone() == (2,)
        assert c.sql("select message_id from messages").fetchone() == ("02",)


class MockS3:
    def __init__(self):
        self.data = {
            f"prefix/{g}/file.csv": csv_source(g, rows) for g, rows in data_files().items()
        }
        self.calls = []
        self.fail_at = None

    def get_object(self, **args):
        data = self.data[args["Key"]]
        self.calls.append(args)
        response = {"ETag": '"abc-2"', "ContentLength": len(data)}
        if "Range" in args:
            if len(self.calls) == self.fail_at:
                raise OSError("interrupted")
            start, end = map(int, args["Range"][6:].split("-"))
            response.update(ContentRange=f"bytes {start}-{end}/{len(data)}")
            data = data[start : end + 1]
        return dict(**response, Body=io.BytesIO(data))


def s3_provider(root):
    client = MockS3()
    provider = HistoricalS3Provider(root, "test", "prefix/", client)
    provider.s3.inventory = lambda: [
        Object(k, len(v), '"abc-2"', "date", k.split("/")[1]) for k, v in client.data.items()
    ]
    return provider, client


def test_resume_download_and_verified_reuse(tmp_path):
    provider, client = s3_provider(tmp_path)
    key = "prefix/messages/file.csv"
    client.fail_at = 2
    with pytest.raises(OSError):
        provider.download(keys=[key], chunk_size=12)
    obj = provider.download(keys=[key], chunk_size=12)[0]
    assert client.calls[2]["Range"] == "bytes=12-23"
    assert (tmp_path / obj["local_path"]).read_bytes() == client.data[key]
    client.calls.clear()
    assert provider.download(keys=[key])[0] == obj and not client.calls
    with pytest.raises(ValueError):
        provider.download(keys=["unknown"])


def test_remote_selective_ranges_reconstruct_exact_source_bytes(tmp_path):
    provider, client = s3_provider(tmp_path)
    r = scan_ticker(provider, "DAL")
    assert r["counts"]["messages"] == 2
    with company(tmp_path) as c:
        sources = c.sql(
            "SELECT source_file,source_url,range_index FROM stocktwits_sources"
        ).fetchall()
    for local, url, index in sources:
        original = client.data[url.removeprefix("s3://test/")]
        with (tmp_path / index).open() as f:
            slices = [(int(v["remote_start"]), int(v["length"])) for v in csv.DictReader(f)]
        packed = (tmp_path / local).read_bytes()
        assert packed == b"".join(original[s : s + n] for s, n in slices)
        assert b"unassigned body" not in packed


def batch(acc, form="10-K"):
    return {
        "accessionNumber": [acc],
        "form": [form],
        "filingDate": ["2022-02-22"],
        "reportDate": ["2021-12-31"],
        "acceptanceDateTime": ["2022-02-22T12:31:45Z"],
        "primaryDocument": ["filing.htm"],
    }


def test_sec_archives_cache_duplicate_accessions_and_atomic_failure(tmp_path):
    acc = "0001234567-22-000001"
    data = {
        "cik": 1234567,
        "name": "Synthetic airline",
        "filings": {
            "recent": batch(acc),
            "files": [
                {
                    "name": "CIK0001234567-submissions-001.json",
                    "filingFrom": "2018-01-01",
                    "filingTo": "2022-12-31",
                }
            ],
        },
    }
    html = (
        b"<html><script>hidden</script><p>Item 1A. Risk Factors</p><p>"
        + b"risk " * 30
        + b"</p><p>Item 1B. Other</p></html>"
    )
    calls = []

    def get(url, headers):
        calls.append(url)
        assert "@example.org" in headers["User-Agent"]
        if url == TICKERS:
            value = {"0": {"ticker": "DAL", "cik_str": 1234567}}
        elif url.endswith("-001.json"):
            value = batch(acc)
        elif url.endswith(".json"):
            value = data
        else:
            return [html]
        return [json.dumps(value).encode()]

    (tmp_path / ".env").write_text("SEC_CONTACT_EMAIL=test@example.org\n")
    with patch("research_pipeline.providers.sec.time.sleep"):
        p = SECProvider(tmp_path, transport=get)
        for _ in range(2):
            r = p.download("DAL", "2022-02-01", "2022-02-28")
        assert sum(u.endswith(".htm") for u in calls) == 1
        assert r["counts"] == {"filings": 1, "filing_sections": 1}
        assert r["quality"]["duplicate_accessions"] == 1
        with company(tmp_path) as c:
            text, path = c.sql("select filing_text,local_file_path from filings").fetchone()
            assert "hidden" not in text and (tmp_path / path).read_bytes() == html
        data["filings"]["recent"]["form"] = []
        with pytest.raises(ValueError, match="Misaligned"):
            p.download("DAL", "2022-02-01", "2022-02-28")


def test_env_change_and_heading_detection(tmp_path, monkeypatch):
    for k in ("SEC_CONTACT_EMAIL", "SEC_USER_AGENT"):
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(ValueError, match="SEC_USER_AGENT"):
        SECProvider(tmp_path)
    (tmp_path / ".env").write_text("SEC_CONTACT_EMAIL=first@example.org")
    assert "first@" in sec_agent(tmp_path)
    (tmp_path / ".env").write_text("SEC_CONTACT_EMAIL=other@example.org")
    assert "other@" in SECProvider(tmp_path).user_agent
    monkeypatch.setenv("SEC_CONTACT_EMAIL", "env@example.org")
    assert "env@" in sec_agent(tmp_path)
    html = (
        b"<p>Part II</p><p>Item 1A. Risk Factors</p><p>"
        + b"A" * 100
        + b"</p><p>Item 1A. Risk Factors</p><p>"
        + b"B" * 100
        + b"</p><p>Item 2. Next</p>"
    )
    part = filing_text(html, "10-Q")[1][0]["section_text"]
    assert "A" * 100 in part and "B" * 100 in part and "Next" not in part
    assert not filing_text(b"<p>Part I</p>" + html.split(b"</p>", 1)[1], "10-Q")[1]


def market_chart():
    return {
        "chart": {
            "error": None,
            "result": [
                {
                    "meta": {
                        "symbol": "DAL",
                        "exchangeTimezoneName": "America/New_York",
                        "currency": "USD",
                    },
                    "timestamp": [1672237800, 1672324200],
                    "indicators": {
                        "quote": [
                            {
                                "open": [2, None],
                                "high": [3, None],
                                "low": [1, None],
                                "close": [2, None],
                                "volume": [1, None],
                            }
                        ],
                        "adjclose": [{"adjclose": [1, None]}],
                    },
                    "events": {
                        "dividends": {"x": {"date": 1672237800, "amount": 0.5}},
                        "splits": {"y": {"date": 1672237800, "numerator": 2, "denominator": 1}},
                    },
                }
            ],
        }
    }


def test_market_observed_bars_null_actions_and_raw(tmp_path):
    raw = json.dumps(market_chart()).encode()
    report = MarketDataProvider(tmp_path, transport=lambda *a, **k: [raw]).download(
        "DAL", "2022-12-26", "2022-12-30"
    )
    assert report["quality"]["calendar_days_without_bar"] == 3
    assert (tmp_path / report["quality"]["source"]).read_bytes() == raw
    with company(tmp_path) as c:
        v = c.sql(
            "select close,adjusted_close,dividends,stock_splits from daily_prices order by trade_date"
        ).fetchall()
        assert v == [(2, 1, 0.5, 2), (None, None, None, None)]
        assert c.sql("select count(*) from corporate_actions").fetchone() == (1,)
    assert (tmp_path / report["directory"] / "daily_prices.csv").is_file()
    data = market_chart()
    data["chart"]["result"][0]["indicators"]["quote"][0]["close"] = []
    with pytest.raises(ValueError, match="Misaligned"):
        yahoo_daily(data, "DAL", date(2022, 1, 1), date(2022, 12, 31))


def test_api_is_optional_and_deletions_are_not_posts(tmp_path, monkeypatch):
    for k in ("FIREHOSE_USER", "FIREHOSE_PASS"):
        monkeypatch.delenv(k, raising=False)
    events = [
        {
            "object": "Message",
            "action": a,
            "time": day + "T13:00:00Z",
            "data": {"id": idx, "symbols": symbols, "body": "demo"},
        }
        for idx, a, day, symbols in [
            (1, "create", "2023-01-01", [{"symbol": "DAL"}]),
            (1, "destroy", "2023-01-02", []),
            (2, "destroy", "2023-01-02", []),
        ]
    ]
    raw = gzip.compress(b"\n".join(json.dumps(e).encode() for e in events))
    calls = []

    def get(url, auth):
        calls.append(url)
        return [raw]

    p = StockTwitsAPIProvider(tmp_path, get)
    with pytest.raises(ValueError):
        p.download("DAL", "2023-01-02", "2023-01-02")
    assert not calls
    monkeypatch.setenv("FIREHOSE_USER", "fixture")
    monkeypatch.setenv("FIREHOSE_PASS", "fixture")
    r = p.download("DAL", "2023-01-02", "2023-01-02")
    assert r["counts"] == {"firestream_events": 2, "firestream_messages": 0}
    assert r["quality"]["unassigned_deletions"] == 1


def test_changed_remote_versions_and_integrity_failure(tmp_path):
    a = Archive(tmp_path)

    def capture(body, reuse=False):
        return a.capture(
            "test", "https://example.org/a", Path("test"), "a", lambda: [body], reuse=reuse
        )

    old, new = capture(b"first"), capture(b"second")
    assert old["local_path"] != new["local_path"]
    p = tmp_path / new["local_path"]
    p.chmod(0o600)
    p.write_bytes(b"unsafe")
    with pytest.raises(ValueError, match="checksum"):
        capture(b"second", True)
    assert (tmp_path / old["local_path"]).read_bytes() == b"first"


def test_empty_selection_and_unknown_ticker_input(tmp_path):
    src = tmp_path / "local"
    for g, rs in data_files().items():
        folder = src / g
        folder.mkdir(parents=True)
        (folder / "a.csv").write_bytes(csv_source(g, rs))
    p = HistoricalStockTwitsProvider(tmp_path)
    report = p.extract("NONE", csv_root=src)
    assert report["counts"]["messages"] == report["counts"]["stocktwits_records"] == 0
    with pytest.raises(ValueError):
        p.extract("../", csv_root=src)


def test_alpha_compact_window_and_api_errors(tmp_path):
    payload = {
        "Meta Data": {"2. Symbol": "IBM", "5. Time Zone": "US/Eastern"},
        "Time Series (Daily)": {
            "2022-08-03": {
                "1. open": "10",
                "2. high": "13",
                "3. low": "9",
                "4. close": "12",
                "5. volume": "15",
            }
        },
    }
    p = MarketDataProvider(tmp_path, "alphavantage", lambda *a, **k: [json.dumps(payload).encode()])
    r = p.download("IBM", "2022-01-01", "2022-08-03")
    assert r["quality"]["starts_before_response"] and r["quality"]["response_window"] == [
        "2022-08-03",
        "2022-08-03",
    ]
    with pytest.raises(ValueError, match="outside provider"):
        p.download("IBM", "2021-01-01", "2021-01-05")
    with company(tmp_path, "IBM") as db:
        assert db.sql("select adjusted_close,dividends,currency from daily_prices").fetchone() == (
            None,
            None,
            None,
        )
    with pytest.raises(ValueError, match="did not return"):
        MarketDataProvider(
            tmp_path, "alphavantage", lambda *a, **k: [b'{"Information":"rate limited"}']
        ).download("IBM", "2021-01-01", "2021-01-05")


def test_sentiment_enrichment_and_source_timestamp_precision(tmp_path):
    rows = data_files()
    rows["feature_wo_messages"][0]["sentiment"] = ""
    for g, rs in rows.items():
        folder = tmp_path / "local" / g
        folder.mkdir(parents=True)
        (folder / "a.csv").write_bytes(csv_source(g, rs))
    HistoricalStockTwitsProvider(tmp_path).extract("DAL", csv_root=tmp_path / "local")
    with company(tmp_path) as c:
        value = c.execute(
            "SELECT sentiment_raw,sentiment_label,sentiment_source_file FROM messages WHERE message_id=?",
            [BIG],
        ).fetchone()
        assert value[:2] == ("1.0", "bullish") and "/sentiments/" in value[2]
