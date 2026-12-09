"""Acquire bounded inputs or reopen immutable company releases for the research notebook."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import yaml

from .. import audit
from ..acquisition import date_window, ticker_name
from ..providers.market import PRICE_SCHEMA, MarketDataProvider
from ..providers.sec import SECProvider
from ..providers.stocktwits import HistoricalStockTwitsProvider
from ..s3 import PublicS3
from ..warehouse import literal
from .fixtures import FixtureSources


class CompanyStudy:
    def __init__(
        self,
        project: Path,
        mode: str,
        ticker: str,
        start: str,
        end: str,
        analysis_timezone: str,
        market_provider: str,
        stocktwits_mode: str = "sample",
        csv_root: str | None = None,
    ):
        self.project = project.resolve()
        self.ticker = ticker_name(ticker)
        self.start, self.end = date_window(start, end)
        self.zone = ZoneInfo(analysis_timezone).key
        if mode not in {"fixture", "cached", "live"}:
            raise ValueError("Choose fixture, cached or live")
        if mode == "fixture" and (self.ticker != "DAL" or market_provider != "yahoo"):
            raise ValueError("The bundled synthetic example uses DAL and the Yahoo response format")
        if stocktwits_mode not in {"sample", "local", "s3-scan", "s3-full"} or (
            mode != "live" and stocktwits_mode != "sample"
        ):
            raise ValueError(
                "Choose sample for fixtures/cached input; live also supports local, s3-scan and s3-full"
            )
        self.stocktwits_mode, self.csv_root = stocktwits_mode, csv_root
        self.mode, self.market_provider = mode, market_provider
        self.run_id = uuid4().hex
        self.fixture = (
            FixtureSources(self.project / "tests/fixtures/single_company")
            if mode == "fixture"
            else None
        )
        self.root = (
            self.project / "data/cache/notebook-fixtures" / self.run_id
            if self.fixture
            else self.project
        )
        self.output = self.project / "outputs/exports" / mode / self.ticker / self.run_id
        self.review = self.project / "outputs/supervisor_review" / mode / self.ticker / self.run_id
        self.s3_settings = yaml.safe_load((self.project / "config/stocktwits.yaml").read_text())
        self.s3 = self.fixture or PublicS3(self.s3_settings["bucket"], self.s3_settings["prefix"])
        self.db = duckdb.connect()
        self.db.execute("SET TimeZone='UTC'")
        self.releases = {}
        self.status = {}
        self.audit_report = {}

    @property
    def label(self):
        return "SYNTHETIC FIXTURE" if self.fixture else "REAL · " + self.mode.upper()

    def frame(self, sql: str):
        return self.db.execute(sql).fetchdf()

    def feasibility(self):
        path = self.root / "outputs/reports/audit/stocktwits_feasibility_report.json"
        if self.mode == "cached":
            self.audit_report = json.loads(path.read_bytes()) if path.is_file() else {}
        else:
            self.audit_report = audit.run(
                self.root, self.s3, {**self.s3_settings, "ticker": self.ticker}, "audit"
            )
        r = self.audit_report
        return pd.DataFrame(
            [
                {
                    "group": g,
                    "files": info["csv_shards"],
                    "bytes": info["bytes"],
                    "sample_rows": info["sample_rows"],
                    "observed_columns": s["quality"]["columns"],
                }
                for g, info in r.get("groups", {}).items()
                for s in info["samples"][:1]
            ]
        )

    def _cached(self, provider):
        path = self.root / "data/processed/companies" / self.ticker / "research.duckdb"
        if path.is_file():
            with duckdb.connect(str(path), read_only=True) as db:
                row = db.execute(
                    "SELECT manifest FROM runs WHERE provider=? ORDER BY rowid DESC LIMIT 1",
                    [provider],
                ).fetchone()
                if row:
                    return json.loads(row[0])
        return None

    def _acquire(self, provider):
        if self.mode == "cached":
            return self._cached(provider)
        dates = [self.ticker, self.start.isoformat(), self.end.isoformat()]
        if provider == "stocktwits":
            client = HistoricalStockTwitsProvider(self.root)
            if self.stocktwits_mode == "local":
                if not self.csv_root:
                    raise ValueError("Set csv_root for local historical input")
                return client.extract(self.ticker, csv_root=self.csv_root)
            if self.audit_report.get("status") != "complete":
                raise OSError("S3 audit unavailable or partial; see feasibility report")
            if self.stocktwits_mode in {"s3-scan", "s3-full"}:
                from ..providers.remote_ticker import scan_ticker
                from ..providers.s3_files import HistoricalS3Provider

                remote = HistoricalS3Provider(self.root, self.s3.bucket, self.s3.prefix)
                if self.stocktwits_mode == "s3-scan":
                    return scan_ticker(remote, self.ticker)
                return client.extract(self.ticker, objects=remote.download(full=True))
            sample = audit.run(
                self.root, self.s3, {**self.s3_settings, "ticker": self.ticker}, "sample"
            )
            if sample["status"] != "complete":
                raise OSError(f"Sample unavailable: {sample['errors']}")
            return HistoricalStockTwitsProvider(self.root).extract(self.ticker)
        if provider == "sec":
            client = (
                SECProvider(self.root, "Synthetic research demo@example.invalid", self.fixture.sec)
                if self.fixture
                else SECProvider(self.root)
            )
            return client.download(*dates)
        client = (
            MarketDataProvider(self.root, "yahoo", self.fixture.market)
            if self.fixture
            else MarketDataProvider(self.root, self.market_provider)
        )
        return client.download(*dates)

    def _market_failure(self):
        journal = self.root / "data/manifests/provider_downloads.sqlite"
        if not journal.is_file():
            return ""
        with closing(sqlite3.connect(f"{journal.as_uri()}?mode=ro", uri=True)) as conn:
            for (record,) in conn.execute(
                "SELECT entry FROM downloads WHERE status='failed' ORDER BY id DESC"
            ):
                entry = json.loads(record)
                url = urlsplit(entry["source_url"])
                if entry["source_name"] != self.market_provider:
                    continue
                if url.path.rsplit("/", 1)[-1] == self.ticker or parse_qs(url.query).get(
                    "symbol"
                ) == [self.ticker]:
                    return f"; latest recorded {self.ticker} attempt {entry['download_timestamp'][:10]}: {entry['error']}"
        return ""

    def acquire(self, provider):
        if provider not in ("stocktwits", "sec", "market"):
            raise ValueError("Unknown input source")
        try:
            release = self._acquire(provider)
        except (OSError, ValueError) as exc:
            # Expected external availability failures are reportable; parsing/integrity errors stop the run.
            if self.mode != "live" or not (
                isinstance(exc, OSError)
                or any(
                    t in str(exc)
                    for t in (
                        "returned HTTP",
                        "Set SEC_USER_AGENT",
                        "did not return daily bars",
                        "Set ALPHAVANTAGE_API_KEY",
                        "outside provider response",
                    )
                )
            ):
                raise
            self.status[provider] = f"Unavailable: {exc}"
            return self.status[provider]
        if release is None:
            self.status[provider] = "Unavailable: no published snapshot for this ticker"
            if provider == "market":
                self.status[provider] += self._market_failure()
        else:
            if release["ticker"] != self.ticker or release["provider"] != provider:
                raise ValueError("Snapshot provenance mismatch")
            self.releases[provider] = release
            for name in release["counts"]:
                if not name.isidentifier():
                    raise ValueError("Invalid snapshot table")
                file = self.root / release["directory"] / (name + ".parquet")
                self.db.execute(
                    f'CREATE OR REPLACE VIEW "src_{name}" AS SELECT * FROM read_parquet({literal(file)})'
                )
            self.status[provider] = (
                "Bounded S3 sample"
                if provider == "stocktwits" and "sample" in release["quality"].get("scope", "")
                else "Published snapshot"
            )
            q = release["quality"]
            if (
                q.get("start")
                and q.get("end")
                and (q["start"] > str(self.start) or q["end"] < str(self.end))
            ):
                self.status[provider] += f"; source request {q['start']} to {q['end']}"
        return self.status[provider]

    def set_views(self, provider):
        available = provider in self.releases
        window = f"BETWEEN DATE {literal(self.start)} AND DATE {literal(self.end)}"

        def view(name, query, empty):
            sql = (
                query
                if available
                else "SELECT "
                + ", ".join(
                    f"NULL::{dtype} AS {col}"
                    for col, dtype in (item.split() for item in empty.split(","))
                )
                + " WHERE FALSE"
            )
            self.db.execute(f"CREATE OR REPLACE VIEW {name} AS " + sql)

        if provider == "stocktwits":
            day = f"coalesce(CAST(timezone({literal(self.zone)},m.created_at_utc) AS DATE),m.message_date)"
            view(
                "posts",
                f"""SELECT m.*, {day} AS day FROM src_messages m WHERE {day} {window} AND EXISTS
                  (SELECT 1 FROM src_message_symbols s WHERE s.message_id=m.message_id AND s.ticker={literal(self.ticker)})""",
                """message_id VARCHAR,created_at_utc TIMESTAMPTZ,message_date DATE,created_at_raw VARCHAR,
                   message_body VARCHAR,sentiment_raw VARCHAR,sentiment_label VARCHAR,user_id VARCHAR,
                   parent_message_id VARCHAR,in_reply_to_message_id VARCHAR,symbol_list VARCHAR,source_dataset VARCHAR,
                   source_file VARCHAR,body_source_file VARCHAR,sentiment_source_file VARCHAR,ingestion_timestamp TIMESTAMPTZ,day DATE""",
            )
            view(
                "tags",
                "SELECT s.* FROM src_message_symbols s SEMI JOIN posts USING(message_id)",
                "message_id VARCHAR,ticker VARCHAR,sym_number BIGINT",
            )
        elif provider == "sec":
            view(
                "disclosures",
                f"SELECT * FROM src_filings WHERE ticker={literal(self.ticker)} AND filing_date {window}",
                """cik VARCHAR,ticker VARCHAR,company_name VARCHAR,accession_number VARCHAR,filing_type VARCHAR,
                   filing_date DATE,accepted_datetime VARCHAR,report_period DATE,primary_document VARCHAR,
                   source_url VARCHAR,local_file_path VARCHAR,sha256 VARCHAR,download_timestamp TIMESTAMPTZ,
                   filing_text VARCHAR,section_status VARCHAR""",
            )
            view(
                "sections",
                "SELECT s.* FROM src_filing_sections s SEMI JOIN disclosures USING(accession_number)",
                "accession_number VARCHAR,item VARCHAR,section_text VARCHAR",
            )
        elif provider == "market":
            view(
                "bars",
                f"""SELECT *,close/nullif(lag(close) OVER w,0)-1 AS close_return,
                 adjusted_close/nullif(lag(adjusted_close) OVER w,0)-1 AS adjusted_return
                 FROM src_daily_prices WHERE ticker={literal(self.ticker)} AND trade_date {window}
                 WINDOW w AS (ORDER BY trade_date)""",
                PRICE_SCHEMA + ",close_return DOUBLE,adjusted_return DOUBLE",
            )

    def load(self, provider):
        self.acquire(provider)
        self.set_views(provider)
        return self.status[provider]
