"""Export current source coverage and filing inventory from published company snapshots."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import duckdb

from .report import csv_bytes
from .storage import now, publish, save_json


def inventory(root: Path) -> dict:
    root = root.resolve()
    folder = root / "outputs/reports/milestone2"
    summaries, filings, markets = [], [], []
    for path in sorted((root / "data/processed/companies").glob("*/research.duckdb")):
        with duckdb.connect(str(path), read_only=True) as db:
            datasets = db.execute("""SELECT manifest FROM runs QUALIFY row_number() OVER
                (PARTITION BY provider ORDER BY rowid DESC)=1 ORDER BY provider""").fetchall()
            for (record,) in datasets:
                report = json.loads(record)
                item = {
                    key: report[key]
                    for key in ("ticker", "provider", "run_id", "counts", "directory", "quality")
                }
                if item["provider"] == "stocktwits":
                    n, start, end = (
                        db.sql("""SELECT count(message_body),min(message_date),max(message_date)
                        FROM messages""").fetchone()
                    )
                    item.update(
                        bodies_available=n,
                        first_date=str(start) if start else None,
                        last_date=str(end) if end else None,
                    )
                elif item["provider"] == "sec":
                    cursor = db.execute("""SELECT ticker,cik,accession_number,filing_type,filing_date,
                         accepted_datetime,report_period,source_url,local_file_path,sha256,section_status
                         FROM filings ORDER BY filing_date, accession_number""")
                    filings.extend(
                        dict(zip([c[0] for c in cursor.description], row))
                        for row in cursor.fetchall()
                    )
                elif item["provider"] == "market":
                    q = item["quality"]
                    markets.append(
                        {
                            "ticker": item["ticker"],
                            "provider": q["provider"],
                            "start": q["start"],
                            "end": q["end"],
                            "first_observed": q["first_observed"],
                            "last_observed": q["last_observed"],
                            "rows": item["counts"]["daily_prices"],
                            "missing_close": q["missing_close"],
                            "source_file": q["source"],
                        }
                    )
                summaries.append(item)
    database = root / "data/manifests/provider_downloads.sqlite"
    failures = []
    if database.exists():
        with closing(sqlite3.connect(database)) as conn:
            errors = conn.execute("SELECT entry FROM downloads WHERE status='failed' ORDER BY id")
            for (entry,) in errors:
                row = json.loads(entry)
                failures.append(
                    {
                        key: row.get(key)
                        for key in ("source_name", "source_url", "download_timestamp", "error")
                    }
                )
    report = {"generated_at": now(), "datasets": summaries, "download_failures": failures}
    publish(
        folder / "sec_filing_inventory.csv",
        csv_bytes(
            [
                "ticker",
                "cik",
                "accession_number",
                "filing_type",
                "filing_date",
                "accepted_datetime",
                "report_period",
                "source_url",
                "local_file_path",
                "sha256",
                "section_status",
            ],
            filings,
        ),
    )
    publish(
        folder / "market_inventory.csv",
        csv_bytes(
            [
                "ticker",
                "provider",
                "start",
                "end",
                "first_observed",
                "last_observed",
                "rows",
                "missing_close",
                "source_file",
            ],
            markets,
        ),
    )
    save_json(folder / "coverage.json", report)
    return report
