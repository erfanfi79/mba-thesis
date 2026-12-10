"""Reproduce the original join using the preserved, checksum-verified prefixes."""

import csv
import json
from pathlib import Path

import duckdb

from .providers.stocktwits import HistoricalStockTwitsProvider
from .storage import save_json


def reproduce_baseline(root: Path, cache: Path, reports: Path):
    original = root / "outputs/reports/stocktwits_feasibility_report.json"
    report = json.loads(original.read_text())
    # The provider resolves archived sample paths relative to its study root.
    target = cache / "outputs/reports" / original.name
    target.parent.mkdir(parents=True, exist_ok=True)
    for group in report["groups"].values():
        for item in group["samples"]:
            item["raw_path"] = str(root / item["raw_path"])
    save_json(target, report)
    provider = HistoricalStockTwitsProvider(cache)
    runs = {ticker: provider.extract(ticker) for ticker in ("DAL", "AAPL")}
    save_json(cache / "baseline.json", runs)
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        by_ticker = {}
        for ticker, run in runs.items():
            parquet = str(cache / run["directory"] / "messages.parquet")
            rows = db.execute(
                """
                SELECT message_id, created_at_raw, created_at_utc,
                       nullif(trim(message_body), '') IS NOT NULL AS has_text
                FROM read_parquet(?) ORDER BY try_cast(message_id AS HUGEINT)
            """,
                [parquet],
            ).fetchall()
            by_ticker[ticker] = rows
        release_rows = []
        for output in (root / "data/processed/companies/DAL/stocktwits").glob(
            "*/messages.parquet"
        ):
            metrics = db.execute(
                """
                SELECT count(*), count(nullif(trim(message_body),'')), min(message_date), max(message_date),
                  count(created_at_utc), typeof(min(message_id))
                FROM read_parquet(?)
            """,
                [str(output)],
            ).fetchone()
            release_rows.append((output.parent.name, *metrics))
    with (reports / "dal_reproduced_rows.csv").open("w") as file:
        writer = csv.writer(file)
        writer.writerow(
            ["message_id", "original_date_value", "exact_timestamp_utc", "has_text"]
        )
        writer.writerows(by_ticker["DAL"])
    with (reports / "dal_cached_releases.csv").open("w") as file:
        writer = csv.writer(file)
        writer.writerow(
            [
                "run_id",
                "messages",
                "with_text",
                "earliest_reported_date",
                "latest_reported_date",
                "exact_timestamps",
                "identifier_type",
            ]
        )
        writer.writerows(sorted(release_rows))
    return runs
