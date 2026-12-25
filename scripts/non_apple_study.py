"""Process the downloaded sample and collect dated SEC evidence for a ranked issuer."""

import argparse
import csv
import json
from pathlib import Path

import duckdb
from bs4 import BeautifulSoup

from research_pipeline.non_apple import OUTPUT, ingest, select
from research_pipeline.providers.sec import SECProvider
from research_pipeline.settings import sec_agent, setting
from research_pipeline.storage import save_json

PROJECT = Path(__file__).resolve().parents[1]
JOB = "Stocktwits_2021_Feb_Mar"


def sec_receipts(ticker, output, first, last):
    provider = SECProvider(PROJECT, user_agent=sec_agent(PROJECT))
    release = provider.download(ticker, first, last)
    filings_file = PROJECT / release["directory"] / "filings.parquet"
    with duckdb.connect() as db:
        records = db.read_parquet(str(filings_file)).df()
    witnesses = []
    for row in records.itertuples():
        if not row.filing_date.isoformat().startswith("2021"):
            continue
        page = BeautifulSoup(
            (PROJECT / row.local_file_path).read_bytes(), "html.parser"
        )
        for tag in page.find_all(attrs={"name": "dei:TradingSymbol"}):
            if tag.get_text(strip=True).upper() == ticker:
                witnesses.append(
                    {
                        "cik": row.cik,
                        "source": row.source_url,
                        "date": row.filing_date.isoformat(),
                    }
                )
                break
    if not witnesses:
        raise ValueError(
            f"No contemporaneous cover-page trading-symbol evidence for {ticker}"
        )
    with (output / "ranking.csv").open() as stream:
        counts = next(row for row in csv.DictReader(stream) if row["ticker"] == ticker)
    exhibits = []
    for row in records.itertuples():
        if row.filing_type == "8-K" and row.filing_date.isoformat() >= "2021-01-01":
            if exhibit := provider.exhibit_99_1(row):
                exhibits.append(exhibit)
    save_json(
        output / "issuer.json",
        {
            "ticker": ticker,
            "company": records.company_name.iloc[0],
            "witnesses": witnesses,
            "ranking": counts,
            "filings": str(filings_file.relative_to(PROJECT)),
            "exhibit_99_1": exhibits,
            "sec_period": [first, last],
        },
    )
    return witnesses


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=OUTPUT)
    parser.add_argument("--ticker")
    parser.add_argument("--sec", action="store_true")
    parser.add_argument("--until", default="2021-04-30")
    args = parser.parse_args()
    if args.ticker:
        print(select(args.ticker, args.out).shape[0], "messages selected")
        if args.sec:
            print(
                json.dumps(
                    sec_receipts(args.ticker, args.out, "2020-01-02", args.until),
                    ensure_ascii=False,
                )
            )
    elif not args.sec:
        root = Path(setting(PROJECT, "RESEARCH_DATA_ROOT")) / JOB
        print(ingest(root, args.out))
    else:
        parser.error("--sec requires the ranked candidate's --ticker")


if __name__ == "__main__":
    main()
