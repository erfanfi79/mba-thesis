"""Collect contemporaneous SEC identity and filing evidence for a ranked ticker."""

import csv

import duckdb
from bs4 import BeautifulSoup

from ...providers.sec import SECProvider
from ...settings import sec_agent
from ...storage import save_json


def sec_receipts(project, ticker, output, first, last):
    provider = SECProvider(project, user_agent=sec_agent(project))
    release = provider.download(ticker, first, last)
    filings_file = project / release["directory"] / "filings.parquet"
    with duckdb.connect() as db:
        records = db.read_parquet(str(filings_file)).df()
    witnesses = []
    for row in records.itertuples():
        if not row.filing_date.isoformat().startswith("2021"):
            continue
        page = BeautifulSoup(
            (project / row.local_file_path).read_bytes(), "html.parser"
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
            "filings": str(filings_file.relative_to(project)),
            "exhibit_99_1": exhibits,
            "sec_period": [first, last],
        },
    )
    return witnesses
