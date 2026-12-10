# Milestone 2. Research data retrieval and storage

On December 9, 2026, the historical Stocktwits, SEC, and daily market pipelines were tested through to reading Parquet output in DuckDB. Each result below has its own scope.

| Source and scope | Observed result |
|---|---|
| Historical Stocktwits, DAL in the Milestone 1 sample | The pipeline recovered 9 unique relevant IDs and 38 distinct message–symbol pairs from 18 raw fragments. The 38 pairs include other symbols listed alongside DAL. The message table fragments contained one of the nine bodies. The other eight IDs retained a null body and an unmatched record. |
| SEC, DAL filings dated February 10 through April 15, 2022 | The SEC lookup resolved DAL to CIK 0000027904 and retrieved four primary HTML documents. The pipeline converted one 10-K, one 10-Q, and two 8-Ks to text. The extractor proposed six sections, including two risk-factor sections. |
| Yahoo Finance, DAL daily prices for December 26–30, 2022 | The provider returned HTTP 429. The manifest recorded the error. No DAL market rows were produced for the period. |
| Alpha Vantage, the provider's public IBM demo | The pipeline stored 100 real OHLCV observations from July 20 through December 8, 2026 in CSV and Parquet. Adjusted prices, dividends, stock splits, and currency were absent from the response and remained null. |
| Stocktwits Firestream, date-based archives | Synthetic data verified optional authentication, gzip reading, multi-symbol matching, and delete-event retention. The project had no authorized account configured. Retrieval of real posts after 2022 remained unverified. |

[Live coverage and retrieval errors](milestone2/coverage.json) · [SEC filing inventory](milestone2/sec_filing_inventory.csv) · [Market inventory](milestone2/market_inventory.csv)

## Run locally

Run these commands from the repository root in an environment installed with `python -m pip install -e '.[test]'`. The `research.yaml` in the historical source bundle file sets the ticker, default SEC and market date ranges, forms, and market provider. Date ranges include both endpoints. Historical Stocktwits extraction checks every date found in the sample by default.

```bash
research-data stocktwits --ticker DAL
research-data sec --ticker DAL --start 2022-02-10 --end 2022-04-15
research-data market --provider yahoo --ticker DAL --start 2022-12-26 --end 2022-12-30
research-data market --provider alphavantage --ticker IBM --start 2026-07-20 --end 2026-12-08
research-data inventory
```

Set `SEC_CONTACT_EMAIL` in the local `.env` file. Changes apply on the next run. Assign `SEC_USER_AGENT` to supply a full custom identifier with an email address. Environment variables take precedence over values in the file. See [.env.example](../../../.env.example) for the variable names. Git ignores the local file.

## Choose a Stocktwits retrieval method

| Input | Purpose and behavior |
|---|---|
| `research-data stocktwits --ticker DAL` | Read the real audit sample after checking SHA-256. On a fresh installation, first run `stocktwits-audit sample`. |
| `research-data stocktwits --ticker DAL --csv-root PATH` | Read CSVs in the source's group directories. The pipeline preserves an immutable raw copy of each input file. |
| `research-data stocktwits --ticker DAL --s3-scan` | Run a two-pass streaming scan using unsigned GET requests and If-Match. The first pass finds IDs in four groups containing symbol fields. The second pass reads known groups for those IDs. The pipeline retains headers and original bytes of selected records, source files, ETags, and byte offsets. First-pass memory grows with the number of selected IDs. Based on the Milestone 1 inventory, a full scan would read about 176 GB over the network. A full-archive run was still pending. |
| `research-data s3-download --keys KEY` or `--groups GROUP` | Download selected objects and resume from the last verified chunk. The downloader checks size, ETag, and SHA-256. The explicit `--full` option selects the entire archive and checks disk space first. |
| `research-data firestream --ticker DAL --start YYYY-MM-DD --end YYYY-MM-DD` | Retrieve daily archives using an authorized account. The provider reads `FIREHOSE_USER` and `FIREHOSE_PASS`. Account permissions determine access by date and cost. [Official instructions](https://firestream.stocktwits.com/documentation/flatten-script) |

The `messages` table holds each string message ID once. Date-only values go to `message_date`, and timestamps with a time zone convert to `created_at_utc`. The `message_symbols` table retains every symbol associated with a message. The `stocktwits_records` table retains source rows and fields for selected IDs, and `stocktwits_orphans` identifies groups missing a match for the same IDs. Missing matches in the optional sentiment group may reflect unlabeled messages. The authors' published code confirms that 1 means bullish and −1 means bearish. The original value remains in `sentiment_raw`. [Historical dataset processing code](https://github.com/Jaxingjili/StockTwits-from-2008-to-2022/blob/main/A_data_process.ipynb)

## SEC and market data

The SEC module resolves tickers to CIKs using the official list. It reads recent filings and historical submissions files that overlap the requested dates, filters by form and filing date, and stores each primary document by accession number. A rerun verifies the downloaded original against SHA-256. Section extraction locates Item 1A and 8-K event sections by heading and text. Review the original document before using an extracted section as research evidence. [EDGAR documentation](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)

The market module preserves the original JSON before conversion. Yahoo daily observations are filtered in the exchange's local time zone. The provider's closing price and its adjusted close occupy separate columns. Dividend and split fields come only from the provider's event data. The table contains observed trading rows, and the calendar-day gap count includes holidays. Check Yahoo's licensing for academic use or redistribution. The alternative provider requires an explicit selection. Alpha Vantage's compact daily endpoint returns the latest 100 observations, so the public IBM demo changes over time. [Alpha Vantage daily prices](https://www.alphavantage.co/documentation/#daily)

## Outputs and review

- Content hashes identify original responses under `data/raw/`. The newer providers use `data/manifests/provider_downloads.sqlite`. The Milestone 1 sample uses the earlier JSON manifest.
- Each successful run creates a versioned directory under `data/processed/companies/TICKER/PROVIDER/`. Its `processing_manifest.json` records scope, row counts, and quality metrics. The market provider writes CSV and Parquet.
- The database at `data/processed/companies/TICKER/research.duckdb` updates views of the latest successful run for each source and company in one transaction. The `runs` table and versioned directories preserve earlier runs. Views use absolute Parquet paths. After moving the checkout, rerun the source command to build views for the new path.
- Use `trade_date` for market trading dates and `filing_date` for joins on the SEC filing date. Raw files remain unchanged when types or release dates are transformed.

```python
import duckdb

with duckdb.connect("data/processed/companies/DAL/research.duckdb", read_only=True) as db:
    print(db.sql("SELECT filing_type, filing_date, accession_number FROM filings ORDER BY filing_date"))
    print(db.sql("SELECT count(*) AS ids, count(message_body) AS bodies FROM messages"))
```

The default tests work offline. The second command opts into limited live checks of S3, SEC, and the public market demo.

```bash
python -m pytest -q
LIVE_STOCKTWITS_S3=1 LIVE_RESEARCH_DATA=1 python -m pytest -q
```

The final Milestone 2 run passed all 33 tests with live checks enabled. The default run passed 29 tests and skipped four network tests. A separate verification checked the SHA-256 of all 25 distinct raw files listed in the manifests and the row counts of each Parquet table and DuckDB view.
