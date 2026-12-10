# Delivery and reproduction

Use the repository Python environment with the notebook and test extras installed. From the project root, run `python scripts/run_aapl_feasibility.py` with these phases in order.

1. `audit` reproduces the cached prefix experiments if the original sampled bytes are present. Their object keys, byte ranges, ETags and checksums are recorded in the download manifest. Packaged baseline tables and the executed notebook can be inspected with the archive alone.
2. `discover` obtains a public S3 listing, follows continuation tokens and checks small version-bound ranges at the beginning, middle and end of each object. This needs network access.
3. `sources` uses the project's SEC environment configuration and obtains Apple filings, exhibits and market data. The live Yahoo chart request is tried before the StockDistFit fallback.
4. `extract` runs the budgeted full-object retrieval and exact-ID join. The `process` phase can rebuild releases from already downloaded, checksum-verified objects without network access.
5. `report` regenerates the data exports, empirical figures and reports. The notebook reads the generated outputs and can be executed offline after this phase.
6. `package` creates the shareable project archive and an archive of original SEC primary documents, downloaded exhibits, and source metadata.

## Data definitions

- `aapl_messages.parquet` is the canonical targeted extraction. The provider preserves the source message ID and author ID as text, the original body, raw sentiment, normalized original sentiment and exact UTC timestamp. It also retains all parsed ticker associations as a list, which are exported as one row per message and symbol in a separate Parquet file.
- The sample CSV includes metadata only. The canonical message table and the risk candidate table with original text are private workspace artifacts. The project ZIP excludes author IDs, original user text, market snapshots and large raw data. The annotation and evidence files with source messages should remain with the private research copy.
- `aapl_filing_windows.csv` contains experiment-specific and combined E2/E3 windows. UTC endpoints are inclusive at the start and exclusive at the end. Wall-clock days are measured in America/New_York. Counts in partial windows are observed lower bounds, and unknown windows use blanks.
- `aapl_daily_features.parquet` distinguishes a verified archive day, a partial day and a day with unknown coverage. It includes local session classification, raw and adjusted closes, adjusted-close return, volume and filing acceptance dates. Returns are fractional changes. Dividends in the fallback input use Apple's record dates. An empty split field denotes no recorded action in this interval.
- `aapl_sec_filings.csv` includes the 2020 baseline with an explicit period flag. The originals archive contains the filed primary HTML, the selected 8-K Exhibit 99.1 documents and the earlier proxy used for the antitrust cross-check. The section validation table includes the original file hash, passage start and end context, and official URL.
- The rule screen covers 15 topics and preserves multiple category assignments. Manual labels apply to the substantive content of the message, with candidate categories subject to separate adjudication. Exact excerpts and event timing are checked again against the original archived inputs before export.
- `aapl_candidate_event_matches.csv` includes reviewed comparisons, including rejected relationships. Lead days are elapsed UTC seconds divided by 86,400. The comparison against a specific filing does not set the first public information timestamp.

## Sources

- [Li, Al Ansari and Kaufman, StockTwits research dataset](https://doi.org/10.51685/jqd.2025.020)
- [Live archive documentation](https://stocktwits-nyu.s3.us-west-2.amazonaws.com/dataset/README.md)
- [Apple EDGAR submissions](https://data.sec.gov/submissions/CIK0000320193.json)
- [January 2021 10-Q acceptance detail](https://www.sec.gov/Archives/edgar/data/320193/000032019321000010/0000320193-21-000010-index.htm)
- [Apple dividend and split history](https://investor.apple.com/dividend-history/default.aspx)
- [StockDistFit source package](https://cran.r-project.org/package=StockDistFit)
- [Nasdaq market operations and US holiday notices](https://www.nasdaqtrader.com/TraderNews.aspx?id=ETA2022-99)
