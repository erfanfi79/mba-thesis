# Data sources and provenance

| Source | Access and observation unit | Coverage and restrictions |
|---|---|---|
| Historical Stocktwits | Anonymous S3, versioned CSV objects, exact string message IDs and ticker associations. | The authors describe 2008–2022. The December 9, 2026 audit measured 749 CSVs totalling 122,521,524,017 bytes. For a bounded sample, the dates and completeness of each company are measured from the selected rows. [Dataset documentation](https://github.com/Jaxingjili/StockTwits-from-2008-to-2022/blob/main/dataset_access.md) |
| Stocktwits Firestream | Daily gzip message-event backups, account-specific HTTP Basic access. | Optional licensed source for entitled dates. Authenticated post-2022 retrieval has not been verified here. [Provider documentation](https://firestream.stocktwits.com/documentation/backups) |
| SEC EDGAR | Company ticker mapping, recent and historical submissions JSON, original filing documents via HTTPS. | Event frequency. Filing date differs from report period and acceptance timestamp. Set a real research contact in the private environment file for live retrieval. [SEC documentation](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) |
| Yahoo Finance chart | Optional source for exchange-local daily OHLCV, adjusted close and reported actions when returned. | Provider availability is recorded separately for each run. Research and redistribution depend on provider terms. |
| Alpha Vantage | TIME_SERIES_DAILY, authorized API key or the provider's public IBM demo. | The compact series covers up to the latest 100 bars. It omits adjusted close and corporate actions. The December 9, 2026 IBM test was a separate company run. [Provider documentation](https://www.alphavantage.co/documentation/#daily) |
| Offline fixtures | Two invented issuers with local CSV messages and synthetic SEC and market transports. | Fixture outputs are explicitly marked synthetic. |

Exact per-file acquisition timestamps and hashes live in the download manifests. Each company publication adds its run ID and timestamp. Notebook exports record these identifiers, the analysis timezone, source availability and the dates used. The recorded real audit and previous acquisition results are included in the release as evidence. Original provider files stay in the local workspace.
