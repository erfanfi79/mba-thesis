# Collection and alignment methodology

S3 filenames and sizes are discovered with paginated listings. The default live notebook audits samples before downloading bounded ranges. It extracts complete CSV records, including quoted multiline bodies, and retains exact bytes. Stocktwits IDs remain strings. Associations use every parsed symbol. Repeated source observations remain traceable through the Stocktwits source tables and generation manifests.

The notebook filters one company's canonical messages by their analysis-zone date. A date-only record retains its supplied date. For a timestamped post the default timezone is America/New_York. SEC uses the official filing date, with the original acceptance timestamp available for later work on information timing. Market prices use the exchange's trading day. Same-date alignment does not establish intraday ordering. Each source is reduced to one row per day before joining the observed-date union. Empty source-day cells are left missing. A gap between observations can span more than one session.

Both price-return series use the preceding bar inside the window. Calculations require a nonzero previous price and a present current price in the same series. The first return is missing. Raw and adjusted prices stay separate. No synthetic observation is inserted for a missing trading day.

Quality checks cover missing message text and timestamps, sentiment labels, duplicate keys and ticker pairs, unmatched features, ID gaps, filing metadata/sections and market prices/volume. The summary distinguishes an unavailable provider from a usable snapshot containing zero matching rows. A snapshot can cover only part of the selected period. Publication IDs, original scope, requested dates and download provenance are retained in the integration report.

Large S3 scans and full archive download are explicit live options. The December 2026 sample inventory implies about 176 GB of network reads for the two-pass scan. The default bounded workflow uses 18 prefixes of 64 KiB each with the audited configuration.
