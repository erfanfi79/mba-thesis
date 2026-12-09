# Synthetic single-company trial

All records here are invented for offline integration tests. DAL is a familiar ticker used only as a label. Its fixture CIK, prices, filings, IDs, authors and messages are fictitious. Values exercise multiline CSV, multi-ticker posts, incomplete joins, date-only timestamps, a timezone boundary, concurrent filings, an absent adjusted price and a trading-day gap. The fixture transports read local bytes and never contact S3, EDGAR or Yahoo.
