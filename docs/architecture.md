# Research pipeline architecture

| Component | Responsibility |
|---|---|
| `research_pipeline.providers` | Source-specific StockTwits, SEC, and market access and parsing. The shared StockTwits CSV loader serves the census and issuer pilot. |
| `research_pipeline.storage` | Verified raw objects, hashes and receipts, transaction boundaries, and immutable DuckDB-backed Parquet generations. |
| `research_pipeline.study` | Acquisition and saved run manifests, pinned inputs, filing and message review, cutoff-safe features, and versioned study exports. |
| `research_pipeline.census` | Pinned inventory, byte reservations, scan checkpoints, exact-ID joins, UTC company-day coverage, and release verification. |
| `research_pipeline.pilots` | Apple screening, evidence and reporting, plus issuer ranking, deterministic review cohort selection, and saved case-study artifacts. |
| `research_pipeline.notebook` | Display, plotting, and execution helpers. The notebooks specify the order of work and interpret its results. |

Notebook 01 pins the provider generations in one manifest. Notebook 02 reopens that manifest and publishes a separately versioned study. Analysts can change their annotations and reuse the original data. Feature windows use timestamp-bounded observations. Labels use separately reviewed filing events.

The census and issuer pilot share CSV validation and exact-ID text loading. Each workflow keeps its own sampling, coverage rules, and checkpoint schema. The portable ZIP includes the active source, source pin, shell launcher, and synthetic fixtures. Notebook outputs are cleared in the archive. Private data, review artifacts, historical pilots, and runtime outputs remain local.
