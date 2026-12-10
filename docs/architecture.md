# Research pipeline architecture

- The notebooks own user configuration, execution order and interpretation. The acquisition notebook writes one stable run manifest. The disclosure notebook reopens that manifest and builds a separately versioned study output.
- Provider modules contain source-specific I/O and parsing. StockTwits selection uses versioned S3 landmarks, bounded transfers and ordinary exact-ID assembly. Raw objects are stored and verified by the shared archive. SEC and market providers publish the same DuckDB-backed, typed Parquet generations used by the earlier pipelines.
- The notebook workflow pins immutable provider generations. Each issuer has separate source availability and coverage. A cached input is an explicit generation rather than an implicit latest snapshot. Real and synthetic runs carry distinct evidence metadata.
- Disclosure logic and window calculations consume provider tables. Analysts can change their annotations without re-downloading source data or replacing previous analyses. Feature construction consumes only the timestamp-bounded public inputs, while the labels use separately reviewed filing events.
- The distribution ZIP is allowlisted. Runtime outputs, historical archives, credentials, local caches and original StockTwits bodies stay outside it.
