# Architecture

The command-line providers and notebook share the same acquisition and storage code. `acquisition.Archive` keeps immutable source bytes by hash and records retrieval attempts in SQLite. The S3 audit records byte-range samples separately. The Stocktwits extractor scans candidate symbol lists and joins exact message IDs. The SEC and market providers normalize their own document or price responses.

`warehouse.release` writes typed Parquet files in a new company/provider generation and then updates the company's DuckDB views in a transaction. The notebook's cached mode reads release manifests from the database, then opens their Parquet files using project-relative paths. Its analytical connection is separate from the published catalog.

`notebook.workflow` selects sources and fixes a company and time window. `notebook.analysis` computes daily integration, coverage, diagnostics and the six-panel figure. `notebook.export` produces research files and a smaller supervisor review. The headless runner starts a fresh kernel. The release builder uses a file allowlist.

The optional structured analysis interface in `llm.py` accepts a caller-defined risk taxonomy and keeps source IDs and model/prompt versions on future annotations. Data acquisition and notebook execution do not call a model.
