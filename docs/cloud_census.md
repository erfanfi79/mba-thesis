# Cloud execution for the 2021 StockTwits census

The census reads the six CSV groups from the public academic archive in the AWS Oregon region, `us-west-2`. It transfers only a filtered release to the research workstation. The worker runs DuckDB queries and the project's record-aware CSV parser. Athena's OpenCSV SerDe cannot handle embedded CSV newlines, which occur in the message bodies. Athena can query the resulting Parquet tables if needed. [Archive access](https://github.com/Jaxingjili/StockTwits-from-2008-to-2022/blob/main/dataset_access.md) · [Athena CSV limitations](https://docs.aws.amazon.com/athena/latest/ug/csv-serde.html)

## Preflight and offline execution

```bash
python -m pip install -e '.[test,notebook]'
python scripts/run_cloud_census.py plan
python scripts/run_cloud_census.py fixture --work-dir /tmp/stocktwits-census-fixture
```

The plan reads the pinned preflight inventory without a network request. It lists 749 objects totaling 122,521,524,017 bytes (114.11 GiB). The worker has no local pilot-cache credit. One source read from S3 to the worker is still required. The cap applies to source payload on the worker, including reserved bytes for failed attempts. It is separate from the workstation's 2 GiB limit and from cloud billing. A 125 GiB worker cap leaves about 10.89 GiB for retry reservations with the current inventory.

Open `notebooks/03_multicompany_2021_dataset.ipynb` and choose **Run All** with `RELEASE_DIR = None` to exercise the offline fixture. The fixture tests all six source layouts without generating empirical charts or counts.

## Execute on an authorized worker

Use an existing private Linux worker in `us-west-2` with a persistent writable volume for the DuckDB checkpoint and query spill. For the first run, start with 4 vCPUs, 16 GiB RAM, and about 100 GiB of worker disk space. These are planning estimates. Disk and memory usage depend on the selected IDs, compression, and spill. The worker does not need to hold a full local copy of the input archive. Each source CSV is staged individually, and the checkpoint holds parsed metadata, matched body rows, and scan receipts. The workstation does not need that worker disk space.

Copy the project or its portable ZIP and the preflight manifest to the worker. Use an account and spending limit authorized for cloud compute and storage. The source listing and reads are anonymous, so the census worker does not need AWS credentials to read the public archive. The script does not provision infrastructure or upload any results. The operator chooses the private means of accessing the worker and retrieving the export.

```bash
python -m pip install -e .
python scripts/run_cloud_census.py run \
  --cloud-worker \
  --work-dir /mnt/research/stocktwits-2021 \
  --max-source-gib 125
```

If the inventory is elsewhere, supply `--inventory /path/to/source_object_manifest.csv`. The command compares every key, size, ETag, and last-modified value with a fresh listing before reading any CSV. A changed inventory requires a fresh preflight. Conditional GET and SHA-256 receipts record the precise bytes scanned. The worker fails on an unparseable object and publishes the release only after every pinned object passes. On a restart, use the same working directory. Successful objects are reused. An interrupted or failed object is fetched again in full and reserves its size again. Increase the worker byte ceiling only with study approval. Set `--threads` and `--memory` to match the worker.

Copy only `<work-dir>/releases/<release-id>/` back using the worker's private transfer channel. This directory contains real message text and user IDs, so keep it access controlled. No scratch CSVs, raw cache, credentials, or checkpoint database are needed locally. Validate the files after copying.

```bash
python scripts/run_cloud_census.py verify /path/to/copied-release
```

Set `RELEASE_DIR` to the verified release in notebook 03. The portable source ZIP excludes private releases.

## What the release measures

- `messages.parquet` holds one exact string ID per dated message. It carries the selected body, original sentiment, all original symbol tags, and source object provenance. Duplicate body records are counted and conflicting bodies are flagged. `message_issuer_links.parquet` has one association per original target tag and issuer.
- `message_source_metadata.parquet` preserves the tagged source rows and edges that can affect UTC dating. `date_only_message_scope.parquet` and `unresolved_message_scope.parquet` retain the timing ambiguity separately. Exact timestamps govern UTC placement when available. A date-only record can affect its day and adjoining UTC days. An unresolved issuer record can affect the whole interval. The worker preserves missing text and timestamps.
- `coverage_by_ticker_day.parquet` holds exact observed counts and the archive verification state. The observed columns can be lower bounds when a date is unresolved. The qualified counts in `company_day_panel.parquet` are null on partial or unknown days. The production interval produces 3,285 rows. `VERIFIED_ZERO` refers to the scanned archive and requires a day without a qualifying observation or timing ambiguity.
- `source_object_manifest.csv`, `message_join_diagnostics.csv`, and `coverage_by_ticker_month.csv` provide scan and coverage evidence. The export manifest records file hashes, lengths, and row counts. The `company_registry` table uses the historical CIK and exchange for the 2021 issuer cohort.

The cloud worker covers the StockTwits stage of Phase 1.5. SEC filings, independent public news, event review, external factors, and annotation are separate research stages. Their fields remain null in the StockTwits panel. A successful cloud release establishes what the pinned academic archive contains within its defined scope.
