# Corporate risk disclosure research

The core workflow starts with data acquisition and continues to the risk disclosure study. The census and pilot notebooks can be inspected independently. [Project handoff](PROJECT_HANDOFF.md) · [Architecture](docs/architecture.md)

| Notebook | What to inspect |
|---|---|
| [01 Data acquisition](notebooks/01_data_and_coverage.ipynb) | Source receipts, usable post counts, verified intervals, and live byte reservations |
| [02 Disclosure study](notebooks/02_disclosure_study.ipynb) | Filing windows, review templates, cutoff-safe features, labels, and event leads |
| [03 Multi-company census](notebooks/03_multicompany_2021_dataset.ipynb) | Source scans, exact-ID joins, and UTC issuer-day coverage |
| [04 Apple coverage](notebooks/04_exploratory_analysis.ipynb) · [05 Apple screening](notebooks/05_ai_risk_extraction.ipynb) | Extraction coverage, sentiment, model proposals, and sampled review |
| [06 Apple SEC filings](notebooks/06_sec_risk_analysis.ipynb) · [07 Apple event matching](notebooks/07_event_matching.ipynb) | Filing baseline, Item 1A comparison, and public chronology |
| [08 Apple supervisor presentation](notebooks/08_supervisor_presentation.ipynb) | Forecast data readiness and the VirnetX finding |
| [09 February–March issuer study](notebooks/09_issuer_study_2021.ipynb) | Ticker ranking, partial coverage, saved reviews, and event timing |

## Getting started

```bash
python -m pip install -e '.[test,notebook]'
```

Select the same Python environment as your Jupyter kernel. Edit the first settings cell and choose **Run All**. The default runs two synthetic issuers offline. For a real study, supply one or more tickers with the SEC filing forms under study. Each run is recorded under `outputs/runs/<run_id>/`.

| Mode | Input |
|---|---|
| `fixture` | Two fully synthetic issuers for practice and testing |
| `cached` | A JSON file pinning specific data generations, as described in the [execution guide](docs/installation.md) |
| `live` | Tickers and dates, an S3 byte limit, `confirm_live=True`, and a locally configured SEC contact |

Set the raw-data budget in notebook 01 before starting live acquisition. Coverage depends on the archive inventory and the files actually read. For example, a window without a verified input file has unknown coverage. Market data is optional.

## Research question 1 output

Notebook 02 separates features observable during the seven days before each forecast cutoff from the outcome of risk disclosures during the following 30 days. Its first output includes templates for filing review and message-to-event linkage. After review, set the review directory in the first cell of notebook 02 and rerun it. The event table also records the first verified public disclosure time for research question 2. [Methodology and review guide](docs/methodology.md)

Use `python scripts/run_notebook.py` for repeatable notebook execution or testing. Run `python -m pytest -q` for the test suite. [Architecture](docs/architecture.md) · [Pilot archive](archive/pilots/README.md)

## Phase 1.5 cloud census

The nine-company 2021 StockTwits census runs on a cloud worker near the academic S3 archive. Inspect a filtered release or use the offline fixture in [Notebook 03](notebooks/03_multicompany_2021_dataset.ipynb). The [cloud execution guide](docs/cloud_census.md) covers the pinned inventory, the worker byte limit, and private Parquet transfer.

## Apple demonstration and manual AI review

Run from the project root with notebook dependencies installed. The historical Apple pilot and private outputs stay on this workstation. To review 500 posts without a local model, run `python -m research_pipeline.manual_review`. It prepares 20 batches of 25, including 203 keyword hits and 297 seeded controls across all batches. Each JSON includes instructions. Upload one batch at a time. Keep the private ID map local. Save the returned array separately and validate it with

```bash
python -m research_pipeline.manual_review --batch outputs/apple_review/upload/batch_01.json --reply /path/to/answer.json --model "model and version"
```

Validated responses are stored under `outputs/apple_review/imports/` with the batch hash, model and import time. The 20-post demonstration is a purposive subset of the 500. Its answer file records the assistant's reading. The manual route needs only the archived post and candidate tables. The local comparison uses saved Ollama outputs. To reproduce it with the installed models, run `python -m research_pipeline.pilot` then `python -m research_pipeline.pilot_evidence`. Keep the original example.json and model outputs with the project. Run `python scripts/apple_presentation.py` to rebuild the executed notebooks and standalone Persian report from these local artifacts.

## February–March 2021 issuer study

Notebook 09 reads results under `outputs/non_apple_2021/`. The ranking, coverage, and sampled reviews can be inspected offline as the corresponding files become available. Local feasibility artifacts in `feasibility/` provide the detailed review, SEC inventory, and dated event evidence. The January rehearsal has a separate presentation command, `python scripts/non_apple_presentation.py`.

## External storage

Set `RESEARCH_DATA_ROOT` to an existing directory on a separate mounted drive in .env. Run `python scripts/local_archive.py` for an offline capacity check. The Apple demonstration requires no new S3 transfer. The full archive workflow requires explicit `--download --max-gib 125` to authorize the pinned payload. The limit covers the inventory size per invocation, excluding protocol overhead. The downloader validates the live listing, checks for reusable pilot objects and resumes interrupted ranges. Use `--index` after download for the local 2021 nine-company DuckDB checkpoint and filtered Parquet release. This reads local files only. Ensure the drive remains connected during writes. On Linux exFAT, the raw publisher uses a no-replace rename when hard links are unsupported.
