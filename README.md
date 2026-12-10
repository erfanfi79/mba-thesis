# Corporate risk disclosure research

The main workflow runs in two Jupyter notebooks. Start with [Data acquisition and coverage](notebooks/01_data_and_coverage.ipynb), then enter the printed run ID in [Risk disclosure study](notebooks/02_disclosure_study.ipynb). The [project handoff](PROJECT_HANDOFF.md) is a standalone briefing for another AI or researcher.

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
