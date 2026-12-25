# Installation and notebook execution

Install the editable project with `python -m pip install -e '.[test,notebook]'` in the same Python environment as Jupyter. Open notebook 01. A fixture run needs no network and identifies its outputs as synthetic.

For real data, set `tickers`, `start`, `end`, and the mode in the notebook settings cell. Live mode requires `confirm_live=True` and the local SEC contact setting described in `.env.example`. Set `market_provider` to an available provider if market bars are needed. The default S3 limit is 2 GiB and covers reserved object and probe payload bytes. Metadata acquisition can use up to half of the total so body files have a remaining budget. Source failures are recorded in the run manifest.

## Cached inputs

A pin file is a JSON object keyed by ticker. Each source contains a list of immutable provider directories relative to the project. A directory contains its `processing_manifest.json` and Parquet tables. Only include a coverage interval when there is separate evidence for that interval. An empty list or omitted interval leaves coverage unknown.

```json
{
  "SYMBOL": {
    "stocktwits": [
      {
        "directory": "data/processed/companies/SYMBOL/stocktwits/<generation>",
        "coverage": [["2021-01-03T05:00:00Z", "2021-01-15T05:00:00Z"]]
      }
    ],
    "sec": [
      {"directory": "data/processed/companies/SYMBOL/sec/<generation>"}
    ]
  }
}
```

In notebook 02, set `RUN_ID` to the identifier printed in notebook 01. Set `REVIEW_DIR` to the folder containing completed review tables. Set `NEWS_FILE` only if you have an independently collected news sample. The CSV schema is `ticker,published_at_utc,source_url`. Timestamps require an explicit offset.

## Automated notebook execution

```bash
python scripts/run_notebook.py
python scripts/run_notebook.py --settings local-settings.yaml --output-dir outputs/notebooks
python scripts/run_notebook.py --stage disclosure --run-id RUN_ID --review-dir path/to/review
python scripts/run_notebook.py --stage census
python scripts/run_notebook.py --stage census --release-dir /path/to/verified-release
python scripts/run_notebook.py --stage apple
python scripts/run_notebook.py --stage issuer
python -m pytest -q
```

The runner executes each notebook in a fresh kernel. Offline runs use an in-process Jupyter kernel on systems with restricted local sockets. Live acquisition needs network access and a standard Jupyter kernel.


The default runner executes notebooks 01 and 02 and passes the acquisition ID between them. The census defaults to a synthetic release. The Apple notebooks read the archived tables and local review directory. Set `--apple-data-dir` and `--apple-review-dir` to use copies in another location. Set `--issuer-study-dir` to point notebook 09 at saved February–March results. Each notebook reports missing local artifacts at the affected stage. Executed copies go under `outputs/notebooks/` by default.
