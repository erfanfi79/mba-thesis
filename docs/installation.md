# Install and run

Use Python 3.11 or newer on Linux or macOS. Run commands in the extracted project root. Install the project and notebook dependencies before working offline.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python scripts/run_notebook.py --mode fixture
python -m pytest -q
```

The runner uses the current Python interpreter. Offline modes start a fresh in-process Jupyter kernel, including on machines that restrict local sockets. Use `--kernel standard` for a separate Jupyter process with local loopback sockets. Live mode uses that separate process. If using a notebook UI instead, select the project's Python environment and open `notebooks/01_single_company_data_pipeline.ipynb`. The configuration is in `config/notebook.yaml`. The synthetic fixture supports DAL. Cached or live mode supports a different selected ticker.

```bash
python scripts/run_notebook.py --mode cached --ticker DAL --start 2008-01-01 --end 2022-12-31
python scripts/run_notebook.py --mode live --ticker DAL --start 2022-02-10 --end 2022-04-15
```

Cached mode uses locally published company releases. The ZIP includes the source, small offline fixtures and selected review outputs. To create real snapshots on a new installation, use live mode with network access. Set `SEC_CONTACT_EMAIL` in the local `.env` using the names in `.env.example`. Alpha Vantage credentials are optional. A failed market request is displayed as unavailable. The input snapshot IDs, actual dates and source statuses are written into the run outputs.

Executed notebooks are written under `outputs/notebooks/MODE/`. Analysis exports and supervisor samples are under `outputs/exports/MODE/TICKER/RUN/` and `outputs/supervisor_review/MODE/TICKER/RUN/`. Use the source-status and evidence fields to select the correct run. Build the distributable archive with `python scripts/package_project.py`. The notebook test uses the same headless runner as a fresh installation.
