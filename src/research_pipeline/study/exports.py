"""Publish the tables, review templates, and manifest for a disclosure run."""

from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pandas as pd

from ..storage import save_json
from ..storage.raw import file_hash
from ..storage.warehouse import literal
from .review import EVENT_FIELDS, LINK_FIELDS


def publish_study(
    destination, run, evidence, panel, tables, filings, events, *, review_dir, news_file
):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as temp:
        staged = Path(temp) / "study"
        staged.mkdir()
        _write_study(
            staged,
            run,
            evidence,
            panel,
            tables,
            filings,
            events,
            review_dir=review_dir,
            news_file=news_file,
        )
        staged.rename(destination)


def _write_study(
    out, run, evidence, panel, tables, filings, events, *, review_dir, news_file
):
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.register("study_panel", panel)
        db.execute(
            f"COPY study_panel TO {literal(out / 'company_days.parquet')} (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    for name, table in tables.items():
        table.to_csv(out / (name + ".csv"), index=False)
    template = filings[["ticker", "accession_number"]].assign(
        assessment="pending", filing_review_complete="false"
    )
    template.reindex(columns=EVENT_FIELDS, fill_value="").to_csv(
        out / "events_template.csv", index=False
    )
    filings.drop(columns=["filing_text"]).to_csv(
        out / "filing_inventory.csv", index=False
    )
    events.to_csv(out / "reviewed_events.csv", index=False)
    pd.DataFrame(columns=LINK_FIELDS).to_csv(out / "links_template.csv", index=False)
    review_paths = (
        [review_dir / name for name in ("events.csv", "links.csv")]
        if review_dir
        else []
    )
    inputs = {
        str(path): file_hash(path)
        for path in [*review_paths, news_file]
        if path and path.is_file()
    }
    save_json(
        out / "manifest.json",
        {"data_run_id": run, "evidence": evidence, "inputs": inputs},
    )
