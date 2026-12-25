"""Read and describe study runs and their immutable provider generations."""

import json
from pathlib import Path

import duckdb
import pandas as pd

SOURCES = ("stocktwits", "sec", "market")


def read_table(root, receipt, table):
    """Read an immutable provider table using the path relative to the project."""
    path = root / receipt["directory"] / (table + ".parquet")
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        return db.read_parquet(str(path)).df()


def read_run(root: Path, run: str):
    """Open the manifest of a previously completed data notebook run."""
    run_id = run
    if len(run_id) != 32 or any(ch not in "0123456789abcdef" for ch in run_id):
        raise ValueError("Supply the run ID printed by the data notebook")
    path = root / "outputs/runs" / run_id / "manifest.json"
    return path, json.loads(path.read_text())


def release_receipt(root, source_root, release, coverage=()):
    path = source_root / release["directory"]
    receipt = {
        "directory": str(path.resolve().relative_to(root)),
        "run_id": release["run_id"],
        "counts": release["counts"],
        "quality": release["quality"],
        "coverage": list(coverage),
    }
    if release["provider"] == "stocktwits":
        with duckdb.connect() as db:
            bodies, timestamped, usable = db.execute(
                """SELECT count(body_source_file), count(created_at_utc),
                          count(*) FILTER (WHERE created_at_utc IS NOT NULL AND
                          nullif(trim(message_body), '') IS NOT NULL)
                   FROM read_parquet(?)""",
                [str(path / "messages.parquet")],
            ).fetchone()
        receipt["checks"] = {
            "joined_bodies": bodies,
            "with_exact_timestamp": timestamped,
            "usable_messages": usable,
        }
    return receipt


def pinned_sources(root, config):
    paths = json.loads((root / config.cache_pins).read_text())
    output = {}
    for ticker in config.tickers:
        output[ticker] = {}
        for source in SOURCES:
            receipts = []
            for pin in paths.get(ticker, {}).get(source, []):
                path = (root / pin["directory"]).resolve()
                if not path.is_relative_to(root):
                    raise ValueError("Provider generation must be within the project")
                release = json.loads((path / "processing_manifest.json").read_text())
                if (release["ticker"], release["provider"]) != (ticker, source) or (
                    path.name != release["run_id"]
                ):
                    raise ValueError(
                        "Pinned generation does not match ticker, source and run ID"
                    )
                if source == "sec" and not set(config.forms) <= set(
                    release["quality"]["forms"]
                ):
                    raise ValueError(
                        "Pinned SEC generation lacks forms required by the study"
                    )
                receipts.append(
                    {
                        **release_receipt(
                            root,
                            root,
                            release | {"directory": str(path.relative_to(root))},
                            pin.get("coverage", []),
                        ),
                    }
                )
            output[ticker][source] = {
                "status": "available" if receipts else "unavailable",
                "releases": receipts,
            }
    return output


def source_summary(manifest):
    """One row per issuer, source and immutable release, with measured coverage bounds."""
    rows = []
    table_for = {"stocktwits": "messages", "sec": "filings", "market": "daily_prices"}
    for ticker, sources in manifest["sources"].items():
        for source, result in sources.items():
            for receipt in result["releases"] or [{}]:
                quality = receipt.get("quality", {})
                rows.append(
                    dict(
                        ticker=ticker,
                        source=source,
                        status=result["status"],
                        generation=receipt.get("run_id"),
                        start=quality.get("start"),
                        end=quality.get("end"),
                        coverage=receipt.get("coverage", []),
                        records=receipt.get("counts", {}).get(table_for[source]),
                        detail=result.get("error"),
                        **receipt.get("checks", {}),
                    )
                )
    table = pd.DataFrame(rows)
    table["records"] = table.records.astype("Int64")
    return table
