"""Run acquisition from Jupyter and pin the provider generations in one manifest.

Use run_data(root, config), then pass its manifest path to the disclosure notebook.
Each source has its own status. Confirmed cached intervals and observed rows are distinct.
"""

import json
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import duckdb
import pandas as pd
import yaml
from botocore.exceptions import BotoCoreError, ClientError

from ..config import StudyConfig
from ..providers.market import MarketDataProvider
from ..providers.sec import SECProvider
from ..providers.selection import (
    BoundedArchive,
    body_candidates,
    metadata_candidates,
    targeted_ids,
)
from ..providers.stocktwits import HistoricalStockTwitsProvider
from ..settings import sec_agent
from ..storage import now, save_json
from .fixtures import SYMBOLS, FixtureSources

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


def _receipt(root, source_root, release, coverage=()):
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


def _pinned(root, config):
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
                        **_receipt(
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


def _span(start, stop, zone):
    return [
        pd.Timestamp(d, tz=zone).tz_convert("UTC").isoformat() for d in (start, stop)
    ]


def _acquire(root, cache, config):
    first, last = config.dates
    post_start = first - timedelta(days=config.feature_days)
    post_stop = last + timedelta(days=1)
    sec_start = first - timedelta(days=config.baseline_days)
    sec_stop = last + timedelta(days=config.horizon_days)
    fixture = FixtureSources(cache) if config.mode == "fixture" else None
    if fixture and not set(config.tickers) <= set(SYMBOLS):
        raise ValueError("Fixture mode uses the synthetic SYNTHA and SYNTHB issuers")
    post_span = _span(post_start, post_stop, config.timezone) if fixture else []
    output, acquisition = {}, {}
    objects = None
    if config.mode == "live":
        if not config.confirm_live:
            raise ValueError(
                "Set confirm_live=True in the notebook to use live sources"
            )
        settings = yaml.safe_load((root / "config/stocktwits.yaml").read_text())
        archive = BoundedArchive(cache, settings, config.download_budget_bytes)
        metadata_start, metadata_end = (
            pd.Timestamp(ts).date()
            for ts in _span(post_start, post_stop, config.timezone)
        )
        try:
            catalog = archive.catalogue(
                cache / "s3_catalogue.json", config.probe_bytes, config.probe_workers
            )
            feature_plan = metadata_candidates(catalog, metadata_start, metadata_end)
            features = archive.fetch(
                feature_plan, stage_ceiling=config.download_budget_bytes // 2
            )
            identifiers = targeted_ids(
                cache, features, config.tickers, metadata_start, metadata_end
            )
            body_plan = body_candidates(catalog, identifiers)
            objects = features + archive.fetch(body_plan)
            acquisition.update(
                feature_candidates=[row["key"] for row in feature_plan],
                body_candidates=[row["key"] for row in body_plan],
                targeted_ids=len(identifiers),
                inspected_objects=[row["remote_object_key"] for row in objects],
            )
        except (OSError, ValueError, BotoCoreError, ClientError) as exc:
            acquisition["source_error"] = str(exc)
        acquisition.update(
            bytes_reserved=archive.bytes_reserved,
            budget=archive.budget,
            unresolved=archive.errors,
        )

    def collect(operation, scope=()):
        try:
            release = operation()
        except (OSError, ValueError) as exc:
            return {"status": "unavailable", "error": str(exc), "releases": []}
        return {
            "status": "available",
            "releases": [_receipt(root, cache, release, scope)],
        }

    for ticker in config.tickers:
        stocktwits = HistoricalStockTwitsProvider(cache)
        sec = (
            (
                lambda: SECProvider(
                    cache, "Synthetic fixture research@example.invalid", fixture.sec
                )
            )
            if fixture
            else (lambda: SECProvider(cache, sec_agent(root)))
        )
        stocktwits_result = {"status": "unavailable", "releases": []}
        if fixture or objects:
            stocktwits_result = collect(
                lambda stocktwits=stocktwits, ticker=ticker: stocktwits.extract(
                    ticker,
                    csv_root=fixture.csv_root if fixture else None,
                    objects=objects,
                    start_date=(post_start - timedelta(days=1)).isoformat(),
                    end_date=post_stop.isoformat(),
                    scope="synthetic fixture"
                    if fixture
                    else "bounded S3 candidate files",
                    memory_limit="512MB",
                    normalize_body_records=True,
                ),
                [post_span] if fixture else [],
            )
            if stocktwits_result["status"] == "available" and not fixture:
                stocktwits_result["status"] = "partial"
        elif acquisition:
            stocktwits_result["error"] = acquisition.get(
                "source_error", "No usable metadata objects"
            )
        output[ticker] = {
            "stocktwits": stocktwits_result,
            "sec": collect(
                lambda sec=sec, ticker=ticker: sec().download(
                    ticker,
                    (sec_start - timedelta(days=1)).isoformat(),
                    (sec_stop + timedelta(days=7)).isoformat(),
                    config.forms,
                ),
                [_span(sec_start, sec_stop, config.timezone)],
            ),
            "market": {"status": "disabled", "releases": []},
        }
        if config.market_provider:
            if fixture and config.market_provider != "yahoo":
                raise ValueError(
                    "Fixture market transport uses the Yahoo response format"
                )
            market = (
                MarketDataProvider(cache, config.market_provider, fixture.market)
                if fixture
                else (MarketDataProvider(cache, config.market_provider))
            )
            output[ticker]["market"] = collect(
                lambda market=market, ticker=ticker: market.download(
                    ticker, post_start.isoformat(), last.isoformat()
                )
            )
    return output, acquisition


def run_data(root: Path, config: StudyConfig):
    """Acquire fixture/live sources or pin existing releases, then publish a manifest."""
    root = root.resolve()
    run_id = uuid4().hex
    cache = root / (
        "data/cache/study-fixtures"
        if config.mode == "fixture"
        else "data/cache/study-live"
    )
    if config.mode == "fixture":
        cache = cache / run_id
    if config.mode == "cached":
        sources, acquisition = _pinned(root, config), {}
    else:
        sources, acquisition = _acquire(root, cache, config)
    manifest = {
        "version": 1,
        "run_id": run_id,
        "created_at": now(),
        "config": asdict(config),
        "evidence": "SYNTHETIC FIXTURE" if config.mode == "fixture" else "REAL",
        "sources": sources,
        "acquisition": acquisition,
    }
    save_json(root / "outputs/runs" / run_id / "manifest.json", manifest)
    return manifest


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
