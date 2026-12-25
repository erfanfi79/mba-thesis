"""Acquire study data and pin the provider generations in one manifest.

Use run_data(root, config), then pass its run ID to the disclosure notebook.
Each source has its own status. Confirmed cached intervals and observed rows are distinct.
"""

from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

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
from .manifests import pinned_sources, release_receipt


def _span(start, stop, zone):
    return [
        pd.Timestamp(d, tz=zone).tz_convert("UTC").isoformat() for d in (start, stop)
    ]


def _fetch_stocktwits(root, cache, config, post_start, post_stop):
    """Select and fetch one shared set of shards within the study budget."""
    objects = None
    acquisition = {}
    if not config.confirm_live:
        raise ValueError("Set confirm_live=True in the notebook to use live sources")
    settings = yaml.safe_load((root / "config/stocktwits.yaml").read_text())
    archive = BoundedArchive(cache, settings, config.download_budget_bytes)
    metadata_start, metadata_end = (
        pd.Timestamp(ts).date() for ts in _span(post_start, post_stop, config.timezone)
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
    return objects, acquisition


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
    objects, acquisition = (
        _fetch_stocktwits(root, cache, config, post_start, post_stop)
        if config.mode == "live"
        else (None, {})
    )
    output = {}

    def collect(operation, scope=()):
        try:
            release = operation()
        except (OSError, ValueError) as exc:
            return {"status": "unavailable", "error": str(exc), "releases": []}
        return {
            "status": "available",
            "releases": [release_receipt(root, cache, release, scope)],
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
        sources, acquisition = pinned_sources(root, config), {}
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
