"""Run acquisition and produce reproducible AAPL feasibility artifacts."""

import argparse
import csv
import shutil
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

import duckdb
import yaml
from botocore.exceptions import BotoCoreError, ClientError

from research_pipeline.aapl_analysis import read_release
from research_pipeline.aapl_audit import reproduce_baseline
from research_pipeline.aapl_delivery import (
    archive_edgar,
    archive_project,
    delivery_index,
    manifests,
    validate_edgar,
)
from research_pipeline.aapl_figures import draw_figures
from research_pipeline.aapl_market import STOCKDISTFIT
from research_pipeline.aapl_output import load, run_outputs
from research_pipeline.aapl_reports import write_reports
from research_pipeline.aapl_validate import validate_shards
from research_pipeline.acquisition import Archive, file_hash, http_chunks
from research_pipeline.providers.market import MarketDataProvider
from research_pipeline.providers.s3_files import HistoricalS3Provider
from research_pipeline.providers.s3_probe import probe_inventory
from research_pipeline.providers.sec import SECProvider
from research_pipeline.providers.stocktwits import HistoricalStockTwitsProvider
from research_pipeline.report import csv_bytes
from research_pipeline.s3 import Object, PublicS3
from research_pipeline.settings import sec_agent
from research_pipeline.storage import now, publish, save_json

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs/aapl_feasibility"
CACHE = ROOT / "data/cache/aapl-feasibility"


def discover(config):
    s3 = PublicS3(config["bucket"], config["prefix"])
    objects = s3.inventory(page_size=config["listing_page_size"])
    rows = [asdict(obj) for obj in objects]
    publish(OUT / "reports/s3_inventory.csv", csv_bytes(list(rows[0]), rows))
    print(f"Listed {len(objects)} S3 objects.", flush=True)
    results = probe_inventory(
        s3,
        objects,
        width=config["probe_bytes"],
        workers=config["probe_workers"],
        byte_budget=config["probe_budget_bytes"],
    )
    save_json(
        OUT / "reports/s3_landmarks.json",
        {"retrieved_at_utc": now(), "objects": results},
    )
    print(f"Saved {len(results)} sets of S3 landmarks.", flush=True)


def extract(config):
    with (OUT / "reports/s3_inventory.csv").open(newline="") as file:
        inventory = {
            row["key"]: Object(**(row | {"size": int(row["size"])}))
            for row in csv.DictReader(file)
        }
    selections = {}
    for name in ("experiment_2", "experiment_3"):
        settings = config[name]
        prefix = config["prefix"]
        keys = [
            f"{prefix}feature_wo_messages/feature_wo_messages_{i:03}.csv"
            for i in settings["feature_shards"]
        ]
        keys.extend(f"{prefix}messages/msg_{i:03}.csv" for i in settings["body_shards"])
        selections[name] = keys
    selected_keys = dict.fromkeys(key for keys in selections.values() for key in keys)
    objects = [inventory[key] for key in selected_keys]
    transfer = sum(obj.size for obj in objects)
    if transfer > config["download_budget_bytes"]:
        raise ValueError(f"{transfer:,} bytes exceed budget")
    disk = transfer + sum(
        sorted((obj.size for obj in objects), reverse=True)[
            : config["download_workers"]
        ]
    )
    if disk > shutil.disk_usage(CACHE).free:
        raise ValueError(
            f"Need {disk:,} bytes of disk for raw files and resumable staging"
        )
    save_json(
        OUT / "reports/extraction_plan.json",
        {
            "planned_at_utc": now(),
            "unique_object_bytes": transfer,
            "disk_bound_bytes": disk,
            "memory_limit_per_duckdb_extraction": config["duckdb_memory_limit"],
            "range_buffer_bytes": config["download_workers"]
            * config["range_workers"]
            * config["range_chunk_bytes"],
            "files": [asdict(obj) for obj in objects],
            "experiments": selections,
            "selection_rule": "First six complete UTC days at the beginning of 2021, then a short "
            "interval surrounding the earliest eligible 10-Q acceptance. "
            "Selected from SEC metadata and S3 landmarks before screening text.",
        },
    )
    print(
        f"Bounded plan totals {transfer:,} object bytes; reserve {disk:,} disk bytes.",
        flush=True,
    )
    provider = HistoricalS3Provider(CACHE, config["bucket"], config["prefix"])

    def download(obj):
        try:
            print("Download", obj.key, obj.size, flush=True)
            (entry,) = provider.download_objects(
                [obj],
                chunk_size=config["range_chunk_bytes"],
                range_workers=config["range_workers"],
            )
            return entry
        except (OSError, ValueError, BotoCoreError, ClientError) as exc:
            return {"error": str(exc), "remote_object_key": obj.key}

    results = {}
    entries = {}
    with ThreadPoolExecutor(max_workers=config["download_workers"]) as pool:
        futures = {obj.key: pool.submit(download, obj) for obj in objects}
        for name, keys in selections.items():
            settings = config[name]
            for key in keys:
                entries[key] = futures[key].result()
                save_json(
                    OUT / "reports/s3_selected_downloads.json", list(entries.values())
                )
            results[name] = process_experiment(
                config, name, [entries[key] for key in keys]
            )
            save_json(CACHE / "extractions.json", results)
            print(
                name,
                results[name].get("counts", results[name].get("error")),
                flush=True,
            )


def process_experiment(config, name, entries):
    settings = config[name]
    available = [
        entry for entry in entries if entry.get("download_status") == "complete"
    ]
    if not any("/feature_wo_messages/" in e["remote_object_key"] for e in available):
        return {"error": "No planned feature metadata objects downloaded"}
    try:
        return HistoricalStockTwitsProvider(CACHE).extract(
            config["ticker"],
            objects=available,
            start_date=settings["start"],
            end_date=settings["end"],
            scope=name,
            memory_limit=config["duckdb_memory_limit"],
            normalize_body_records=True,
        )
    except (ValueError, OSError, csv.Error, duckdb.Error) as exc:
        return {"error": str(exc)}


def process_cached(config, experiment=None):
    plan = load(OUT / "reports/extraction_plan.json")
    archive = Archive(CACHE)
    entries = {}
    for obj in plan["files"]:
        key = obj["key"]
        url = f"s3://{config['bucket']}/{key}"
        old = archive.previous(url, obj["etag"])
        if old:
            path = CACHE / old["local_path"]
            if (
                path.is_file()
                and path.stat().st_size == obj["size"]
                and file_hash(path) == old["sha256"]
            ):
                entries[key] = old
                continue
        entries[key] = {
            "remote_object_key": key,
            "download_status": "unavailable",
            "reason": "No completed checksum-verified local source",
        }
    save_json(OUT / "reports/s3_selected_downloads.json", list(entries.values()))
    results = load(CACHE / "extractions.json", {})
    for name, keys in plan["experiments"].items():
        if experiment and name != experiment:
            continue
        results[name] = process_experiment(config, name, [entries[key] for key in keys])
        save_json(CACHE / "extractions.json", results)
        print(name, results[name].get("counts", results[name].get("error")), flush=True)


def sources(config):
    ticker, end = config["ticker"], config["end"]
    sec = SECProvider(CACHE, user_agent=sec_agent(ROOT))
    result = sec.download(ticker, config["sec_baseline_start"], end)
    save_json(CACHE / "sec.json", result)
    exhibits = []
    for filing in (
        read_release(CACHE, result, "filings")
        .query("filing_type == '8-K'")
        .itertuples()
    ):
        try:
            found = sec.exhibit_99_1(filing)
        except (OSError, ValueError) as exc:
            found = {"accession_number": filing.accession_number, "error": str(exc)}
        if found:
            exhibits.append(found)
    save_json(CACHE / "sec_exhibits.json", exhibits)
    try:
        market = MarketDataProvider(CACHE, config["market_provider"]).download(
            ticker, config["market_start"], end
        )
    except (OSError, ValueError) as exc:
        market = {"error": str(exc)}
        publish(
            CACHE / "stockdistfit_rda.response", b"".join(http_chunks(STOCKDISTFIT))
        )
    save_json(CACHE / "market.json", market)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "phase",
        choices=[
            "audit",
            "discover",
            "extract",
            "process",
            "sources",
            "report",
            "package",
        ],
    )
    parser.add_argument("--experiment", choices=["experiment_2", "experiment_3"])
    args = parser.parse_args()
    config = yaml.safe_load((ROOT / "config/aapl_feasibility.yaml").read_text())
    for path in (OUT / "reports", CACHE):
        path.mkdir(parents=True, exist_ok=True)
    if args.phase == "audit":
        reproduce_baseline(ROOT, CACHE, OUT / "reports")
    elif args.phase == "discover":
        discover(config)
    elif args.phase == "extract":
        extract(config)
    elif args.phase == "process":
        process_cached(config, args.experiment)
    elif args.phase == "sources":
        sources(config)
    elif args.phase == "report":
        validate_shards(CACHE, OUT / "reports", config)
        analysis = run_outputs(ROOT, CACHE, OUT, config)
        draw_figures(OUT, analysis)
        manifests(ROOT, CACHE, OUT)
        validate_edgar(CACHE, OUT)
        print(write_reports(ROOT, CACHE, OUT, config, analysis))
    elif args.phase == "package":
        from package_project import members

        print(archive_edgar(CACHE, OUT))
        print(archive_project(ROOT, OUT, members(ROOT)))
        delivery_index(OUT)


if __name__ == "__main__":
    main()
