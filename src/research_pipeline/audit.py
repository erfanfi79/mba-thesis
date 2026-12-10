"""Run a bounded historical S3 audit or preserve the sampled bytes locally."""
from __future__ import annotations

import argparse
import fcntl
import json
import logging
import shutil
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path
from xml.etree.ElementTree import ParseError
from csv import Error as CSVError

import yaml

from .quality import complete_rows, profile, ticker_evidence
from .report import csv_bytes, write_reports
from .s3 import Object, PublicS3
from .storage import SampleStore, digest, now, publish

ERRORS = (OSError, ValueError, CSVError, ParseError)


def choose(objects: list[Object], count: int) -> list[Object]:
    """Evenly spaced names in lexicographic order, including both ends for count >= 2."""
    ordered = sorted(objects, key=lambda obj: obj.key)
    n = min(len(ordered), count)
    if n < 2:
        return ordered[:n]
    return [ordered[i * (len(ordered) - 1) // (n - 1)] for i in range(n)]


def run(root: Path, s3: PublicS3, settings: dict, mode: str) -> dict:
    if mode not in {"audit", "sample"}:
        raise ValueError("Select audit or sample")
    count, width, budget = (settings[k] for k in ("shards_per_group", "bytes_per_shard", "total_sample_bytes"))
    if not all(type(v) is int and v > 0 for v in (count, width, budget)):
        raise ValueError("Sample limits must be positive integers")
    manifests = root / "data/manifests"
    manifests.mkdir(parents=True, exist_ok=True)
    with (manifests / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _run(root, s3, mode, count, width, budget, settings.get("ticker"))


def _run(root: Path, s3: PublicS3, mode: str, count: int, width: int, budget: int, ticker: str | None) -> dict:
    folder = root / "outputs/reports"
    if mode == "audit":
        folder /= "audit"
    report = dict(timestamp_utc=now(), mode=mode, source=f"s3://{s3.bucket}/{s3.prefix}",
                  status="failed", inventory=None, free_disk_bytes=shutil.disk_usage(root).free,
                  shards_per_group=count, bytes_per_shard=width, budget_bytes=budget,
                  groups={}, errors=[])
    try:
        objects = s3.inventory()
        total = sum(obj.size for obj in objects)
        publish(folder / "stocktwits_s3_inventory.csv", csv_bytes(
            ["key", "size", "etag", "last_modified", "group"], map(asdict, objects)))
        report["inventory"] = dict(objects=len(objects), bytes=total,
                                   csv_shards=sum(o.key.lower().endswith(".csv") for o in objects),
                                   raw_space_shortfall_bytes=max(0, total-report["free_disk_bytes"]))
        groups = defaultdict(list)
        for obj in objects:
            groups[obj.group].append(obj)
        plan = []
        for group, items in groups.items():
            csvs = [o for o in items if o.key.lower().endswith(".csv")]
            report["groups"][group] = dict(objects=len(items), bytes=sum(o.size for o in items),
                                           csv_shards=len(csvs), sample_rows=0, samples=[])
            plan.extend(choose(csvs, count))
        if not plan:
            raise ValueError("No CSV objects found under the listed prefix")
        required = sum(min(obj.size, width) for obj in plan)
        report["planned_bytes"] = required
        if required > budget:
            raise ValueError(f"Plan needs {required} bytes, budget is {budget}. No sample read.")
        store = SampleStore(root) if mode == "sample" else None
        sample_ids = defaultdict(set)
        ticker_ids = set()
        for index, obj in enumerate(plan, 1):
            length = min(width, obj.size)
            logging.info("%s %d/%d %s (%d bytes)", mode, index, len(plan), obj.key, length)
            try:
                if store:
                    raw, entry = store.fetch(s3, obj, length)
                else:
                    raw = s3.read_prefix(obj, length)
                whole = length == obj.size
                columns, rows, bad_width = complete_rows(raw, whole)
                q = profile(obj.group, columns, rows, bad_width)
                sample_ids[obj.group].update(r["message_id"] for r in rows if r.get("message_id"))
                if obj.group == "symbols" and ticker:
                    matching, q["ticker_evidence"] = ticker_evidence(rows, ticker)
                    ticker_ids.update(matching)
                sample = dict(key=obj.key, object_bytes=obj.size, byte_range=[0, length-1],
                              whole_object=whole, etag=obj.etag, sha256=digest(raw), quality=q)
                if store:
                    local = Path(entry["local_path"])
                    processed = Path("data/processed/stocktwits") / local.parent.name / (local.name + ".csv")
                    publish(root / processed, csv_bytes(columns, rows))
                    sample.update(raw_path=str(local), processed_path=str(processed))
                # Minimal sample rows for the report. Full rows are in local processed copies.
                sample["sample_rows_preview"] = [
                    {k: v for k, v in row.items() if k in {"message_id", "created_at", "sentiment", "symbol", "length"}}
                    for row in rows[:2]]
                info = report["groups"][obj.group]
                info["sample_rows"] += len(rows)
                info["samples"].append(sample)
                if not rows:
                    report["errors"].append({"key": obj.key, "error": "No complete sample records"})
            except ERRORS as exc:
                report["errors"].append({"key": obj.key, "error": str(exc)})
        if "messages" in sample_ids:
            bodies = sample_ids["messages"]
            report["sample_id_overlap"] = {
                g: dict(unique_ids=len(ids), matched_to_message_sample=len(ids & bodies),
                        absent_from_message_sample=len(ids - bodies),
                        message_ids_absent_from_group_sample=len(bodies - ids))
                for g, ids in sample_ids.items() if g != "messages"}
            if "symbols" in sample_ids and ticker:
                report["ticker_probe"] = dict(ticker=ticker, sample_symbol_ids=len(ticker_ids),
                                              bodies_in_message_sample=len(ticker_ids & bodies))
        report["status"] = "partial" if report["errors"] else "complete"
    except ERRORS as exc:
        report["errors"].append({"error": str(exc)})
    write_reports(folder, report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["audit", "sample"], nargs="?", default="audit")
    parser.add_argument("--config", type=Path, default=Path("config/stocktwits.yaml"))
    parser.add_argument("--ticker", help="Optional ticker probe")
    parser.add_argument("--root", type=Path, default=Path("."))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = yaml.safe_load(args.config.read_text())
    if args.ticker:
        settings["ticker"] = args.ticker
    result = run(args.root, PublicS3(settings["bucket"], settings["prefix"]), settings, args.mode)
    print(json.dumps({k: result[k] for k in ("mode", "status", "inventory", "errors")}, indent=2))
    return int(result["status"] != "complete")


if __name__ == "__main__":
    raise SystemExit(main())
