"""Audit the full selected CSV objects and their date and identifier envelopes."""

import csv
import itertools
from collections import defaultdict

import duckdb
import pandas as pd

from .aapl_output import load, utc_span
from .providers.body_csv import select_bodies
from .storage import save_json


def validate_shards(cache, reports, config):
    entries = load(reports / "s3_selected_downloads.json", [])
    plan = load(reports / "extraction_plan.json", {"experiments": {}})
    inventory = {
        r["remote_object_key"]: r
        for r in entries
        if r.get("download_status") == "complete"
    }
    extractions = load(cache / "extractions.json", {})
    body_scans = {
        url: stats
        for release in extractions.values()
        for url, stats in release.get("quality", {}).get("body_scans", {}).items()
    }
    results, details = {}, {}
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET memory_limit = ?", [config["duckdb_memory_limit"]])
        db.execute("SET threads=2")
        view = """read_csv(?, header=true, all_varchar=true, parallel=false, delim=',',
                             quote='"', escape='"', max_line_size=16777216, buffer_size=33554432)"""
        for key, entry in inventory.items():
            feature = "/feature_wo_messages/" in key
            if not feature:
                scan = body_scans.get(entry["source_url"])
                if scan is None:
                    _, scan = select_bodies(
                        cache / entry["local_path"], (), entry["local_path"]
                    )
                details[key] = scan
                continue
            if feature:
                date_cols = """
                    , min(try_cast(created_at AS TIMESTAMPTZ)) FILTER (WHERE length(message_id)=9) AS nine_digit_first_utc
                    , max(try_cast(created_at AS TIMESTAMPTZ)) FILTER (WHERE length(message_id)=9) AS nine_digit_last_utc
                    , count(*) FILTER (WHERE try_cast(created_at AS TIMESTAMPTZ) IS NULL) AS invalid_timestamps
                """
            query = f"""SELECT count(*), count(*) FILTER (WHERE NOT regexp_full_match(message_id,'[0-9]+')),
                         min(try_cast(message_id AS BIGINT)), max(try_cast(message_id AS BIGINT)),
                         min(try_cast(message_id AS BIGINT)) FILTER (WHERE length(message_id)=9),
                         max(try_cast(message_id AS BIGINT)) FILTER (WHERE length(message_id)=9)
                         {date_cols}
                         FROM {view}"""
            row = db.execute(query, [str(cache / entry["local_path"])]).fetchone()
            columns = [
                "rows",
                "nondecimal_ids",
                "min_numeric_id",
                "max_numeric_id",
                "min_nine_digit_id",
                "max_nine_digit_id",
                "first_nine_digit_timestamp_utc",
                "last_nine_digit_timestamp_utc",
                "invalid_timestamps",
            ]
            details[key] = {
                name: str(val) if hasattr(val, "isoformat") else val
                for name, val in zip(columns, row)
            }
    with (reports / "selected_shard_validation.csv").open("w") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "key",
                *next(
                    iter(details.values()),
                    {
                        "rows": None,
                        "min_numeric_id": None,
                        "max_numeric_id": None,
                    },
                ),
            ],
        )
        writer.writeheader()
        writer.writerows({"key": key, **metrics} for key, metrics in details.items())

    for name, keys in plan["experiments"].items():
        setting = config[name]
        lo, hi = utc_span(setting["start"], setting["end"])
        metadata = sorted(
            (
                details[key]
                for key in keys
                if key in details and "/feature_wo_messages/" in key
            ),
            key=lambda d: d["min_nine_digit_id"] or 0,
        )
        if metadata:
            start = pd.Timestamp(metadata[0]["first_nine_digit_timestamp_utc"])
            end = pd.Timestamp(metadata[-1]["last_nine_digit_timestamp_utc"])
        else:
            start = end = pd.NaT
        envelope = bool(pd.notna(start) and start <= lo and end >= hi)
        order = all(
            a["max_nine_digit_id"] < b["min_nine_digit_id"]
            for a, b in itertools.pairwise(metadata)
        )
        complete_scan = all(key in details for key in keys)
        results[name] = {
            "scope_verified": bool(envelope and order and complete_scan),
            "selected_shards_all_read": complete_scan,
            "metadata_start_utc": str(start),
            "metadata_end_utc": str(end),
            "numeric_envelopes_ordered": order,
            "selected_metadata_brackets_scope": envelope,
            "requested_start_utc": str(lo),
            "requested_end_exclusive_utc": str(hi),
        }
    save_json(reports / "shard_validation.json", results)
    return results


def inventory_summary(reports):
    manifest = load(reports / "s3_landmarks.json", {"objects": []})
    groups = defaultdict(list)
    for obj in manifest["objects"]:
        groups[obj["group"]].append(obj)
    result = []
    for group, objects in sorted(groups.items()):
        probes = [p for obj in objects for p in obj["probes"]]
        dates = [p[k] for p in probes for k in ("min_time", "max_time") if p.get(k)]
        ids = [p[k] for p in probes for k in ("min_id", "max_id") if p.get(k)]
        result.append(
            {
                "group": group,
                "objects": len(objects),
                "object_bytes": sum(obj["size"] for obj in objects),
                "format": "plain CSV",
                "columns": " | ".join(
                    next((o["columns"] for o in objects if o.get("columns")), [])
                ),
                "min_probed_id": min(ids, key=int, default=None),
                "max_probed_id": max(ids, key=int, default=None),
                "earliest_probed_timestamp": min(dates, default=None),
                "latest_probed_timestamp": max(dates, default=None),
                "probe_ranges": len(probes),
                "probe_errors": sum("error" in p for p in probes),
                "requested_probe_bytes": sum(p["length"] for p in probes),
                "sampled_nonnumeric_order_ranges": sum(
                    p.get("numeric_order") is False for p in probes
                ),
                "sampled_nonlexical_order_ranges": sum(
                    p.get("lexical_order") is False for p in probes
                ),
            }
        )
    return result
