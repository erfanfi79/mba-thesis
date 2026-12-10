"""Bounded S3 planning. Landmarks rank candidates and cannot certify archive coverage."""

import json
from bisect import bisect_left
from collections import Counter
from datetime import date
from pathlib import Path

import duckdb
from botocore.exceptions import BotoCoreError, ClientError

from ..acquisition import file_hash
from ..storage import save_json
from .s3_files import HistoricalS3Provider
from .s3_probe import probe_inventory
from .stocktwits import symbols_in


def metadata_candidates(catalog, start, end):
    """Select time-bracketed feature shards and neighbors within each ID width."""
    features = sorted(
        (row for row in catalog if row["group"] == "feature_wo_messages"),
        key=lambda row: row["key"],
    )
    by_width = {}
    for i, obj in enumerate(features):
        for probe in obj["probes"]:
            for width, times in probe.get("times_by_id_width", {}).items():
                by_width.setdefault(width, []).extend(
                    (date.fromisoformat(ts[:10]), i) for ts in times
                )
    ranked = {}
    for anchors in by_width.values():
        hits = [i for day, i in anchors if start <= day <= end]
        below = [item for item in anchors if item[0] < start]
        above = [item for item in anchors if item[0] > end]
        if hits:
            for i in set(hits):
                ranked[i] = 0
                for neighbor in (i - 1, i + 1):
                    if 0 <= neighbor < len(features):
                        ranked.setdefault(neighbor, 1)
        elif below and above:
            for distance, i in (
                (start - max(below)[0], max(below)[1]),
                (min(above)[0] - end, min(above)[1]),
            ):
                ranked[i] = min(ranked.get(i, float("inf")), distance.days + 1)
    return [features[i] for i in sorted(ranked, key=lambda i: (ranked[i], i))]


def body_candidates(catalog, identifiers):
    """Find candidate body files by lexical identifier envelopes, with adjacent shards."""
    ids = sorted(identifiers)
    bodies = sorted(
        (row for row in catalog if row["group"] == "messages"),
        key=lambda row: row["key"],
    )
    if not ids:
        return []
    anchors = []
    for i, row in enumerate(bodies):
        head = row["probes"][0].get("first_id")
        if head:
            anchors.append((head, i))
    anchors.sort()
    keys = [key for key, _ in anchors]
    likely, neighbors = Counter(), set()
    for identifier in ids:
        k = bisect_left(keys, identifier)
        primary = k if k < len(keys) and keys[k] == identifier else k - 1
        if 0 <= primary < len(anchors):
            likely[anchors[primary][1]] += 1
        for _, i in anchors[max(0, k - 1) : k + 1]:
            neighbors.add(i)
    order = [i for i, _ in likely.most_common()] + sorted(neighbors - likely.keys())
    return [bodies[i] for i in order]


def targeted_ids(root, entries, tickers, start, end):
    """Read selected feature metadata and return the exact message IDs for the study."""
    if not entries:
        return set()
    files = [str(root / entry["local_path"]) for entry in entries]
    term_filters = " OR ".join("contains(upper(symbol_list), ?)" for _ in tickers)
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET memory_limit='512MB'")
        db.execute("SET threads=2")
        rows = db.execute(
            f"""SELECT message_id, symbol_list
            FROM read_csv(?, header=true, all_varchar=true, parallel=false,
                delim=',', quote='"', escape='"', buffer_size=33554432)
            WHERE try_cast(left(created_at,10) AS DATE) BETWEEN ? AND ?
            AND ({term_filters})""",
            [files, start, end, *tickers],
        ).fetchall()
    return {
        identifier
        for identifier, labels in rows
        if identifier and set(tickers).intersection(symbols_in(labels, None))
    }


class BoundedArchive:
    """Reuse cached versions and debit probes and each transfer from one run budget."""

    def __init__(self, root: Path, settings, budget):
        self.provider = HistoricalS3Provider(
            root, settings["bucket"], settings["prefix"], retry_attempts=1
        )
        self.budget = budget
        self.bytes_reserved = 0
        self.errors = []

    def catalogue(self, path, width, workers):
        self.objects = {
            obj.key: obj
            for obj in self.provider.s3.inventory(page_size=200)
            if obj.group in {"feature_wo_messages", "messages"}
            and obj.key.endswith(".csv")
            and obj.size
        }
        if path.is_file():
            saved = json.loads(path.read_text())
            current = {key: obj.etag for key, obj in self.objects.items()}
            if (
                saved.get("version") == 2
                and saved["width"] == width
                and {obj["key"]: obj["etag"] for obj in saved["objects"]} == current
            ):
                return saved["objects"]
        objects = list(self.objects.values())
        # A probe can issue up to three attempts and reads one extra byte to detect overrun.
        required = sum(9 * (min(width, obj.size) + 1) for obj in objects)
        if required > self.budget - self.bytes_reserved:
            raise ValueError("S3 probe plan exceeds the remaining run budget")
        self.bytes_reserved += required
        catalog = probe_inventory(
            self.provider.s3,
            objects,
            width=width,
            workers=workers,
            byte_budget=required,
        )
        if not any(probe.get("error") for row in catalog for probe in row["probes"]):
            save_json(path, {"version": 2, "width": width, "objects": catalog})
        return catalog

    def fetch(self, candidates, *, stage_ceiling=None):
        """Return verified entries and record any planned file that could not be read."""
        entries = []
        ceiling = (
            self.budget if stage_ceiling is None else min(self.budget, stage_ceiling)
        )
        root = self.provider.root
        for row in candidates:
            obj = self.objects[row["key"]]
            url = f"s3://{self.provider.s3.bucket}/{obj.key}"
            old = self.provider.archive.previous(url, obj.etag)
            if old:
                path = root / old["local_path"]
                if path.is_file() and path.stat().st_size == obj.size:
                    if file_hash(path) != old["sha256"]:
                        self.errors.append(
                            {"key": obj.key, "reason": "cached_checksum_mismatch"}
                        )
                        continue
                    entries.append(old)
                    continue
            if obj.size + self.bytes_reserved > ceiling:
                self.errors.append({"key": obj.key, "reason": "budget_exhausted"})
                continue
            self.bytes_reserved += obj.size
            try:
                entries.extend(self.provider.download_objects([obj], range_workers=3))
            except (OSError, ValueError, BotoCoreError, ClientError) as exc:
                self.errors.append({"key": obj.key, "reason": type(exc).__name__})
        return entries
