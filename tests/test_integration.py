"""Integration checks with explicit provenance and opt-in network access."""

import csv
import hashlib
import json
import os
from pathlib import Path

import pytest

from research_pipeline.quality import complete_rows
from research_pipeline.s3 import PublicS3

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "archive/pilots/dal/stocktwits_audit"


@pytest.mark.skipif(
    not (ROOT / "data/raw/stocktwits").exists(), reason="requires a saved real sample"
)
def test_saved_sample_matches_audit_inventory_and_processed_rows():
    audit = json.loads(
        (REPORTS / "audit/stocktwits_feasibility_report.json").read_text()
    )
    sample = json.loads((REPORTS / "stocktwits_feasibility_report.json").read_text())
    manifest = json.loads(
        (ROOT / "data/manifests/stocktwits_downloads.json").read_text()
    )
    complete = {
        e["local_path"]: e for e in manifest if e["download_status"] == "complete"
    }
    assert audit["status"] == sample["status"] == "complete"
    with (REPORTS / "stocktwits_s3_inventory.csv").open(newline="") as f:
        inventory = {r["key"]: r for r in csv.DictReader(f)}
    assert len(inventory) == sample["inventory"]["objects"]
    assert (
        sum(int(r["size"]) for r in inventory.values()) == sample["inventory"]["bytes"]
    )
    for group, info in sample["groups"].items():
        hashes = {s["key"]: s["sha256"] for s in audit["groups"][group]["samples"]}
        assert len(info["samples"]) == min(
            info["csv_shards"], sample["shards_per_group"]
        )
        for s in info["samples"]:
            e = complete[s["raw_path"]]
            assert e["etag"] == inventory[s["key"]]["etag"]
            raw = (ROOT / s["raw_path"]).read_bytes()
            assert len(raw) == e["file_size"] == s["byte_range"][1] + 1
            assert (
                hashlib.sha256(raw).hexdigest()
                == e["sha256"]
                == s["sha256"]
                == hashes[s["key"]]
            )
            header, rows, bad = complete_rows(raw, s["whole_object"])
            with (ROOT / s["processed_path"]).open(newline="") as f:
                reader = csv.DictReader(f)
                assert reader.fieldnames == header and list(reader) == rows
            assert (
                len(rows) == s["quality"]["rows"]
                and bad == s["quality"]["wrong_width_rows"]
            )


@pytest.mark.skipif(
    os.getenv("LIVE_STOCKTWITS_S3") != "1", reason="opt-in public S3 network test"
)
def test_anonymous_s3_listing_and_conditional_range():
    s3 = PublicS3("stocktwits-nyu", "dataset/v1/data/csv/")
    objects = s3.inventory()
    obj = next(o for o in objects if o.size >= 4096 and o.key.endswith(".csv"))
    raw = s3.read_prefix(obj, 4096)
    columns, rows, bad = complete_rows(raw, whole=False)
    assert len(raw) == 4096 and columns and rows and bad == 0
