"""Publish source provenance and package the shareable research files."""

import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pandas as pd

from .aapl_analysis import read_release
from .aapl_market import APPLE_ACTIONS, STOCKDISTFIT
from .aapl_output import load
from .acquisition import file_hash
from .report import csv_bytes
from .storage import publish

STOCKTWITS_DOC = "https://stocktwits-nyu.s3.us-west-2.amazonaws.com/dataset/README.md"
DOWNLOAD_FIELDS = [
    "source_name",
    "source_url",
    "source_version",
    "remote_object_key",
    "original_filename",
    "local_file_path_from_project",
    "object_size",
    "first_byte",
    "last_byte",
    "file_size",
    "etag",
    "sha256",
    "download_timestamp",
    "download_status",
    "error",
]


def manifests(root, cache, out):
    reports, data = out / "reports", out / "data"
    rows = []
    audit = load(root / "outputs/reports/stocktwits_feasibility_report.json", {})
    original = load(root / "data/manifests/stocktwits_downloads.json", [])
    sample_paths = {
        s["raw_path"] for group in audit["groups"].values() for s in group["samples"]
    }
    for entry in original:
        if (
            entry.get("local_path") in sample_paths
            and entry.get("download_status") == "complete"
        ):
            a, b = entry["byte_range"]
            rows.append(
                entry
                | {
                    "local_file_path_from_project": entry["local_path"],
                    "first_byte": a,
                    "last_byte": b,
                }
            )
    db = cache / "data/manifests/provider_downloads.sqlite"
    with closing(sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True)) as con:
        retrieved = [
            json.loads(row[0])
            for row in con.execute("SELECT entry FROM downloads ORDER BY id")
        ]
    for entry in retrieved:
        path = entry.get("local_path")
        rows.append(
            entry
            | {
                "local_file_path_from_project": str((cache / path).relative_to(root))
                if path
                else None
            }
        )
    for filename, source, name in [
        ("stockdistfit_rda.response", STOCKDISTFIT, "Yahoo via StockDistFit"),
        ("s3_readme.response", STOCKTWITS_DOC, "StockTwits archive documentation"),
    ]:
        path = cache / filename
        if path.exists():
            rows.append(
                {
                    "source_name": name,
                    "source_url": source,
                    "source_version": "1.0.0"
                    if path.suffix == ".response" and name.startswith("Yahoo")
                    else None,
                    "original_filename": source.rsplit("/", 1)[-1],
                    "local_file_path_from_project": str(path.relative_to(root)),
                    "file_size": path.stat().st_size,
                    "sha256": file_hash(path),
                    "download_timestamp": datetime.fromtimestamp(
                        path.stat().st_mtime, UTC
                    ).isoformat(),
                    "download_status": "complete",
                }
            )
    rows.append(
        {
            "source_name": "Apple investor relations",
            "source_url": APPLE_ACTIONS,
            "download_status": "verified published table; record-date dividends transcribed",
        }
    )
    landmarks = load(reports / "s3_landmarks.json", {"objects": []})
    for obj in landmarks["objects"]:
        for probe in obj["probes"]:
            rows.append(
                {
                    "source_name": "StockTwits S3 landmark",
                    "source_url": f"s3://stocktwits-nyu/{obj['key']}",
                    "source_version": obj["etag"],
                    "remote_object_key": obj["key"],
                    "original_filename": obj["key"].rsplit("/", 1)[-1],
                    "object_size": obj["size"],
                    "first_byte": probe["start"],
                    "last_byte": probe["start"] + probe["length"] - 1,
                    "file_size": probe["length"] if probe.get("sha256") else None,
                    "etag": obj["etag"],
                    "sha256": probe.get("sha256"),
                    "download_timestamp": landmarks["retrieved_at_utc"],
                    "download_status": "complete"
                    if not probe.get("error")
                    else "probe error",
                    "error": probe.get("error"),
                }
            )
    selected_fields = (
        {field: row.get(field) for field in DOWNLOAD_FIELDS} for row in rows
    )
    publish(
        reports / "download_manifest.csv", csv_bytes(DOWNLOAD_FIELDS, selected_fields)
    )
    items = load(cache / "sec_exhibits.json", [])
    pd.DataFrame(items).to_csv(data / "aapl_sec_exhibits.csv", index=False)


def archive_edgar(cache, out):
    raw = cache / "data/raw/sec_filings"
    path = out / "aapl_edgar_originals.zip"
    with ZipFile(path, "w", ZIP_DEFLATED) as archive:
        for folder in (raw / "AAPL", raw / "metadata"):
            for file in sorted(folder.rglob("*")):
                if file.is_file():
                    archive.write(file, file.relative_to(raw))
    return path


def validate_edgar(cache, out):
    release = load(cache / "sec.json")
    filings = read_release(cache, release, "filings").set_index("accession_number")
    sections = read_release(cache, release, "filing_sections")
    rows = []
    for row in sections.itertuples():
        filing = filings.loc[row.accession_number]
        body = row.section_text
        start = filing.filing_text.find(body)
        original = cache / filing.local_file_path
        if start < 0 or not original.is_file():
            raise ValueError(
                f"Untraceable extracted section: {row.accession_number} Item {row.item}"
            )
        if file_hash(original) != filing.sha256:
            raise ValueError(
                f"Original SEC filing checksum mismatch: {row.accession_number}"
            )
        rows.append(
            {
                "accession_number": row.accession_number,
                "filing_type": filing.filing_type,
                "item": row.item,
                "original_sha256": filing.sha256,
                "characters": len(body),
                "heading": " ".join(body.splitlines()[:1]),
                "content_opening": " ".join(body.splitlines()[1:3])[:180],
                "following_document_text": " ".join(
                    filing.filing_text[start + len(body) :].splitlines()[:2]
                )[:150],
                "validation_status": "source hash and passage verified; candidate heading",
                "original_source_url": filing.source_url,
            }
        )
    pd.DataFrame(rows).to_csv(out / "reports/sec_section_validation.csv", index=False)


def archive_project(root, out, base_members):
    allow_output = [
        "data/aapl_sec_filings.csv",
        "data/aapl_sec_filing_sections.csv",
        "data/aapl_filing_windows.csv",
        "data/aapl_monthly_coverage.csv",
        "reports/download_manifest.csv",
        "reports/pipeline_audit.md",
        "reports/data_quality_report.html",
        "reports/temporal_coverage_report.html",
        "reports/experiment_comparison.csv",
        "reports/experiment_daily_coverage.csv",
        "reports/experiment_monthly_coverage.csv",
        "reports/dal_vs_aapl_comparison.csv",
        "reports/join_diagnostics.csv",
        "reports/research_feasibility_summary.md",
        "reports/research_feasibility_report.html",
        "reports/automated_test_results.txt",
        "reports/live_test_results.txt",
        "reports/s3_group_inventory.csv",
        "reports/s3_inventory.csv",
        "reports/s3_landmarks.json",
        "reports/s3_pagination_verification.json",
        "reports/s3_selected_downloads.json",
        "reports/extraction_plan.json",
        "reports/selected_shard_validation.csv",
        "reports/shard_validation.json",
        "reports/sec_section_validation.csv",
        "reports/delivery_notes.md",
        "reports/dal_reproduced_rows.csv",
        "reports/dal_cached_releases.csv",
        "reports/manual_risk_review.csv",
        "reports/manual_control_review.csv",
    ]
    files = {root / name for name in base_members}
    files.update(out / name for name in allow_output)
    files.update((out / "figures").glob("*.png"))
    files.add(root / "notebooks/02_aapl_research_feasibility.ipynb")
    dest = out / "aapl_research_project.zip"
    with ZipFile(dest, "w", ZIP_DEFLATED) as archive:
        for file in sorted(files):
            if not file.is_file():
                raise FileNotFoundError(file)
            archive.write(file, Path("stocktwits_research") / file.relative_to(root))
    with ZipFile(dest) as archive:
        if archive.testzip() is not None:
            raise ValueError("Invalid project ZIP")
    return dest


def delivery_index(out):
    from .aapl_reports import html_page

    def links(files):
        return (
            "<ul>"
            + "".join(
                f'<li><a href="{escape(path, quote=True)}">{escape(label)}</a></li>'
                for label, path in files
            )
            + "</ul>"
        )

    sections = [
        (
            "Main deliverables",
            links(
                [
                    ("Supervisor report", "reports/research_feasibility_report.html"),
                    (
                        "Executed notebook",
                        "../../notebooks/02_aapl_research_feasibility.ipynb",
                    ),
                    ("Updated project ZIP", "aapl_research_project.zip"),
                    ("EDGAR originals ZIP", "aapl_edgar_originals.zip"),
                ]
            ),
        )
    ]
    for folder, title in (
        ("data", "Research data"),
        ("reports", "Reports and provenance"),
        ("figures", "Empirical figures"),
    ):
        sections.append(
            (
                title,
                links(
                    [
                        (path.name, path.relative_to(out).as_posix())
                        for path in sorted((out / folder).iterdir())
                        if path.is_file()
                    ]
                ),
            )
        )
    html_page(
        out / "deliverables.html",
        "Apple feasibility deliverables",
        "<p>The workspace links include the private research tables. The project ZIP contains the shareable files.</p>",
        sections,
    )
