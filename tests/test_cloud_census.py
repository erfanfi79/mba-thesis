"""Regression checks for exact cloud joins, timing, and resumable payload limits."""

import csv
import shutil
from datetime import date
from pathlib import Path

import duckdb
import pytest

from research_pipeline.census_tables import verify_release
from research_pipeline.cloud_census import cloud_run, fixture_run

FIXTURE = Path(__file__).parent / "fixtures/single_company/stocktwits"


def test_cloud_fixture_preserves_bodies_and_produces_conservative_coverage(tmp_path):
    source = shutil.copytree(FIXTURE, tmp_path / "source")
    metadata = source / "feature_wo_messages.csv"
    # The first extra post is tagged to DAL only in the separate symbols shard.
    with metadata.open("a", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerows(
            [
                (
                    "90071992547409930001",
                    "author_a",
                    "2022-02-11T00:30:00+02:00",
                    "",
                    "",
                    "",
                    "['OTHER']",
                ),
                (
                    "90071992547409930002",
                    "author_b",
                    "2022-02-11T00:30:00Z",
                    "",
                    "",
                    "",
                    "['DALTON']",
                ),
            ]
        )
    with (source / "symbols.csv").open("a", newline="") as stream:
        csv.writer(stream).writerow(
            ("90071992547409930001", "author_a", "2022-02-10", "", "['DAL']", 1, "DAL")
        )
    bodies = source / "messages.csv"
    bodies.write_bytes(
        bodies.read_bytes().replace(b"\r\n", b"\n")
        + (
            b'90071992547409930001,"Multi-line, quoted ""body""\nnext line"\n'
            b"90071992547409930001,Literal\rreturn\n"
            b"90071992547409930002,Substring match should not qualify\n"
        )
    )
    work = tmp_path / "work"
    release = fixture_run(work, source)
    manifest = verify_release(release)
    assert manifest["evidence"] == "SYNTHETIC FIXTURE"
    assert manifest["source_object_count"] == 6
    assert manifest["files"]["company_day_panel.parquet"]["rows"] == 12

    with duckdb.connect() as db:
        records = db.read_parquet(str(release / "messages.parquet"))
        extra = records.filter("message_id='90071992547409930001'").fetchall()[0]
        columns = dict(zip(records.columns, extra))
        assert columns["message_body"] == "Literal\rreturn"
        assert columns["message_date"] == date(2022, 2, 10)
        assert columns["all_original_symbols"] == ["DAL", "OTHER"]
        assert columns["body_record_count"] == 2
        assert columns["conflicting_bodies"] is True
        assert records.filter("message_id='90071992547409930002'").fetchall() == []
        assert records.filter("message_id='009007199254740992'").select(
            "message_body"
        ).fetchone()[0] == (
            "Synthetic reply, with a second line.\nThe invoice is pending."
        )

        links = db.read_parquet(str(release / "message_issuer_links.parquet"))
        assert links.filter("message_id='009007199254740991'").select("ticker").order(
            "ticker"
        ).fetchall() == [("AAA",), ("DAL",)]
        panel = db.read_parquet(str(release / "company_day_panel.parquet"))
        assert panel.filter("ticker='DAL' AND date='2022-02-11'").select(
            "stocktwits_message_count, coverage_status, sec_filing_count"
        ).fetchone() == (None, "PARTIAL", None)
        assert panel.filter("ticker='AAA' AND date='2022-02-10'").select(
            "stocktwits_message_count, coverage_status"
        ).fetchone() == (0, "VERIFIED_ZERO")

    replay = verify_release(fixture_run(work, source))
    assert replay["source_payload_reserved"] == manifest["source_payload_reserved"]
    assert (
        replay["files"]["messages.parquet"]["rows"]
        == manifest["files"]["messages.parquet"]["rows"]
    )


def test_cloud_budget_rejected_before_fetching_archive_objects(tmp_path, monkeypatch):
    cfg = tmp_path / "company.yaml"
    cfg.write_text("{}")
    plan = tmp_path / "plan.csv"
    with plan.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["key", "size", "etag", "last_modified", "group"])
        for path in FIXTURE.glob("*.csv"):
            writer.writerow(
                [
                    f"dataset/v1/data/csv/{path.stem}/{path.name}",
                    10,
                    '"version"',
                    "",
                    path.stem,
                ]
            )

    def forbid_network(*args):
        pytest.fail("The insufficient budget should fail before the live listing")

    monkeypatch.setattr(
        "research_pipeline.cloud_census.PublicS3.inventory", forbid_network
    )
    with pytest.raises(ValueError, match="approved source byte ceiling"):
        cloud_run(tmp_path / "work", cfg, plan, 59)
    assert not (tmp_path / "work").exists()
