"""Regression cases for exact period boundaries and coverage reporting."""

import pandas as pd

from research_pipeline.notebook.analysis import filing_windows, screen
from research_pipeline.providers.body_csv import select_bodies


def test_filing_windows_use_exact_acceptance_and_eastern_calendar():
    accepted = pd.Timestamp("2021-03-15T17:00:00Z")
    first = pd.Timestamp("2021-03-08T18:00:00Z")
    filing = pd.DataFrame(
        [
            {
                "ticker": "SYNTHA",
                "accession_number": "test-only",
                "filing_type": "10-Q",
                "filing_acceptance_timestamp": accepted,
            }
        ]
    )
    posts = pd.DataFrame(
        {
            "created_at_utc": [
                first - pd.Timedelta(seconds=1),
                first,
                accepted - pd.Timedelta(seconds=1),
                accepted,
            ],
            "has_text": [True, True, True, True],
            "user_id": ["1", "1", "2", "3"],
        }
    )
    result = filing_windows(
        filing,
        posts,
        [(first, accepted)],
        zone="America/New_York",
        pre_days=[7, 90],
        post_days=[1],
    )
    pre_7, pre_90, post = result.itertuples(index=False)
    assert pre_7.window_start == first
    assert pre_7.total_messages == 2
    assert pre_7.window_coverage_status == "complete_within_archive_scope"
    assert pre_90.window_coverage_status == "partial"
    assert pre_90.days_with_unknown_coverage > 0
    assert post.total_messages == 1
    assert post.window_coverage_status == "partial"


def test_uninspected_window_does_not_report_zero_message_count():
    filing = pd.DataFrame(
        [
            {
                "ticker": "SYNTHA",
                "accession_number": "test-only",
                "filing_type": "10-Q",
                "filing_acceptance_timestamp": pd.Timestamp("2021-01-27T23:03:06Z"),
            }
        ]
    )
    posts = pd.DataFrame(
        {
            "created_at_utc": pd.DatetimeIndex([], tz="UTC"),
            "has_text": [],
            "user_id": [],
        }
    )
    result = filing_windows(
        filing, posts, [], zone="America/New_York", pre_days=[7], post_days=[]
    )
    assert result.window_coverage_status.tolist() == ["unknown"]
    assert pd.isna(result.total_messages.iloc[0])


def test_risk_screen_retains_genuine_matched_words_and_needs_review():
    synthetic = pd.DataFrame(
        {
            "message_id": ["1", "2"],
            "ticker": ["SYNTHA", "SYNTHA"],
            "has_text": [True, True],
            "created_at_utc": pd.to_datetime(["2021-01-05T07:00:00Z"] * 2, utc=True),
            "message_body": [
                "$SYNTHA is going down tomorrow.",
                "$SYNTHA supplier reports a power shortage.",
            ],
        }
    )
    result = screen(synthetic)
    assert result.message_id.unique().tolist() == ["2"]
    assert set(result.supporting_evidence) == {"supplier", "power shortage"}
    assert result.review_status.eq("pending").all()


def test_body_reader_preserves_literal_cr_multiline_and_decimal_identifier(tmp_path):
    source = tmp_path / "msg.csv"
    source.write_bytes(
        b'message_id,message_body\n9007199254740993,alpha\rbeta\n123456789,"x\ny, ""z"""\n'
    )
    records, scan = select_bodies(
        source, {"9007199254740993", "123456789"}, source.name
    )
    assert scan["rows"] == 2
    assert [row["message_id"] for row in records] == ["9007199254740993", "123456789"]
    assert [row["message_body"] for row in records] == ["alpha\rbeta", 'x\ny, "z"']


def test_archived_vetted_case_and_apple_counts_from_pins(tmp_path):
    """Optional real-data regression using the prior pilot's local immutable inputs."""
    import json
    from pathlib import Path

    import pytest

    from research_pipeline.config import StudyConfig
    from research_pipeline.disclosure import (
        EVENT_FIELDS,
        LINK_FIELDS,
        prepare_disclosure_study,
    )
    from research_pipeline.notebook.workflow import run_data, source_summary

    root = Path(__file__).resolve().parents[1]
    base = root / "archive/pilots/aapl"
    evidence = base / "results/reports/reviewed_event_evidence.csv"
    pins = base / "cache_pins.json"
    if not evidence.exists() or not pins.exists():
        pytest.skip("Optional private pilot receipts are absent")
    spec = json.loads(pins.read_text())
    issuer = next(iter(spec))
    for generations in spec[issuer].values():
        if any(
            not (root / row["directory"] / "processing_manifest.json").is_file()
            for row in generations
        ):
            pytest.skip("Optional archived provider cache is absent")

    run = run_data(
        root,
        StudyConfig.load(
            root,
            mode="cached",
            tickers=[issuer],
            cache_pins=str(pins.relative_to(root)),
            start="2021-01-01",
            end="2021-01-30",
        ),
    )
    summary = source_summary(run).query("source == 'stocktwits'")
    assert summary.usable_messages.tolist() == [8533, 30942]

    case = pd.read_csv(evidence, dtype=str).query("message_id=='276849455'").iloc[0]
    pd.DataFrame(
        [
            {
                "ticker": issuer,
                "accession_number": case.filing_accession_number,
                "event_id": "virnetx-award",
                "assessment": "material_update",
                "risk_category": "Legal Risk",
                "event_description": "VirnetX award",
                "filing_evidence": case.filing_evidence,
                "filing_review_complete": "false",
                "reviewer": "Archived evidence",
                "first_public_at_utc": "2020-11-02T14:00:00Z",
                "first_public_url": "https://ir.virnetx.com/news-releases/news-release-details/virnetx-awarded-5028-million-apple-suit/",
                "first_public_evidence": "VirnetX announced the award before the message.",
            }
        ],
        columns=EVENT_FIELDS,
    ).to_csv(tmp_path / "events.csv", index=False)
    pd.DataFrame(
        [
            {
                "ticker": issuer,
                "event_id": "virnetx-award",
                "message_id": case.message_id,
                "assessment": "same_event",
                "message_evidence": case.message_evidence,
                "reviewer": "Archived evidence",
            }
        ],
        columns=LINK_FIELDS,
    ).to_csv(tmp_path / "links.csv", index=False)
    result = prepare_disclosure_study(root, run["run_id"], review_dir=tmp_path)
    match = result["event_evidence"].iloc[0]
    assert match.timing_class == "public_reaction_before_filing"
    assert match.lead_days == pytest.approx(3.2213, abs=0.0001)
