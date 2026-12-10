"""Regression cases for exact period boundaries and coverage reporting."""

import pandas as pd

from research_pipeline.aapl_analysis import filing_windows, screen
from research_pipeline.providers.body_csv import select_bodies


def test_filing_windows_use_exact_acceptance_and_eastern_calendar():
    accepted = pd.Timestamp("2021-03-15T17:00:00Z")
    first = pd.Timestamp("2021-03-08T18:00:00Z")
    filing = pd.DataFrame(
        [
            {
                "ticker": "AAPL",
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
    cfg = {
        "analysis_timezone": "America/New_York",
        "pre_days": [7, 90],
        "post_days": [1],
    }
    result = filing_windows(filing, posts, [(first, accepted)], cfg, "test")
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
                "ticker": "AAPL",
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
    cfg = {"analysis_timezone": "America/New_York", "pre_days": [7], "post_days": []}
    result = filing_windows(filing, posts, [], cfg, "test")
    assert result.window_coverage_status.tolist() == ["unknown"]
    assert pd.isna(result.total_messages.iloc[0])


def test_risk_screen_retains_genuine_matched_words_and_needs_review():
    synthetic = pd.DataFrame(
        {
            "message_id": ["1", "2"],
            "ticker": ["AAPL", "AAPL"],
            "has_text": [True, True],
            "created_at_utc": pd.to_datetime(["2021-01-05T07:00:00Z"] * 2, utc=True),
            "message_body": [
                "$AAPL is going down tomorrow.",
                "$AAPL supplier reports a power shortage.",
            ],
        }
    )
    result = screen(synthetic)
    assert result.message_id.unique().tolist() == ["2"]
    assert set(result.supporting_evidence) == {"supplier", "power shortage"}
    assert result.requires_human_review.all()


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
