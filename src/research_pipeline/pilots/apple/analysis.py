"""Descriptive measures for the saved Apple feasibility study."""

import json

import pandas as pd

from .artifacts import OUT

COMPLETE = "complete_within_archive_scope"
JANUARY_START = "2021-01-01"
JANUARY_END = "2021-01-30"
VIRNETX_POST = "276849455"
VIRNETX_PUBLIC_DAY = "2021-01-15"
VIRNETX_PUBLIC_URL = (
    "https://ir.virnetx.com/news-releases/news-release-details/"
    "virnetx-receives-5028-million-plus-interest-supplemental-damages/"
)


def extraction_counts(posts):
    """Count unique IDs and text availability in each extraction."""
    return posts.groupby("experiment").agg(
        messages=("message_id", "nunique"), texts=("message_body", "count")
    )


def daily_coverage(daily):
    """Align the archived daily features to New York calendar dates."""
    frame = daily.assign(date=pd.to_datetime(daily.date)).set_index("date").sort_index()
    frame = frame.asfreq("D")
    frame["stocktwits_coverage_status"] = frame.stocktwits_coverage_status.fillna(
        "unknown"
    )
    # Some archived observed counts contain zero placeholders outside known coverage.
    for field in ("observed_message_count", "observed_text_count"):
        frame[field] = frame[field].where(
            frame.stocktwits_coverage_status.ne("unknown")
        )
    return frame


def january_readiness(daily):
    """Count January forecast dates with seven preceding fully covered days."""
    eligible = (
        daily.stocktwits_coverage_status.eq(COMPLETE)
        .shift(1, fill_value=False)
        .rolling(7, min_periods=7)
        .sum()
        .eq(7)
    )
    return eligible.loc[JANUARY_START:JANUARY_END].reindex(
        pd.date_range(JANUARY_START, JANUARY_END), fill_value=False
    )


def screen_counts(frame):
    return pd.crosstab(frame.label, frame.keyword).rename(
        columns={True: "Keyword hits", False: "Random controls"}
    )


def demo(review_dir=OUT, screened_posts=None):
    """Join saved replies to the pseudonymized demonstration inputs."""
    source = json.loads((review_dir / "upload/demo.json").read_text())["posts"]
    replies = json.loads((review_dir / "example.json").read_text())
    frame = pd.DataFrame(replies).merge(pd.DataFrame(source), on="id", validate="1:1")
    if screened_posts is not None:
        frame["message_id"] = frame.id.map(
            json.loads((review_dir / "private_map.json").read_text())
        )
        frame = frame.merge(
            screened_posts[["message_id", "label"]],
            on="message_id",
            how="left",
            validate="1:1",
        )
    return frame


def item_1a(filings, sections):
    risks = (
        sections.loc[sections.item.eq("1A")]
        .merge(filings, on="accession_number")
        .sort_values("accepted_datetime")
    )
    return risks.assign(
        characters=risks.section_text.str.len(),
        explicit_no_change=risks.section_text.str.contains(
            "no material changes", case=False, na=False
        ),
    )


def virnetx_timing(matches):
    """Show the recorded filing lead and the date-level public source."""
    case = matches.loc[matches.message_id.eq(VIRNETX_POST)].iloc[0]
    posted = pd.Timestamp(case.message_timestamp)
    accepted = pd.Timestamp(case.filing_acceptance_timestamp)
    timeline = pd.DataFrame(
        {
            "milestone": ["Public announcement", "StockTwits post", "SEC acceptance"],
            "utc": [VIRNETX_PUBLIC_DAY, posted.isoformat(), accepted.isoformat()],
            "precision": ["day", "second", "second"],
            "source": [
                VIRNETX_PUBLIC_URL,
                "Saved StockTwits extract",
                case.filing_source_url,
            ],
        }
    )
    return timeline, (accepted - posted).total_seconds() / 86400
