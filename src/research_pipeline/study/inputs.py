"""Load pinned issuer records and validate input time and coverage metadata."""

import re

import pandas as pd

from ..storage.raw import ticker_name
from .manifests import read_table

NEWS_FIELDS = ["ticker", "published_at_utc", "source_url"]


POST_FIELDS = ["message_id", "created_at_utc", "message_body", "user_id"]


FILING_FIELDS = [
    "ticker",
    "cik",
    "accession_number",
    "filing_type",
    "filing_date",
    "accepted_datetime",
    "report_period",
    "section_status",
    "source_url",
    "filing_text",
]


ZONED_TIME = re.compile(r"T\d{2}:\d{2}.*(?:Z|[+-]\d{2}:?\d{2})$", re.IGNORECASE)


def _records(root, receipts, name, columns):
    if not receipts:
        return pd.DataFrame(columns=columns)
    return pd.concat(
        [read_table(root, receipt, name)[columns] for receipt in receipts],
        ignore_index=True,
    )


def coverage_spans(receipts):
    merged = []
    spans = sorted(
        (pd.Timestamp(a), pd.Timestamp(b))
        for receipt in receipts
        for a, b in receipt["coverage"]
    )
    for a, b in spans:
        if a.tzinfo is None or b.tzinfo is None or a >= b:
            raise ValueError(
                "Coverage intervals require ordered timezone-aware endpoints"
            )
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(b, merged[-1][1]))
        else:
            merged.append((a, b))
    return merged


def covers(spans, start, stop):
    return any(a <= start and stop <= b for a, b in spans)


def utc_stamp(value):
    if not ZONED_TIME.search(value):
        raise ValueError(f"Expected timestamp with explicit timezone: {value!r}")
    return pd.Timestamp(value).tz_convert("UTC")


def load_issuer(root, ticker, sources):
    posts = _records(root, sources["stocktwits"]["releases"], "messages", POST_FIELDS)
    posts["created_at_utc"] = pd.to_datetime(posts.created_at_utc, utc=True)
    posts["ticker"] = ticker
    posts["has_text"] = posts.message_body.fillna("").str.strip().ne("")
    if posts.groupby("message_id").created_at_utc.nunique().gt(1).any():
        raise ValueError(f"Conflicting message timestamps in pinned data for {ticker}")
    if (
        posts.loc[posts.has_text]
        .groupby("message_id")
        .message_body.nunique()
        .gt(1)
        .any()
    ):
        raise ValueError(f"Conflicting message bodies in pinned data for {ticker}")
    # Prefer rows with an exact time and readable text when generations overlap.
    posts = posts.sort_values(["created_at_utc", "has_text"], ascending=[True, False])
    posts = posts.drop_duplicates("message_id")
    filings = _records(root, sources["sec"]["releases"], "filings", FILING_FIELDS)
    filings["filing_acceptance_timestamp"] = pd.to_datetime(
        filings.accepted_datetime.where(
            filings.accepted_datetime.fillna("").str.contains(ZONED_TIME)
        ),
        utc=True,
        format="mixed",
    )
    if (
        filings.groupby("accession_number")
        .filing_acceptance_timestamp.nunique()
        .gt(1)
        .any()
    ):
        raise ValueError(f"Conflicting SEC acceptance times for {ticker}")
    filings = filings.sort_values("filing_acceptance_timestamp").drop_duplicates(
        "accession_number"
    )
    return posts, filings


def read_review_csv(path, columns):
    if path is None or not path.is_file():
        return pd.DataFrame(columns=columns)
    frame = pd.read_csv(path, dtype=str, keep_default_na=False)
    if set(frame.columns) != set(columns):
        raise ValueError(
            f"Unexpected columns in {path.name}. Start from the generated template."
        )
    if "ticker" in frame:
        frame["ticker"] = frame.ticker.map(ticker_name)
    return frame


def load_news(news_file):
    news = read_review_csv(news_file, NEWS_FIELDS)
    if not news.source_url.str.startswith(("https://", "http://")).all():
        raise ValueError("Each news observation needs a public source URL")
    news["published_at_utc"] = [utc_stamp(x) for x in news.published_at_utc]
    if news.groupby(["ticker", "source_url"]).published_at_utc.nunique().gt(1).any():
        raise ValueError("A news URL has conflicting publication timestamps")
    news = news.drop_duplicates(["ticker", "source_url"])
    return news
