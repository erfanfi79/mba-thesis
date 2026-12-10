"""Measure archive-extraction quality and align Apple observations to SEC acceptance."""

import re
from datetime import time
from pathlib import Path

import duckdb
import pandas as pd

from .warehouse import literal

RISK_PATTERNS = {
    "Supply Chain Risk": r"\bsupply chain\b|\b(?:supplier|shipment|production delay|supply shortage)s?\b",
    "Operational Risk": r"\b(?:factory closure|plant shutdown|production disruption|outage)s?\b",
    "Demand Risk": r"\b(?:weak demand|demand (?:fall|drop|slow)|sales (?:decline|slump)|order cuts?)\b",
    "Geographic Concentration Risk": r"\b(?:concentrat\w* (?:in|on) china|reliance on china|china dependenc\w*)\b",
    "Geopolitical Risk": r"\b(?:trade war|export controls?|sanctions?|tariffs?|geopolitical)\b",
    "Semiconductor Supply Risk": r"\b(?:chip|semiconductor|component) (?:supply|shortage|constraint)s?\b",
    "Competition Risk": r"\b(?:competitor|competition|market share|competitive pressure)s?\b",
    "Regulatory Risk": r"\b(?:antitrust|regulator|regulatory scrutiny|app store rules|privacy regulation)s?\b",
    "Legal Risk": r"\b(?:lawsuit|litigation|court ruling|patent dispute|class action)s?\b",
    "Foreign Exchange Risk": r"\b(?:foreign exchange|currency headwinds?|fx headwinds?|strong dollar)\b",
    "Labor Risk": r"\b(?:labor dispute|labour dispute|work stoppage|worker protest|layoffs?)s?\b",
    "Cybersecurity Risk": r"\b(?:cyberattack|data breach|ransomware|security vulnerability|zero[- ]day)s?\b",
    "Energy Supply Risk": r"\b(?:power shortages?|electricity rationing|power cuts?|energy crisis)\b",
    "Liquidity Risk": r"\b(?:liquidity risk|cash crunch|credit downgrade|refinancing risk)\b",
    "Management Risk": r"\b(?:ceo resignation|executive departure|succession risk|management turnover)\b",
}
ISSUER = re.compile(
    r"\b(?:aapl|apple|iphone|ipad|macbook|foxconn|app store)\b", re.IGNORECASE
)
CANDIDATE_SCHEMA = [
    "message_id",
    "ticker",
    "created_at_utc",
    "original_message_body",
    "candidate_risk_category",
    "company_specific_relevance",
    "supporting_evidence",
    "analysis_method",
    "analysis_status",
    "requires_human_review",
]
EVENT_SCHEMA = [
    "message_id",
    "message_timestamp",
    "message_evidence",
    "candidate_risk_category",
    "filing_type",
    "filing_accession_number",
    "filing_acceptance_timestamp",
    "filing_evidence",
    "candidate_event_match",
    "lead_time_calendar_days",
    "earlier_public_disclosure_checked",
    "human_review_status",
]


def read_release(cache, release, table):
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        return db.read_parquet(
            str(cache / release["directory"] / f"{table}.parquet")
        ).df()


def read_messages(cache, release, ticker):
    posts = read_release(cache, release, "messages")
    tags = read_release(cache, release, "message_symbols")
    source = read_release(cache, release, "stocktwits_sources").set_index(
        "source_file"
    )["source_url"]
    posts["source_file"] = posts.body_source_file.fillna(posts.source_file).map(source)
    posts["has_body"] = posts.body_source_file.notna()
    posts["has_text"] = posts.message_body.fillna("").str.strip().ne("")
    posts["created_at_utc"] = pd.to_datetime(posts.created_at_utc, utc=True)
    posts["symbol_list"] = posts.message_id.map(
        tags.groupby("message_id").ticker.agg(list)
    )
    posts["ticker"] = ticker
    posts["source_provider"] = "StockTwits historical S3"
    return posts, tags


def quality(posts, records, name, start, end, zone, verified_days=()):
    authors = posts.user_id.dropna()
    by_id = records.groupby("message_id").group_name.agg(set)
    metadata = posts.message_id.map(by_id).map(
        lambda groups: "feature_wo_messages" in groups
    )
    valid = posts.created_at_utc.notna()
    days = posts.loc[valid, "created_at_utc"].dt.tz_convert(zone).dt.date.nunique()
    total = len(posts)
    matched = int(posts.has_body.sum())
    counts = {
        "experiment": name,
        "start": start,
        "end": end,
        "identified_messages": total,
        "exact_feature_metadata_records": int(metadata.sum()),
        "matched_body_records": matched,
        "nonempty_bodies": int(posts.has_text.sum()),
        "valid_timestamps": int(valid.sum()),
        "analyzable_messages": int((posts.has_text & valid).sum()),
        "messages_with_original_sentiment": int(
            posts.sentiment_label.isin(["bullish", "bearish"]).sum()
        ),
        "unique_authors": authors.nunique(),
        "unmatched_message_ids": total - matched,
        "genuinely_empty_inspected_bodies": int(
            (posts.has_body & ~posts.has_text).sum()
        ),
        "duplicate_body_rows": int(
            records.loc[records.group_name.eq("messages")].message_id.duplicated().sum()
        ),
        "duplicate_feature_rows": int(
            records.loc[records.group_name.eq("feature_wo_messages")]
            .message_id.duplicated()
            .sum()
        ),
        "first_valid_utc": posts.created_at_utc.min(),
        "last_valid_utc": posts.created_at_utc.max(),
        "days_with_observed_messages": days,
        "days_with_unknown_coverage": None,
        "days_with_no_observed_messages_on_verified_days": None,
        "verified_full_local_days": len(verified_days),
        "text_availability_rate": int(posts.has_text.sum()) / total if total else None,
        "message_join_success_rate": matched / total if total else None,
        "metadata_and_body_join_rate": int((metadata & posts.has_body).sum()) / total
        if total
        else None,
    }
    if start and end:
        interval = pd.date_range(start, end).date
        known = set(interval).intersection(verified_days)
        observed = set(posts.loc[valid, "created_at_utc"].dt.tz_convert(zone).dt.date)
        counts["days_with_unknown_coverage"] = len(interval) - len(known)
        counts["days_with_no_observed_messages_on_verified_days"] = len(
            known - observed
        )
    return counts


def filing_windows(filings, posts, scanned, config, experiment):
    """Use half-open windows and count each intersected local calendar date once."""
    zone = config["analysis_timezone"]
    rows = []
    for filing in filings.itertuples():
        accepted = filing.filing_acceptance_timestamp
        schedules = (("pre", config["pre_days"]), ("post", config["post_days"]))
        for direction, lengths in schedules:
            for length in lengths:
                if pd.isna(accepted):
                    start = end = pd.NaT
                    x = posts.iloc[:0]
                    dates = []
                    missing = None
                else:
                    local = accepted.tz_convert(zone)
                    delta = pd.DateOffset(days=length)
                    start, end = (
                        (local - delta, local)
                        if direction == "pre"
                        else (local, local + delta)
                    )
                    start, end = start.tz_convert("UTC"), end.tz_convert("UTC")
                    points = posts.created_at_utc
                    x = posts.loc[points.ge(start) & points.lt(end)]
                    dates = pd.date_range(
                        start.tz_convert(zone).normalize(),
                        (end - pd.Timedelta(nanoseconds=1))
                        .tz_convert(zone)
                        .normalize(),
                    )
                    missing = 0
                    for day in dates:
                        lo = max(start, day.tz_convert("UTC"))
                        hi = min(end, (day + pd.DateOffset(days=1)).tz_convert("UTC"))
                        missing += not any(a <= lo and hi <= b for a, b in scanned)
                has_coverage = pd.notna(start) and any(
                    a < end and start < b for a, b in scanned
                )
                status = (
                    "acceptance_timestamp_unavailable"
                    if missing is None
                    else "complete_within_archive_scope"
                    if missing == 0
                    else "partial"
                    if len(x) or has_coverage
                    else "unknown"
                )
                rows.append(
                    {
                        "experiment": experiment,
                        "ticker": filing.ticker,
                        "filing_type": filing.filing_type,
                        "accession_number": filing.accession_number,
                        "filing_acceptance_timestamp": accepted,
                        "window_direction": direction,
                        "window_start": start,
                        "window_end": end,
                        "window_length": length,
                        "total_messages": len(x)
                        if status != "unknown" and missing is not None
                        else None,
                        "messages_with_text": int(x.has_text.sum())
                        if status != "unknown" and missing is not None
                        else None,
                        "unique_users": x.user_id.nunique()
                        if status != "unknown" and missing is not None
                        else None,
                        "days_with_observed_messages": x.created_at_utc.dt.tz_convert(
                            zone
                        ).dt.date.nunique(),
                        "days_with_unknown_coverage": missing,
                        "intersected_local_days": len(dates),
                        "text_availability_rate": float(x.has_text.mean())
                        if len(x)
                        else None,
                        "window_coverage_status": status,
                    }
                )
    return pd.DataFrame(rows)


def screen(posts):
    """Return candidate categories and exact keyword evidence from genuine posts."""
    compiled = {
        category: re.compile(pattern, re.IGNORECASE)
        for category, pattern in RISK_PATTERNS.items()
    }
    rows = []
    for post in posts.loc[posts.has_text & posts.created_at_utc.notna()].itertuples():
        body = post.message_body
        for category, pattern in compiled.items():
            if match := pattern.search(body):
                rows.append(
                    {
                        "message_id": post.message_id,
                        "ticker": post.ticker,
                        "created_at_utc": post.created_at_utc,
                        "original_message_body": body,
                        "candidate_risk_category": category,
                        "company_specific_relevance": "issuer or product term present"
                        if ISSUER.search(body)
                        else "tag only or corporate referent uncertain",
                        "supporting_evidence": match.group(),
                        "analysis_method": "case-insensitive keyword rules v1",
                        "analysis_status": "unreviewed candidate",
                        "requires_human_review": True,
                    }
                )
    return pd.DataFrame(rows, columns=CANDIDATE_SCHEMA)


def trading_session(timestamp, trading_days, early_close_days, zone):
    if pd.isna(timestamp):
        return "timestamp_unavailable"
    local = timestamp.tz_convert(zone)
    if local.date() not in trading_days:
        return "no_trading_bar"
    close = time(13) if local.date() in early_close_days else time(16)
    if local.time() < time(9, 30):
        return "pre_market"
    return "regular_session" if local.time() < close else "after_hours"


def write_pq(frame, path: Path):
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.register("export_data", frame)
        db.execute(
            f"COPY export_data TO {literal(path)} (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
