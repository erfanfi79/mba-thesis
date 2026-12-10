"""Time alignment and keyword screening for company studies.

Filing windows use precise, half-open intervals in the analysis timezone.
Keyword hits are candidates for human review and retain the original evidence.
"""

import re

import pandas as pd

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


def filing_windows(
    filings, posts, scanned, *, zone, pre_days=(7, 30, 60, 90), post_days=(1, 3, 7, 30)
):
    """Use half-open windows and count each intersected local calendar date once."""
    rows = []
    for filing in filings.itertuples():
        accepted = filing.filing_acceptance_timestamp
        schedules = (("pre", pre_days), ("post", post_days))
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
    return pd.DataFrame(
        rows,
        columns=[
            "ticker",
            "filing_type",
            "accession_number",
            "filing_acceptance_timestamp",
            "window_direction",
            "window_start",
            "window_end",
            "window_length",
            "total_messages",
            "messages_with_text",
            "unique_users",
            "days_with_observed_messages",
            "days_with_unknown_coverage",
            "intersected_local_days",
            "text_availability_rate",
            "window_coverage_status",
        ],
    )


def screen(posts):
    """Emit one row per message and matched category without creating review labels."""
    rows = []
    patterns = {
        label: re.compile(pattern, re.IGNORECASE)
        for label, pattern in RISK_PATTERNS.items()
    }
    for post in posts.loc[posts.has_text & posts.created_at_utc.notna()].itertuples():
        for label, pattern in patterns.items():
            if match := pattern.search(post.message_body):
                rows.append(
                    (
                        post.ticker,
                        post.message_id,
                        post.created_at_utc,
                        label,
                        match.group(),
                        post.message_body,
                        "pending",
                    )
                )
    return pd.DataFrame(
        rows,
        columns=[
            "ticker",
            "message_id",
            "created_at_utc",
            "risk_category",
            "supporting_evidence",
            "message_body",
            "review_status",
        ],
    )
