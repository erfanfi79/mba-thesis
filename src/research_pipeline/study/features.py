"""Construct cutoff-safe issuer-day features and separately reviewed labels."""

from datetime import timedelta

import pandas as pd

from .inputs import coverage_spans, covers
from .review import MATERIAL


def _counts(times, start, stop):
    return int(times.searchsorted(stop) - times.searchsorted(start))


def build_company_days(
    ticker, config, posts, filings, candidates, events, reviewed, news, sources
):
    spans = {
        source: coverage_spans(result["releases"]) for source, result in sources.items()
    }
    times = pd.DatetimeIndex(posts.created_at_utc.dropna().sort_values())
    text_times = pd.DatetimeIndex(
        posts.loc[posts.has_text, "created_at_utc"].dropna().sort_values()
    )
    candidate_times = pd.DatetimeIndex(
        candidates.drop_duplicates("message_id").created_at_utc.sort_values()
    )
    news_times = pd.DatetimeIndex(news.published_at_utc.sort_values())
    filing_times = pd.DatetimeIndex(
        filings.filing_acceptance_timestamp.dropna().sort_values()
    )
    ciks = filings.cik.dropna().unique()
    if len(ciks) > 1:
        raise ValueError(
            f"{ticker} resolves to different issuers in the pinned filings"
        )
    cik = (
        ciks[0]
        if len(ciks)
        else next(
            (
                receipt["quality"]["cik"]
                for receipt in sources["sec"]["releases"]
                if receipt["quality"].get("cik")
            ),
            None,
        )
    )
    rows = []
    for local in pd.date_range(*config.dates, tz=config.timezone):
        cutoff = local.tz_convert("UTC")
        past = (local - pd.DateOffset(days=config.feature_days)).tz_convert("UTC")
        baseline = (local - pd.DateOffset(days=config.baseline_days)).tz_convert("UTC")
        future = (local + pd.DateOffset(days=config.horizon_days)).tz_convert("UTC")
        coverage = covers(spans["stocktwits"], past, cutoff)
        adequate_sec = covers(spans["sec"], baseline, future)
        horizon = filings.loc[
            filings.filing_acceptance_timestamp.ge(cutoff)
            & filings.filing_acceptance_timestamp.lt(future)
        ]
        has_unknown_acceptance = filings.loc[
            filings.filing_acceptance_timestamp.isna(), "filing_date"
        ]
        missing_in_range = (
            pd.to_datetime(has_unknown_acceptance)
            .between(
                pd.Timestamp(local.date()),
                pd.Timestamp(future.tz_convert(config.timezone).date())
                + timedelta(days=7),
            )
            .any()
        )
        hits = events.loc[
            events.assessment.isin(MATERIAL)
            & events.filing_acceptance_timestamp.ge(cutoff)
            & events.filing_acceptance_timestamp.lt(future)
        ]
        if not adequate_sec or missing_in_range:
            label, label_status = None, "insufficient_sec_coverage_or_timing"
        elif len(hits):
            label, label_status = 1, "confirmed_disclosure"
        elif all((ticker, a) in reviewed for a in horizon.accession_number):
            label, label_status = 0, "observed_no_reviewed_event"
        else:
            label, label_status = None, "filing_review_pending"
        observed = _counts(times, past, cutoff) if len(times) else 0
        usable = _counts(text_times, past, cutoff) if len(text_times) else 0
        proposed = _counts(candidate_times, past, cutoff) if len(candidate_times) else 0
        rows.append(
            {
                "ticker": ticker,
                "cik": cik,
                "date": local.date(),
                "as_of_utc": cutoff,
                "feature_start_utc": past,
                "horizon_end_utc": future,
                "stocktwits_coverage": "complete"
                if coverage
                else (
                    "partial"
                    if observed
                    or any(a < cutoff and past < b for a, b in spans["stocktwits"])
                    else "unknown"
                ),
                "observed_messages": observed if coverage or observed else None,
                "stocktwits_messages": observed if coverage else None,
                "stocktwits_messages_with_text": usable if coverage else None,
                "stocktwits_risk_candidates": proposed if coverage else None,
                "past_sec_filings": _counts(filing_times, past, cutoff)
                if covers(spans["sec"], past, cutoff)
                else None,
                "observed_public_news": _counts(news_times, past, cutoff)
                if len(news_times)
                else None,
                "target_disclosure": label,
                "label_status": label_status,
            }
        )
    frame = pd.DataFrame(rows)
    for name in (
        "observed_messages",
        "stocktwits_messages",
        "stocktwits_messages_with_text",
        "stocktwits_risk_candidates",
        "past_sec_filings",
        "observed_public_news",
        "target_disclosure",
    ):
        frame[name] = frame[name].astype("Int64")
    return frame
