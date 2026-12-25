"""Run the disclosure study against a pinned acquisition manifest."""

from pathlib import Path
from uuid import uuid4

import pandas as pd

from ..config import StudyConfig
from .analysis import filing_windows, screen
from .exports import publish_study
from .features import build_company_days
from .inputs import coverage_spans, load_issuer, load_news, read_review_csv
from .manifests import read_run
from .review import EVENT_FIELDS, LINK_FIELDS, link_evidence, review_events


def prepare_disclosure_study(
    root: Path,
    run: str,
    *,
    review_dir: Path | None = None,
    news_file: Path | None = None,
):
    """Execute analysis and publish private candidate, evidence and model-ready tables."""
    root = root.resolve()
    manifest_path, manifest = read_run(root, run)
    config = StudyConfig(**manifest["config"])
    out = manifest_path.parent / "disclosure" / uuid4().hex
    issuers = {
        ticker: load_issuer(root, ticker, sources)
        for ticker, sources in manifest["sources"].items()
    }
    posts = pd.concat([items[0] for items in issuers.values()], ignore_index=True)
    filings = pd.concat([items[1] for items in issuers.values()], ignore_index=True)
    candidates = screen(posts)
    events, reviewed = review_events(
        filings,
        read_review_csv(
            review_dir / "events.csv" if review_dir else None, EVENT_FIELDS
        ),
    )
    evidence = link_evidence(
        posts,
        events,
        read_review_csv(review_dir / "links.csv" if review_dir else None, LINK_FIELDS),
    )
    news = load_news(news_file)
    panels, windows = [], []
    for ticker, sources in manifest["sources"].items():
        messages, reports = issuers[ticker]
        report_days = reports.filing_acceptance_timestamp.dt.tz_convert(
            config.timezone
        ).dt.date
        first, last = config.dates
        filing_dates = pd.to_datetime(reports.filing_date).dt.date
        eligible = report_days.between(first, last) | (
            report_days.isna() & filing_dates.between(first, last)
        )
        windows.append(
            filing_windows(
                reports.loc[eligible],
                messages,
                coverage_spans(sources["stocktwits"]["releases"]),
                zone=config.timezone,
            )
        )
        panels.append(
            build_company_days(
                ticker,
                config,
                messages,
                reports,
                candidates[candidates.ticker.eq(ticker)],
                events[events.ticker.eq(ticker)],
                reviewed,
                news[news.ticker.eq(ticker)],
                sources,
            )
        )
    panel = pd.concat(panels, ignore_index=True)
    filing_coverage = pd.concat(windows, ignore_index=True)
    tables = {
        "risk_candidates": candidates,
        "event_evidence": evidence,
        "filing_windows": filing_coverage,
    }
    publish_study(
        out,
        run,
        manifest["evidence"],
        panel,
        tables,
        filings,
        events,
        review_dir=review_dir,
        news_file=news_file,
    )
    return {"directory": out, "company_days": panel, **tables}
