"""Build the first-disclosure research panel from a single pinned notebook run.

Use prepare_disclosure_study(root, run_id, review_dir=...) after running notebook 01.
CSV reviews are private analyst inputs. Missing reviews and coverage leave labels
unknown. Message and news features never use event reviews or future timestamps.
"""

import re
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import duckdb
import pandas as pd

from .acquisition import file_hash, ticker_name
from .config import StudyConfig
from .notebook.analysis import filing_windows, screen
from .notebook.workflow import read_run, read_table
from .storage import save_json
from .warehouse import literal

EVENT_FIELDS = [
    "ticker",
    "accession_number",
    "event_id",
    "assessment",
    "risk_category",
    "event_description",
    "filing_evidence",
    "filing_review_complete",
    "reviewer",
    "first_public_at_utc",
    "first_public_url",
    "first_public_evidence",
]
LINK_FIELDS = [
    "ticker",
    "event_id",
    "message_id",
    "assessment",
    "message_evidence",
    "reviewer",
]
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
MATERIAL = {"new", "material_update"}
ZONED_TIME = re.compile(r"T\d{2}:\d{2}.*(?:Z|[+-]\d{2}:?\d{2})$", re.IGNORECASE)


def _records(root, receipts, name, columns):
    if not receipts:
        return pd.DataFrame(columns=columns)
    return pd.concat(
        [read_table(root, receipt, name)[columns] for receipt in receipts],
        ignore_index=True,
    )


def _spans(receipts):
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


def _covered(spans, start, stop):
    return any(a <= start and stop <= b for a, b in spans)


def _stamp(value):
    if not ZONED_TIME.search(value):
        raise ValueError(f"Expected timestamp with explicit timezone: {value!r}")
    return pd.Timestamp(value).tz_convert("UTC")


def _issuer(root, ticker, sources):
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


def _read_csv(path, columns):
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


def _reviews(filings, events):
    filed = filings.set_index(["ticker", "accession_number"])
    records, reviewed = [], set()
    for row in events.itertuples(index=False):
        key = (row.ticker, row.accession_number)
        if key not in filed.index:
            raise ValueError(
                f"Review refers to a filing outside pinned study data: {key}"
            )
        if row.assessment not in MATERIAL | {
            "pending",
            "repeated",
            "no_material_event",
            "unresolved",
        }:
            raise ValueError(f"Unknown filing assessment: {row.assessment}")
        complete = row.filing_review_complete.strip().lower()
        if complete not in {"", "true", "false"}:
            raise ValueError("filing_review_complete must be true or false")
        if complete == "true":
            if not row.reviewer or row.assessment in {"pending", "unresolved"}:
                raise ValueError(
                    "Completed filing reviews require a reviewer and resolved assessment"
                )
            reviewed.add(key)
        if row.assessment not in MATERIAL | {"repeated"}:
            continue
        if (
            not all(
                (
                    row.event_id,
                    row.risk_category,
                    row.event_description,
                    row.filing_evidence,
                    row.reviewer,
                )
            )
            or row.filing_evidence not in filed.loc[key, "filing_text"]
        ):
            raise ValueError(
                "Event reviews require an ID, category, reviewer and exact filing evidence"
            )
        accepted = filed.loc[key, "filing_acceptance_timestamp"]
        if pd.isna(accepted):
            raise ValueError(f"Event filing lacks an exact acceptance timestamp: {key}")
        earlier = pd.NaT
        if row.first_public_at_utc:
            earlier = _stamp(row.first_public_at_utc)
            if earlier > accepted or not (
                row.first_public_url.startswith(("https://", "http://"))
                and row.first_public_evidence
            ):
                raise ValueError(
                    "First public time requires a URL and evidence no later than acceptance"
                )
        elif row.first_public_url or row.first_public_evidence:
            raise ValueError("Public evidence requires an exact first public timestamp")
        records.append(
            {
                **row._asdict(),
                "filing_acceptance_timestamp": accepted,
                "first_public_at_utc": earlier,
            }
        )
    unresolved = events.loc[
        events.assessment.isin(["pending", "unresolved"]),
        ["ticker", "accession_number"],
    ]
    reviewed.difference_update(unresolved.itertuples(index=False, name=None))
    columns = EVENT_FIELDS + ["filing_acceptance_timestamp"]
    frame = pd.DataFrame(records, columns=columns)
    if frame.empty:
        return frame, reviewed
    ordered = frame.sort_values("filing_acceptance_timestamp")
    result = []
    for _, group in ordered.groupby(["ticker", "event_id"], sort=False):
        first = group.iloc[0].copy()
        public = group.loc[group.first_public_at_utc.notna()].sort_values(
            "first_public_at_utc"
        )
        if not public.empty:
            for field in (
                "first_public_at_utc",
                "first_public_url",
                "first_public_evidence",
            ):
                first[field] = public.iloc[0][field]
        result.append(first)
    return pd.DataFrame(result, columns=columns), reviewed


def _link_evidence(posts, events, links):
    post_lookup = posts.set_index(["ticker", "message_id"])
    lookup = events.set_index(["ticker", "event_id"])
    rows = []
    if links.duplicated(["ticker", "event_id", "message_id"]).any():
        raise ValueError("Each message–event combination needs a single review")
    for row in links.itertuples(index=False):
        if row.assessment not in {
            "pending",
            "same_event",
            "different_event",
            "uncertain",
        }:
            raise ValueError(f"Unknown link assessment: {row.assessment}")
        key, post_key = (row.ticker, row.event_id), (row.ticker, row.message_id)
        if key not in lookup.index or post_key not in post_lookup.index:
            raise ValueError(
                "A link must refer to an event and an original message in the same issuer"
            )
        event, post = lookup.loc[key], post_lookup.loc[post_key]
        posted, accepted = post.created_at_utc, event.filing_acceptance_timestamp
        public = event.first_public_at_utc
        relation = row.assessment
        lead = None
        if row.assessment != "pending" and not row.reviewer:
            raise ValueError("Reviewed message links require reviewer attribution")
        if row.assessment == "same_event":
            if (
                not row.message_evidence
                or not isinstance(post.message_body, str)
                or row.message_evidence not in post.message_body
            ):
                raise ValueError("Same-event links require exact message evidence")
            if pd.isna(posted):
                relation = "message_time_unknown"
            else:
                lead = (accepted - posted).total_seconds() / 86400
                if posted >= accepted:
                    relation = "at_or_after_filing"
                elif pd.isna(public):
                    relation = "pre_filing_public_time_unknown"
                elif posted < public:
                    relation = "pre_public_candidate"
                else:
                    relation = "public_reaction_before_filing"
        rows.append(
            {
                **row._asdict(),
                "message_at_utc": posted,
                "filing_accepted_at_utc": accepted,
                "first_public_at_utc": public,
                "lead_days": lead,
                "timing_class": relation,
            }
        )
    return pd.DataFrame(
        rows,
        columns=LINK_FIELDS
        + [
            "message_at_utc",
            "filing_accepted_at_utc",
            "first_public_at_utc",
            "lead_days",
            "timing_class",
        ],
    )


def _counts(times, start, stop):
    return int(times.searchsorted(stop) - times.searchsorted(start))


def _panel(ticker, config, posts, filings, candidates, events, reviewed, news, sources):
    spans = {source: _spans(result["releases"]) for source, result in sources.items()}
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
        coverage = _covered(spans["stocktwits"], past, cutoff)
        adequate_sec = _covered(spans["sec"], baseline, future)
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
                if _covered(spans["sec"], past, cutoff)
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
    out.mkdir(parents=True)
    issuers = {
        ticker: _issuer(root, ticker, sources)
        for ticker, sources in manifest["sources"].items()
    }
    posts = pd.concat([items[0] for items in issuers.values()], ignore_index=True)
    filings = pd.concat([items[1] for items in issuers.values()], ignore_index=True)
    candidates = screen(posts)
    events, reviewed = _reviews(
        filings,
        _read_csv(review_dir / "events.csv" if review_dir else None, EVENT_FIELDS),
    )
    evidence = _link_evidence(
        posts,
        events,
        _read_csv(review_dir / "links.csv" if review_dir else None, LINK_FIELDS),
    )
    news = _read_csv(news_file, NEWS_FIELDS)
    if not news.source_url.str.startswith(("https://", "http://")).all():
        raise ValueError("Each news observation needs a public source URL")
    news["published_at_utc"] = [_stamp(x) for x in news.published_at_utc]
    if news.groupby(["ticker", "source_url"]).published_at_utc.nunique().gt(1).any():
        raise ValueError("A news URL has conflicting publication timestamps")
    news = news.drop_duplicates(["ticker", "source_url"])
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
                _spans(sources["stocktwits"]["releases"]),
                zone=config.timezone,
            )
        )
        panels.append(
            _panel(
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
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.register("study_panel", panel)
        db.execute(
            f"COPY study_panel TO {literal(out / 'company_days.parquet')} (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    tables = {
        "risk_candidates": candidates,
        "event_evidence": evidence,
        "filing_windows": filing_coverage,
    }
    for name, table in tables.items():
        table.to_csv(out / (name + ".csv"), index=False)
    template = filings[["ticker", "accession_number"]].assign(
        assessment="pending", filing_review_complete="false"
    )
    template.reindex(columns=EVENT_FIELDS, fill_value="").to_csv(
        out / "events_template.csv", index=False
    )
    filings.drop(columns=["filing_text"]).to_csv(
        out / "filing_inventory.csv", index=False
    )
    events.to_csv(out / "reviewed_events.csv", index=False)
    pd.DataFrame(columns=LINK_FIELDS).to_csv(out / "links_template.csv", index=False)
    review_paths = (
        [review_dir / name for name in ("events.csv", "links.csv")]
        if review_dir
        else []
    )
    inputs = {
        str(path): file_hash(path)
        for path in [*review_paths, news_file]
        if path and path.is_file()
    }
    save_json(
        out / "manifest.json",
        {"data_run_id": run, "evidence": manifest["evidence"], "inputs": inputs},
    )
    return {"directory": out, "company_days": panel, **tables}
