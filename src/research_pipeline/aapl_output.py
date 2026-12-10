"""Build the Apple feasibility tables from pinned local provider releases."""

import json
from pathlib import Path

import pandas as pd

from .aapl_analysis import (
    EVENT_SCHEMA,
    filing_windows,
    quality,
    read_messages,
    read_release,
    screen,
    trading_session,
    write_pq,
)
from .aapl_market import prices, trading_calendar

MESSAGE_FIELDS = [
    "message_id",
    "ticker",
    "message_body",
    "created_at_utc",
    "user_id",
    "sentiment_raw",
    "sentiment_label",
    "symbol_list",
    "source_provider",
    "source_file",
    "ingestion_timestamp",
]


def load(path, default=None):
    if path.exists():
        return json.loads(path.read_text())
    return default


def utc_span(start, end):
    return pd.Timestamp(start, tz="UTC"), pd.Timestamp(end, tz="UTC") + pd.Timedelta(
        days=1
    )


def in_period(posts, start, end):
    return posts.loc[
        posts.message_date.between(pd.Timestamp(start), pd.Timestamp(end))
    ].copy()


def full_local_days(spans, start, end, zone):
    days = pd.date_range(start, end, tz=zone)
    return {
        day.date()
        for day in days
        if any(
            lo <= day.tz_convert("UTC")
            and (day + pd.DateOffset(days=1)).tz_convert("UTC") <= hi
            for lo, hi in spans
        )
    }


def observed_calendar(posts, name, start, end, spans, zone):
    exact_dates = (
        posts.created_at_utc.dt.tz_convert(zone).dt.tz_localize(None).dt.normalize()
    )
    dates = exact_dates.fillna(posts.message_date)
    observed = posts.assign(date=dates, date_only=posts.created_at_utc.isna()).groupby(
        "date"
    )
    counts = observed.agg(
        identified_messages=("message_id", "size"),
        usable_bodies=("has_text", "sum"),
        date_only_records=("date_only", "sum"),
    )
    index = pd.date_range(start, end) if start and end else counts.index
    counts = counts.reindex(index)
    complete_days = full_local_days(spans, start, end, zone) if spans else set()
    complete = counts.index.isin(pd.DatetimeIndex(sorted(complete_days)))
    seen = counts.identified_messages.notna()
    counts.loc[complete & ~seen] = 0
    counts["coverage_status"] = "unknown"
    counts.loc[seen, "coverage_status"] = "partial"
    counts.loc[complete, "coverage_status"] = "complete_within_archive_scope"
    counts["experiment"] = name
    return counts.rename_axis("date").reset_index()


def daily_features(posts, filings, market, risk, spans, config):
    start, end, zone = (config[k] for k in ("start", "end", "analysis_timezone"))
    daily = pd.DataFrame({"date": pd.date_range(start, end)})
    day_complete = full_local_days(spans, start, end, zone)
    obs = posts.assign(
        date=posts.created_at_utc.dt.tz_convert(zone)
        .dt.tz_localize(None)
        .dt.normalize()
    )
    agg = obs.groupby("date").agg(
        observed_message_count=("message_id", "size"),
        observed_text_count=("has_text", "sum"),
    )
    daily = daily.join(agg, on="date")
    daily["stocktwits_coverage_status"] = daily.date.dt.date.map(
        lambda day: (
            "complete_within_archive_scope" if day in day_complete else "unknown"
        )
    )
    has_some = daily.observed_message_count.notna()
    complete = daily.stocktwits_coverage_status.eq("complete_within_archive_scope")
    daily.loc[has_some & ~complete, "stocktwits_coverage_status"] = "partial"
    for target, source in [
        ("stocktwits_message_count", "observed_message_count"),
        ("messages_with_text", "observed_text_count"),
    ]:
        daily[target] = (
            daily[source]
            .where(has_some, daily[source].fillna(0).where(complete))
            .astype("Int64")
        )
    estimated = has_some | complete

    def add_counts(name, series):
        values = daily.date.map(series)
        daily[name] = values.fillna(0).where(estimated).astype("Int64")

    for label in ("bullish", "bearish", "unlabeled", "unmapped"):
        add_counts(
            f"{label}_count",
            obs.loc[obs.sentiment_label.eq(label)].groupby("date").size(),
        )
    for session in (
        "pre_market",
        "regular_session",
        "after_hours",
        "non_trading_day",
        "market_calendar_unknown",
    ):
        add_counts(
            f"{session}_count",
            obs.loc[obs.trading_session.eq(session)].groupby("date").size(),
        )
    rc = risk.assign(
        date=pd.to_datetime(risk.created_at_utc, utc=True)
        .dt.tz_convert(zone)
        .dt.tz_localize(None)
        .dt.normalize()
    )
    add_counts(
        "candidate_fundamental_risk_message_count",
        rc.groupby("date").message_id.nunique(),
    )
    for category in ("Supply Chain Risk", "Operational Risk", "Demand Risk"):
        add_counts(
            "candidate_" + category.lower().replace(" ", "_") + "_count",
            rc.loc[rc.candidate_risk_category.eq(category)]
            .groupby("date")
            .message_id.nunique(),
        )
    add_counts(
        "other_candidate_risk_counts",
        rc.loc[
            ~rc.candidate_risk_category.isin(
                ["Supply Chain Risk", "Operational Risk", "Demand Risk"]
            )
        ]
        .groupby("date")
        .message_id.nunique(),
    )
    m = market.assign(date=pd.to_datetime(market.trade_date)).rename(
        columns={"close": "close_price", "volume": "trading_volume"}
    )
    daily = daily.merge(
        m[["date", "close_price", "adjusted_close", "trading_volume", "daily_return"]],
        how="left",
        on="date",
    )
    daily["market_status"] = "non_trading_day"
    expected = daily.date.isin(trading_calendar(start, end))
    daily.loc[expected, "market_status"] = "expected_session_quote_missing"
    daily.loc[daily.date.isin(m.date), "market_status"] = "trading_bar"
    filing_days = (
        filings.filing_acceptance_timestamp.dt.tz_convert(zone)
        .dt.tz_localize(None)
        .dt.normalize()
    )
    events = (
        filings.assign(date=filing_days).groupby("date").accession_number.agg("|".join)
    )
    daily["sec_filing_event"] = daily.date.map(events)
    daily["ticker"] = config["ticker"]
    return daily


def run_outputs(root: Path, cache: Path, out: Path, config):
    data, reports = out / "data", out / "reports"
    for path in (data, reports, out / "figures"):
        path.mkdir(parents=True, exist_ok=True)
    ticker, start, end, zone = (
        config[k] for k in ("ticker", "start", "end", "analysis_timezone")
    )
    sec = load(cache / "sec.json", {})
    filings = read_release(cache, sec, "filings")
    filings["filing_acceptance_timestamp"] = pd.to_datetime(
        filings.accepted_datetime, utc=True, errors="coerce"
    )
    filings["in_research_period"] = filings.filing_date.between(
        pd.Timestamp(start), pd.Timestamp(end)
    )
    filings.sort_values(
        ["filing_acceptance_timestamp", "accession_number"], inplace=True
    )
    filings.drop(columns=["filing_text"]).to_csv(
        data / "aapl_sec_filings.csv", index=False
    )
    read_release(cache, sec, "filing_sections").sort_values(
        ["accession_number", "item"]
    ).to_csv(data / "aapl_sec_filing_sections.csv", index=False)
    eligible = filings.loc[filings.in_research_period]
    market = prices(
        cache, config.get("market_start", start), end, load(cache / "market.json", {})
    )
    market = market.loc[market.trade_date.between(start, end)].copy()
    market.to_csv(data / "aapl_market_data.csv", index=False)
    trading_days = set(pd.to_datetime(market.trade_date).dt.date)
    early_close = set(pd.to_datetime(["2021-11-26", "2022-11-25"]).date)

    first = load(cache / "baseline.json")["AAPL"]
    baseline, _ = read_messages(cache, first, ticker)
    baseline_records = read_release(cache, first, "stocktwits_records")
    rows = [
        quality(
            baseline, baseline_records, "E1 all archived prefixes", None, None, zone
        )
    ]
    matches = in_period(baseline, config["baseline_start"], config["baseline_end"])
    samples = in_period(baseline, start, end)
    rows += [
        quality(
            matches,
            baseline_records,
            "E1 DAL notebook dates",
            config["baseline_start"],
            config["baseline_end"],
            zone,
        ),
        quality(samples, baseline_records, "E1", start, end, zone),
    ]
    windows = [filing_windows(eligible, samples, [], config, "E1")]
    calendars = [
        observed_calendar(baseline, "E1 all archived prefixes", None, None, [], zone),
        observed_calendar(
            matches,
            "E1 DAL notebook dates",
            config["baseline_start"],
            config["baseline_end"],
            [],
            zone,
        ),
        observed_calendar(samples, "E1", start, end, [], zone),
    ]
    records, lists, union_spans = [], [], []
    selected = load(reports / "s3_selected_downloads.json", [])
    plan = load(reports / "extraction_plan.json", {"experiments": {}})
    downloads = {r["remote_object_key"]: r for r in selected}
    examples = []
    scans = load(reports / "shard_validation.json", {})
    for name in ("experiment_2", "experiment_3"):
        release = load(cache / "extractions.json", {}).get(name, {})
        settings = config[name]
        name_short = "E" + name[-1]
        if "directory" not in release:
            rows.append(
                {
                    "experiment": name_short,
                    "start": settings["start"],
                    "end": settings["end"],
                    "status": release.get("error", "Unavailable in this run"),
                }
            )
            continue
        posts, links = read_messages(cache, release, ticker)
        raw = read_release(cache, release, "stocktwits_records")
        keys = plan["experiments"][name]
        all_scanned = all(
            downloads.get(key, {}).get("download_status") == "complete" for key in keys
        )
        verified = scans.get(name, {}).get("scope_verified", False)
        spans = (
            [utc_span(settings["start"], settings["end"])]
            if all_scanned and verified
            else []
        )
        local_days = full_local_days(spans, start, end, zone)
        stats = quality(
            posts, raw, name_short, settings["start"], settings["end"], zone, local_days
        )
        stats.update(
            status="complete selected shards"
            if all_scanned
            else "partial selected shards",
            messages_in_planned_body_scan=len(posts) if all_scanned else None,
            unmatched_in_completed_body_scan=stats["unmatched_message_ids"]
            if all_scanned
            else None,
        )
        a, b = utc_span(settings["start"], settings["end"])
        local_start = a.tz_convert(zone).date().isoformat()
        local_end = (
            (b - pd.Timedelta(nanoseconds=1)).tz_convert(zone).date().isoformat()
        )
        calendar = observed_calendar(
            posts, name_short, local_start, local_end, spans, zone
        )
        stats["days_with_unknown_coverage"] = len(calendar) - len(local_days)
        calendars.append(calendar)
        rows.append(stats)
        posts["experiment"] = name_short
        records.append(posts)
        lists.append(links)
        union_spans.extend(spans)
        windows.append(filing_windows(eligible, posts, spans, config, name_short))
        for post in (
            posts.loc[~posts.has_body].sort_values("message_id").head(20).itertuples()
        ):
            examples.append(
                {
                    "experiment": name_short,
                    "message_id": post.message_id,
                    "created_at_utc": post.created_at_utc,
                    "status": "absent from inspected candidate shards"
                    if all_scanned
                    else "body search incomplete",
                }
            )
    for post in (
        samples.loc[~samples.has_body].sort_values("message_id").head(20).itertuples()
    ):
        examples.append(
            {
                "experiment": "E1",
                "message_id": post.message_id,
                "created_at_utc": post.created_at_utc,
                "status": "absent from bounded prefixes; full shards not scanned",
            }
        )
    pd.DataFrame(
        examples, columns=["experiment", "message_id", "created_at_utc", "status"]
    ).to_csv(reports / "unmatched_ids.csv", index=False)

    if records:
        all_posts = pd.concat(records).drop_duplicates("message_id").copy()
        tags = pd.concat(lists).drop_duplicates(["message_id", "ticker"])
    else:
        all_posts, tags = (
            samples.iloc[:0].copy(),
            pd.DataFrame(columns=["message_id", "ticker", "sym_number"]),
        )
    all_posts["trading_session"] = all_posts.created_at_utc.map(
        lambda ts: trading_session(ts, trading_days, early_close, zone)
    )
    known_quote_dates = set(pd.to_datetime(market.trade_date).dt.date)
    if known_quote_dates:
        fill = all_posts.trading_session.eq("no_trading_bar")
        local = all_posts.created_at_utc.dt.tz_convert(zone).dt.date
        within = local.between(min(known_quote_dates), max(known_quote_dates))
        off_calendar = ~local.isin(trading_calendar(start, end).date)
        all_posts.loc[fill & within & off_calendar, "trading_session"] = (
            "non_trading_day"
        )
        all_posts.loc[fill & ~(within & off_calendar), "trading_session"] = (
            "market_calendar_unknown"
        )
    else:
        all_posts.loc[
            all_posts.trading_session.eq("no_trading_bar"), "trading_session"
        ] = "market_calendar_unknown"
    scope = full_local_days(union_spans, start, end, zone)
    joined = pd.DataFrame(rows)
    joined["messages_targeted_for_body_join"] = joined.identified_messages
    joined["missing_body_after_prefix_only_scan"] = joined.unmatched_message_ids.where(
        joined.experiment.str.startswith("E1")
    )
    joined.to_csv(reports / "join_diagnostics.csv", index=False)
    by_day = pd.concat(calendars, ignore_index=True)
    by_day.to_csv(reports / "experiment_daily_coverage.csv", index=False)
    by_day.assign(month=by_day.date.dt.to_period("M").astype(str)).groupby(
        ["experiment", "month"],
        as_index=False,
    ).agg(
        observed_ids=("identified_messages", lambda values: values.sum(min_count=1)),
        usable_bodies=("usable_bodies", lambda values: values.sum(min_count=1)),
        full_days=(
            "coverage_status",
            lambda values: values.eq("complete_within_archive_scope").sum(),
        ),
        days_in_table=("date", "size"),
    ).to_csv(reports / "experiment_monthly_coverage.csv", index=False)
    windows.append(
        filing_windows(eligible, all_posts, union_spans, config, "Combined E2/E3")
    )
    coverage = pd.concat(windows, ignore_index=True)
    coverage.to_csv(data / "aapl_filing_windows.csv", index=False)
    risk = screen(all_posts)
    review = reports / "manual_risk_review.csv"
    if review.exists() and not risk.empty:
        checks = pd.read_csv(review, dtype={"message_id": "string"})
        lookup = checks.set_index("message_id")["manual_status"]
        risk["analysis_status"] = risk.message_id.map(lookup).fillna(
            risk.analysis_status
        )
        reviewed = risk.message_id.isin(lookup.index)
        risk.loc[reviewed, "analysis_method"] += " + assistant-led evidence review"
    risk.to_csv(data / "aapl_candidate_risk_messages.csv", index=False)
    matches = reports / "reviewed_event_evidence.csv"
    events = (
        pd.read_csv(matches, dtype={"message_id": "string"})
        if matches.exists()
        else pd.DataFrame(columns=EVENT_SCHEMA)
    )
    if not events.empty:
        accepted = pd.to_datetime(events.filing_acceptance_timestamp, utc=True)
        sent = pd.to_datetime(events.message_timestamp, utc=True)
        if not ((accepted > sent) & events.message_id.isin(all_posts.message_id)).all():
            raise ValueError(
                "Reviewed event references an absent message or non-positive lead"
            )
        messages_by_id = all_posts.set_index("message_id")
        filings_by_id = filings.set_index("accession_number")
        for event in events.itertuples():
            message = messages_by_id.loc[event.message_id]
            filing = filings_by_id.loc[event.filing_accession_number]
            if (
                pd.Timestamp(event.message_timestamp) != message.created_at_utc
                or pd.Timestamp(event.filing_acceptance_timestamp)
                != filing.filing_acceptance_timestamp
                or event.message_evidence not in message.message_body
                or event.filing_evidence not in filing.filing_text
            ):
                raise ValueError(
                    "Reviewed event evidence does not agree with the archived sources"
                )
        events["lead_time_calendar_days"] = (accepted - sent).dt.total_seconds() / 86400
    events.to_csv(data / "aapl_candidate_event_matches.csv", index=False)
    write_pq(
        all_posts.sort_values(["created_at_utc", "message_id"])[
            MESSAGE_FIELDS + ["experiment", "trading_session"]
            if "experiment" in all_posts
            else MESSAGE_FIELDS
        ],
        data / "aapl_messages.parquet",
    )
    write_pq(
        tags.sort_values(["message_id", "ticker"]),
        data / "aapl_message_symbols.parquet",
    )
    sample_fields = [
        "message_id",
        "ticker",
        "created_at_utc",
        "sentiment_label",
        "source_file",
        "has_text",
    ]
    all_posts.sort_values(["created_at_utc", "message_id"])[sample_fields].head(
        100
    ).to_csv(data / "aapl_messages_sample.csv", index=False)
    daily = daily_features(all_posts, eligible, market, risk, union_spans, config)
    write_pq(daily, data / "aapl_daily_features.parquet")
    daily.to_csv(data / "aapl_daily_features.csv", index=False)
    periods = daily.assign(month=daily.date.dt.to_period("M").astype(str)).groupby(
        "month"
    )
    periods.agg(
        days_with_observations=("observed_message_count", "count"),
        observed_message_count=("observed_message_count", lambda x: x.sum(min_count=1)),
        complete_days=(
            "stocktwits_coverage_status",
            lambda x: x.eq("complete_within_archive_scope").sum(),
        ),
        total_days=("date", "count"),
    ).reset_index().to_csv(data / "aapl_monthly_coverage.csv", index=False)
    return {
        "joined": joined,
        "coverage": coverage,
        "risk": risk,
        "events": events,
        "filings": filings,
        "eligible": eligible,
        "market": market,
        "posts": all_posts,
        "daily": daily,
        "spans": union_spans,
        "verified_full_local_days": len(scope),
    }
