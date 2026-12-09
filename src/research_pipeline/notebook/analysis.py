"""Calendar-date integration and descriptive checks on the selected company's snapshots."""

import pandas as pd

from ..warehouse import literal


def integrate(study):
    """Align the union of observed dates after reducing each source to one row per day."""
    study.db.execute(f"""CREATE OR REPLACE VIEW daily AS WITH
      social AS (SELECT day, count(DISTINCT message_id) AS message_count,
          count(message_body) AS bodies, count(*) FILTER (WHERE sentiment_label='bullish') AS bullish,
          count(*) FILTER (WHERE sentiment_label='bearish') AS bearish,
          count(*) FILTER (WHERE sentiment_label='unlabeled') AS unlabeled,
          count(*) FILTER (WHERE sentiment_label='unmapped') AS unmapped FROM posts GROUP BY day),
      edgar AS (SELECT filing_date AS day,count(DISTINCT accession_number) AS filing_count,
          string_agg(DISTINCT filing_type, ', ' ORDER BY filing_type) AS filing_types FROM disclosures GROUP BY 1),
      days AS (SELECT day FROM social UNION SELECT day FROM edgar UNION SELECT trade_date FROM bars)
      SELECT {literal(study.ticker)} AS ticker,days.day,social.* EXCLUDE(day),edgar.* EXCLUDE(day),
          bars.close,bars.adjusted_close,bars.volume,bars.close_return,bars.adjusted_return
      FROM days LEFT JOIN social USING(day) LEFT JOIN edgar USING(day)
      LEFT JOIN bars ON days.day=bars.trade_date ORDER BY days.day""")
    return study.frame("SELECT * FROM daily LIMIT 15")


def coverage(study):
    rows = []
    for label, provider, table, column, predicate in (
        ("Stocktwits", "stocktwits", "posts", "day", "TRUE"),
        *(
            (f"SEC {f}", "sec", "disclosures", "filing_date", f"filing_type='{f}'")
            for f in ("10-K", "10-Q", "8-K")
        ),
        ("Market", "market", "bars", "trade_date", "TRUE"),
    ):
        count, start, end = study.db.execute(
            f"SELECT count(*),min({column}),max({column}) FROM {table} WHERE {predicate}"
        ).fetchone()
        available = provider in study.releases
        status = study.status[provider]
        if available and not count:
            status = "No matching records in selected snapshot/window"
        rows.append(
            {
                "data_source": label,
                "available": available,
                "start_date": start,
                "end_date": end,
                "records": count if available else None,
                "status": status,
                "evidence": study.label,
            }
        )
    df = pd.DataFrame(rows)
    df["records"] = df["records"].astype("Int64")
    return df


def diagnostics(study):
    metrics = {
        "stocktwits": {
            "unique_messages": "SELECT count(DISTINCT message_id) FROM posts",
            "ticker_associations": "SELECT count(*) FROM tags",
            "duplicate_message_ids": "SELECT count(*)-count(DISTINCT message_id) FROM posts",
            "duplicate_pairs": "SELECT count(*)-count(DISTINCT (message_id,ticker)) FROM tags",
            "missing_body": "SELECT count(*) FROM posts WHERE nullif(trim(message_body),'') IS NULL",
            "missing_precise_timestamp": "SELECT count(*) FROM posts WHERE created_at_utc IS NULL",
            "unlabeled": "SELECT count(*) FROM posts WHERE sentiment_label='unlabeled'",
            "unmapped": "SELECT count(*) FROM posts WHERE sentiment_label='unmapped'",
            "body_without_feature_row": """SELECT count(*) FROM posts p WHERE message_body IS NOT NULL AND NOT EXISTS
                (SELECT 1 FROM src_stocktwits_records r WHERE r.message_id=p.message_id AND r.group_name='feature_wo_messages')""",
            "id_gaps_between_observed_ids": """SELECT count(*) FROM (SELECT id-lag(id) OVER (ORDER BY id) gap
                FROM (SELECT DISTINCT try_cast(message_id AS HUGEINT) id FROM posts)) WHERE gap>1""",
            "snapshot_undated_before_window": "SELECT count(*) FROM src_messages WHERE message_date IS NULL",
        },
        "sec": {
            "duplicate_accessions": "SELECT count(*)-count(DISTINCT accession_number) FROM disclosures",
            "missing_report_period": "SELECT count(*) FROM disclosures WHERE report_period IS NULL",
            "filings_without_section": "SELECT count(*) FROM disclosures ANTI JOIN sections USING(accession_number)",
        },
        "market": {
            "duplicate_trading_dates": "SELECT count(*)-count(DISTINCT trade_date) FROM bars",
            "missing_closes": "SELECT count(*) FROM bars WHERE close IS NULL",
            "missing_adjusted_closes": "SELECT count(*) FROM bars WHERE adjusted_close IS NULL",
            "missing_volume": "SELECT count(*) FROM bars WHERE volume IS NULL",
            "invalid_ohlc": "SELECT count(*) FROM bars WHERE low>high OR open NOT BETWEEN low AND high OR close NOT BETWEEN low AND high",
        },
    }
    rows = []
    for provider, checks in metrics.items():
        for name, query in checks.items():
            value = study.db.execute(query).fetchone()[0] if provider in study.releases else None
            rows.append(
                dict(source=provider, metric=name, value=value, status=study.status[provider])
            )
    overlap = study.db.execute(
        "SELECT count(*) FROM daily WHERE message_count IS NOT NULL AND filing_count IS NOT NULL AND close IS NOT NULL"
    ).fetchone()[0]
    rows.append(
        dict(
            source="integration",
            metric="days_with_messages_filings_and_close",
            value=overlap,
            status="Observed intersections in available inputs",
        )
    )
    out = pd.DataFrame(rows)
    out["value"] = out["value"].astype("Int64")
    return out


def draw_coverage(study):
    """Use discrete marks for observed coverage; preserve source gaps and missing series."""
    from matplotlib.figure import Figure
    from matplotlib.ticker import MaxNLocator

    fig = Figure(figsize=(13, 10), layout="constrained")
    axs = fig.subplots(3, 2).ravel()
    fig.suptitle(
        f"{study.ticker}   |   {study.label}   |   {study.start} to {study.end}", fontsize=15
    )
    series = [
        (
            "Stocktwits messages by observed month",
            "Month",
            "Unique messages",
            "SELECT date_trunc('month',day) x,count(*) y FROM posts GROUP BY 1 ORDER BY 1",
        ),
        (
            "Closing price",
            "Trading date",
            "Provider close",
            "SELECT trade_date x,close y FROM bars ORDER BY 1",
        ),
        (
            "Trading volume",
            "Trading date",
            "Shares",
            "SELECT trade_date x,volume y FROM bars ORDER BY 1",
        ),
        (
            "User-labelled sentiment",
            "Source label",
            "Messages",
            "SELECT sentiment_label x,count(*) y FROM posts GROUP BY 1 ORDER BY 1",
        ),
        (
            "SEC publication timeline",
            "Filing date",
            "Form",
            "SELECT filing_date x,filing_type y FROM disclosures ORDER BY 1",
        ),
    ]

    def date_ticks(ax, dates, fmt):
        unique = pd.DatetimeIndex(dates).unique().sort_values()
        if len(unique) <= 6:
            ax.set_xticks(unique, unique.strftime(fmt))
        if len(unique) == 1:
            ax.set_xlim(unique[0] - pd.Timedelta(days=1), unique[0] + pd.Timedelta(days=1))
        ax.tick_params(axis="x", labelrotation=25)

    for i, (title, xlabel, ylabel, query) in enumerate(series):
        ax = axs[i]
        df = study.frame(query)
        ax.set(title=title, xlabel=xlabel, ylabel=ylabel)
        if df["y"].notna().any():
            if i == 3:
                ax.bar(df.x, df.y, color="#26735e")
                ax.yaxis.set_major_locator(MaxNLocator(integer=True))
            elif i == 4:
                ax.scatter(df.x, df.y, color="#a64d30")
            elif i == 1:
                ax.plot(df.x, df.y, marker=".", color="#225f86")
            else:
                ax.vlines(df.x, 0, df.y, color="#225f86")
                ax.scatter(df.x, df.y, s=17, color="#225f86")
                ax.yaxis.set_major_locator(MaxNLocator(integer=True))
            if i != 3:
                date_ticks(ax, df.x, "%Y-%m" if i == 0 else "%Y-%m-%d")
        else:
            ax.text(0.5, 0.5, "No observations in this run", ha="center", transform=ax.transAxes)
            ax.set_xticks([])
            ax.set_yticks([])
    ax = axs[5]
    for i, (table, col) in enumerate(
        [("posts", "day"), ("disclosures", "filing_date"), ("bars", "trade_date")]
    ):
        dates = study.frame(f"SELECT DISTINCT {col} AS day FROM {table} ORDER BY day").day
        ax.scatter(dates, [i] * len(dates), marker="|", s=85, color="#225f86")
    ax.set(
        title="Observed dates by source",
        xlabel="Calendar date",
        yticks=[0, 1, 2],
        yticklabels=["Stocktwits", "SEC", "Market"],
        ylim=(-0.5, 2.5),
    )
    date_ticks(ax, study.frame("SELECT day FROM daily ORDER BY day").day, "%Y-%m-%d")
    return fig
