"""Render the study's empirical figures as portable PNGs."""

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from .aapl_analysis import RISK_PATTERNS

BLUE = "#285979"
ORANGE = "#b36336"
GREEN = "#3c796c"
GREY = "#e0e5e9"
INK = "#263442"


def draw_figures(out, result):
    plt.rcParams.update(
        {
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.labelcolor": INK,
            "axes.titleweight": "bold",
            "font.size": 10,
            "savefig.facecolor": "white",
        }
    )
    d, posts, windows, joined, risk, market = (
        result[k] for k in ("daily", "posts", "coverage", "joined", "risk", "market")
    )
    scope = d.loc[d.stocktwits_message_count.notna()]
    e = joined.loc[joined.experiment.isin(["E1", "E2", "E3"])].set_index("experiment")
    c = windows.loc[windows.experiment.eq("E3")]
    if c.empty:
        c = windows.loc[windows.experiment.eq("E1")].copy()
    f = result["eligible"]
    by_month = d.groupby(d.date.dt.to_period("M")).observed_message_count.sum(
        min_count=1
    )
    tools = {}

    def begin(n, name, title, *, height=4):
        fig, ax = plt.subplots(figsize=(11, height), layout="constrained")
        ax.set_title(title, loc="left")
        ax.set_axisbelow(True)
        ax.grid(axis="y", alpha=0.2)
        tools[n] = (name, fig, ax)
        return ax

    def missing(ax, message):
        ax.text(0.5, 0.47, message, ha="center", transform=ax.transAxes, color=INK)
        ax.set_xticks([])
        ax.set_yticks([])

    ax = begin(
        1, "daily_message_volume", "Daily StockTwits volume during observed intervals"
    )
    if len(scope):
        colors = np.where(scope.stocktwits_coverage_status.eq("partial"), ORANGE, BLUE)
        ax.bar(scope.date, scope.stocktwits_message_count.astype(float), color=colors)
        ax.set_ylabel("Unique messages · orange marks partial days")
    else:
        missing(ax, "No body-targeted message interval available.")

    ax = begin(
        2,
        "monthly_message_volume",
        "Monthly StockTwits volume within the requested period",
    )
    months = np.arange(len(by_month))
    ax.set_xticks(months[::2], [str(m) for m in by_month.index[::2]], rotation=30)
    ax.bar(months[by_month.notna()], by_month.dropna(), color=BLUE)
    ax.scatter(
        months[by_month.isna()],
        np.zeros(by_month.isna().sum()),
        marker="x",
        color=ORANGE,
        label="No observations · coverage unknown",
    )
    ax.legend(loc="upper right")
    ax.set_ylabel("Observed messages only")

    for n, col, name, title in [
        (
            3,
            "text_availability_rate",
            "text_availability",
            "Non-empty body share by experiment",
        ),
        (
            4,
            "message_join_success_rate",
            "join_success",
            "Exact-ID body join by experiment",
        ),
    ]:
        ax = begin(n, name, title)
        values = e[col] * 100
        ax.bar(e.index, values, color=BLUE)
        ax.axhline(95, color=ORANGE, ls="--", label="95% engineering target")
        for i, value in enumerate(values):
            ax.text(
                i,
                2 if pd.isna(value) or value == 0 else min(104, value + 1),
                "Unavailable" if pd.isna(value) else f"{value:.2f}%",
                ha="center",
            )
        ax.set_ylim(0, 110)
        ax.set_ylabel("Percent of unique identified IDs")
        ax.legend(loc="upper left")

    for n, column, name, title, label in [
        (
            5,
            "adjusted_close",
            "stock_price",
            "AAPL adjusted daily closing prices",
            "USD per share",
        ),
        (6, "volume", "trading_volume", "AAPL daily trading volume", "Shares"),
    ]:
        ax = begin(n, name, title)
        for provider, bars in market.groupby("source_provider"):
            all_sessions = d.date[d.market_status.ne("non_trading_day")]
            series = bars.set_index(pd.to_datetime(bars.trade_date))[column].reindex(
                all_sessions
            )
            ax.plot(series.index, series, label=provider, lw=1.2)
        if market.empty:
            missing(ax, "Daily bars unavailable.")
        else:
            ax.legend()
            ax.set_ylabel(label)

    ax = begin(7, "sentiment_distribution", "Original StockTwits sentiment labels")
    if posts.empty:
        missing(ax, "No body-targeted extraction available.")
    else:
        sentiment = posts.sentiment_label.value_counts().reindex(
            ["bullish", "bearish", "unlabeled", "unmapped"], fill_value=0
        )
        ax.bar(sentiment.index, sentiment.values, color=[GREEN, ORANGE, BLUE, GREY])
        ax.set_ylabel("Unique messages")

    ax = begin(8, "filing_timeline", "EDGAR acceptance timestamps by form")
    for form, group in f.groupby("filing_type"):
        ax.scatter(
            group.filing_acceptance_timestamp, [form] * len(group), label=form, s=22
        )
    ax.set_xlabel("Acceptance date · UTC")

    ax = begin(
        9,
        "filing_relative_coverage",
        "Extracted StockTwits intervals and Apple SEC acceptances",
    )
    ax.scatter(
        f.filing_acceptance_timestamp, [1] * len(f), marker="|", color=ORANGE, s=180
    )
    for start, stop in result["spans"]:
        ax.plot([start, stop], [0, 0], color=GREEN, lw=9, solid_capstyle="butt")
    ax.set_yticks([0, 1], ["Verified archive intervals", "SEC filings"])
    ax.set_ylim(-0.5, 1.5)
    ax.set_xlim(pd.Timestamp(d.date.min()), pd.Timestamp(d.date.max()))

    ax = begin(
        10,
        "pre_filing_counts",
        "Observed messages in 7-, 30-, 60- and 90-day pre-filing windows",
    )
    pre = c.loc[c.window_direction.eq("pre")]
    pivot = pre.pivot(
        index="accession_number", columns="window_length", values="total_messages"
    )
    columns = f.sort_values("filing_acceptance_timestamp").accession_number
    pivot = pivot.reindex(columns)
    values = pivot.to_numpy(dtype=float).T
    if np.isfinite(values).any():
        cmap = plt.get_cmap("Blues").copy()
        cmap.set_bad(GREY)
        image = ax.imshow(values, aspect="auto", cmap=cmap)
        tools[10][1].colorbar(image, ax=ax, label="Observed unique messages")
        ax.set_yticks(range(len(pivot.columns)), [f"{i} days" for i in pivot.columns])
        ax.set_xticks(range(len(columns)), [a[-6:] for a in columns], rotation=60)
        ax.set_xlabel("Accession suffix · grey cells are unknown")
    else:
        missing(
            ax, "No interpretable observed pre-window counts in the selected retrieval."
        )

    ax = begin(
        11,
        "risk_category_distribution",
        "Keyword candidates by preliminary risk category",
        height=7,
    )
    if risk.empty and posts.empty:
        missing(ax, "No text available to screen.")
    else:
        counts = (
            risk.groupby("candidate_risk_category")
            .message_id.nunique()
            .reindex(RISK_PATTERNS, fill_value=0)
        )
        ax.barh(counts.index[::-1], counts.values[::-1], color=BLUE)
        ax.set_xlabel(
            "Candidate messages · a message may contribute to several categories"
        )

    ax = begin(
        12, "early_signal_review", "Reviewed event relationships and EDGAR acceptance"
    )
    events = result["events"]
    if events.empty:
        missing(ax, "The review produced no event-match rows.")
    else:
        for i, row in enumerate(events.itertuples()):
            ts = pd.to_datetime(
                [row.message_timestamp, row.filing_acceptance_timestamp], utc=True
            )
            ax.plot(ts, [i, i], "o-", color=ORANGE, lw=1.6)
        ax.set_yticks(range(len(events)), events.candidate_event_match)
        ax.set_xlabel("Message timestamp → selected filing acceptance (UTC)")

    ax = begin(13, "experiment_comparison", "Three extraction experiments")
    x = np.arange(len(e))
    ax.bar(
        x - 0.16, e.identified_messages, width=0.32, label="Identified IDs", color=BLUE
    )
    ax.bar(
        x + 0.16,
        e.analyzable_messages,
        width=0.32,
        label="Text and exact time",
        color=GREEN,
    )
    ax.set_xticks(x, ["E1 · sample", "E2 · continuous interval", "E3 · filing-aligned"])
    ax.set_ylabel("Unique messages")
    ax.legend()

    ax = begin(
        14, "coverage_gaps", "StockTwits coverage by exchange-local calendar day"
    )
    days = pd.to_datetime(d.date)
    for label, color in [
        ("unknown", GREY),
        ("partial", ORANGE),
        ("complete_within_archive_scope", GREEN),
    ]:
        dx = days[d.stocktwits_coverage_status.eq(label)]
        ax.scatter(
            dx,
            [0] * len(dx),
            marker="|",
            s=180,
            color=color,
            label=label.replace("_", " "),
        )
    ax.set_yticks([])
    ax.legend(loc="upper center", ncols=3)
    ax.set_xlabel("America/New_York calendar date")

    for n, (name, fig, _) in tools.items():
        fig.savefig(out / "figures" / f"{n:02}_{name}.png", dpi=135)
        plt.close(fig)
