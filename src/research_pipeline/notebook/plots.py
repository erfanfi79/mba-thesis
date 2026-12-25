"""Matplotlib diagnostics that retain missing observations as gaps."""

import pandas as pd
from matplotlib.figure import Figure

COLORS = ("#147d80", "#ce724c", "#405c95", "#a47d28", "#897587", "#78888a")
COVERAGE_COLORS = {
    "complete": "#147d80",
    "complete_within_archive_scope": "#147d80",
    "VERIFIED_COMPLETE": "#147d80",
    "VERIFIED_ZERO": "#405c95",
    "partial": "#ce724c",
    "PARTIAL": "#ce724c",
    "unknown": "#929da0",
    "UNKNOWN": "#929da0",
}


def axes(title, *, height=3.4, width=9):
    figure = Figure(figsize=(width, height), layout="constrained")
    ax = figure.subplots()
    ax.set_title(title, loc="left")
    ax.spines[["top", "right"]].set_visible(False)
    ax.set_axisbelow(True)
    return figure, ax


def count_bars(counts, title, *, unit, stacked=False, horizontal=False):
    """Chart category counts; an explicit zero still appears in the source table."""
    frame = counts.to_frame() if isinstance(counts, pd.Series) else counts
    if frame.empty or not frame.notna().any().any():
        print(f"{title} · no observations")
        return None
    figure, ax = axes(
        title, height=max(3.4, 0.36 * len(frame) + 1.4) if horizontal else 3.8
    )
    kind = "barh" if horizontal else "bar"
    colors = [
        COVERAGE_COLORS.get(str(c), COLORS[i % len(COLORS)])
        for i, c in enumerate(frame)
    ]
    frame.plot(
        kind=kind, ax=ax, stacked=stacked, color=colors, legend=len(frame.columns) > 1
    )
    if horizontal:
        ax.set(xlabel=unit, ylabel="")
        ax.invert_yaxis()
        ax.grid(axis="x", alpha=0.2)
    else:
        ax.set(ylabel=unit, xlabel="")
        ax.tick_params(axis="x", labelrotation=25)
        ax.grid(axis="y", alpha=0.2)
    return figure


def daily_series(frame, title, *, date_label, unit, points=False):
    """Show dated measurements; missing values break the series."""
    if frame.empty or not frame.notna().any().any():
        print(f"{title} · no dated observations")
        return None
    figure, ax = axes(title)
    for i, column in enumerate(frame):
        ax.plot(
            pd.to_datetime(frame.index),
            frame[column].to_numpy(dtype=float, na_value=float("nan")),
            label=str(column),
            color=COLORS[i % len(COLORS)],
            marker="o" if points else None,
            markersize=4,
        )
    ax.set(xlabel=date_label, ylabel=unit)
    ax.tick_params(axis="x", labelrotation=25)
    ax.grid(axis="y", alpha=0.2)
    if len(frame.columns) > 1:
        ax.legend()
    return figure


def verified_intervals(intervals):
    if intervals.empty:
        print("No verified source intervals were recorded in the manifest.")
        return None
    figure, ax = axes("Verified intervals recorded in provider receipts")
    for row in intervals.itertuples():
        label = f"{row.ticker} · {row.source}"
        ax.plot(
            [row.start_utc, row.stop_utc], [label, label], lw=5, solid_capstyle="butt"
        )
    ax.set_xlabel("UTC · end exclusive")
    ax.tick_params(axis="x", labelrotation=25)
    return figure


def lead_comparison(leads, title, *, unit, log_scale=False):
    """Plot only available lead times. Positive offsets mean the post came first."""
    if leads.empty or not leads.notna().any().any():
        print(f"{title} · no timed comparisons")
        return None
    figure, ax = axes(title, height=max(3.2, 0.42 * len(leads) + 1.4))
    ax.axvline(0, color="#647478", lw=1)
    positions = pd.Series(range(len(leads)), index=leads.index)
    for i, column in enumerate(leads):
        available = leads[column].notna()
        if available.any():
            # Separate markers when the filing and public reference share a timestamp.
            offset = 0.23 * (i - (len(leads.columns) - 1) / 2)
            ax.scatter(
                leads.loc[available, column],
                positions.loc[available] + offset,
                label=column,
                color=COLORS[i % len(COLORS)],
                marker=("o", "D")[i % 2],
            )
    if log_scale:
        ax.set_xscale("symlog", linthresh=60)
        low, high = ax.get_xlim()
        ax.set_xticks(
            [
                tick
                for tick in ax.get_xticks()
                if low <= tick <= high and (tick == 0 or abs(tick) >= 60)
            ]
        )
    ax.set_xlabel(f"{unit} before reference time")
    ax.set_yticks(positions, leads.index)
    ax.invert_yaxis()
    ax.grid(axis="x", alpha=0.2)
    ax.legend()
    return figure


def dated_milestones(timeline, title):
    """Plot date-only records as calendar-day intervals."""
    figure, ax = axes(title)
    for row in timeline.itertuples():
        when = pd.Timestamp(row.utc)
        if when.tzinfo is None:
            when = when.tz_localize("UTC")
        if row.precision == "day":
            ax.hlines(
                row.Index, when, when + pd.Timedelta(days=1), lw=6, color=COLORS[1]
            )
        else:
            ax.scatter(when, row.Index, color=COLORS[0], s=55)
    ax.set_yticks(timeline.index, timeline.milestone)
    ax.set_xlabel("UTC")
    ax.invert_yaxis()
    ax.tick_params(axis="x", labelrotation=25)
    ax.grid(axis="x", alpha=0.2)
    return figure
