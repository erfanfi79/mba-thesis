"""Tabular diagnostics derived from acquisition, disclosure, and census outputs."""

import duckdb
import pandas as pd


def source_intervals(summary):
    rows = [
        (r.ticker, r.source, pd.Timestamp(start), pd.Timestamp(stop))
        for r in summary.itertuples()
        for start, stop in r.coverage
    ]
    return pd.DataFrame(
        rows, columns=["ticker", "source", "start_utc", "stop_utc"]
    ).drop_duplicates()


def acquisition_budget(manifest):
    acquisition = manifest["acquisition"]
    if not acquisition:
        return pd.Series(dtype="int64")
    return pd.Series(
        {
            "Reserved": acquisition["bytes_reserved"] / 2**30,
            "Budget remaining": (acquisition["budget"] - acquisition["bytes_reserved"])
            / 2**30,
        },
        name="GiB",
    )


def disclosure_leads(evidence):
    matches = evidence.loc[
        evidence.assessment.eq("same_event") & evidence.lead_days.notna()
    ].copy()
    posted = pd.to_datetime(matches.message_at_utc, utc=True)
    public = pd.to_datetime(matches.first_public_at_utc, utc=True)
    matches["Before public release"] = (public - posted).dt.total_seconds() / 86400
    matches["Before SEC acceptance"] = matches.lead_days
    return matches.assign(
        match=matches.ticker + " · " + matches.event_id + " · " + matches.message_id
    ).set_index("match")[["Before SEC acceptance", "Before public release"]]


def census_scans(release):
    with duckdb.connect() as db:
        return db.execute(
            """
            SELECT "group" AS source_group, count(*) AS objects,
                sum(size)::BIGINT AS bytes, sum(rows)::BIGINT AS records
            FROM read_csv_auto(?) GROUP BY "group" ORDER BY "group"
            """,
            [str(release / "source_object_manifest.csv")],
        ).df()


def read_parquet(path, limit=None):
    """Read a saved analytical table without relying on process time zone."""
    if not path.is_file():
        raise FileNotFoundError(path)
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        relation = db.read_parquet(str(path))
        return (relation.limit(limit) if limit is not None else relation).df()
