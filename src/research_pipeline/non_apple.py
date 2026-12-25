"""Join a pinned historical sample and draw a deterministic issuer review cohort."""

import csv
import json
import random
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import duckdb

from .acquisition import file_hash, ticker_name
from .cloud_census import _csv_relation, _ingest, _transaction
from .providers.stocktwits import symbols_in
from .storage import save_json
from .warehouse import literal

START = "2021-02-01"
STOP = "2021-04-01"
OUTPUT = Path("outputs/non_apple_2021")
FEATURES = "feature_wo_messages"


def connect(path):
    db = duckdb.connect(str(path))
    db.execute("SET TimeZone='UTC'")
    db.execute("SET threads=4")
    db.execute("SET memory_limit='5GB'")
    return db


def ingest(root, output=OUTPUT, *, start=START, stop=STOP, receipts_path=None):
    root, output = Path(root), Path(output)
    output.mkdir(parents=True, exist_ok=True)
    receipts_file = receipts_path or root / "stocktwits_receipts.json"
    receipts = json.loads(receipts_file.read_text())
    csv.field_size_limit(16 << 20)
    with connect(output / "checkpoint.duckdb") as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS metadata (message_id VARCHAR, created_at TIMESTAMPTZ,
                sentiment VARCHAR, symbol_list VARCHAR, source_key VARCHAR);
            CREATE TABLE IF NOT EXISTS bodies (source_key VARCHAR, message_id VARCHAR, message_body VARCHAR);
            CREATE TABLE IF NOT EXISTS receipts (source_key VARCHAR PRIMARY KEY, sha256 VARCHAR, size BIGINT);
        """)
        bounds = output / "interval.json"
        if bounds.exists() and json.loads(bounds.read_text()) != [start, stop]:
            raise ValueError("Checkpoint belongs to another time window")
        if not bounds.exists():
            save_json(bounds, [start, stop])
        complete = dict(
            db.execute("SELECT source_key, sha256 FROM receipts").fetchall()
        )
        targets = None
        for receipt in sorted(receipts, key=lambda row: row["remote_object_key"]):
            key = receipt["remote_object_key"]
            if key in complete:
                if complete[key] != receipt["sha256"]:
                    raise ValueError(f"Checkpoint version mismatch for {key}")
                continue
            path = root / receipt["local_path"]
            if (
                path.stat().st_size != receipt["file_size"]
                or file_hash(path) != receipt["sha256"]
            ):
                raise ValueError(f"Raw file checksum mismatch for {key}")
            group = key.split("/")[-2]
            with _transaction(db):
                if group == FEATURES:
                    relation = _csv_relation(path, group)
                    db.execute(
                        f"""
                        INSERT INTO metadata
                        SELECT message_id, created_at::TIMESTAMPTZ, sentiment, symbol_list, ?
                        FROM {relation}
                        WHERE created_at::TIMESTAMPTZ >= ?::TIMESTAMPTZ
                          AND created_at::TIMESTAMPTZ < ?::TIMESTAMPTZ
                          AND regexp_full_match(message_id, '[0-9]+')
                          AND length(trim(coalesce(symbol_list,''))) > 2
                    """,
                        [key, start, stop],
                    )
                elif group == "messages":
                    # The shared parser uses a temporary JSONL for lossless body import.
                    if targets is None:
                        targets = {
                            row[0]
                            for row in db.execute(
                                "SELECT DISTINCT message_id FROM metadata"
                            ).fetchall()
                        }
                    with TemporaryDirectory(dir=output) as temp:
                        copy = Path(temp) / "messages.csv"
                        shutil.copyfile(path, copy)
                        _ingest(
                            db, SimpleNamespace(key=key, group=group), copy, targets
                        )
                else:
                    raise ValueError(f"Unexpected group {group}")
                db.execute(
                    "INSERT INTO receipts VALUES (?, ?, ?)",
                    [key, receipt["sha256"], receipt["file_size"]],
                )
            print(f"Scanned {key}", flush=True)
        del targets
        rank(db, output)
    return output / "ranking.csv"


def rank(db, output):
    db.create_function(
        "exact_symbols", lambda value: symbols_in(value, None), ["VARCHAR"], "VARCHAR[]"
    )
    db.execute("""
        CREATE OR REPLACE TEMP TABLE symbol_sets AS
            SELECT symbol_list, exact_symbols(symbol_list) AS symbols
            FROM (SELECT DISTINCT symbol_list FROM metadata);
        CREATE OR REPLACE TABLE issuer_links AS
            SELECT DISTINCT message_id, ticker FROM metadata JOIN symbol_sets USING(symbol_list),
                unnest(symbols) AS tags(ticker) WHERE ticker != 'AAPL';
        CREATE OR REPLACE TABLE usable AS
            SELECT message_id, arbitrary(created_at) AS created_at, min(source_key) AS metadata_key
            FROM metadata GROUP BY message_id HAVING count(DISTINCT created_at) = 1;
        CREATE OR REPLACE TABLE texts AS
            SELECT message_id, min(message_body) AS message_body, min(source_key) AS text_key
            FROM bodies WHERE length(trim(message_body)) > 0
            GROUP BY message_id HAVING count(DISTINCT message_body) = 1;
    """)
    db.execute(f"""
        COPY (
            SELECT ticker, count(*) AS timed_ids,
                count(t.message_id) AS usable_posts,
                count(DISTINCT CAST(u.created_at AS DATE)) FILTER (WHERE t.message_id IS NOT NULL) AS observed_days,
                round(100.0 * count(t.message_id) / count(*), 2) AS text_rate
            FROM issuer_links JOIN usable u USING(message_id) LEFT JOIN texts t USING(message_id)
            GROUP BY ticker ORDER BY usable_posts DESC, observed_days DESC, ticker
        ) TO {literal(output / "ranking.csv")} (HEADER, FORMAT CSV)
    """)
    row = db.execute("""
        SELECT (SELECT count(*) FROM metadata), (SELECT count(*) FROM texts),
               (SELECT count(*) FROM usable), (SELECT count(*) FROM receipts)
    """).fetchone()
    save_json(
        output / "join_summary.json",
        dict(zip(["metadata_rows", "unique_text_ids", "timed_ids", "objects"], row)),
    )


def select(ticker, output=OUTPUT):
    import pandas as pd

    from .notebook.analysis import screen

    ticker = ticker_name(ticker)
    if ticker == "AAPL":
        raise ValueError("Apple is outside this pilot")
    with connect(output / "checkpoint.duckdb") as db:
        frame = db.execute(
            """
            SELECT ticker, CAST(created_at AS DATE) AS day, created_at AS created_at_utc,
                message_id, message_body, metadata_key, text_key, true AS has_text
            FROM issuer_links JOIN usable USING(message_id) JOIN texts USING(message_id)
            WHERE ticker = ? ORDER BY created_at, message_id
        """,
            [ticker],
        ).df()
        db.register("pilot_posts", frame)
        db.execute(
            f"COPY pilot_posts TO {literal(output / 'selected_posts.parquet')} (FORMAT PARQUET)"
        )
    start, stop = json.loads((output / "interval.json").read_text())
    calendar = pd.date_range(start, stop, inclusive="left", name="utc_day")
    days = frame.groupby("day").size().reindex(calendar).astype("Int64")
    coverage = days.rename("observed_messages").reset_index()
    coverage["archive_coverage"] = coverage.observed_messages.notna().map(
        {True: "partial", False: "unknown"}
    )
    coverage.insert(0, "ticker", ticker)
    with duckdb.connect() as db:
        db.register("pilot_coverage", coverage)
        db.execute(
            f"COPY pilot_coverage TO {literal(output / 'coverage_by_day.parquet')} (FORMAT PARQUET)"
        )
    screened = screen(frame)
    flags = set(screened.message_id)
    rng = random.Random(20261226)
    rows = []
    for group, pool in [
        ("keyword", sorted(flags)),
        ("control", sorted(set(frame.message_id) - flags)),
    ]:
        for key in rng.sample(pool, min(20, len(pool))):
            rows.append({"message_id": key, "stratum": group})
    rng.shuffle(rows)
    review = pd.DataFrame(rows, columns=["message_id", "stratum"]).merge(
        frame, on="message_id", validate="1:1"
    )
    review.insert(0, "sample_id", [f"P{i:02}" for i in range(1, len(review) + 1)])
    review.to_csv(output / "review_sample.csv", index=False)
    screened[["message_id", "risk_category"]].drop_duplicates().to_csv(
        output / "candidates.csv", index=False
    )
    return review
