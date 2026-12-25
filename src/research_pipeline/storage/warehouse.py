"""Publish typed Parquet generations and switch DuckDB views in a single transaction."""

from __future__ import annotations

import fcntl
import json
import tempfile
import uuid
from contextlib import contextmanager
from pathlib import Path

import duckdb

from . import now, save_json
from .raw import ticker_name


def literal(s) -> str:
    return "'" + str(s).replace("'", "''") + "'"


@contextmanager
def transaction(db):
    db.execute("BEGIN")
    try:
        yield
    except BaseException:
        db.execute("ROLLBACK")
        raise
    else:
        db.execute("COMMIT")


@contextmanager
def staging(root: Path):
    cache = root / "data/cache"
    cache.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cache) as tmp:
        path = Path(tmp)
        with duckdb.connect(str(path / "work.duckdb")) as con:
            con.execute("SET TimeZone='UTC'")
            yield con, path


def rows_table(con, table, schema, rows):
    con.execute(f"CREATE TABLE {table} ({schema})")
    names = [c[0] for c in con.execute(f"DESCRIBE {table}").fetchall()]
    data = [tuple(row.get(n) for n in names) for row in rows]
    if data:
        con.executemany(
            f"INSERT INTO {table} VALUES ({','.join('?' for _ in names)})", data
        )


def release(root, ticker, provider, con, tables, quality, csv_tables=()):
    company = root.resolve() / "data/processed/companies" / ticker_name(ticker)
    run_id = uuid.uuid4().hex
    output = company / provider / run_id
    output.mkdir(parents=True)
    counts = {}
    for table in tables:
        counts[table] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        dest = literal(output / (table + ".parquet"))
        con.execute(f"COPY {table} TO {dest} (FORMAT PARQUET, COMPRESSION ZSTD)")
        if table in csv_tables:
            con.execute(
                f"COPY {table} TO {literal(output / (table + '.csv'))} (HEADER, FORMAT CSV)"
            )
    report = {
        "ticker": ticker,
        "provider": provider,
        "run_id": run_id,
        "published_at": now(),
        "directory": str(output.relative_to(root.resolve())),
        "counts": counts,
        "quality": quality,
    }
    save_json(output / "processing_manifest.json", report)
    with (company / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with duckdb.connect(str(company / "research.duckdb")) as db:
            db.execute("BEGIN")
            db.execute(
                "CREATE TABLE IF NOT EXISTS runs (run_id VARCHAR PRIMARY KEY, provider VARCHAR, manifest JSON)"
            )
            db.execute(
                "INSERT INTO runs VALUES (?,?,?)",
                [run_id, provider, json.dumps(report)],
            )
            for table in tables:
                path = literal(output / (table + ".parquet"))
                db.execute(
                    f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_parquet({path})"
                )
            db.execute("COMMIT")
    return report
