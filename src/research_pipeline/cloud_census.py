"""Scan the pinned historical StockTwits archive on a cloud worker.

Read each source object into a scratch file, validate and hash its bytes, and commit
its parsed rows and receipt together. A private DuckDB checkpoint survives a restart.
Only the versioned export directory is intended for transfer to the workstation.
"""

import csv
import json
import shutil
import tempfile
from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import boto3
import duckdb
import yaml
from botocore import UNSIGNED
from botocore.config import Config

from .acquisition import file_hash, ticker_name
from .census_tables import build_panel, publish_tables, select_messages
from .providers.body_csv import select_bodies
from .providers.stocktwits import GROUPS, TAGGED, symbols_in
from .quality import EXPECTED
from .s3 import Object, PublicS3
from .storage import now, save_json
from .warehouse import literal, rows_table

BUCKET = "stocktwits-nyu"
PREFIX = "dataset/v1/data/csv/"
REGION = "us-west-2"
EVIDENCE = "STOCKTWITS ACADEMIC ARCHIVE V1"
FIXTURE = "SYNTHETIC FIXTURE"
METADATA_FIELDS = (
    "message_id",
    "user_id",
    "created_at",
    "sentiment",
    "symbol_list",
    "symbol",
    "sym_number",
    "parent_message_id",
    "in_reply_to_message_id",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS metadata (source_key VARCHAR, source_group VARCHAR,
    message_id VARCHAR, user_id VARCHAR, created_at VARCHAR, sentiment VARCHAR,
    symbol_list VARCHAR, symbol VARCHAR, sym_number VARCHAR, parent_message_id VARCHAR,
    in_reply_to_message_id VARCHAR);
CREATE TABLE IF NOT EXISTS bodies (source_key VARCHAR, message_id VARCHAR, message_body VARCHAR);
CREATE TABLE IF NOT EXISTS auxiliary (source_key VARCHAR, message_id VARCHAR,
    length VARCHAR, important_words VARCHAR);
CREATE TABLE IF NOT EXISTS receipts (key VARCHAR PRIMARY KEY, sha256 VARCHAR, size BIGINT,
    rows BIGINT, scanned_at_utc TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS attempts (key VARCHAR, reserved_bytes BIGINT, started_at_utc TIMESTAMPTZ);
"""


def read_inventory(path):
    """Reuse the preflight manifest, including every listed source version."""
    with Path(path).open(newline="", encoding="utf-8") as stream:
        return [
            Object(
                row["key"],
                int(row["size"]),
                row["etag"],
                row["last_modified"],
                row["group"],
            )
            for row in csv.DictReader(stream)
        ]


def _validate_inventory(objects):
    if (
        len({obj.key for obj in objects}) != len(objects)
        or {obj.group for obj in objects} != set(GROUPS)
        or any(
            obj.size <= 0
            or not obj.etag
            or not obj.key.startswith(f"{PREFIX}{obj.group}/")
            or not obj.key.endswith(".csv")
            for obj in objects
        )
    ):
        raise ValueError(
            "The census requires a unique, complete inventory of all six CSV groups"
        )


def _cloud_object(client, obj, path):
    response = client.get_object(Bucket=BUCKET, Key=obj.key, IfMatch=obj.etag)
    checksum = sha256()
    remaining = obj.size
    with response["Body"] as body, path.open("wb") as stream:
        if response["ETag"] != obj.etag or response["ContentLength"] != obj.size:
            raise ValueError(f"Object version or size changed for {obj.key}")
        while block := body.read(min(1 << 20, remaining + 1)):
            remaining -= len(block)
            if remaining < 0:
                raise ValueError(f"Object exceeded its listed size for {obj.key}")
            checksum.update(block)
            stream.write(block)
    if remaining:
        raise ValueError(f"Incomplete object {obj.key}")
    return checksum.hexdigest()


@contextmanager
def _transaction(db):
    db.execute("BEGIN")
    try:
        yield
    except BaseException:
        db.execute("ROLLBACK")
        raise
    else:
        db.execute("COMMIT")


def _csv_relation(path, group):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        columns = next(csv.reader(stream))
    if columns != EXPECTED[group]:
        raise ValueError(f"Unexpected {group} CSV header")
    return f"""read_csv({literal(path)}, header=true, all_varchar=true,
        delim=',', quote='"', escape='"', parallel=false, strict_mode=true,
        max_line_size=16777216, buffer_size=33554432)"""


def _ingest(db, obj, path, targets):
    if obj.group == "messages":
        rows, stats = select_bodies(path, targets, obj.key)
        if rows:
            # JSON escapes line breaks and literal carriage returns without altering the body.
            matches = path.with_suffix(".jsonl")
            with matches.open("w", encoding="utf-8") as stream:
                for row in rows:
                    stream.write(json.dumps(row, ensure_ascii=False) + "\n")
            db.execute(
                """
                INSERT INTO bodies SELECT source_file, message_id, message_body
                FROM read_json(?, format='newline_delimited',
                    columns={source_file:'VARCHAR', message_id:'VARCHAR', message_body:'VARCHAR'})
            """,
                [str(matches)],
            )
        return stats["rows"]

    relation = _csv_relation(path, obj.group)
    db.execute(f"CREATE OR REPLACE TEMP VIEW csv_records AS SELECT * FROM {relation}")
    count, valid = db.execute("""
        SELECT count(*), count(*) FILTER (WHERE regexp_full_match(message_id, '[0-9]+'))
        FROM csv_records
    """).fetchone()
    if count != valid:
        raise ValueError(f"Missing or invalid exact message IDs in {obj.key}")
    if obj.group == "msg_info":
        db.execute(
            """
            INSERT INTO auxiliary SELECT ?, r.message_id, r.length, r.important_words
            FROM csv_records r SEMI JOIN eligible e USING (message_id)
        """,
            [obj.key],
        )
    else:
        fields = ", ".join(
            field if field in EXPECTED[obj.group] else "NULL AS " + field
            for field in METADATA_FIELDS
        )
        db.execute(
            f"INSERT INTO metadata SELECT ?, ?, {fields} FROM csv_records",
            [obj.key, obj.group],
        )
    db.execute("DROP VIEW csv_records")
    return count


def _scan(db, scratch, objects, fetch, byte_ceiling, targets=None):
    completed = {row[0] for row in db.execute("SELECT key FROM receipts").fetchall()}
    planned = [obj for obj in objects if obj.key not in completed]
    reserved = db.execute(
        "SELECT coalesce(sum(reserved_bytes), 0) FROM attempts"
    ).fetchone()[0]
    if reserved + sum(obj.size for obj in planned) > byte_ceiling:
        raise ValueError(
            "Remaining pinned objects exceed the run's source byte ceiling"
        )
    for obj in planned:
        if shutil.disk_usage(scratch).free < obj.size:
            raise ValueError(f"Insufficient scratch space for {obj.key}")
        # A failed or interrupted transfer still consumes its reservation.
        db.execute("INSERT INTO attempts VALUES (?, ?, ?)", [obj.key, obj.size, now()])
        with tempfile.TemporaryDirectory(dir=scratch) as temporary:
            path = Path(temporary) / "object.csv"
            checksum = fetch(obj, path)
            with _transaction(db):
                count = _ingest(db, obj, path, targets)
                db.execute(
                    "INSERT INTO receipts VALUES (?, ?, ?, ?, ?)",
                    [obj.key, checksum, obj.size, count, now()],
                )
        print(f"Scanned {obj.key} ({count:,} rows)", flush=True)


def _identities(config):
    if not config["companies"] or config["start_utc"] >= config["stop_utc"]:
        raise ValueError("An ordered date interval and company registry are required")
    return [
        {
            "ticker": ticker_name(ticker),
            "company_name": company["name"],
            "company_cik": company["cik"],
            "exchange": company["exchange"],
            "industry": company["industry"],
        }
        for ticker, company in config["companies"].items()
    ]


def _run(
    work_dir, config, objects, byte_ceiling, fetch, evidence, *, threads=4, memory="4GB"
):
    """Build an archive release only after every pinned object has a full scan receipt."""
    _validate_inventory(objects)
    objects = sorted(objects, key=lambda obj: obj.key)
    if sum(obj.size for obj in objects) > byte_ceiling:
        raise ValueError(
            "Pinned archive is larger than the approved source byte ceiling"
        )
    identities = _identities(config)
    work_dir = Path(work_dir).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    csv.field_size_limit(max(csv.field_size_limit(), 16 << 20))
    job = {
        "scan_contract": 1,
        "config": config,
        "evidence": evidence,
        "objects": [asdict(obj) for obj in objects],
    }
    with duckdb.connect(str(work_dir / "checkpoint.duckdb")) as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET threads=?", [threads])
        db.execute("SET memory_limit=?", [memory])
        pin = work_dir / "job.json"
        if pin.exists() and json.loads(pin.read_text()) != job:
            raise ValueError(
                "Checkpoint belongs to another configuration or source inventory"
            )
        if not pin.exists():
            save_json(pin, job)
        db.execute(SCHEMA)
        db.create_function(
            "source_symbols",
            symbols_in,
            ["VARCHAR", "VARCHAR"],
            "VARCHAR[]",
            null_handling="special",
        )
        db.execute("DROP TABLE IF EXISTS company_registry")
        rows_table(
            db,
            "company_registry",
            "ticker VARCHAR, company_name VARCHAR, company_cik VARCHAR, exchange VARCHAR, industry VARCHAR",
            identities,
        )
        db.execute("DROP TABLE IF EXISTS inventory")
        rows_table(
            db,
            "inventory",
            'key VARCHAR, size BIGINT, etag VARCHAR, last_modified VARCHAR, "group" VARCHAR',
            job["objects"],
        )
        required = db.execute("""
            SELECT (SELECT coalesce(sum(reserved_bytes), 0) FROM attempts)
                + coalesce(sum(size), 0)
            FROM inventory ANTI JOIN receipts USING (key)
        """).fetchone()[0]
        if required > byte_ceiling:
            raise ValueError(
                "Pinned objects and accrued retry reservations exceed the source byte ceiling"
            )
        metadata = [obj for obj in objects if obj.group in TAGGED]
        _scan(db, work_dir, metadata, fetch, byte_ceiling)
        select_messages(db, config)
        cursor = db.execute("SELECT message_id FROM eligible")
        targets = set()
        while rows := cursor.fetchmany(100_000):
            targets.update(row[0] for row in rows)
        _scan(
            db,
            work_dir,
            [obj for obj in objects if obj.group not in TAGGED],
            fetch,
            byte_ceiling,
            targets,
        )
        build_panel(db, config, evidence)
        export = work_dir / "releases" / uuid4().hex
        publish_tables(db, export, config, evidence, byte_ceiling)
        return export


def cloud_run(
    work_dir, config_path, inventory_path, byte_ceiling, *, threads=4, memory="4GB"
):
    """Run on a provisioned cloud worker using anonymous public source reads."""
    config = yaml.safe_load(Path(config_path).read_text())
    plan = read_inventory(inventory_path)
    _validate_inventory(plan)
    if sum(obj.size for obj in plan) > byte_ceiling:
        raise ValueError(
            "Pinned archive is larger than the approved source byte ceiling"
        )
    live = PublicS3(BUCKET, PREFIX).inventory()
    if sorted(plan, key=lambda obj: obj.key) != sorted(live, key=lambda obj: obj.key):
        raise ValueError(
            "Live inventory differs from the preflight pin. Refresh the preflight before running."
        )
    client = boto3.client(
        "s3",
        region_name=REGION,
        config=Config(
            signature_version=UNSIGNED,
            retries={"total_max_attempts": 1},
        ),
    )
    return _run(
        work_dir,
        config,
        plan,
        byte_ceiling,
        lambda obj, path: _cloud_object(client, obj, path),
        EVIDENCE,
        threads=threads,
        memory=memory,
    )


def fixture_run(work_dir, fixture_dir):
    """Exercise all stages on the existing six-table synthetic fixture."""
    source = {
        f"{PREFIX}{path.stem}/{path.name}": path
        for path in Path(fixture_dir).glob("*.csv")
    }
    objects = [
        Object(key, path.stat().st_size, file_hash(path), "", path.stem)
        for key, path in source.items()
    ]
    config = {
        "start_utc": "2022-02-10",
        "stop_utc": "2022-02-16",
        "companies": {
            ticker: {
                "name": f"Synthetic {ticker}",
                "cik": f"{i:010d}",
                "exchange": "Synthetic",
                "industry": "Synthetic",
            }
            for i, ticker in enumerate(("AAA", "DAL"), 1)
        },
    }

    def fetch(obj, dest):
        shutil.copyfile(source[obj.key], dest)
        checksum = file_hash(dest)
        if checksum != obj.etag:
            raise ValueError("Fixture changed during execution")
        return checksum

    return _run(
        work_dir,
        config,
        objects,
        sum(obj.size for obj in objects),
        fetch,
        FIXTURE,
        threads=2,
        memory="512MB",
    )
