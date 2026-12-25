"""Scan pinned census objects and commit parsed rows with their receipts."""

import shutil
import tempfile
from pathlib import Path

from ..providers.stocktwits_csv import csv_relation, load_message_bodies
from ..quality import EXPECTED
from ..storage import now
from ..storage.warehouse import transaction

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


def _load_object(db, obj, path, targets):
    if obj.group == "messages":
        return load_message_bodies(db, path, targets, obj.key, scratch=path.parent)

    relation = csv_relation(path, obj.group)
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


def scan_objects(db, scratch, objects, fetch, byte_ceiling, targets=None):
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
            with transaction(db):
                count = _load_object(db, obj, path, targets)
                db.execute(
                    "INSERT INTO receipts VALUES (?, ?, ?, ?, ?)",
                    [obj.key, checksum, obj.size, count, now()],
                )
        print(f"Scanned {obj.key} ({count:,} rows)", flush=True)
