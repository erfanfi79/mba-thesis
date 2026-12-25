"""Load exact StockTwits IDs and logical CSV records into DuckDB."""

import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from ..quality import EXPECTED
from ..storage.warehouse import literal
from .body_csv import select_bodies


def csv_relation(path, group):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        columns = next(csv.reader(stream))
    if columns != EXPECTED[group]:
        raise ValueError(f"Unexpected {group} CSV header")
    return f"""read_csv({literal(path)}, header=true, all_varchar=true,
        delim=',', quote='"', escape='"', parallel=false, strict_mode=true,
        max_line_size=16777216, buffer_size=33554432)"""


def load_message_bodies(db, source, targets, source_key, *, scratch):
    """Import selected bodies while preserving line breaks and source provenance."""
    rows, stats = select_bodies(source, targets, source_key)
    if rows:
        # JSON preserves literal carriage returns and embedded newlines.
        with TemporaryDirectory(dir=scratch) as directory:
            matches = Path(directory) / "matches.jsonl"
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
