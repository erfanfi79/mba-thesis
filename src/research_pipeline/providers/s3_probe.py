"""Small version-bound landmarks for checking historical CSV layout."""

import csv
import io
import itertools
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict

from ..quality import EXPECTED, complete_rows
from ..storage import digest


def landmarks(s3, obj, width):
    """Inspect anchors without assuming a physical newline in a body ends a record."""
    result = asdict(obj) | {"probes": []}
    length = min(width, obj.size)
    for start in sorted({0, max(0, obj.size // 2 - length // 2), obj.size - length}):
        probe = {"start": start, "length": length}
        try:
            raw = s3.read_range(obj, start, length)
            probe["sha256"] = digest(raw)
            if start == 0:
                columns, rows, malformed = complete_rows(raw, length == obj.size)
                result["columns"] = columns
                if malformed:
                    raise ValueError(f"{malformed} malformed prefix records")
            else:
                columns = result.get("columns") or EXPECTED[obj.group]
                rows = []
                first_break = raw.find(b"\n")
                last_break = raw.rfind(b"\n")
                # Collect only schema-width records starting with a decimal identifier.
                # Body text may mimic an ID at a physical line break. These are landmarks.
                snippet = raw[first_break + 1 : last_break + 1].decode(
                    "utf-8", "replace"
                )
                for line in snippet.splitlines():
                    if re.match(r"^\d+,", line):
                        try:
                            fields = next(csv.reader(io.StringIO(line), strict=True))
                        except csv.Error:
                            continue
                        if len(fields) == len(columns):
                            rows.append(dict(zip(columns, fields)))
            ids = [
                row["message_id"] for row in rows if row.get("message_id", "").isdigit()
            ]
            timestamps = [row["created_at"] for row in rows if row.get("created_at")]
            by_width = {}
            for row in rows:
                identifier = row.get("message_id", "")
                stamp = row.get("created_at", "")
                if identifier.isdigit() and re.match(r"^\d{4}-\d{2}-\d{2}", stamp):
                    by_width.setdefault(str(len(identifier)), []).append(stamp)
            probe.update(
                rows=len(rows),
                first_id=ids[0] if ids else None,
                last_id=ids[-1] if ids else None,
                min_id=min(ids, key=int, default=None),
                max_id=max(ids, key=int, default=None),
                min_time=min(timestamps, default=None),
                max_time=max(timestamps, default=None),
                times_by_id_width={
                    width: [min(values), max(values)]
                    for width, values in by_width.items()
                },
                numeric_order=all(int(a) <= int(b) for a, b in itertools.pairwise(ids)),
                lexical_order=all(a <= b for a, b in itertools.pairwise(ids)),
            )
        except (OSError, ValueError, csv.Error) as exc:
            probe["error"] = str(exc)
        result["probes"].append(probe)
    return result


def probe_inventory(s3, objects, *, width, workers, byte_budget):
    if (
        min(width, workers) < 1
        or sum(3 * min(width, obj.size) for obj in objects) > byte_budget
    ):
        raise ValueError("S3 probe plan exceeds configured limits")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(lambda obj: landmarks(s3, obj, width), objects))
