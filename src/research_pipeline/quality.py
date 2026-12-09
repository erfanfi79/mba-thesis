"""Profile complete logical CSV records in a bounded source prefix."""
from __future__ import annotations

import ast
import csv
import io
import re
from collections import Counter
from datetime import datetime, timezone

# Documentation expectations only. S3 discovery is independent of these names.
FEATURE = ["message_id", "user_id", "created_at", "sentiment"]
EXPECTED = {
    "feature_wo_messages": FEATURE + ["parent_message_id", "in_reply_to_message_id", "symbol_list"],
    "messages": ["message_id", "message_body"],
    "sentiments": FEATURE + ["symbol_list"],
    "symbol_sentiments": FEATURE + ["symbol_list"],
    "symbols": FEATURE + ["symbol_list", "sym_number", "symbol"],
    "msg_info": ["message_id", "length", "important_words"],
}
EXPECTED["msg_infos"] = EXPECTED["msg_info"]


def complete_rows(raw: bytes, whole: bool):
    """Exclude any cut physical line and any quoted record open at a range boundary."""
    if not whole:
        raw = raw[:raw.rfind(b"\n") + 1]
    reader = csv.reader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
    columns = next(reader, None)
    if not columns or len(set(columns)) != len(columns):
        raise ValueError("Missing or ambiguous CSV header")
    rows = []
    bad_width = 0
    try:
        for fields in reader:
            if len(fields) != len(columns):
                bad_width += 1
            else:
                rows.append(dict(zip(columns, fields)))
    except csv.Error as exc:
        if whole or str(exc) != "unexpected end of data":
            raise
    return columns, rows, bad_width


def timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc)
    return parsed


def inferred_type(column: str, values: list[str]) -> str:
    if not values:
        return "unobserved"
    if column.endswith("_id"):
        return "identifier string"
    if column == "created_at":
        try:
            for value in values:
                timestamp(value)
            return "ISO date" if all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", v) for v in values) else "ISO datetime"
        except ValueError:
            return "text / invalid datetime"
    if all(re.fullmatch(r"[+-]?\d+", v) for v in values):
        return "integer-like"
    if all(re.fullmatch(r"[+-]?(?:\d+\.\d*|\d*\.\d+|\d+)", v) for v in values):
        return "numeric-like"
    return "text"


def profile(group: str, columns: list[str], rows: list[dict], bad_width: int) -> dict:
    missing = {}
    types = {}
    for c in columns:
        values = [r[c] for r in rows if r[c].strip()]
        missing[c] = len(rows) - len(values)
        types[c] = inferred_type(c, values)
    ids = [r["message_id"] for r in rows if r.get("message_id", "").strip()]
    numeric = [int(i) for i in ids if re.fullmatch(r"[0-9]+", i)]
    dates = []
    invalid = 0
    for row in rows:
        if row.get("created_at", "").strip():
            try:
                value = row["created_at"]
                parsed = timestamp(value)
                dates.append(parsed.date().isoformat() if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) else parsed.isoformat())
            except ValueError:
                invalid += 1
    pairs = [(r["message_id"], r["symbol"]) for r in rows if r.get("message_id") and r.get("symbol")]
    expected = EXPECTED.get(group)
    return {
        "columns": columns, "expected_columns": expected, "matches_documented_schema":
        columns == expected if expected is not None else None, "inferred_types": types,
        "rows": len(rows), "wrong_width_rows": bad_width, "missing": missing,
        "unique_message_ids": len(set(ids)), "duplicate_id_rows": len(ids) - len(set(ids)),
        "duplicate_message_symbol_rows": len(pairs) - len(set(pairs)) if "symbol" in columns else None,
        "min_numeric_id": str(min(numeric)) if numeric else None,
        "max_numeric_id": str(max(numeric)) if numeric else None,
        "nonnumeric_ids": len(ids) - len(numeric),
        "ids_nondecreasing": all(a <= b for a, b in zip(numeric, numeric[1:])) if numeric and len(numeric) == len(ids) else None,
        "min_date": min(dates, default=None), "max_date": max(dates, default=None),
        "invalid_dates": invalid if "created_at" in columns else None,
        "rows_by_month": dict(sorted(Counter(d[:7] for d in dates).items())),
        "sentiment_values": dict(Counter(r["sentiment"] for r in rows if r.get("sentiment"))),
        "distinct_symbols": len({v for _, v in pairs}) if "symbol" in columns else None,
        "empty_symbol_lists": sum(r.get("symbol_list", "").strip() == "[]" for r in rows) if "symbol_list" in columns else None,
    }

def ticker_evidence(rows: list[dict], ticker: str) -> tuple[set[str], dict]:
    """Count matches in either the scalar symbol or the complete source symbol list."""
    ids = set()
    scalar = multi = other = invalid = 0
    for row in rows:
        try:
            symbols = ast.literal_eval(row.get("symbol_list", ""))
            if not isinstance(symbols, list) or not all(isinstance(s, str) for s in symbols):
                raise ValueError("Invalid symbol list")
        except (ValueError, SyntaxError, RecursionError):
            invalid += 1
            symbols = []
        symbol = row.get("symbol")
        scalar += symbol == ticker
        multi += len(symbols) > 1
        other += ticker in symbols and symbol != ticker
        if row.get("message_id") and (symbol == ticker or ticker in symbols):
            ids.add(row["message_id"])
    return ids, dict(ticker=ticker, scalar_matches=scalar, additional_list_matches=other,
                     multi_symbol_rows=multi, invalid_symbol_lists=invalid, unique_ids=len(ids))
