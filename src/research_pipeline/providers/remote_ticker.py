"""Scan unsigned S3 one object at a time; keep byte-exact selected records and source offsets."""

from __future__ import annotations

import csv
import io
import logging
import tempfile
from pathlib import Path

from ..storage.raw import date_window, ticker_name
from ..storage import digest
from .stocktwits import EXPECTED, TAGGED, HistoricalStockTwitsProvider, symbols_in


class PhysicalLines:
    """Expose physical lines to csv.reader and the bytes consumed by each logical record."""

    def __init__(self, stream):
        self.stream = stream
        self.offset = 0
        self.parts = []

    def __iter__(self):
        return self

    def __next__(self):
        line = self.stream.readline()
        if not line:
            raise StopIteration
        codec = "utf-8-sig" if self.offset == 0 else "utf-8"
        self.offset += len(line)
        self.parts.append(line)
        return line.decode(codec)


def records(provider, obj):
    response = provider.client.get_object(Bucket=provider.s3.bucket, Key=obj.key, IfMatch=obj.etag)
    with response["Body"] as body:
        if response["ETag"] != obj.etag or response["ContentLength"] != obj.size:
            raise ValueError(f"S3 object changed: {obj.key}")
        # botocore StreamingBody supports readinto; avoid a socket read per line.
        with io.BufferedReader(body) as stream:
            lines = PhysicalLines(stream)
            reader = csv.reader(lines, strict=True)
            columns = next(reader, None)
            if (
                not columns
                or len(set(columns)) != len(columns)
                or set(EXPECTED[obj.group]) - set(columns)
            ):
                raise ValueError(f"Unexpected CSV schema: {obj.key}")
            yield None, 0, b"".join(lines.parts)
            while True:
                lines.parts.clear()
                offset = lines.offset
                values = next(reader, None)
                if values is None:
                    break
                if len(values) != len(columns):
                    raise ValueError(f"Malformed record in {obj.key} at byte {offset}")
                yield dict(zip(columns, values)), offset, b"".join(lines.parts)
            if lines.offset != obj.size:
                raise ValueError(f"Short object: {obj.key}")


def scan_ticker(provider, ticker, start_date=None, end_date=None):
    """Scan all tagged tables, then stream all known groups for the resulting exact IDs."""
    ticker = ticker_name(ticker)
    if start_date is not None or end_date is not None:
        if not start_date or not end_date:
            raise ValueError("Supply both date bounds")
        date_window(start_date, end_date)
    objects = [o for o in provider.s3.inventory() if o.group in EXPECTED and o.key.endswith(".csv")]
    if not objects or not any(o.group in TAGGED for o in objects):
        raise ValueError("No symbol-bearing S3 objects")
    ids = set()
    for obj in objects:
        if obj.group not in TAGGED:
            continue
        logging.getLogger(__name__).info("Discovering %s IDs in %s", ticker, obj.key)
        for row, _, _raw in records(provider, obj):
            if row and row["message_id"]:
                scalar, symbols = row.get("symbol") or "", row.get("symbol_list") or ""
                if (ticker in symbols.upper() or ticker == scalar.upper()) and ticker in symbols_in(
                    symbols, scalar
                ):
                    ids.add(row["message_id"])
    extracted = []
    for obj in objects:
        logging.getLogger(__name__).info(
            "Reading %s for %s selected message IDs", obj.key, len(ids)
        )
        url = f"s3://{provider.s3.bucket}/{obj.key}"
        dest = Path("stocktwits/ranges") / ticker / digest(url.encode())[:24]
        filename = obj.key.rsplit("/", 1)[1]
        with tempfile.TemporaryFile() as offsets:

            def pieces(obj=obj):
                offsets.write(b"remote_start,length\n")
                for row, start, raw in records(provider, obj):
                    if row is None or row["message_id"] in ids:
                        offsets.write(f"{start},{len(raw)}\n".encode())
                        yield raw

            entry = provider.archive.capture(
                "Stocktwits selected byte ranges",
                url,
                dest,
                filename + ".ranges",
                pieces,
                version="selected:" + obj.etag,
                key=obj.key,
                etag=obj.etag,
            )
            offsets.seek(0)
            index = provider.archive.capture(
                "Stocktwits range index",
                url + "#range-index",
                dest,
                filename + ".offsets.csv",
                lambda: iter(lambda: offsets.read(1 << 20), b""),
                version=entry["sha256"],
                key=obj.key,
                etag=obj.etag,
            )
            entry["range_index"] = index["local_path"]
            extracted.append(entry)
    return HistoricalStockTwitsProvider(provider.root).extract(
        ticker,
        objects=extracted,
        start_date=start_date,
        end_date=end_date,
        scope="two-pass S3 ticker scan",
    )
