"""Read the archive's LF-delimited CSV bodies without losing literal carriage returns."""

import csv
from collections.abc import Iterable
from io import TextIOWrapper


def select_bodies(path, targets, source_file):
    rows = []
    count = 0
    low = high = low9 = high9 = None
    with path.open("rb") as stream:
        header = stream.readline()
        if (
            header.rstrip(b"\r\n").removeprefix(b"\xef\xbb\xbf")
            != b"message_id,message_body"
        ):
            raise ValueError(f"Unexpected body header: {path.name}")
        crlf = header.endswith(b"\r\n")

        def escaped_lines() -> Iterable[str]:
            for line in stream:
                # The LF archive occasionally leaves literal CR unquoted. Shield it
                # from csv.reader and reverse the encoding after parsing each field.
                yield (
                    line.replace(b"\x00", b"\x00N")
                    .replace(b"\r", b"\x00R")
                    .decode("utf-8")
                )

        reader = csv.reader(
            TextIOWrapper(stream, encoding="utf-8", newline="")
            if crlf
            else escaped_lines(),
            strict=True,
        )
        for values in reader:
            if len(values) != 2 or not (values[0].isascii() and values[0].isdigit()):
                raise ValueError(
                    f"Invalid body record in {path.name} near physical line {reader.line_num + 1}"
                )
            message_id, body = values
            count += 1
            id_number = int(message_id)
            low = id_number if low is None else min(low, id_number)
            high = id_number if high is None else max(high, id_number)
            if len(message_id) == 9:
                low9 = id_number if low9 is None else min(low9, id_number)
                high9 = id_number if high9 is None else max(high9, id_number)
            if message_id in targets:
                if not crlf:
                    body = body.replace("\x00R", "\r").replace("\x00N", "\x00")
                rows.append(
                    {
                        "message_id": message_id,
                        "message_body": body,
                        "source_file": source_file,
                    }
                )
    return rows, {
        "rows": count,
        "nondecimal_ids": 0,
        "min_numeric_id": low,
        "max_numeric_id": high,
        "min_nine_digit_id": low9,
        "max_nine_digit_id": high9,
        "first_nine_digit_timestamp_utc": None,
        "last_nine_digit_timestamp_utc": None,
        "invalid_timestamps": None,
    }
