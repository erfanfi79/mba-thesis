"""Immutable provider responses and a durable history of successful and failed fetches."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import sqlite3
import tempfile
from collections.abc import Callable, Iterable
from contextlib import closing
from datetime import date
from pathlib import Path
from urllib.parse import urlsplit

import requests

from . import now


def ticker_name(value: str) -> str:
    value = value.strip().upper()
    if not re.fullmatch(r"[A-Z0-9^][A-Z0-9.^=_-]{0,31}", value):
        raise ValueError("Invalid ticker")
    return value


def date_window(start: str, end: str) -> tuple[date, date]:
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last:
        raise ValueError("Start date follows end date")
    return first, last


def file_hash(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def http_chunks(url: str, **kwargs):
    """Stream without forwarding secrets to error logs or saving an error page as data."""
    try:
        with requests.get(url, stream=True, timeout=(10, 60), **kwargs) as r:
            if r.status_code != 200:
                raise ValueError(
                    f"{urlsplit(url).hostname} returned HTTP {r.status_code}"
                )
            yield from r.iter_content(256 * 1024)
    except requests.RequestException as exc:
        raise OSError(f"{urlsplit(url).hostname}: {type(exc).__name__}") from None


class Archive:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.db = self.root / "data/manifests/provider_downloads.sqlite"
        self.db.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.db)) as con:
            con.execute("""CREATE TABLE IF NOT EXISTS downloads
                        (id INTEGER PRIMARY KEY, source_url TEXT, version TEXT, status TEXT, entry TEXT)""")
            con.execute(
                "CREATE INDEX IF NOT EXISTS source_lookup ON downloads(source_url,version,status)"
            )
            con.commit()

    def previous(self, url, version):
        with closing(sqlite3.connect(self.db)) as con:
            row = con.execute(
                "SELECT entry FROM downloads WHERE source_url=? AND version=? AND status='complete' ORDER BY id DESC LIMIT 1",
                (url, version),
            ).fetchone()
        return json.loads(row[0]) if row else None

    def capture(
        self,
        provider: str,
        url: str,
        folder: Path,
        filename: str,
        load: Callable[[], Iterable[bytes]],
        *,
        version="provider-response",
        key=None,
        etag=None,
        reuse=False,
        expected_size=None,
    ) -> dict:
        if Path(filename).name != filename or filename in {"", ".", ".."}:
            raise ValueError("Invalid source filename")
        raw = self.root / "data/raw"
        target = (raw / folder).resolve()
        if not target.is_relative_to(raw):
            raise ValueError("Invalid raw folder")
        target.mkdir(parents=True, exist_ok=True)
        entry = {
            "source_name": provider,
            "source_url": url,
            "source_version": version,
            "remote_object_key": key,
            "original_filename": filename,
            "local_path": None,
            "file_size": None,
            "etag": etag,
            "sha256": None,
            "download_timestamp": now(),
            "download_status": "failed",
            "processing_version": "0.2.0",
        }
        tmp = None
        try:
            if reuse and (old := self.previous(url, version)):
                path = self.root / old["local_path"]
                if path.exists():
                    if file_hash(path) != old["sha256"]:
                        raise ValueError("Raw checksum mismatch: " + old["local_path"])
                    return old
            with tempfile.NamedTemporaryFile(dir=target, delete=False) as out:
                tmp = Path(out.name)
                checksum = hashlib.sha256()
                for part in load():
                    checksum.update(part)
                    out.write(part)
                size = out.tell()
                if expected_size is not None and size != expected_size:
                    raise ValueError("Downloaded size differs from inventory")
                out.flush()
                os.fsync(out.fileno())
            sha = checksum.hexdigest()
            path = target / sha / filename
            path.parent.mkdir(exist_ok=True)
            try:
                tmp.chmod(0o400)
            except PermissionError:
                # exFAT exposes mount-wide permissions.
                pass
            try:
                os.link(tmp, path)
            except FileExistsError:
                if file_hash(path) != sha:
                    raise ValueError("Existing raw version has different bytes")
            except OSError as exc:
                if exc.errno not in (errno.EPERM, errno.EOPNOTSUPP, errno.ENOSYS):
                    raise
                # Linux exFAT has no hard links. Publish without replacing a raw file.
                import ctypes

                rename = ctypes.CDLL(None, use_errno=True).renameat2
                if rename(-100, os.fsencode(tmp), -100, os.fsencode(path), 1):
                    error = ctypes.get_errno()
                    if error != errno.EEXIST or file_hash(path) != sha:
                        raise OSError(error, os.strerror(error), str(path)) from exc
            entry.update(
                local_path=str(path.relative_to(self.root)),
                sha256=sha,
                file_size=size,
                download_status="complete",
            )
        except Exception as exc:
            entry["error"] = str(exc)
            raise
        finally:
            if tmp:
                tmp.unlink(missing_ok=True)
            if entry["download_status"] == "complete" or "error" in entry:
                with closing(sqlite3.connect(self.db, timeout=30)) as con:
                    con.execute(
                        "INSERT INTO downloads(source_url,version,status,entry) VALUES (?,?,?,?)",
                        (url, version, entry["download_status"], json.dumps(entry)),
                    )
                    con.commit()
        return entry
