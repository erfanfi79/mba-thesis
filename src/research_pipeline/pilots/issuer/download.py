"""Pinned download, transfer metering, and resume progress for the issuer pilot."""

import json
import logging
import sqlite3
import sys
import time
from contextlib import closing, contextmanager
from pathlib import Path
from threading import Event, Thread

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import (
    ConnectionClosedError,
    IncompleteReadError,
    ReadTimeoutError,
    ResponseStreamingError,
)
from botocore.exceptions import ConnectionError as BotocoreConnectionError
from urllib3.exceptions import HTTPError as StreamingHTTPError

from ...census.workflow import BUCKET, PREFIX, read_inventory
from ...providers.s3_files import HistoricalS3Provider
from ...storage import digest, save_json
from ..apple.archive import reuse_pilot

BYTE_CAP = 10_000_000_000
INITIAL_BYTES = 5_471_686_112


def initial_objects(pin):
    names = {f"feature_wo_messages_{i:03}.csv" for i in range(91, 106)}
    names.update(f"msg_{i:03}.csv" for i in range(72, 86))
    objects = [obj for obj in read_inventory(pin) if Path(obj.key).name in names]
    if len(objects) != len(names) or sum(obj.size for obj in objects) != INITIAL_BYTES:
        raise ValueError("Source inventory does not match the pinned 29-file pilot")
    return objects


class MeteredProvider(HistoricalS3Provider):
    """Reserve each range before the request, including requests that fail."""

    def __init__(self, root):
        client = boto3.client(
            "s3",
            region_name="us-west-2",
            config=Config(
                signature_version=UNSIGNED,
                retries={"total_max_attempts": 1},
                max_pool_connections=12,
                connect_timeout=15,
                read_timeout=35,
            ),
        )
        super().__init__(root, BUCKET, PREFIX, client=client)
        self.ledger = root / "transfer.sqlite"
        with sqlite3.connect(self.ledger) as db:
            db.execute("CREATE TABLE IF NOT EXISTS ranges (key TEXT, bytes INTEGER)")

    def _range(self, obj, start, end):
        size = end - start + 1
        for attempt in range(3):
            with sqlite3.connect(self.ledger, timeout=30) as db:
                db.execute("BEGIN IMMEDIATE")
                reserved = db.execute(
                    "SELECT coalesce(sum(bytes), 0) FROM ranges"
                ).fetchone()[0]
                if reserved + size > BYTE_CAP:
                    raise ValueError("Pilot S3 transfer cap reached")
                db.execute("INSERT INTO ranges VALUES (?, ?)", (obj.key, size))
            try:
                return super()._range(obj, start, end)
            except (
                BotocoreConnectionError,
                ConnectionClosedError,
                IncompleteReadError,
                ReadTimeoutError,
                ResponseStreamingError,
                StreamingHTTPError,
                TimeoutError,
            ) as exc:
                if attempt == 2:
                    raise
                logging.warning(
                    "Retry %s bytes %d–%d (%s)", obj.key, start, end, type(exc).__name__
                )
                time.sleep(2**attempt)


def checkpoint_progress(root, objects):
    """Count complete and resumable bytes for the selected inventory versions."""
    manifest = root / "data/manifests/provider_downloads.sqlite"
    receipts = {}
    if manifest.is_file():
        with closing(sqlite3.connect(manifest.as_uri() + "?mode=ro", uri=True)) as db:
            for url, version, entry in db.execute(
                "SELECT source_url, version, entry FROM downloads WHERE status='complete' ORDER BY id"
            ):
                receipts[url, version] = json.loads(entry)
    completed = saved = 0
    for obj in objects:
        url = f"s3://{BUCKET}/{obj.key}"
        receipt = receipts.get((url, obj.etag))
        if receipt:
            path = root / receipt["local_path"]
            if path.is_file() and path.stat().st_size == obj.size:
                saved += obj.size
                completed += 1
                continue
        folder = root / "data/cache/s3" / digest((url + obj.etag).encode())
        try:
            offset = json.loads((folder / "progress.json").read_text())["offset"]
            if 0 <= offset <= min(obj.size, (folder / "download.part").stat().st_size):
                saved += offset
        except FileNotFoundError:
            continue
    return saved, completed


def progress_line(root, objects):
    saved, completed = checkpoint_progress(root, objects)
    total = sum(obj.size for obj in objects)
    fill = 32 * saved // total
    bar = "#" * fill + "-" * (32 - fill)
    return (
        f"[{bar}] {100 * saved / total:5.1f}%  "
        f"{saved / 1e9:.3f}/{total / 1e9:.3f} GB saved  "
        f"({completed}/{len(objects)} files recorded)"
    )


@contextmanager
def show_progress(root, objects):
    stop = Event()
    interactive = sys.stdout.isatty()

    def render():
        print(
            ("\r" if interactive else "") + progress_line(root, objects),
            end="" if interactive else "\n",
            flush=True,
        )

    def watch():
        while not stop.wait(1 if interactive else 30):
            render()

    render()
    thread = Thread(target=watch, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        render()
        if interactive:
            print(flush=True)


def download(project, root, objects):
    provider = MeteredProvider(root)
    reuse_pilot(project, provider, objects)
    live = {obj.key: obj for obj in provider.s3.inventory()}
    if any(live.get(obj.key) != obj for obj in objects):
        raise ValueError("Live S3 inventory differs from the saved pin")
    receipts = []
    for obj in objects:
        receipts.extend(
            provider.download_objects([obj], chunk_size=512 << 10, range_workers=8)
        )
        save_json(root / "stocktwits_receipts.incomplete.json", receipts)
    save_json(root / "stocktwits_receipts.json", receipts)
