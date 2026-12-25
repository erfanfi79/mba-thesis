"""Resumable download for the February–March 2021 issuer discovery pilot."""

import argparse
import fcntl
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
from local_archive import reuse_pilot
from urllib3.exceptions import HTTPError as StreamingHTTPError

from research_pipeline.cloud_census import BUCKET, PREFIX, read_inventory
from research_pipeline.providers.s3_files import HistoricalS3Provider
from research_pipeline.settings import setting
from research_pipeline.storage import digest, save_json

PROJECT = Path(__file__).resolve().parents[1]
PIN = PROJECT / "outputs/multicompany_2021/reports/source_object_manifest.csv"
JOB = "Stocktwits_2021_Feb_Mar"
BYTE_CAP = 10_000_000_000
INITIAL_BYTES = 5_471_686_112


def initial_objects():
    names = {f"feature_wo_messages_{i:03}.csv" for i in range(91, 106)}
    names.update(f"msg_{i:03}.csv" for i in range(72, 86))
    objects = [obj for obj in read_inventory(PIN) if Path(obj.key).name in names]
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


def download(root, objects):
    provider = MeteredProvider(root)
    reuse_pilot(provider, objects)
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--download", action="store_true")
    mode.add_argument(
        "--status", action="store_true", help="Show local progress without downloading"
    )
    parser.add_argument(
        "--progress", action="store_true", help="Display a terminal progress bar"
    )
    parser.add_argument(
        "--extra-body",
        nargs="*",
        default=[],
        metavar="FILE",
        help="Additional pinned msg_###.csv candidates for unresolved IDs",
    )
    args = parser.parse_args()
    objects = initial_objects()
    if args.extra_body:
        base_keys = {obj.key for obj in objects}
        additional = [
            obj
            for obj in read_inventory(PIN)
            if obj.group == "messages"
            and Path(obj.key).name in args.extra_body
            and obj.key not in base_keys
        ]
        if len(additional) != len(set(args.extra_body)):
            parser.error("Extra objects must be additional message files in the pin")
        objects.extend(additional)
    if sum(obj.size for obj in objects) > BYTE_CAP:
        parser.error("Object selection exceeds the source byte ceiling")
    print(f"{len(objects)} files / {sum(o.size for o in objects):,} bytes", flush=True)
    if not (args.download or args.status):
        return
    location = setting(PROJECT, "RESEARCH_DATA_ROOT")
    if not location:
        parser.error(
            "Set RESEARCH_DATA_ROOT to an existing directory on the external drive"
        )
    external = Path(location).expanduser().resolve(strict=True)
    if external.stat().st_dev == PROJECT.stat().st_dev:
        raise ValueError("Select the separate research volume")
    root = external / JOB
    if args.status:
        print(progress_line(root, objects))
        return
    root.mkdir(exist_ok=True)
    with (root / "download.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error(
                "A download is already running. Use --status to check its progress."
            )
        if args.progress:
            log = root / "manual_download.log"
            logging.basicConfig(filename=log, level=logging.INFO, force=True)
            print(f"Download log: {log}", flush=True)
            with show_progress(root, objects):
                download(root, objects)
        else:
            download(root, objects)
    print(
        f"Verified {sum(obj.size for obj in objects):,} file bytes in {root}",
        flush=True,
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    main()
