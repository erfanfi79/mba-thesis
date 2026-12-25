"""Resumable unsigned full-object downloads with inventory-bound ranged GETs."""

import fcntl
import hashlib
import json
import logging
import os
import shutil
from concurrent.futures import ThreadPoolExecutor
from functools import partial as bind
from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.config import Config

from ..storage.raw import Archive
from ..s3 import PublicS3
from ..storage import digest, save_json


class HistoricalS3Provider:
    def __init__(self, root, bucket, prefix, client=None, *, retry_attempts=3):
        self.root, self.archive = Path(root).resolve(), Archive(root)
        self.s3 = PublicS3(bucket, prefix)
        self.client = client or boto3.client(
            "s3",
            region_name="us-west-2",
            config=Config(
                signature_version=UNSIGNED,
                retries={"total_max_attempts": retry_attempts},
            ),
        )

    def download(self, *, keys=(), groups=(), full=False, chunk_size=8 << 20):
        if (
            not (keys or groups or full)
            or (full and (groups or keys))
            or chunk_size < 1
        ):
            raise ValueError("Choose exact keys, groups, or explicit full mode")
        objects = self.s3.inventory()
        if set(keys) - {o.key for o in objects} or set(groups) - {
            o.group for o in objects
        }:
            raise ValueError("Selection includes unknown S3 keys or groups")
        selected = [
            o
            for o in objects
            if not o.key.endswith("/") and (full or o.group in groups or o.key in keys)
        ]
        if not selected:
            raise ValueError("No matching objects")
        return self.download_objects(selected, chunk_size=chunk_size)

    def download_objects(self, selected, *, chunk_size=8 << 20, range_workers=1):
        """Download known inventory versions without performing another list operation."""
        selected = tuple(selected)
        if not selected or min(chunk_size, range_workers) < 1:
            raise ValueError("Choose objects and positive chunk and worker limits")

        def source(o):
            return f"s3://{self.s3.bucket}/{o.key}"

        pending = []
        for obj in selected:
            old = self.archive.previous(source(obj), obj.etag)
            if not old or not (self.root / old["local_path"]).exists():
                pending.append(obj.size)
        if sum(pending) + max(pending, default=0) > shutil.disk_usage(self.root).free:
            raise ValueError(
                f"Insufficient disk for {sum(pending)} new raw bytes plus staging"
            )
        entries = []
        for obj in selected:
            logging.getLogger(__name__).info("S3 %s %d bytes", obj.key, obj.size)
            identity = digest((source(obj) + obj.etag).encode())
            cache = self.root / "data/cache/s3" / identity
            cache.mkdir(parents=True, exist_ok=True)
            partial, progress = cache / "download.part", cache / "progress.json"
            with (cache / "lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)

                entry = self.archive.capture(
                    "Stocktwits S3",
                    source(obj),
                    Path("stocktwits/objects") / identity,
                    obj.key.split("/")[-1],
                    bind(
                        self._resume, obj, partial, progress, chunk_size, range_workers
                    ),
                    version=obj.etag,
                    key=obj.key,
                    etag=obj.etag,
                    reuse=True,
                    expected_size=obj.size,
                )
                partial.unlink(missing_ok=True)
                progress.unlink(missing_ok=True)
                entries.append(entry)
        return entries

    def _range(self, obj, start, end):
        response = self.client.get_object(
            Bucket=self.s3.bucket,
            Key=obj.key,
            IfMatch=obj.etag,
            Range=f"bytes={start}-{end}",
        )
        with response["Body"] as body:
            if (
                response["ETag"] != obj.etag
                or response["ContentRange"] != f"bytes {start}-{end}/{obj.size}"
            ):
                raise ValueError("Unexpected S3 object version or range")
            block = body.read(end - start + 2)
        if len(block) != end - start + 1:
            raise ValueError("Truncated S3 range")
        return block

    def _resume(self, obj, partial, progress, chunk_size, range_workers=1):
        h = hashlib.sha256()
        offset = 0
        if progress.exists() and partial.exists():
            state = json.loads(progress.read_text())
            offset = state["offset"]
            if partial.stat().st_size < offset or not 0 <= offset <= obj.size:
                raise ValueError("Invalid S3 resume length")
            with partial.open("r+b") as f:
                f.truncate(offset)
                for block in iter(lambda: f.read(1 << 20), b""):
                    h.update(block)
            if h.hexdigest() != state["sha256"]:
                raise ValueError("S3 partial checksum mismatch")
        with (
            partial.open("ab" if offset else "wb") as out,
            ThreadPoolExecutor(range_workers) as pool,
        ):
            while offset < obj.size:
                stops = range(
                    offset,
                    min(offset + range_workers * chunk_size, obj.size),
                    chunk_size,
                )
                pending = [
                    pool.submit(
                        self._range, obj, start, min(start + chunk_size, obj.size) - 1
                    )
                    for start in stops
                ]
                for future in pending:
                    block = future.result()
                    out.write(block)
                    out.flush()
                    os.fsync(out.fileno())
                    h.update(block)
                    offset += len(block)
                    save_json(progress, {"offset": offset, "sha256": h.hexdigest()})
        with partial.open("rb") as f:
            yield from iter(lambda: f.read(1 << 20), b"")
