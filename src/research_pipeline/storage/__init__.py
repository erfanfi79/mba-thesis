"""Atomic derived files, immutable range artifacts and a persistent download manifest."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from ..s3 import Object, PublicS3


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def publish(path: Path, content: bytes, immutable: bool = False):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        staged = Path(tmp.name)
        try:
            tmp.write(content)
            tmp.flush()
            os.fsync(tmp.fileno())
            if immutable:
                staged.chmod(0o444)
                os.link(staged, path)
            else:
                os.replace(staged, path)
        finally:
            staged.unlink(missing_ok=True)


def save_json(path: Path, payload):
    publish(path, (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode())


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class SampleStore:
    """Called under the audit's workspace lock. A retry reuses verified ranges."""

    def __init__(self, root: Path):
        self.root = root
        self.manifest = root / "data/manifests/stocktwits_downloads.json"
        self.entries = (
            json.loads(self.manifest.read_text()) if self.manifest.exists() else []
        )

    def fetch(self, s3: PublicS3, obj: Object, length: int) -> tuple[bytes, dict]:
        source = f"s3://{s3.bucket}/{obj.key}"
        version = digest(f"{source}\n{obj.etag}".encode())[:24]
        # S3 keys are metadata, never trusted filesystem paths.
        filename = obj.key.rsplit("/", 1)[-1]
        suffix = ".prefix" if length < obj.size else ""
        local = Path("data/raw/stocktwits") / version / f"{filename}.{length}{suffix}"
        path = self.root / local
        entry = dict(
            source_name="StockTwits historical S3",
            source_url=source,
            source_version=s3.prefix,
            remote_object_key=obj.key,
            original_filename=filename,
            local_path=str(local),
            object_size=obj.size,
            etag=obj.etag,
            last_modified=obj.last_modified,
            byte_range=[0, length - 1],
            file_size=None,
            sha256=None,
            download_timestamp=now(),
            download_status="failed",
            processing_version="0.1.0",
        )
        try:
            previous = next(
                (
                    e
                    for e in reversed(self.entries)
                    if e["local_path"] == str(local)
                    and e["download_status"] == "complete"
                ),
                None,
            )
            if path.exists() and previous:
                if path.stat().st_size != length:
                    raise ValueError(f"Existing raw size mismatch: {local}")
                data = path.read_bytes()
                if digest(data) != previous["sha256"]:
                    raise ValueError(f"Existing raw checksum mismatch: {local}")
                return data, previous
            data = s3.read_prefix(obj, length)
            checksum = digest(data)
            if previous and previous["sha256"] != checksum:
                raise ValueError("Re-downloaded bytes differ from recorded SHA-256")
            if path.exists():
                # Recovery after interruption between linking the file and saving metadata.
                if path.stat().st_size != length or path.read_bytes() != data:
                    raise ValueError(f"Unregistered raw artifact differs: {local}")
            else:
                publish(path, data, immutable=True)
            entry.update(
                file_size=len(data), sha256=checksum, download_status="complete"
            )
        except Exception as exc:
            entry["error"] = str(exc)
            raise
        finally:
            if entry["download_status"] == "complete" or "error" in entry:
                self.entries.append(entry)
                save_json(self.manifest, self.entries)
        return data, entry
