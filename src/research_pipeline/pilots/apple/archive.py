"""Reuse locally verified Apple pilot objects in later archive workflows."""

import csv
from pathlib import Path

from ...census.workflow import BUCKET
from ...storage import digest
from ...storage.raw import file_hash


def reuse_pilot(project, provider, objects):
    manifest = project / "archive/pilots/aapl/results/reports/download_manifest.csv"
    if not manifest.exists():
        return
    by_key = {obj.key: obj for obj in objects}
    with manifest.open() as stream:
        for row in csv.DictReader(stream):
            obj = by_key.get(row["remote_object_key"])
            if not obj or obj.etag != row["etag"] or str(obj.size) != row["file_size"]:
                continue
            url = f"s3://{BUCKET}/{obj.key}"
            existing = provider.archive.previous(url, obj.etag)
            if existing and (provider.root / existing["local_path"]).is_file():
                by_key.pop(obj.key)
                continue
            path = (project / row["local_file_path_from_project"]).resolve()
            if not path.is_relative_to(project / "data") or not path.is_file():
                continue
            if file_hash(path) != row["sha256"]:
                raise ValueError(f"Pilot checksum mismatch: {obj.key}")
            identity = digest((url + obj.etag).encode())

            def parts():
                with path.open("rb") as source:
                    yield from iter(lambda: source.read(1 << 20), b"")

            provider.archive.capture(
                "Stocktwits S3",
                url,
                Path("stocktwits/objects") / identity,
                path.name,
                parts,
                version=obj.etag,
                key=obj.key,
                etag=obj.etag,
                reuse=True,
                expected_size=obj.size,
            )
            by_key.pop(obj.key)
