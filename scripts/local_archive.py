"""Plan, download and index the pinned archive on an explicitly selected volume."""

import argparse
import csv
import shutil
from pathlib import Path

import yaml

from research_pipeline.acquisition import file_hash
from research_pipeline.cloud_census import (
    BUCKET,
    EVIDENCE,
    PREFIX,
    _run,
    read_inventory,
)
from research_pipeline.providers.s3_files import HistoricalS3Provider
from research_pipeline.settings import setting
from research_pipeline.storage import digest

PROJECT = Path(__file__).resolve().parents[1]
PIN = PROJECT / "outputs/multicompany_2021/reports/source_object_manifest.csv"


def reuse_pilot(provider, objects):
    manifest = PROJECT / "archive/pilots/aapl/results/reports/download_manifest.csv"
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
            path = (PROJECT / row["local_file_path_from_project"]).resolve()
            if not path.is_relative_to(PROJECT / "data") or not path.is_file():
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--download", action="store_true")
    parser.add_argument("--index", action="store_true")
    parser.add_argument("--max-gib", type=int, default=2)
    args = parser.parse_args()
    objects = read_inventory(PIN)
    total = sum(obj.size for obj in objects)
    dest = setting(PROJECT, "RESEARCH_DATA_ROOT")
    print(f"{len(objects)} files, {total:,} bytes. Source budget {args.max_gib} GiB.")
    if not dest:
        if args.download or args.index:
            parser.error("Set RESEARCH_DATA_ROOT to an existing external directory")
        print("No external directory configured. Offline plan only.")
        return
    root = Path(dest).expanduser().resolve(strict=True)
    if not root.is_dir() or root.stat().st_dev == PROJECT.stat().st_dev:
        parser.error("Select a directory on a separate mounted volume")
    free = shutil.disk_usage(root).free
    print(f"{root}: {free / 2**30:.1f} GiB available")
    if not (args.download or args.index):
        return
    if args.download and total > args.max_gib << 30:
        parser.error("Pinned source size exceeds explicit budget")
    provider = HistoricalS3Provider(root, BUCKET, PREFIX, retry_attempts=1)
    if args.download:
        if sorted(provider.s3.inventory(), key=lambda o: o.key) != sorted(
            objects, key=lambda o: o.key
        ):
            parser.error("Source listing changed. Refresh preflight first.")
        pending = []
        for obj in objects:
            entry = provider.archive.previous(f"s3://{BUCKET}/{obj.key}", obj.etag)
            if not entry or not (root / entry["local_path"]).exists():
                pending.append(obj.size)
        if free < sum(pending) + max(pending, default=0):
            parser.error("Insufficient free space for raw files and staging")
        reuse_pilot(provider, objects)
        provider.download_objects(objects)
    if args.index:

        def local_copy(obj, destination):
            entry = provider.archive.previous(f"s3://{BUCKET}/{obj.key}", obj.etag)
            if not entry:
                raise ValueError(f"Missing local object {obj.key}")
            source = root / entry["local_path"]
            shutil.copyfile(source, destination)
            if (
                destination.stat().st_size != obj.size
                or file_hash(destination) != entry["sha256"]
            ):
                raise ValueError(f"Corrupt local object {obj.key}")
            return entry["sha256"]

        config = yaml.safe_load((PROJECT / "config/multicompany_2021.yaml").read_text())
        print(
            _run(
                root / "data/processed/multicompany_2021",
                config,
                objects,
                2**63 - 1,
                local_copy,
                EVIDENCE,
            )
        )


if __name__ == "__main__":
    main()
