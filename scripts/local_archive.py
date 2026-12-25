"""Plan, download and index the pinned archive on an explicitly selected volume."""

import argparse
import shutil
from pathlib import Path

import yaml

from research_pipeline.census.workflow import (
    BUCKET,
    EVIDENCE,
    PREFIX,
    read_inventory,
    run_census,
)
from research_pipeline.pilots.apple.archive import reuse_pilot
from research_pipeline.providers.s3_files import HistoricalS3Provider
from research_pipeline.settings import setting
from research_pipeline.storage.raw import file_hash

PROJECT = Path(__file__).resolve().parents[1]
PIN = PROJECT / "outputs/multicompany_2021/reports/source_object_manifest.csv"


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
        reuse_pilot(PROJECT, provider, objects)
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
            run_census(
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
