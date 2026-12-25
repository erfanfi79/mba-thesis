"""Resumable download for the February–March 2021 issuer discovery pilot."""

import argparse
import fcntl
import logging
from pathlib import Path

from research_pipeline.census.workflow import read_inventory
from research_pipeline.pilots.issuer import SOURCE_DIRECTORY
from research_pipeline.pilots.issuer.download import (
    BYTE_CAP,
    download,
    initial_objects,
    progress_line,
    show_progress,
)
from research_pipeline.settings import setting

PROJECT = Path(__file__).resolve().parents[1]
PIN = PROJECT / "outputs/multicompany_2021/reports/source_object_manifest.csv"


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
    objects = initial_objects(PIN)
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
    root = external / SOURCE_DIRECTORY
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
                download(PROJECT, root, objects)
        else:
            download(PROJECT, root, objects)
    print(
        f"Verified {sum(obj.size for obj in objects):,} file bytes in {root}",
        flush=True,
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    main()
