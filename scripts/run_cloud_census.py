"""Plan or run the 2021 StockTwits census on an existing cloud worker."""

import argparse
import json
from collections import Counter
from pathlib import Path

from research_pipeline.census.tables import verify_release
from research_pipeline.census.workflow import (
    REGION,
    cloud_run,
    fixture_run,
    read_inventory,
)

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INVENTORY = (
    ROOT / "outputs/multicompany_2021/reports/source_object_manifest.csv"
)
DEFAULT_CONFIG = ROOT / "config/multicompany_2021.yaml"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser(
        "plan", help="Estimate source payload from a pinned inventory"
    )
    plan.add_argument("--inventory", type=Path, default=DEFAULT_INVENTORY)
    fixture = commands.add_parser(
        "fixture", help="Run the same pipeline offline on synthetic input"
    )
    fixture.add_argument("--work-dir", type=Path, required=True)
    run = commands.add_parser(
        "run", help="Scan every pinned object on a provisioned cloud worker"
    )
    run.add_argument("--inventory", type=Path, default=DEFAULT_INVENTORY)
    run.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    run.add_argument("--work-dir", type=Path, required=True)
    run.add_argument("--max-source-gib", type=int, required=True)
    run.add_argument("--memory", default="4GB", help="DuckDB memory limit")
    run.add_argument("--threads", type=int, default=4)
    run.add_argument(
        "--cloud-worker",
        action="store_true",
        help="Confirm execution on the cloud worker",
    )
    verify = commands.add_parser(
        "verify", help="Verify a copied release against its manifest"
    )
    verify.add_argument("release", type=Path)
    args = parser.parse_args()
    if args.command == "plan":
        objects = read_inventory(args.inventory)
        sizes = Counter()
        for obj in objects:
            sizes[obj.group] += obj.size
        print(
            json.dumps(
                {
                    "region": REGION,
                    "objects": len(objects),
                    "payload_bytes": sum(sizes.values()),
                    "bytes_by_group": sizes,
                    "local_cache_credit": 0,
                },
                indent=2,
            )
        )
    elif args.command == "fixture":
        print(
            fixture_run(
                args.work_dir, ROOT / "tests/fixtures/single_company/stocktwits"
            )
        )
    elif args.command == "verify":
        print(json.dumps(verify_release(args.release), indent=2))
    else:
        if not args.cloud_worker or args.max_source_gib < 1 or args.threads < 1:
            parser.error(
                "Live acquisition requires --cloud-worker, a positive byte cap, and at least one thread"
            )
        print(
            cloud_run(
                args.work_dir,
                args.config,
                args.inventory,
                args.max_source_gib << 30,
                threads=args.threads,
                memory=args.memory,
            )
        )


if __name__ == "__main__":
    main()
