"""Source-specific entry points for the second milestone."""

import argparse
import json
import logging
from pathlib import Path

import yaml

from .inventory import inventory
from .providers.market import MarketDataProvider
from .providers.remote_ticker import scan_ticker
from .providers.s3_files import HistoricalS3Provider
from .providers.sec import SECProvider
from .providers.stocktwits import HistoricalStockTwitsProvider
from .providers.stocktwits_api import StockTwitsAPIProvider


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--config", type=Path)
    sub = parser.add_subparsers(dest="source", required=True)
    for name in ("stocktwits", "sec", "market", "firestream"):
        p = sub.add_parser(name)
        p.add_argument("--ticker")
        p.add_argument("--start", required=name == "firestream")
        p.add_argument("--end", required=name == "firestream")
        if name == "stocktwits":
            inp = p.add_mutually_exclusive_group()
            inp.add_argument(
                "--csv-root", type=Path, help="Existing full CSV files organized by source group"
            )
            inp.add_argument(
                "--s3-scan",
                action="store_true",
                help="Scan historical S3 and keep matching original byte ranges",
            )
            inp.add_argument(
                "--s3-full", action="store_true", help="Preserve and scan all historical S3 objects"
            )
        if name == "market":
            p.add_argument("--provider", choices=("yahoo", "alphavantage"))
        if name == "sec":
            p.add_argument("--forms", nargs="+")
    sub.add_parser("inventory")
    p = sub.add_parser("s3-download")
    sel = p.add_mutually_exclusive_group(required=True)
    sel.add_argument("--full", action="store_true")
    sel.add_argument("--keys", nargs="+")
    sel.add_argument("--groups", nargs="+")
    args = parser.parse_args()
    root = args.root.resolve()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if args.source == "inventory":
        summary = inventory(root)
        print(f"{len(summary['datasets'])} datasets in outputs/reports/inventory/coverage.json")
        return 0
    cfg = yaml.safe_load((args.config or root / "config/research.yaml").read_text())

    def s3():
        s = yaml.safe_load((root / "config/stocktwits.yaml").read_text())
        return HistoricalS3Provider(root, s["bucket"], s["prefix"])

    try:
        if args.source == "s3-download":
            files = s3().download(full=args.full, keys=args.keys or (), groups=args.groups or ())
            print(json.dumps({"files": len(files), "bytes": sum(f["file_size"] for f in files)}))
            return 0
        ticker = args.ticker or cfg.get("ticker")
        if not ticker:
            raise ValueError("Supply --ticker for source acquisition")
        start, end = args.start or cfg["start"], args.end or cfg["end"]
        if args.source == "stocktwits" and args.s3_scan:
            report = scan_ticker(s3(), ticker, args.start, args.end)
        elif args.source == "stocktwits":
            objects = s3().download(full=True) if args.s3_full else None
            report = HistoricalStockTwitsProvider(root).extract(
                ticker,
                csv_root=args.csv_root,
                objects=objects,
                start_date=args.start,
                end_date=args.end,
            )
        elif args.source == "sec":
            report = SECProvider(root).download(ticker, start, end, args.forms or cfg["sec_forms"])
        elif args.source == "market":
            report = MarketDataProvider(root, args.provider or cfg["market_provider"]).download(
                ticker, start, end
            )
        else:
            report = StockTwitsAPIProvider(root).download(ticker, start, end)
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0
    except (ValueError, OSError) as exc:
        parser.exit(1, f"{args.source}: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
