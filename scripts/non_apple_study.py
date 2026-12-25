"""Process the downloaded sample and collect dated SEC evidence for a ranked issuer."""

import argparse
import json
from pathlib import Path

from research_pipeline.pilots.issuer import SOURCE_DIRECTORY
from research_pipeline.pilots.issuer.sec_evidence import sec_receipts
from research_pipeline.pilots.issuer.workflow import OUTPUT, ingest, select
from research_pipeline.settings import setting

PROJECT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=OUTPUT)
    parser.add_argument("--ticker")
    parser.add_argument("--sec", action="store_true")
    parser.add_argument("--until", default="2021-04-30")
    args = parser.parse_args()
    if args.ticker:
        print(select(args.ticker, args.out).shape[0], "messages selected")
        if args.sec:
            print(
                json.dumps(
                    sec_receipts(
                        PROJECT, args.ticker, args.out, "2020-01-02", args.until
                    ),
                    ensure_ascii=False,
                )
            )
    elif not args.sec:
        root = Path(setting(PROJECT, "RESEARCH_DATA_ROOT")) / SOURCE_DIRECTORY
        print(ingest(root, args.out))
    else:
        parser.error("--sec requires the ranked candidate's --ticker")


if __name__ == "__main__":
    main()
