"""Generate two explicitly synthetic issuer histories and byte-level SEC responses."""

import csv
import json
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

from ..providers.sec import TICKERS

SYMBOLS = ("SYNTHA", "SYNTHB")


class FixtureSources:
    """Supply fixture transport to the ordinary providers, with no network access."""

    def __init__(self, path: Path):
        self.csv_root = path / "synthetic_csv"
        tagged = self.csv_root / "feature_wo_messages"
        bodies = self.csv_root / "messages"
        tagged.mkdir(parents=True)
        bodies.mkdir()
        rows = [
            (
                "9007199254740993",
                "2022-01-04T14:00:00Z",
                "['SYNTHA', 'SYNTHB']",
                "Factory shutdown risk at a key supplier.",
            ),
            (
                "9007199254740994",
                "2022-01-10T05:00:00Z",
                "['SYNTHA']",
                "The stock may go up today.",
            ),
            (
                "9007199254740995",
                "2022-01-11T16:00:00Z",
                "['SYNTHB']",
                "Customers reported a supply shortage.",
            ),
            (
                "9007199254740996",
                "2022-01-12T21:00:00Z",
                "['SYNTHA']",
                "The earnings filing mentions a supplier.",
            ),
        ]
        for folder, header, data in (
            (
                tagged,
                (
                    "message_id",
                    "user_id",
                    "created_at",
                    "sentiment",
                    "parent_message_id",
                    "in_reply_to_message_id",
                    "symbol_list",
                ),
                (
                    (identifier, str(i), stamp, "", "", "", labels)
                    for i, (identifier, stamp, labels, _) in enumerate(rows)
                ),
            ),
            (
                bodies,
                ("message_id", "message_body"),
                ((identifier, body) for identifier, _, _, body in rows),
            ),
        ):
            with (folder / "demo.csv").open("w", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(header)
                writer.writerows(data)

    def sec(self, url, **_):
        if url == TICKERS:
            yield json.dumps(
                {
                    str(i): {"ticker": ticker, "cik_str": i + 1}
                    for i, ticker in enumerate(SYMBOLS)
                }
            ).encode()
            return
        path = urlsplit(url).path
        if path.startswith("/submissions/"):
            cik = int(Path(path).stem[3:])
            ticker = SYMBOLS[cik - 1]
            day = f"2022-01-{11 + cik:02d}"
            recent = {
                "accessionNumber": [f"{cik:010d}-22-000001"],
                "filingDate": [day],
                "form": ["10-Q"],
                "primaryDocument": ["report.htm"],
                "reportDate": ["2021-12-31"],
                "acceptanceDateTime": [day + "T21:00:00Z"],
            }
            if ticker == SYMBOLS[0]:
                recent["accessionNumber"].append(f"{cik:010d}-22-000002")
                recent["filingDate"].append(day)
                recent["form"].append("8-K")
                recent["primaryDocument"].append("report.htm")
                recent["reportDate"].append(day)
                recent["acceptanceDateTime"].append(day + "T22:00:00Z")
            yield json.dumps(
                {
                    "cik": cik,
                    "name": f"Synthetic {ticker}",
                    "filings": {"recent": recent},
                }
            ).encode()
            return
        if path.endswith("/report.htm"):
            yield (
                b"<p>Part II Other Information</p><p>Item 1A. Risk Factors</p>"
                b"<p>Synthetic example. The issuer identified a material supplier disruption "
                b"that can limit production and strain inventory during the quarter.</p>"
            )
            return
        raise ValueError("Request outside synthetic SEC fixture")

    def market(self, url, **_):
        ticker = Path(urlsplit(url).path).name
        if ticker not in SYMBOLS:
            raise ValueError("Request outside synthetic market fixture")
        yield json.dumps(
            {
                "chart": {
                    "result": [
                        {
                            "meta": {
                                "symbol": ticker,
                                "exchangeTimezoneName": "America/New_York",
                                "currency": "USD",
                            },
                            "timestamp": [
                                int(
                                    datetime.fromisoformat(
                                        "2022-01-10T14:30:00+00:00"
                                    ).timestamp()
                                )
                            ],
                            "indicators": {
                                "quote": [
                                    {
                                        "open": [100],
                                        "high": [102],
                                        "low": [99],
                                        "close": [101],
                                        "volume": [100],
                                    }
                                ],
                                "adjclose": [{"adjclose": [101]}],
                            },
                        }
                    ]
                }
            }
        ).encode()
