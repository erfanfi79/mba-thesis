"""Offline byte transports for the clearly labelled single-company synthetic fixture."""

from pathlib import Path
from urllib.parse import urlsplit

from ..providers.sec import TICKERS
from ..s3 import Object
from ..storage import digest


class FixtureSources:
    bucket = "synthetic-fixture"
    prefix = "example/"

    def __init__(self, path: Path):
        self.path = path
        self.files = {
            f"{self.prefix}{p.stem}/{p.name}": p for p in (path / "stocktwits").glob("*.csv")
        }

    def inventory(self):
        return [
            Object(k, p.stat().st_size, f'"{digest(p.read_bytes())}"', "synthetic", p.stem)
            for k, p in sorted(self.files.items())
        ]

    def read_prefix(self, obj, length):
        return self.files[obj.key].read_bytes()[:length]

    def sec(self, url, **_):
        if url == TICKERS:
            name = "tickers.json"
        elif url == "https://data.sec.gov/submissions/CIK0001234567.json":
            name = "submissions.json"
        else:
            name = Path(urlsplit(url).path).name
            if name not in ("10-K.htm", "10-Q.htm", "8-K.htm"):
                raise ValueError("Request outside synthetic SEC fixture")
        yield (self.path / "sec" / name).read_bytes()

    def market(self, url, **_):
        if urlsplit(url).path != "/v8/finance/chart/DAL":
            raise ValueError("Synthetic market fixture supports DAL only")
        yield (self.path / "market.json").read_bytes()
