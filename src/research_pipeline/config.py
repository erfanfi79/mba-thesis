"""Research inputs shared by both notebooks. Dates refer to the analysis timezone."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from .acquisition import date_window, ticker_name
from .providers.sec import FORMS


@dataclass(frozen=True)
class StudyConfig:
    """Set tickers and dates in the notebook, then pass the config to run_data."""

    tickers: tuple[str, ...]
    start: str
    end: str
    mode: str = "fixture"
    timezone: str = "America/New_York"
    forms: tuple[str, ...] = ("10-K", "10-Q", "8-K")
    market_provider: str | None = None
    cache_pins: str | None = None
    confirm_live: bool = False
    download_budget_bytes: int = 2 << 30
    probe_bytes: int = 4096
    probe_workers: int = 12
    feature_days: int = 7
    horizon_days: int = 30
    baseline_days: int = 365

    def __post_init__(self):
        if isinstance(self.tickers, str):
            raise TypeError("Provide a list of tickers, including for a single issuer")
        tickers = tuple(dict.fromkeys(ticker_name(ticker) for ticker in self.tickers))
        object.__setattr__(self, "tickers", tickers)
        object.__setattr__(self, "forms", tuple(self.forms))
        if not tickers or self.mode not in {"fixture", "cached", "live"}:
            raise ValueError("Supply tickers and a fixture, cached or live mode")
        if not self.forms or set(self.forms) - set(FORMS):
            raise ValueError("Provide supported SEC forms")
        if self.market_provider not in (None, "yahoo", "alphavantage"):
            raise ValueError("Unsupported market provider")
        if self.mode == "cached" and not self.cache_pins:
            raise ValueError(
                "Cached mode requires a JSON file of pinned provider generations"
            )
        if any(
            type(value) is not int or value < 1
            for value in (
                self.download_budget_bytes,
                self.probe_bytes,
                self.probe_workers,
                self.feature_days,
                self.horizon_days,
                self.baseline_days,
            )
        ):
            raise ValueError("Expect positive integer source limits and study windows")
        date_window(self.start, self.end)
        ZoneInfo(self.timezone)

    @property
    def dates(self) -> tuple[date, date]:
        return date_window(self.start, self.end)

    @classmethod
    def load(cls, root: Path, **overrides):
        """Read defaults, then apply values supplied in the notebook settings cell."""
        defaults = yaml.safe_load((root / "config/research.yaml").read_text())
        return cls(**(defaults | overrides))
