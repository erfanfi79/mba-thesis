"""Daily provider observations. Trading dates are exchange-local; missing values stay null."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from urllib.parse import quote, urlencode
from zoneinfo import ZoneInfo

from ..storage.raw import Archive, date_window, http_chunks, ticker_name
from ..settings import setting
from ..storage.warehouse import release, rows_table, staging

PRICE_SCHEMA = """ticker VARCHAR,trade_date DATE,observed_at_utc TIMESTAMPTZ,open DOUBLE,high DOUBLE,
 low DOUBLE,close DOUBLE,adjusted_close DOUBLE,volume BIGINT,dividends DOUBLE,stock_splits DOUBLE,
 currency VARCHAR,exchange_timezone VARCHAR,source_file VARCHAR"""


def yahoo_daily(payload, ticker, first, last):
    chart = payload["chart"]
    if chart.get("error") or not chart.get("result"):
        raise ValueError(f"Yahoo chart unavailable for {ticker}")
    result = chart["result"][0]
    meta = result["meta"]
    if meta["symbol"].upper() != ticker:
        raise ValueError("Market ticker mismatch")
    zone = ZoneInfo(meta["exchangeTimezoneName"])

    def trading_day(epoch):
        return datetime.fromtimestamp(epoch, UTC).astimezone(zone).date()

    events = defaultdict(dict)
    for category, items in result.get("events", {}).items():
        for event in items.values():
            target = events[trading_day(event["date"])]
            if category == "dividends":
                target["dividends"] = target.get("dividends", 0) + event["amount"]
            elif category == "splits":
                target["stock_splits"] = (
                    target.get("stock_splits", 1) * event["numerator"] / event["denominator"]
                )
    timestamps = result.get("timestamp") or []
    indicators = result.get("indicators", {})
    quote_cols = (indicators.get("quote") or [{}])[0]
    columns = {k: quote_cols.get(k) for k in ("open", "high", "low", "close", "volume")}
    columns["adjusted_close"] = (indicators.get("adjclose") or [{}])[0].get("adjclose")
    if any(v is not None and len(v) != len(timestamps) for v in columns.values()):
        raise ValueError("Misaligned Yahoo daily arrays")
    rows = []
    for i, epoch in enumerate(timestamps):
        day = trading_day(epoch)
        if first <= day <= last:
            rows.append(
                dict(
                    trade_date=day,
                    observed_at_utc=datetime.fromtimestamp(epoch, UTC),
                    **{k: v[i] if v is not None else None for k, v in columns.items()},
                    **events.get(day, {}),
                )
            )
    return rows, meta.get("currency"), zone.key, events


class MarketDataProvider:
    def __init__(self, root: Path, provider="yahoo", transport=http_chunks):
        if provider not in ("yahoo", "alphavantage"):
            raise ValueError("Unsupported market source")
        self.root, self.archive, self.provider, self.transport = (
            root.resolve(),
            Archive(root),
            provider,
            transport,
        )

    def download(self, ticker, start_date, end_date):
        ticker = ticker_name(ticker)
        first, last = date_window(start_date, end_date)
        kwargs = {}
        if self.provider == "yahoo":
            # Widen UTC query bounds, then filter on exchange-local dates.
            def epoch(day):
                return int(datetime.combine(day, time(), UTC).timestamp())

            query = urlencode(
                {
                    "period1": epoch(first - timedelta(days=1)),
                    "period2": epoch(last + timedelta(days=2)),
                    "interval": "1d",
                    "events": "div,splits",
                    "includeAdjustedClose": "true",
                }
            )
            url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(ticker, safe='')}?{query}"
        else:
            url = "https://www.alphavantage.co/query?" + urlencode(
                {"function": "TIME_SERIES_DAILY", "symbol": ticker}
            )
            key = setting(self.root, "ALPHAVANTAGE_API_KEY") or (
                "demo" if ticker == "IBM" else None
            )
            if not key:
                raise ValueError("Set ALPHAVANTAGE_API_KEY or use the official IBM demo")
            kwargs["params"] = {"apikey": key}
        entry = self.archive.capture(
            self.provider,
            url,
            Path("market") / ticker / self.provider,
            "daily.json",
            lambda: self.transport(url, **kwargs),
        )
        payload = json.loads((self.root / entry["local_path"]).read_bytes())
        response_window = None
        if self.provider == "yahoo":
            rows, currency, zone, events = yahoo_daily(payload, ticker, first, last)
            convention = (
                "OHLC and adjusted close are separate provider series. Actions are observed events."
            )
        else:
            series = payload.get("Time Series (Daily)")
            if series is None:
                raise ValueError(
                    "Alpha Vantage did not return daily bars (check entitlement, demo and rate limit)"
                )
            meta = payload["Meta Data"]
            if meta["2. Symbol"].upper() != ticker:
                raise ValueError("Market ticker mismatch")
            zone, currency, events = meta["5. Time Zone"], None, {}
            rows = [
                {
                    "trade_date": day,
                    "open": v["1. open"],
                    "high": v["2. high"],
                    "low": v["3. low"],
                    "close": v["4. close"],
                    "volume": v["5. volume"],
                }
                for day, v in series.items()
                if start_date <= day <= end_date
            ]
            convention = "TIME_SERIES_DAILY supplies raw OHLCV; adjusted close, actions and currency unavailable."
            response_window = [min(series), max(series)] if series else None
            if not rows and series and (end_date < min(series) or start_date > max(series)):
                raise ValueError(
                    f"Requested window outside provider response ({min(series)} to {max(series)})"
                )
        days = [str(r["trade_date"]) for r in rows]
        if len(days) != len(set(days)):
            raise ValueError("Duplicate market trading date")
        for r in rows:
            r.update(
                ticker=ticker,
                currency=currency,
                exchange_timezone=zone,
                source_file=entry["local_path"],
            )
        actions = [
            dict(ticker=ticker, trade_date=day, source_file=entry["local_path"], **values)
            for day, values in events.items()
            if first <= day <= last and values
        ]
        with staging(self.root) as (con, _):
            rows_table(
                con, "daily_prices", PRICE_SCHEMA, sorted(rows, key=lambda r: r["trade_date"])
            )
            rows_table(
                con,
                "corporate_actions",
                "ticker VARCHAR,trade_date DATE,dividends DOUBLE,stock_splits DOUBLE,source_file VARCHAR",
                actions,
            )
            quality = {
                "provider": self.provider,
                "frequency": "daily",
                "start": start_date,
                "end": end_date,
                "first_observed": min(days, default=None),
                "last_observed": max(days, default=None),
                "calendar_days_without_bar": (last - first).days + 1 - len(days),
                "currency": currency,
                "timezone": zone,
                "adjustment": convention,
                "source": entry["local_path"],
                "response_window": response_window,
                "starts_before_response": bool(response_window and start_date < response_window[0]),
                "missing_close": sum(r.get("close") is None for r in rows),
            }
            return release(
                self.root,
                ticker,
                "market",
                con,
                ("daily_prices", "corporate_actions"),
                quality,
                ("daily_prices",),
            )
