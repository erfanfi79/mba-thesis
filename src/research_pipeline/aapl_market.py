"""Align the existing Yahoo provider and a published Yahoo historical snapshot."""

from collections.abc import Mapping

import pandas as pd

from .aapl_analysis import read_release

STOCKDISTFIT = (
    "https://raw.githubusercontent.com/cran/StockDistFit/master/data/AAPL.rda"
)
APPLE_ACTIONS = "https://investor.apple.com/dividend-history/default.aspx"

EXCHANGE_HOLIDAYS = {
    "2021-01-01",
    "2021-01-18",
    "2021-02-15",
    "2021-04-02",
    "2021-05-31",
    "2021-07-05",
    "2021-09-06",
    "2021-11-25",
    "2021-12-24",
    "2022-01-17",
    "2022-02-21",
    "2022-04-15",
    "2022-05-30",
    "2022-06-20",
    "2022-07-04",
    "2022-09-05",
    "2022-11-24",
    "2022-12-26",
}

# The issuer reports record dates, which can differ from exchange ex-dates.
DIVIDENDS_BY_RECORD_DATE = {
    "2021-02-08": 0.205,
    "2021-05-10": 0.22,
    "2021-08-09": 0.22,
    "2021-11-08": 0.22,
    "2022-02-07": 0.22,
    "2022-05-09": 0.23,
    "2022-08-08": 0.23,
    "2022-11-07": 0.23,
}


def trading_calendar(start, end):
    return pd.bdate_range(start, end).difference(
        pd.to_datetime(sorted(EXCHANGE_HOLIDAYS))
    )


def prices(cache, start, end, live_release: Mapping):
    if "directory" in live_release:
        frame = read_release(cache, live_release, "daily_prices")
        frame["trade_date"] = pd.to_datetime(frame.trade_date).dt.strftime("%Y-%m-%d")
        frame["source_provider"] = "Yahoo Finance chart"
        frame["source_url"] = "https://query1.finance.yahoo.com/v8/finance/chart/AAPL"
        frame["price_basis"] = "provider OHLC and adjusted close"
        frame["dividend_date_basis"] = "Yahoo chart event date"
        frame["corporate_actions_source"] = frame.source_url
    else:
        raw = cache / "stockdistfit_rda.response"
        if not raw.exists():
            return pd.DataFrame(
                columns=[
                    "trade_date",
                    "ticker",
                    "open",
                    "high",
                    "low",
                    "close",
                    "adjusted_close",
                    "volume",
                    "dividends",
                    "stock_splits",
                    "daily_return",
                    "source_provider",
                    "source_url",
                    "price_basis",
                ]
            )
        import rdata

        frame = rdata.read_rda(raw)["AAPL"].rename(
            columns={
                "Date": "trade_date",
                "Adjusted": "adjusted_close",
                "Open": "open",
                "High": "high",
                "Low": "low",
                "Close": "close",
                "Volume": "volume",
            }
        )
        frame["trade_date"] = pd.to_datetime(
            frame.trade_date, format="%m/%d/%y", errors="raise"
        ).dt.strftime("%Y-%m-%d")
        if not {
            "trade_date",
            "open",
            "high",
            "low",
            "close",
            "adjusted_close",
            "volume",
        } <= set(frame):
            raise ValueError("Unexpected StockDistFit AAPL snapshot schema")
        frame["source_provider"] = "Yahoo Finance via StockDistFit 1.0.0"
        frame["source_url"] = STOCKDISTFIT
        frame["price_basis"] = (
            "published Yahoo OHLC and adjusted close as archived in 2023"
        )
        frame["dividends"] = frame.trade_date.map(DIVIDENDS_BY_RECORD_DATE)
        frame["dividend_date_basis"] = "Apple record date; cash USD per share"
        frame["corporate_actions_source"] = APPLE_ACTIONS
        frame["stock_splits"] = pd.Series(pd.NA, dtype="Float64", index=frame.index)
        frame["exchange_timezone"] = "America/New_York"
        frame["currency"] = "USD"
        frame["ticker"] = "AAPL"

    frame = (
        frame.loc[frame.trade_date.between(start, end)].sort_values("trade_date").copy()
    )
    if (
        frame.trade_date.duplicated().any()
        or (
            (frame.low > frame.high)
            | ~frame.open.between(frame.low, frame.high)
            | ~frame.close.between(frame.low, frame.high)
        ).any()
    ):
        raise ValueError("Duplicate market date or invalid quote geometry")
    frame["volume"] = frame.volume.astype("Int64")
    calendar = trading_calendar(start, end)
    previous_session = pd.Series(calendar, index=calendar).shift()
    dates = pd.to_datetime(frame.trade_date)
    frame["daily_return"] = frame.adjusted_close.pct_change(fill_method=None).where(
        dates.shift().eq(dates.map(previous_session))
    )
    return frame
