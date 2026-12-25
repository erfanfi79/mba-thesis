"""Read saved February–March issuer evidence without opening the raw cache."""

import json

import pandas as pd

from .workflow import OUTPUT, START, STOP


def study_interval(directory=OUTPUT):
    start, stop = json.loads((directory / "interval.json").read_text())
    if (start, stop) != (START, STOP):
        raise ValueError(
            f"Expected the February–March study interval, found {start} through {stop}."
        )
    return start, stop


def event_leads(events):
    times = events.set_index("topic")[
        ["seconds_before_linked_filing", "seconds_before_documented_public_source"]
    ].rename(
        columns={
            "seconds_before_linked_filing": "Before linked SEC filing",
            "seconds_before_documented_public_source": "Before documented public source",
        }
    )
    return times.apply(pd.to_numeric)
