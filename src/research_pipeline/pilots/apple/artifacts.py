"""Read the saved Apple inputs and reconstruct the seeded review sample."""

import json
import random
from pathlib import Path

import duckdb
import pandas as pd

DATA = Path("archive/pilots/aapl/results/data")
OUT = Path("outputs/apple_review")


def table(name, data_dir=DATA):
    path = data_dir / f"aapl_{name}"
    if path.with_suffix(".parquet").exists():
        return duckdb.read_parquet(str(path.with_suffix(".parquet"))).df()
    return pd.read_csv(path.with_suffix(".csv"), dtype={"message_id": str, "item": str})


def sample(data_dir=DATA):
    posts = table("messages", data_dir).set_index("message_id", verify_integrity=True)
    hits = set(table("candidate_risk_messages", data_dir).message_id)
    rng = random.Random(20261226)
    ids = sorted(hits) + rng.sample(sorted(set(posts.index) - hits), 297)
    rng.shuffle(ids)
    frame = posts.loc[ids, ["created_at_utc", "message_body"]].reset_index()
    frame["keyword"] = frame.message_id.isin(hits)
    return frame


def screened(data_dir=DATA, review_dir=OUT):
    state = json.loads((review_dir / "screen.json").read_text())
    frame = sample(data_dir)
    results = pd.DataFrame(state["records"])
    if len(frame) != len(results) or not frame.message_id.equals(results.message_id):
        raise ValueError("Incomplete or misaligned sample")
    frame["label"] = results.label
    frame["model"] = state["model"]
    frame["model_digest"] = state["digest"]
    frame["prompt_version"] = state["version"]
    frame["analysis_utc"] = [
        batch["utc"] for batch in state["batches"] for _ in range(10)
    ]
    return frame
