"""Shared HTML rendering for the private pilot reports."""

import base64
import io
from html import escape

import pandas as pd
from matplotlib.figure import Figure

STYLE = """
*{box-sizing:border-box}body{margin:auto;max-width:1060px;background:#f2f4f1;color:#183535;font:16px/2 Tahoma,Arial,sans-serif}
header,section{padding:24px clamp(16px,5vw,56px);background:white;border-bottom:1px solid #d6e4df}
header{background:#113f41;color:white;border-bottom:6px solid #daae62}
h1,h2,h3{line-height:1.6}h2,h3,a{color:#10655f}blockquote{padding:1em;background:#f4f7f5;border-left:3px solid #b48947;margin:1rem 0}
.scroll{overflow:auto}table{width:100%;border-collapse:collapse;font-size:14px;line-height:1.65}
th,td{text-align:start;padding:9px;vertical-align:top;border-bottom:1px solid #dce5df;unicode-bidi:plaintext}
th{background:#e2eee8}tr:nth-child(even){background:#f8faf8}img{display:block;margin:auto}
@media print{body{font-size:11pt}section{padding:8px}header{color:#122;background:white}tr,blockquote,img{break-inside:avoid}.scroll{overflow:visible}table{font-size:9pt;overflow-wrap:anywhere}h2,h3{break-after:avoid}}
"""


def grid(frame):
    return (
        '<div class="scroll">'
        + frame.to_html(index=False, border=0, escape=True)
        + "</div>"
    )


def chart(series, title):
    fig = Figure(figsize=(8, 2.9), layout="constrained")
    ax = fig.subplots()
    positions = pd.Series(range(len(series)), index=series.index)
    observed = series.notna()
    bars = ax.bar(positions[observed], series[observed], color="#16766c")
    ax.bar_label(bars, labels=[f"{v:,.0f}" for v in series[observed]], fontsize=7)
    ax.set_xticks(positions, series.index.astype(str))
    ax.set_title(title, loc="left", fontsize=11)
    ax.spines[["top", "right"]].set_visible(False)
    ax.set_ylim(0, max(1, series[observed].max() * 1.23) if observed.any() else 1)
    ax.tick_params(axis="x", labelsize=8, rotation=35)
    buffer = io.BytesIO()
    fig.savefig(buffer, format="png", dpi=135)
    return f'<img width="800" style="max-width:100%" alt="{escape(title)}" src="data:image/png;base64,{base64.b64encode(buffer.getvalue()).decode()}">'
