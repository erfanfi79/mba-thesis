"""Portable, escaped HTML and machine-readable audit outputs."""
import csv
from collections import Counter
import io
import json
from html import escape
from pathlib import Path

from .storage import publish, save_json


def csv_bytes(columns, rows) -> bytes:
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, columns)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode()


def write_reports(folder: Path, report: dict):
    name = "stocktwits_feasibility_report"
    save_json(folder / f"{name}.json", report)
    fields = ["group", "key", "rows", "wrong_width_rows", "duplicate_id_rows",
              "duplicate_message_symbol_rows", "min_numeric_id", "max_numeric_id",
              "min_date", "max_date", "invalid_dates", "matches_documented_schema"]
    rows = []
    sections = []
    for group, info in report["groups"].items():
        details = []
        for sample in info["samples"]:
            p = sample["quality"]
            rows.append({**{k: p.get(k) for k in fields}, "group": group, "key": sample["key"]})
            details.append("<details><summary>" + escape(sample["key"].split("/")[-1]) + " · "
                           + str(p["rows"]) + " records</summary><pre>" +
                           escape(json.dumps(sample, ensure_ascii=False, indent=2)) + "</pre></details>")
        by_year = Counter()
        for sample in info["samples"]:
            for month, records in sample["quality"]["rows_by_month"].items():
                by_year[month[:4]] += records
        peak = max(by_year.values(), default=1)
        bars = "".join(f"<tr><td>{escape(year)}</td><td><meter value='{n}' max='{peak}'></meter></td>"
                       f"<td>{n:,}</td></tr>" for year, n in sorted(by_year.items()))
        coverage = ("<table><caption>Dated sample records by year</caption>" + bars + "</table>") if bars else ""
        sections.append(f"<h2>{escape(group)}</h2><p>{info['csv_shards']} CSV shards · "
                        f"{info['bytes']:,} bytes · {info['sample_rows']:,} sampled records</p>"
                        + coverage + "".join(details))
    publish(folder / "stocktwits_sample_quality.csv", csv_bytes(fields, rows))
    totals = report["inventory"]
    summary = (f"{totals['objects']} objects · {totals['bytes']:,} bytes · "
               f"{totals['bytes']/2**30:.2f} GiB") if totals else "Inventory unavailable"
    html = f"""<!doctype html><html lang="en"><meta charset="utf-8"><title>StockTwits feasibility audit</title>
<style>body{{font:16px/1.5 system-ui;max-width:65rem;margin:3rem auto;padding:0 1rem}}
pre{{white-space:pre-wrap;overflow-wrap:anywhere;background:#f2f5f6;padding:1rem}}
summary{{cursor:pointer}}h2{{border-bottom:1px solid #bbb}}</style>
<h1>StockTwits feasibility audit</h1><p>{escape(report['source'])} · {escape(report['timestamp_utc'])}</p>
<p>{escape(report['mode'])} · {escape(report['status'])}</p><p><strong>{summary}</strong></p>
<p>Free disk space at discovery: {report['free_disk_bytes']:,} bytes.</p>
<p>Counts, dates, missing values and identifier ranges below describe complete records in sampled
file prefixes. Repeated message IDs can occur across distinct ticker associations.
Full-shard ID bounds and ticker filtering by filename remain unverified.</p>
<p>The inventory is available as <a href="stocktwits_s3_inventory.csv">CSV</a> when listing succeeds.
Missing counts use blank fields. Empty symbol lists are counted separately. Numeric sentiment values
retain their source encoding. Expand a shard below to see dates, inferred types, example records and checksum.</p>
<p><a href="{name}.json">JSON report</a> · <a href="stocktwits_sample_quality.csv">Quality CSV</a></p>
{''.join(sections)}<h2>Overlap between sampled prefixes</h2><p>Unmatched IDs can occur because the samples cover different rows.</p><pre>{escape(json.dumps(report.get('sample_id_overlap'), indent=2))}</pre><pre>{escape(json.dumps(report.get('ticker_probe'), indent=2))}</pre><h2>Errors</h2><pre>{escape(json.dumps(report['errors'], ensure_ascii=False))}</pre></html>"""
    publish(folder / f"{name}.html", html.encode())
