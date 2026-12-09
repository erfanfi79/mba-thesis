"""Export a traceable local analysis and a smaller supervisor-facing selection."""

import hashlib
import hmac
import json
import re
import secrets
from shutil import copyfile

from ..storage import save_json
from ..warehouse import literal
from .analysis import coverage, diagnostics


def export(study, figure):
    output, review = study.output, study.review
    for folder in (output, review):
        folder.mkdir(parents=True, exist_ok=True)
    metadata = dict(
        evidence=study.label,
        ticker=study.ticker,
        start=str(study.start),
        end=str(study.end),
        timezone=study.zone,
        status=study.status,
        inputs=study.releases,
        audit_timestamp=study.audit_report.get("timestamp_utc"),
    )
    for name in ("posts", "tags", "disclosures", "sections", "bars", "daily"):
        study.db.execute(
            f"COPY (SELECT * FROM {name}) TO {literal(output / (name + '.parquet'))} (FORMAT PARQUET,COMPRESSION ZSTD)"
        )
    study.db.execute(
        f"COPY (SELECT * FROM daily ORDER BY day) TO {literal(output / 'daily.csv')} (HEADER, FORMAT CSV)"
    )
    qual, summary = diagnostics(study), coverage(study)
    qual.to_csv(output / "quality.csv", index=False)
    summary.to_csv(review / "coverage.csv", index=False)
    save_json(
        output / "integration_quality.json",
        dict(
            **metadata,
            checks=json.loads(qual.to_json(orient="records")),
            coverage=json.loads(summary.to_json(orient="records", date_format="iso")),
        ),
    )
    html = (
        f'<!doctype html><meta charset="utf-8"><title>{study.ticker} research coverage</title>'
        f"<h1>{study.ticker} · {study.label}</h1><p>{study.start} through {study.end}</p>"
        + summary.to_html(index=False, na_rep="Unavailable")
        + qual.to_html(index=False, na_rep="Unavailable")
    )
    (output / "integration_quality.html").write_text(html, encoding="utf-8")
    figure.savefig(review / "observed_coverage.png", dpi=135)
    sample = study.frame("""SELECT message_id,day,user_id,message_body,sentiment_label FROM posts
        WHERE message_body IS NOT NULL ORDER BY day,message_id LIMIT 5""")
    key = secrets.token_bytes(32)
    sample["author_hash"] = [
        hmac.new(key, str(v).encode(), hashlib.sha256).hexdigest() if v else None
        for v in sample.pop("user_id")
    ]
    sample["message_body"] = [
        re.sub(r"(?<!\w)@[\w.]+", "[mention]", v) for v in sample.message_body
    ]
    sample.to_csv(review / "sample_messages.csv", index=False)
    study.frame("""SELECT ticker,cik,accession_number,filing_type,filing_date,report_period,source_url
                   FROM disclosures ORDER BY filing_date,accession_number LIMIT 10""").to_csv(
        review / "sample_filings.csv", index=False
    )
    study.frame(
        "SELECT trade_date,open,high,low,close,adjusted_close,volume FROM bars ORDER BY trade_date LIMIT 10"
    ).to_csv(review / "sample_market.csv", index=False)
    for name in ("data_dictionary.md", "data_sources.md"):
        copyfile(study.project / "docs" / name, review / name)
    save_json(
        review / "provenance.json",
        dict(
            evidence=study.label,
            ticker=study.ticker,
            start=str(study.start),
            end=str(study.end),
            source_status=study.status,
            run_ids={k: v["run_id"] for k, v in study.releases.items()},
        ),
    )
    return {
        "research_exports": str(output.relative_to(study.project)),
        "supervisor_review": str(review.relative_to(study.project)),
    }
