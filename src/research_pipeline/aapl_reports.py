"""Publish the pilot's audit, engineering diagnostics and supervisor report."""

import re
from base64 import b64encode
from html import escape

import pandas as pd

from .aapl_output import load
from .aapl_validate import inventory_summary

CSS = """
body { max-width: 1160px; margin: 3rem auto; padding: 0 1.5rem; color:#263442;
font: 16px/1.6 system-ui,sans-serif; }
h1,h2 { color:#23465e; line-height:1.2; } h2 { margin-top:2.5rem; }
a { color:#256171; } table { border-collapse:collapse; width:100%; font-size:.88rem; }
th,td { text-align:left; padding:.45rem .7rem; border-bottom:1px solid #dfe5e7; }
th { background:#e9f0f3; } .scroll { overflow:auto; } .status { background:#fff3ce;
padding:1rem 1.3rem; border-left:5px solid #b67a23; }
figure { margin:1.2rem 0; } img { display:block; max-width:100%; }
small,figcaption { color:#516676; } code { overflow-wrap:anywhere; }
"""


def html_page(path, title, lead, sections):
    page = (
        '<!doctype html><html lang="en"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        f"<title>{escape(title)}</title><style>{CSS}</style><main><h1>{escape(title)}</h1>"
        f"{lead}"
        + "".join(
            f"<section><h2>{escape(heading)}</h2>{body}</section>"
            for heading, body in sections
        )
        + "</main></html>\n"
    )
    path.write_text(page, encoding="utf-8")


def table(frame):
    def friendly(value):
        if pd.isna(value):
            return "—"
        if isinstance(value, float) and value.is_integer():
            return f"{int(value):,}"
        return str(value)

    return (
        '<div class="scroll">'
        + frame.map(friendly).to_html(index=False, border=0)
        + "</div>"
    )


def summary_html(markdown):
    parts = []
    for paragraph in markdown.split("\n\n")[1:]:
        safe = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", escape(paragraph))
        safe = re.sub(r"\[([^]]+)\]\((https://[^)]+)\)", r'<a href="\2">\1</a>', safe)
        parts.append(f"<p>{safe}</p>")
    return "".join(parts)


def figure(out, name, caption):
    path = next((out / "figures").glob(name + "*.png"))
    bitmap = b64encode(path.read_bytes()).decode("ascii")
    return f'<figure><img src="data:image/png;base64,{bitmap}" alt="{escape(caption)}"><figcaption>{escape(caption)}</figcaption></figure>'


def comparison(analysis, reports):
    joined, windows, eligible = (
        analysis[k] for k in ("joined", "coverage", "eligible")
    )
    ex = joined.loc[joined.experiment.isin(["E1", "E2", "E3"])].copy()
    ex["sec_filings_examined"] = len(eligible)
    events = analysis["events"]
    credible = events.loc[
        events.candidate_event_match.eq("credible early candidate"), "message_id"
    ]
    stock = analysis["posts"].set_index("message_id")
    risk = analysis["risk"].loc[
        analysis["risk"].analysis_status.eq("company-specific fundamental risk")
    ]
    overview = {
        "identified_messages": ("Identified messages", "9"),
        "nonempty_bodies": ("Messages with text", "1"),
        "text_availability_rate": ("Text availability rate", "11.11%"),
        "sec_filings_examined": ("SEC filings examined", "4"),
        "pre30_filings_with_analyzable_messages": (
            "Filings with analyzable messages in preceding 30 days",
            "0",
        ),
        "verified_full_local_days": ("Verified full local days", "Unknown"),
        "reviewed_company_specific_risk_messages": (
            "Company-specific fundamental risk messages reviewed",
            "0 observed in available text",
        ),
        "candidate_early_risk_matches": (
            "Credible candidate early risk matches",
            "Not established",
        ),
        "message_join_success_rate": ("Message join success rate", "Unknown"),
        "analyzable_days": (
            "Days with at least one usable timestamped post",
            "Unknown",
        ),
    }
    for name in ex.experiment:
        mask = ex.experiment.eq(name)
        window = windows.loc[windows.experiment.eq(name)]
        pre = window.loc[window.window_direction.eq("pre")]
        period = pre.loc[pre.window_length.eq(30)]
        related = (
            stock.loc[stock.experiment.eq(name)]
            if "experiment" in stock
            else stock.iloc[:0]
        )
        day_count = int(
            related.loc[related.has_text, "created_at_utc"]
            .dt.tz_convert("America/New_York")
            .dt.date.nunique()
        )
        for field, value in {
            "pre30_filings_with_analyzable_messages": period.loc[
                period.messages_with_text.gt(0)
            ].accession_number.nunique(),
            "filings_with_any_analyzable_pre_window": pre.loc[
                pre.messages_with_text.gt(0)
            ].accession_number.nunique(),
            "pre_windows_with_analyzable_messages": int(
                pre.messages_with_text.gt(0).sum()
            ),
            "all_windows_with_analyzable_messages": int(
                window.messages_with_text.gt(0).sum()
            ),
            "complete_pre_windows": int(
                pre.window_coverage_status.eq("complete_within_archive_scope").sum()
            ),
            "analyzable_days": day_count,
            "reviewed_company_specific_risk_messages": int(
                risk.message_id.isin(related.index).sum()
            )
            if risk.empty
            else risk.loc[risk.message_id.isin(related.index)].message_id.nunique(),
            "candidate_early_risk_matches": credible[
                credible.isin(related.index)
            ].nunique(),
        }.items():
            ex.loc[mask, field] = value if not window.empty else None
    ex.to_csv(reports / "experiment_comparison.csv", index=False)
    rows = []
    indexed = ex.set_index("experiment").to_dict("index")
    for field, (label, dal) in overview.items():
        record = {"Metric": label, "DAL previous study": dal}
        for name in ("E1", "E2", "E3"):
            value = indexed[name].get(field)
            if value is not None and not pd.isna(value):
                value = f"{value:.2%}" if field.endswith("_rate") else str(int(value))
            else:
                value = "Unknown"
            record[f"AAPL {name}"] = value
        rows.append(record)
    matrix = pd.DataFrame(rows)
    matrix.to_csv(reports / "dal_vs_aapl_comparison.csv", index=False)
    return ex, matrix


def write_reports(root, cache, out, config, result):
    reports = out / "reports"
    inv = pd.DataFrame(inventory_summary(reports))
    inv.to_csv(reports / "s3_group_inventory.csv", index=False)
    baseline = result["joined"].set_index("experiment")
    e, comparison_matrix = comparison(result, reports)
    by_name = e.set_index("experiment")
    post = result["posts"]
    can_use = post.has_text & post.created_at_utc.notna()
    observed = int(can_use.sum())
    counts = result["coverage"]
    rows = counts[counts.experiment.eq("E3")]
    pre = rows.loc[rows.window_direction.eq("pre")]
    n_filing = len(result["eligible"])
    n_pre = pre.loc[pre.messages_with_text.gt(0)].accession_number.nunique()
    n_30 = pre.loc[
        pre.window_length.eq(30) & pre.messages_with_text.gt(0)
    ].accession_number.nunique()
    n_pre_rows = int(pre.messages_with_text.gt(0).sum())
    n_win = int(rows.messages_with_text.gt(0).sum())
    n_complete_pre = int(
        pre.window_coverage_status.eq("complete_within_archive_scope").sum()
    )
    n_complete_post = int(
        rows.loc[rows.window_direction.eq("post")]
        .window_coverage_status.eq("complete_within_archive_scope")
        .sum()
    )
    risk = result["risk"]
    review = risk.loc[risk.analysis_status.ne("unreviewed candidate")]
    confirmed = review.loc[
        review.analysis_status.eq("company-specific fundamental risk")
    ].message_id.nunique()
    matched = (
        result["events"].candidate_event_match.eq("credible early candidate").sum()
    )
    status = "YELLOW" if observed and (confirmed or n_pre) else "RED"
    span_text = (
        " and ".join(
            f"{a:%Y-%m-%d %H:%M} to {b:%Y-%m-%d %H:%M} UTC, end exclusive"
            for a, b in result["spans"]
        )
        or "None verified"
    )
    unknown = int(result["daily"].stocktwits_coverage_status.eq("unknown").sum())
    partial = int(result["daily"].stocktwits_coverage_status.eq("partial").sum())
    complete = result["verified_full_local_days"]
    data_total = len(result["daily"])
    m = result["market"]
    missing_market = int(
        result["daily"].market_status.eq("expected_session_quote_missing").sum()
    )
    plan = load(reports / "extraction_plan.json", {})
    chosen = load(reports / "s3_selected_downloads.json", [])
    n_objects = sum(r.get("download_status") == "complete" for r in chosen)
    chosen_bytes = sum(r.get("file_size", 0) or 0 for r in chosen)
    audit = f"""# AAPL pipeline audit

## DAL reproduction

The archived run used three evenly spaced lexicographic filenames per group, 65,536 bytes from each file and a 2 MiB limit. It parsed 18 prefixes totaling 1,179,648 bytes. The cached inventory records 749 objects and 122,521,524,017 bytes. The sampled prefixes represent approximately 0.000963% of listed bytes.

The same checksum-verified prefixes and existing DuckDB provider reproduced nine distinct DAL IDs and one text-bearing ID. Only ID 987 had an exact time, 2008-06-19 14:34:19 UTC. The latest DAL observation, 2021-05-29, comes from a date-only record. Using 2022-02-11 as the first examined filing date yields the reported 258 calendar days. Using EDGAR acceptance rather than filing date can shift a comparison by a day. See the cached release and row diagnostics.

The earlier prefixes contained 3,586 distinct feature IDs and 1,952 body IDs. Only 776 feature IDs intersected the body prefixes. The two sentiment groups had zero joins to the sampled body IDs. The archived prefixes of feature shard 123 and message shard 102 start at IDs 349211245 and 354434000 respectively. Matching shards by ordinal would also be unsafe. Independently selected byte ranges caused the demonstrated missing-text pattern. The eight unmatched DAL IDs require checking the corresponding full body search interval before judging source omissions.

The join uses DuckDB VARCHAR identifiers and exact equality. No ID precision loss or ticker substring false-positive was found in the DAL reproduction. Symbol-list membership is exact and multi-tag posts keep all distinct links. The five-digit through nine-digit entries in source shards are decimal strings, so converting through floats is unnecessary. Date-only sentiment/symbol rows can contribute ticker IDs, but they cannot be ordered against exact filing acceptance. The UTC date restriction materially changes the sample, and the nine-message DAL count was an undated extraction before an analysis-period filter. The previous notebook and cached releases were preserved.

## Live discovery and extraction

The anonymous ListObjectsV2 client follows continuation tokens. The live listing returned {int(inv.objects.sum()):,} plain CSV files in six groups. See the inventory, schema and object-level landmark reports. S3 key prefixes are group names, not dated folders. The selected CSVs contain variable-length decimal IDs and are largely ordered as text. For example, feature shard 094 contains 2021-02-10, 2014-11-04 and 2021-02-13 in its beginning, middle and end probes. Probed timestamps span {inv.earliest_probed_timestamp.dropna().min()} to {inv.latest_probed_timestamp.dropna().max()}. These are observed landmarks across heterogeneous tables. They establish archive reach without proving uninterrupted daily or per-ticker source coverage.

The corpus is about 122.52 GB and the preferred two-year period would require many shards. The existing all-table streaming mode scans tag-bearing groups twice and is poorly suited to this feasibility budget. A reusable index could record time and exact ID reach by group and object version, then narrow range/file selection before exact reconciliation. This run used complete selected feature files for exact tagged metadata and original user sentiment, and candidate body files selected from independent ID landmarks. The separate derived symbols, sentiment and NLP message-info groups were inspected for structure. Canonical symbol relationships and sentiment come from the feature files.

The planned transfer was {plan.get("unique_object_bytes", 0):,} bytes, with approximately {plan.get("disk_bound_bytes", 0):,} bytes reserved including temporary copies. DuckDB used a 512 MB memory setting and two scan threads, plus bounded range buffers. The full planned scans require reading about the planned byte volume per pass, with some rescans for metadata discovery and ID reconciliation. Verified completed selected downloads totaled {chosen_bytes:,} bytes in {n_objects} objects. Transfers use conditional ranges, byte counts, SHA-256, ETags, atomic publication and resumable offsets. Probes and retransmissions are extra network traffic.

## Changes and reproducibility

The historical storage and exact-ID SQL provider were reused. The range client now handles arbitrary offsets, full downloads can reuse pinned inventory objects and resume multiple bounded ranges in parallel, and body deduplication prefers nonblank text. The strict bulk CSV reader rejected an LF-delimited original containing a literal unquoted carriage return. A record-aware reader now preserves that character and quoted multiline fields, checks the identifier and field count for every inspected body record, and forwards targeted IDs to the existing join. The filing-aligned run also exceeded the DuckDB budget when opening multiple metadata shards with the default CSV buffers. Explicit 32 MiB buffers kept the assigned 512 MB database budget. The SEC parser also extracts 10-K Items 7 and 7A and resolves linked Exhibit 99.1. The Apple-specific modules compute checks and exact acceptance windows, preserve coverage gaps and retain evidence from rule-based screening.

The supplied Firestream interface requires authorized credentials. This historical experiment used the public S3 archive. The repository defines an annotation protocol without a configured inference implementation, so the pilot used local keyword screening and manual evidence review.
"""
    (reports / "pipeline_audit.md").write_text(audit, encoding="utf-8")
    main = f"""# Apple research feasibility decision

**{status}** for the current experiment. The study recovered {len(post):,} unique AAPL messages from the body-targeted extractions, including {observed:,} with both genuine non-empty text and an exact UTC timestamp. The 2021–2022 period remains the reporting frame.

Verified selected-archive intervals were {span_text}. In exchange-local days, {complete:,} of {data_total:,} were fully covered within the selected archive scope, {partial:,} had partial observations, and {unknown:,} had unknown coverage. Days outside these scopes remain unknown even though the archive has dated records in both years.

EDGAR yielded {n_filing} eligible Apple Inc. filings under CIK 0000320193 plus {len(result["filings"]) - n_filing} earlier baseline filings. In the filing-aligned experiment, {n_pre} of {n_filing} eligible filings ({n_pre / n_filing:.1%}) had any usable text in the tested pre-acceptance windows. {n_30} had text in their 30-day window. {n_pre_rows} pre-filing windows and {n_win} pre/post windows contained analyzable text. {n_complete_pre} pre-windows and {n_complete_post} post-windows were fully covered within the selected scope. Windows overlap, so their counts cannot be added to count unique messages.

The anchor 10-Q has a fiscal report date of December 26, 2020, a filing date of January 28, 2021 and an acceptance time of January 27, 2021 at 23:03:06 UTC. Apple’s related 8-K was accepted the same day at 21:30:35 UTC. Counts around the two releases describe one earnings episode and do not supply independent event replication.

The keyword screen found {risk.message_id.nunique():,} distinct candidate messages across {len(risk):,} category assignments. The manual review covered {review.message_id.nunique():,} screened messages and identified {confirmed:,} company-specific fundamental-risk discussions. It yielded {matched:,} credible early candidates. A positive lead against a selected filing can also occur after an earnings release, prior disclosure or public reporting.

The assistant-led review was purposive. Independent human adjudication remains pending. Examples included ticker-tagged messages whose primary subject was another company, positive supplier news, and trading or sentiment commentary. Keyword screening can miss paraphrases, exposures expressed without standard terms, and linked evidence that is absent from the message body. This design leaves classification accuracy and early-event frequency unestimated.

The January 5 Apple antitrust post referred to the issuer's proxy. EDGAR accepted that proxy at 21:34:02 UTC, and the post appeared at 23:25:17 UTC. The 2020 10-K had already disclosed antitrust investigations. This is a reaction to a documented public risk, even though the message precedes the October 2021 10-K. See the [January proxy](https://www.sec.gov/Archives/edgar/data/320193/000119312521001987/d767770ddef14a.htm) and [2020 10-K](https://www.sec.gov/Archives/edgar/data/320193/000032019320000096/aapl-20200926.htm).

A January 24 message and Apple’s January 27 10-Q describe the same VirnetX damages award. The message led the Apple filing by 3.22 days. VirnetX had publicly announced the verdict on November 2, 2020, and the final judgment on January 15, 2021. A separate post about a potential Facebook suit was rejected as a match to Apple’s later disclosure of the Epic Games proceeding. See the [VirnetX announcement](https://ir.virnetx.com/news-releases/news-release-details/virnetx-awarded-5028-million-apple-suit/) and [Apple’s 10-Q](https://www.sec.gov/Archives/edgar/data/320193/000032019321000010/aapl-20201226.htm).

Under identical archived prefixes with no date restriction, AAPL yielded {int(baseline.loc["E1 all archived prefixes", "identified_messages"]):,} IDs and {int(baseline.loc["E1 all archived prefixes", "nonempty_bodies"]):,} bodies, versus DAL's nine IDs and one body. In the requested 2021–2022 frame the AAPL baseline yielded {int(by_name.loc["E1", "identified_messages"]):,} IDs and {int(by_name.loc["E1", "nonempty_bodies"]):,} bodies. The start and end dates of E2 and E3 differ from the dates represented in E1. The comparisons isolate the ticker effect only on the common cached prefixes. They do not isolate company-level differences, a causal extraction effect or the independent contribution of filing alignment to message volume.

The market exhibit has {len(m):,} observed quote dates and {missing_market:,} expected sessions without quotes in the reporting frame. The configured Yahoo chart endpoints both returned HTTP 429 during acquisition, so the study used the published Yahoo Finance snapshot bundled with StockDistFit 1.0.0. Daily returns are the percent change in adjacent trading-session adjusted closes, expressed as fractions. Apple dividends are reported on the issuer's record-date basis. Apple's split history shows no split in 2021–2022.

The next phase should expand acquisition across pre-registered filing and comparison windows, verify reproducible source coverage, and build an adjudicated event reference that includes issuer announcements and contemporaneous public reporting. Annotation can proceed on this sample alongside engineering. Model training and scientific validation require a larger, temporally balanced sample. The main open methodological issue is establishing when a specific risk first became public while measuring how much social media was actually observable around that event.
"""
    (reports / "research_feasibility_summary.md").write_text(main, encoding="utf-8")
    sec_checks = pd.read_csv(
        out / "data/aapl_sec_filing_sections.csv", dtype={"item": "string"}
    )
    n_10k = sec_checks.loc[sec_checks.item.eq("7")].accession_number.nunique()
    quality_sections = [
        (
            "Identifier and text checks",
            table(result["joined"].drop(columns=["status"], errors="ignore")),
        ),
        (
            "Selected archive objects",
            table(inv.drop(columns=["columns"])),
        ),
        (
            "Availability constraints",
            "<p>Unique identified IDs are the common denominator for body joins and non-empty text. "
            "Source omissions can only be evaluated within fully inspected candidate files. "
            "Exact timestamps are required for acceptance windows, and date-only source rows remain in the audit."
            "</p>"
            + figure(out, "03_", "Body availability with the engineering target"),
        ),
    ]
    html_page(
        reports / "data_quality_report.html",
        "Apple data quality",
        "<p>Checks use genuine records and preserve unknown coverage.</p>",
        quality_sections,
    )

    selected_windows = (
        rows.loc[rows.window_coverage_status.ne("unknown")] if not rows.empty else rows
    )
    win_cols = [
        "filing_type",
        "accession_number",
        "filing_acceptance_timestamp",
        "window_direction",
        "window_length",
        "total_messages",
        "messages_with_text",
        "days_with_unknown_coverage",
        "window_coverage_status",
    ]
    html_page(
        reports / "temporal_coverage_report.html",
        "Apple filing-window coverage",
        f"<p>{len(rows):,} filing-aligned windows evaluated. {n_win:,} had analyzable text.</p>",
        [
            (
                "Acceptance windows with at least partial coverage",
                table(selected_windows[win_cols]),
            ),
            (
                "Overlap with EDGAR",
                figure(
                    out, "09_", "Verified StockTwits intervals and EDGAR acceptances"
                ),
            ),
            (
                "Daily gaps",
                figure(out, "14_", "Archive scope, partial days and unknown days"),
            ),
        ],
    )

    html_page(
        reports / "research_feasibility_report.html",
        "Apple feasibility pilot",
        f'<p class="status"><strong>{status}</strong> · {observed:,} usable StockTwits messages. '
        f"{n_pre} of {n_filing} eligible SEC filings have analyzable pre-acceptance observations.</p>",
        [
            ("Research decision", summary_html(main)),
            ("Delta and Apple comparison", table(comparison_matrix)),
            (
                "Acquisition and join",
                figure(
                    out,
                    "13_",
                    "Sample-based, date-bounded and filing-aligned experiments",
                ),
            ),
            (
                "StockTwits coverage and market prices",
                figure(out, "01_", "Observed daily message volume")
                + figure(
                    out, "05_", "Adjusted daily closes from the available providers"
                )
                + figure(
                    out,
                    "10_",
                    "Observed pre-filing counts, with unobserved windows marked",
                ),
            ),
            (
                "Risk evidence",
                figure(out, "11_", "Candidate screen results")
                + figure(out, "12_", "Reviewed event relationships")
                + f"<p>{n_10k} original 10-Ks supplied Items 1A, 7 and 7A. The extracted sections "
                "are cues for review, and original primary documents and linked exhibits are archived.</p>",
            ),
            (
                "Supporting files",
                (
                    '<ul><li><a href="pipeline_audit.md">Pipeline audit</a></li>'
                    '<li><a href="data_quality_report.html">Data quality</a></li>'
                    '<li><a href="temporal_coverage_report.html">Temporal coverage</a></li>'
                    '<li><a href="download_manifest.csv">Download manifest</a></li>'
                    '<li><a href="../data/aapl_filing_windows.csv">All filing windows</a></li></ul>'
                ),
            ),
        ],
    )
    return status
