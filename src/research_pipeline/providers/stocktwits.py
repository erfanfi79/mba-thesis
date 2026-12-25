"""Two-pass historical ticker extraction. All candidate groups share exact string IDs."""

from __future__ import annotations

import ast
import json
from pathlib import Path

from ..storage.raw import Archive, date_window, file_hash, ticker_name
from ..quality import EXPECTED, complete_rows
from ..report import csv_bytes
from ..storage import digest
from ..storage.warehouse import literal, release, rows_table, staging
from .body_csv import select_bodies

TAGGED = ("feature_wo_messages", "symbols", "sentiments", "symbol_sentiments")
GROUPS = (*TAGGED, "messages", "msg_info")


def symbols_in(value, scalar):
    symbols = ast.literal_eval(value) if value and value.strip() else []
    if not isinstance(symbols, list) or not all(isinstance(s, str) for s in symbols):
        raise ValueError("Invalid source symbol_list")
    return sorted({s.strip().upper() for s in [*symbols, scalar] if s and s.strip()})


class HistoricalStockTwitsProvider:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def _inputs(self, tmp, local):
        if local:
            local = Path(local).resolve()
            archive = Archive(self.root)
            for path in sorted(local.rglob("*.csv")):
                group = path.parent.name
                if group in EXPECTED:

                    def chunks(path=path):
                        with path.open("rb") as stream:
                            yield from iter(lambda: stream.read(1 << 20), b"")

                    entry = archive.capture(
                        "Local historical CSV",
                        path.as_uri(),
                        Path("stocktwits/local")
                        / group
                        / digest(path.as_uri().encode())[:24],
                        path.name,
                        chunks,
                    )
                    yield {
                        "group_name": group,
                        "scan_path": str(self.root / entry["local_path"]),
                        "source_file": entry["local_path"],
                        "source_url": path.as_uri(),
                        "sha256": entry["sha256"],
                    }
            return
        report = json.loads(
            (
                self.root / "outputs/reports/stocktwits_feasibility_report.json"
            ).read_bytes()
        )
        if report["mode"] != "sample" or report["status"] != "complete":
            raise ValueError("A completed sample download is required")
        for group, info in report["groups"].items():
            for sample in info["samples"]:
                raw = self.root / sample["raw_path"]
                if file_hash(raw) != sample["sha256"]:
                    raise ValueError(f"Sample integrity check failed for {raw}")
                columns, rows, bad = complete_rows(
                    raw.read_bytes(), sample["whole_object"]
                )
                if bad:
                    raise ValueError(f"Malformed CSV rows in {raw}")
                path = tmp / (sample["sha256"] + "-" + raw.parent.name + ".csv")
                path.write_bytes(csv_bytes(columns, rows))
                yield {
                    "group_name": group,
                    "scan_path": str(path),
                    "source_file": sample["raw_path"],
                    "source_url": "/".join(report["source"].split("/")[:3])
                    + "/"
                    + sample["key"],
                    "sha256": sample["sha256"],
                }

    def extract(
        self,
        ticker,
        *,
        csv_root=None,
        objects=None,
        start_date=None,
        end_date=None,
        scope=None,
        memory_limit=None,
        normalize_body_records=False,
    ):
        ticker = ticker_name(ticker)
        if (start_date is None) != (end_date is None):
            raise ValueError("Supply both date bounds")
        if start_date:
            date_window(start_date, end_date)
        with staging(self.root) as (con, tmp):
            if memory_limit:
                con.execute("SET memory_limit = ?", [memory_limit])
                con.execute("SET threads = 2")
            inputs = (
                list(self._inputs(tmp, csv_root))
                if objects is None
                else [
                    {
                        "group_name": e["remote_object_key"].split("/")[-2],
                        "scan_path": str(self.root / e["local_path"]),
                        "source_file": e["local_path"],
                        "source_url": e["source_url"],
                        "sha256": e["sha256"],
                        "range_index": e.get("range_index"),
                    }
                    for e in objects
                ]
            )
            if not inputs:
                raise ValueError("No historical CSV inputs")
            con.create_function(
                "source_symbols",
                symbols_in,
                ["VARCHAR", "VARCHAR"],
                "VARCHAR[]",
                null_handling="special",
            )
            for r in inputs:
                if r["group_name"] == "msg_infos":
                    r["group_name"] = "msg_info"
            rows_table(
                con,
                "input_files",
                "group_name VARCHAR,scan_path VARCHAR,source_file VARCHAR,source_url VARCHAR,sha256 VARCHAR,range_index VARCHAR",
                inputs,
            )
            found = {r["group_name"] for r in inputs}
            if not found.intersection(TAGGED):
                raise ValueError("A symbol-bearing input group is required")
            for g in GROUPS:
                if g == "messages" and normalize_body_records:
                    continue
                paths = [r["scan_path"] for r in inputs if r["group_name"] == g]
                if not paths:
                    con.execute(
                        f"CREATE VIEW {g}_src AS SELECT "
                        + ",".join(
                            f"NULL::VARCHAR AS {c}" for c in [*EXPECTED[g], "filename"]
                        )
                        + " WHERE FALSE"
                    )
                    continue
                files = "[" + ",".join(map(literal, paths)) + "]"
                con.execute(f"""CREATE VIEW {g}_src AS SELECT * FROM read_csv({files},header=true,
                    all_varchar=true,union_by_name=true,filename=true,delim=',',quote='"',escape='"',
                    max_line_size=16777216,buffer_size=33554432,parallel=false)""")
                names = {r[0] for r in con.execute(f"DESCRIBE {g}_src").fetchall()}
                if set(EXPECTED[g]) - names:
                    raise ValueError(f"Missing columns in {g}")
            # Only parse symbol lists for rows that could contain the literal selected ticker.
            branches = []
            for g in TAGGED:
                scalar = "symbol" if g == "symbols" else "NULL"
                branches.append(f"""SELECT message_id FROM {g}_src WHERE message_id IS NOT NULL AND
                   (contains(upper(symbol_list),{literal(ticker)}) OR upper({scalar})={literal(ticker)})
                   AND list_contains(source_symbols(symbol_list,{scalar}),{literal(ticker)})""")
            con.execute("CREATE TABLE selected AS " + " UNION ".join(branches))
            body_scans = {}
            if normalize_body_records:
                ids = {
                    row[0]
                    for row in con.execute("SELECT message_id FROM selected").fetchall()
                }
                picked = []
                for source in inputs:
                    if source["group_name"] != "messages":
                        continue
                    rows, scan = select_bodies(
                        Path(source["scan_path"]), ids, source["source_file"]
                    )
                    body_scans[source["source_url"]] = scan
                    picked.extend(rows)
                rows_table(
                    con,
                    "picked_messages",
                    "message_id VARCHAR,message_body VARCHAR,source_file VARCHAR",
                    picked,
                )
            for g in GROUPS:
                if g == "messages" and normalize_body_records:
                    continue
                con.execute(f"""CREATE TABLE picked_{g} AS SELECT s.* EXCLUDE(filename), f.source_file
                    FROM {g}_src s JOIN selected USING(message_id) JOIN input_files f
                    ON f.scan_path=s.filename AND f.group_name={literal(g)}""")
            records = " UNION ALL ".join(
                f"SELECT p.message_id,{literal(g)} AS group_name,p.source_file,to_json(p) AS payload FROM picked_{g} p"
                for g in GROUPS
            )
            con.execute("CREATE TABLE stocktwits_records AS " + records)
            con.execute("""CREATE TABLE ranked AS SELECT *,row_number() OVER
               (PARTITION BY message_id ORDER BY priority,source_file,payload::VARCHAR) AS position FROM
               (SELECT *, CASE group_name WHEN 'feature_wo_messages' THEN 0 WHEN 'symbols' THEN 1
                 WHEN 'sentiments' THEN 2 ELSE 3 END AS priority FROM stocktwits_records
                 WHERE group_name IN ('feature_wo_messages','symbols','sentiments','symbol_sentiments'))""")
            con.execute("""CREATE TABLE messages AS WITH body AS
               (SELECT message_id,first(message_body ORDER BY nullif(trim(message_body),'') IS NULL,source_file,message_body) AS message_body,
                       first(source_file ORDER BY nullif(trim(message_body),'') IS NULL,source_file,message_body) AS body_source_file
                FROM picked_messages GROUP BY message_id),
               enrichment AS (SELECT message_id,
                      first(payload->>'created_at' ORDER BY position) FILTER (WHERE (payload->>'created_at') IS NOT NULL) AS created_raw,
                      first(payload->>'sentiment' ORDER BY position) FILTER (WHERE (payload->>'sentiment') IS NOT NULL) AS raw_sentiment,
                      first(source_file ORDER BY position) FILTER (WHERE (payload->>'sentiment') IS NOT NULL) AS sentiment_source_file
                      FROM ranked GROUP BY message_id),
               meta AS (SELECT r.*,e.created_raw,e.raw_sentiment,e.sentiment_source_file FROM ranked r
                        JOIN enrichment e USING(message_id) WHERE position=1)
               SELECT m.message_id, CASE WHEN regexp_matches(created_raw,'(Z|[+-][0-9]{2}:?[0-9]{2})$')
                     THEN try_cast(created_raw AS TIMESTAMPTZ) END AS created_at_utc,
                     coalesce(cast(created_at_utc AS DATE), try_cast(substr(created_raw,1,10) AS DATE)) AS message_date,
                     created_raw AS created_at_raw,b.message_body,raw_sentiment AS sentiment_raw,
                     CASE WHEN raw_sentiment IS NULL THEN 'unlabeled' WHEN raw_sentiment IN ('1','1.0') THEN 'bullish'
                     WHEN raw_sentiment IN ('-1','-1.0') THEN 'bearish' WHEN lower(raw_sentiment) IN ('bullish','bearish')
                     THEN lower(raw_sentiment) ELSE 'unmapped' END AS sentiment_label,
                     m.payload->>'user_id' AS user_id,m.payload->>'parent_message_id' AS parent_message_id,
                     m.payload->>'in_reply_to_message_id' AS in_reply_to_message_id,m.payload->>'symbol_list' AS symbol_list,
                     'historical_stocktwits' AS source_dataset,m.source_file,b.body_source_file,m.sentiment_source_file,
                     current_timestamp AS ingestion_timestamp
                FROM meta m LEFT JOIN body b USING(message_id)""")
            unknown_dates = con.execute(
                "SELECT count(*) FROM messages WHERE message_date IS NULL"
            ).fetchone()[0]
            if start_date:
                con.execute(
                    "DELETE FROM messages WHERE message_date IS NULL OR message_date NOT BETWEEN ?::DATE AND ?::DATE",
                    [start_date, end_date],
                )
                con.execute(
                    "DELETE FROM stocktwits_records WHERE message_id NOT IN (SELECT message_id FROM messages)"
                )
            con.execute("""CREATE TABLE message_symbols AS WITH links AS
                (SELECT DISTINCT r.message_id,unnest(source_symbols(payload->>'symbol_list',payload->>'symbol')) AS ticker
                 FROM stocktwits_records r WHERE r.group_name IN ('symbols','feature_wo_messages','sentiments','symbol_sentiments'))
                 SELECT *,count(*) OVER(PARTITION BY message_id) AS sym_number FROM links""")
            con.execute("""CREATE TABLE sentiments AS SELECT message_id,group_name,source_file,payload->>'sentiment' AS sentiment_raw
                FROM stocktwits_records WHERE group_name IN ('sentiments','symbol_sentiments','feature_wo_messages','symbols')""")
            con.execute("""CREATE TABLE stocktwits_orphans AS SELECT m.message_id,g.group_name AS missing_group
                FROM messages m CROSS JOIN (VALUES ('messages'),('feature_wo_messages'),('msg_info'),('symbols'),
                ('sentiments'),('symbol_sentiments')) g(group_name) ANTI JOIN stocktwits_records r
                ON m.message_id=r.message_id AND g.group_name=r.group_name""")
            counts = dict(
                con.execute(
                    "SELECT missing_group,count(*) FROM stocktwits_orphans GROUP BY 1"
                ).fetchall()
            )
            duplicates = dict(
                con.execute("""SELECT group_name,count(*)-count(DISTINCT message_id)
                FROM stocktwits_records GROUP BY 1""").fetchall()
            )
            con.execute(
                "CREATE TABLE stocktwits_sources AS SELECT * EXCLUDE(scan_path) FROM input_files"
            )
            quality = {
                "scope": scope
                or (
                    "local CSV selection"
                    if csv_root or objects is not None
                    else "bounded S3 sample"
                ),
                "missing_groups": sorted(set(GROUPS) - found),
                "missing_by_group": counts,
                "repeat_id_rows_by_group": duplicates,
                "unknown_dates_before_filter": unknown_dates,
                "start": start_date,
                "end": end_date,
                "selected_ticker": ticker,
            }
            if normalize_body_records:
                quality["body_scans"] = body_scans
            return release(
                self.root,
                ticker,
                "stocktwits",
                con,
                (
                    "messages",
                    "message_symbols",
                    "sentiments",
                    "stocktwits_records",
                    "stocktwits_orphans",
                    "stocktwits_sources",
                ),
                quality,
            )
