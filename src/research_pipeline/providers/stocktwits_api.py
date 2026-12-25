"""Optional, authenticated Stocktwits daily message backups. No network activity by default."""

import gzip
import json
from datetime import timedelta
from pathlib import Path

from ..storage.raw import Archive, date_window, http_chunks, ticker_name
from ..settings import setting
from ..storage.warehouse import release, rows_table, staging


class StockTwitsAPIProvider:
    def __init__(self, root, transport=http_chunks):
        self.root, self.transport = Path(root).resolve(), transport

    def download(self, ticker, start_date, end_date):
        ticker = ticker_name(ticker)
        first, last = date_window(start_date, end_date)
        auth = (setting(self.root, "FIREHOSE_USER"), setting(self.root, "FIREHOSE_PASS"))
        if not all(auth):
            raise ValueError(
                "This optional provider requires authorized FIREHOSE_USER and FIREHOSE_PASS"
            )
        archive = Archive(self.root)
        files = []
        with staging(self.root) as (con, _):
            rows_table(
                con,
                "api_events",
                """message_id VARCHAR,action VARCHAR,event_time TIMESTAMPTZ,
                created_at_utc TIMESTAMPTZ,message_body VARCHAR,sentiment_raw VARCHAR,
                symbol_list VARCHAR[],user_id VARCHAR,parent_message_id VARCHAR,in_reply_to_message_id VARCHAR,
                source_file VARCHAR,source_line BIGINT""",
                [],
            )
            unknown = 0
            for n in range((last - first).days + 1):
                day = first + timedelta(days=n)
                url = "https://firestream.stocktwits.com/backups/messages/" + day.strftime(
                    "%Y/%m/%d"
                )
                entry = archive.capture(
                    "Stocktwits Firestream",
                    url,
                    Path("stocktwits/firestream"),
                    f"{day}.jsonl.gz",
                    lambda url=url: self.transport(url, auth=auth),
                    reuse=True,
                )
                files.append(entry["local_path"])
                batch = []
                with gzip.open(self.root / entry["local_path"], "rt", encoding="utf-8") as f:
                    for line_no, line in enumerate(f, 1):
                        if not line.strip():
                            continue
                        event = json.loads(line)
                        if str(event.get("object", "")).lower() != "message":
                            unknown += 1
                            continue
                        msg = event["data"]
                        syms = [s["symbol"].upper() for s in msg.get("symbols") or []]
                        action = event["action"]
                        if action not in ("create", "destroy"):
                            unknown += 1
                            continue
                        # A deletion may omit all symbols. Keep its ID for reconciliation.
                        if ticker not in syms and not (action == "destroy" and not syms):
                            continue
                        conv = msg.get("conversation") or {}
                        sentiment = (msg.get("entities") or {}).get("sentiment") or {}
                        batch.append(
                            (
                                str(msg["id"]),
                                action,
                                event.get("time"),
                                msg.get("created_at"),
                                msg.get("body"),
                                sentiment.get("basic"),
                                syms,
                                (msg.get("user") or {}).get("id"),
                                conv.get("parent_message_id"),
                                conv.get("in_reply_to_message_id"),
                                entry["local_path"],
                                line_no,
                            )
                        )
                        if len(batch) >= 1000:
                            con.executemany(
                                "INSERT INTO api_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", batch
                            )
                            batch.clear()
                if batch:
                    con.executemany(
                        "INSERT INTO api_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", batch
                    )
            con.execute(
                """CREATE TABLE firestream_events AS SELECT * FROM api_events
                WHERE list_contains(symbol_list,?) OR message_id IN
                (SELECT message_id FROM api_events WHERE list_contains(symbol_list,?))""",
                [ticker, ticker],
            )
            unresolved = con.execute(
                "SELECT count(*) FROM api_events ANTI JOIN firestream_events USING(source_file,source_line)"
            ).fetchone()[0]
            con.execute("""CREATE TABLE firestream_messages AS
                SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER (PARTITION BY message_id ORDER BY
                event_time DESC NULLS LAST,source_file DESC,source_line DESC) rn FROM firestream_events)
                WHERE rn=1 AND action='create'""")
            return release(
                self.root,
                ticker,
                "firestream",
                con,
                ("firestream_events", "firestream_messages"),
                {
                    "start": start_date,
                    "end": end_date,
                    "raw_files": files,
                    "unclassified_events": unknown,
                    "unassigned_deletions": unresolved,
                },
            )
