"""Exact-ID reconciliation, UTC coverage, and private exports for the cloud census."""

import json
import re
import tempfile
from pathlib import Path

from ..storage import now, save_json
from ..storage.raw import file_hash
from ..storage.warehouse import literal

PARQUET_TABLES = (
    "company_registry",
    "messages",
    "message_issuer_links",
    "message_source_metadata",
    "date_only_message_scope",
    "unresolved_message_scope",
    "auxiliary",
    "coverage_by_ticker_day",
    "company_day_panel",
)
CSV_TABLES = (
    "source_object_manifest",
    "coverage_by_ticker_month",
    "message_join_diagnostics",
)


def select_messages(db, config):
    """Select the union of original issuer tags, then resolve publication dates by ID."""
    tickers = db.execute(
        "SELECT ticker FROM company_registry ORDER BY ticker"
    ).fetchall()
    # Read ordinary archive ticker literals cheaply, then use the exact list parser.
    # The escape branch also examines symbols written with Python string escapes.
    pattern = "|".join(re.escape(ticker) for (ticker,) in tickers)
    db.execute(f"""
        CREATE OR REPLACE TEMP TABLE matched_ids AS
        SELECT DISTINCT m.message_id
        FROM metadata m, UNNEST(
            CASE WHEN regexp_matches(upper(coalesce(m.symbol_list, '')), {literal(pattern)})
                OR contains(coalesce(m.symbol_list, ''), chr(92))
                OR upper(trim(m.symbol)) IN (SELECT ticker FROM company_registry)
            THEN source_symbols(m.symbol_list, m.symbol) ELSE []::VARCHAR[] END
        ) AS s(ticker)
        JOIN company_registry c ON c.ticker = s.ticker
    """)
    db.execute("""
        CREATE OR REPLACE TEMP TABLE tagged_metadata AS
        SELECT m.*,
            CASE WHEN regexp_matches(trim(created_at), '[T ].*(Z|[+-][0-9]{2}:?[0-9]{2})$')
                THEN try_cast(regexp_replace(trim(created_at), '\\s+([TZ])', '\\1', 'g') AS TIMESTAMPTZ)
            END AS exact_time,
            CASE WHEN regexp_full_match(trim(created_at), '[0-9]{4}-[0-9]{2}-[0-9]{2}')
                THEN try_cast(trim(created_at) AS DATE)
            END AS date_only,
            CASE source_group WHEN 'feature_wo_messages' THEN 0
                WHEN 'symbols' THEN 1 WHEN 'sentiments' THEN 2 ELSE 3 END AS priority
        FROM metadata m SEMI JOIN matched_ids USING (message_id)
    """)
    start, stop = map(literal, (config["start_utc"], config["stop_utc"]))
    db.execute(f"""
        CREATE OR REPLACE TEMP TABLE times AS
        SELECT message_id, min(exact_time) AS observed_time, min(date_only) AS observed_date,
            CASE
                WHEN count(DISTINCT exact_time) = 1 THEN
                    CASE WHEN min(exact_time) >= {start}::TIMESTAMPTZ
                         AND min(exact_time) < {stop}::TIMESTAMPTZ THEN 'exact_utc' ELSE 'outside' END
                WHEN count(exact_time) > 0 THEN
                    CASE WHEN count(*) FILTER (WHERE exact_time >= {start}::TIMESTAMPTZ
                         AND exact_time < {stop}::TIMESTAMPTZ) > 0 THEN 'unresolved' ELSE 'outside' END
                WHEN count(DISTINCT date_only) = 1 THEN
                    CASE WHEN min(date_only) BETWEEN {start}::DATE - 1 AND {stop}::DATE
                         THEN 'date_only' ELSE 'outside' END
                WHEN count(date_only) = 0 OR count(*) FILTER (
                    WHERE date_only BETWEEN {start}::DATE - 1 AND {stop}::DATE
                ) > 0 THEN 'unresolved'
                ELSE 'outside'
            END AS precision
        FROM tagged_metadata GROUP BY message_id
    """)
    db.execute("""
        CREATE OR REPLACE TEMP TABLE eligible AS
        SELECT message_id, CASE WHEN precision = 'exact_utc' THEN observed_time END AS created_at_utc,
            CASE WHEN precision = 'exact_utc' THEN observed_time::DATE
                ELSE observed_date END AS message_date, precision AS time_precision
        FROM times WHERE precision IN ('exact_utc','date_only')
    """)
    db.execute("""
        CREATE OR REPLACE TEMP TABLE original_tags AS
        SELECT message_id, list(DISTINCT tag ORDER BY tag) AS all_original_symbols
        FROM tagged_metadata m JOIN times t USING (message_id)
        CROSS JOIN UNNEST(source_symbols(m.symbol_list, m.symbol)) AS s(tag)
        WHERE precision <> 'outside'
        GROUP BY message_id
    """)


def build_panel(db, config, evidence):
    """Build day summaries from the verified archive scan, retaining timing ambiguities."""
    db.execute("""
        CREATE OR REPLACE TABLE unresolved_message_scope AS
        SELECT message_id, o.all_original_symbols, t.precision AS time_status
        FROM times t JOIN original_tags o USING (message_id)
        WHERE precision = 'unresolved'
    """)
    db.execute(
        """
        CREATE OR REPLACE TABLE messages AS
        WITH meta AS (
            SELECT m.message_id, first(user_id ORDER BY priority, source_key, user_id)
                    FILTER (WHERE user_id IS NOT NULL) AS user_id,
                first(sentiment ORDER BY priority, source_key, sentiment)
                    FILTER (WHERE sentiment IS NOT NULL) AS sentiment_raw,
                first(source_key ORDER BY priority, source_key)
                    FILTER (WHERE exact_time IS NOT NULL OR date_only IS NOT NULL) AS source_key
            FROM tagged_metadata m SEMI JOIN eligible USING (message_id) GROUP BY m.message_id
        ), body AS (
            SELECT message_id,
                first(message_body ORDER BY nullif(trim(message_body), '') IS NULL, source_key, message_body) AS message_body,
                first(source_key ORDER BY nullif(trim(message_body), '') IS NULL, source_key, message_body) AS body_source_file,
                count(*) AS body_record_count, count(DISTINCT message_body) AS body_variants
            FROM bodies GROUP BY message_id
        )
        SELECT e.message_id, b.message_body, e.created_at_utc, e.message_date, e.time_precision,
            m.user_id, m.sentiment_raw,
            CASE WHEN m.sentiment_raw IS NULL THEN 'unlabeled'
                WHEN lower(m.sentiment_raw) IN ('1', '1.0', 'bullish') THEN 'bullish'
                WHEN lower(m.sentiment_raw) IN ('-1', '-1.0', 'bearish') THEN 'bearish'
                ELSE 'unmapped' END AS sentiment_label,
            tags.all_original_symbols, ? AS source_provider, 'v1' AS source_dataset_version,
            m.source_key AS source_file, i.etag AS source_object_etag,
            b.body_source_file, bi.etag AS body_source_object_etag,
            coalesce(b.body_record_count, 0) AS body_record_count,
            coalesce(b.body_variants, 0) > 1 AS conflicting_bodies,
            current_timestamp AS ingestion_timestamp
        FROM eligible e JOIN meta m USING (message_id)
        JOIN original_tags tags USING (message_id)
        LEFT JOIN body b USING (message_id)
        LEFT JOIN inventory i ON i.key = m.source_key
        LEFT JOIN inventory bi ON bi.key = b.body_source_file
        -- Date-only records on the edges are exported separately for coverage review.
        WHERE e.created_at_utc IS NOT NULL OR e.message_date >= ?::DATE AND e.message_date < ?::DATE
    """,
        [evidence, config["start_utc"], config["stop_utc"]],
    )
    db.execute("""
        CREATE OR REPLACE TABLE message_issuer_links AS
        SELECT m.message_id, c.ticker, c.company_name, c.company_cik,
            'archive_symbol_tag' AS association_type,
            len(m.all_original_symbols) > 1 AS is_multi_ticker_message
        FROM messages m, UNNEST(m.all_original_symbols) AS s(ticker)
        JOIN company_registry c ON c.ticker = s.ticker
    """)
    db.execute("""
        CREATE OR REPLACE TABLE message_source_metadata AS
        SELECT m.source_key, m.source_group, i.etag AS source_object_etag,
            m.* EXCLUDE(source_key, source_group, priority)
        FROM tagged_metadata m JOIN inventory i ON m.source_key = i.key
        SEMI JOIN eligible USING (message_id)
    """)
    db.execute("""
        CREATE OR REPLACE TABLE date_only_message_scope AS
        SELECT e.message_id, e.message_date, t.all_original_symbols,
            b.message_body IS NOT NULL AND nullif(trim(b.message_body), '') IS NOT NULL AS has_text
        FROM eligible e JOIN original_tags t USING (message_id)
        LEFT JOIN (
            SELECT message_id, first(message_body ORDER BY nullif(trim(message_body), '') IS NULL, source_key, message_body) AS message_body
            FROM bodies GROUP BY message_id
        ) b USING (message_id)
        WHERE e.time_precision = 'date_only'
    """)
    db.execute(
        """
        CREATE OR REPLACE TABLE coverage_by_ticker_day AS
        WITH dates AS (
            SELECT unnest(generate_series(?::DATE, ?::DATE - INTERVAL 1 DAY, INTERVAL 1 DAY))::DATE AS date
        ), observed AS (
            SELECT l.ticker, m.message_date AS date,
                count(*) AS observed_message_count,
                count(DISTINCT m.user_id) AS observed_unique_authors,
                count(*) FILTER (WHERE nullif(trim(m.message_body), '') IS NOT NULL) AS observed_with_text,
                count(*) FILTER (WHERE sentiment_label = 'bullish') AS observed_bullish,
                count(*) FILTER (WHERE sentiment_label = 'bearish') AS observed_bearish,
                count(*) FILTER (WHERE sentiment_label = 'unlabeled') AS observed_unlabeled
            FROM messages m JOIN message_issuer_links l USING (message_id)
            WHERE time_precision = 'exact_utc' GROUP BY l.ticker, m.message_date
        ), dated AS (
            SELECT DISTINCT c.ticker, m.message_date + offset_day AS date
            FROM date_only_message_scope m, UNNEST(m.all_original_symbols) s(ticker)
            JOIN company_registry c ON c.ticker = s.ticker
            CROSS JOIN (VALUES (-1), (0), (1)) AS possible(offset_day)
        ), unresolved AS (
            SELECT DISTINCT c.ticker
            FROM unresolved_message_scope m, UNNEST(m.all_original_symbols) s(ticker)
            JOIN company_registry c ON c.ticker = s.ticker
        )
        SELECT d.date, c.ticker, c.company_name, c.industry,
            coalesce(o.observed_message_count, 0) AS observed_message_count,
            coalesce(o.observed_unique_authors, 0) AS observed_unique_authors,
            coalesce(o.observed_with_text, 0) AS observed_with_text,
            coalesce(o.observed_bullish, 0) AS observed_bullish,
            coalesce(o.observed_bearish, 0) AS observed_bearish,
            coalesce(o.observed_unlabeled, 0) AS observed_unlabeled,
            CASE WHEN (d1.ticker IS NOT NULL OR u.ticker IS NOT NULL)
                    AND o.observed_message_count > 0 THEN 'PARTIAL'
                WHEN d1.ticker IS NOT NULL OR u.ticker IS NOT NULL THEN 'UNKNOWN'
                WHEN o.observed_message_count > 0 THEN 'VERIFIED_COMPLETE'
                ELSE 'VERIFIED_ZERO' END AS coverage_status,
            list_filter([CASE WHEN d1.ticker IS NOT NULL THEN 'date_only_near_day' END,
                         CASE WHEN u.ticker IS NOT NULL THEN 'issuer_has_unresolved_archive_timestamp' END],
                         flag -> flag IS NOT NULL) AS data_quality_flags
        FROM company_registry c CROSS JOIN dates d
        LEFT JOIN observed o ON o.ticker = c.ticker AND o.date = d.date
        LEFT JOIN dated d1 ON d1.ticker = c.ticker AND d1.date = d.date
        LEFT JOIN unresolved u ON u.ticker = c.ticker
        ORDER BY c.ticker, d.date
    """,
        [config["start_utc"], config["stop_utc"]],
    )
    db.execute("""
        CREATE OR REPLACE TABLE company_day_panel AS
        SELECT date, ticker, company_name, industry,
            CASE WHEN comparable THEN observed_message_count END AS stocktwits_message_count,
            CASE WHEN comparable THEN observed_unique_authors END AS unique_stocktwits_authors,
            CASE WHEN comparable THEN observed_with_text END AS messages_with_text,
            CASE WHEN comparable THEN observed_bullish END AS bullish_message_count,
            CASE WHEN comparable THEN observed_bearish END AS bearish_message_count,
            CASE WHEN comparable THEN observed_unlabeled END AS unlabeled_message_count,
            NULL::BIGINT AS public_news_article_count, NULL::BIGINT AS unique_public_news_events,
            NULL::BIGINT AS sec_filing_count, NULL::BIGINT AS new_risk_disclosure_count,
            NULL::BIGINT AS updated_risk_disclosure_count, coverage_status, data_quality_flags
        FROM (SELECT *, coverage_status IN ('VERIFIED_COMPLETE', 'VERIFIED_ZERO') AS comparable
            FROM coverage_by_ticker_day)
    """)
    db.execute("""
        CREATE OR REPLACE TABLE coverage_by_ticker_month AS
        SELECT ticker, date_trunc('month', date)::DATE AS month,
            count(*) AS days,
            count(*) FILTER (WHERE coverage_status IN ('VERIFIED_COMPLETE', 'VERIFIED_ZERO')) AS verified_days,
            count(*) FILTER (WHERE coverage_status = 'VERIFIED_ZERO') AS verified_zero_days,
            count(*) FILTER (WHERE coverage_status = 'PARTIAL') AS partial_days,
            count(*) FILTER (WHERE coverage_status = 'UNKNOWN') AS unknown_days,
            sum(observed_message_count)::BIGINT AS observed_timestamped_messages,
            CASE WHEN bool_and(coverage_status IN ('VERIFIED_COMPLETE', 'VERIFIED_ZERO'))
                THEN sum(observed_message_count)::BIGINT END AS stocktwits_message_count
        FROM coverage_by_ticker_day GROUP BY ticker, month ORDER BY ticker, month
    """)
    db.execute("""
        CREATE OR REPLACE TABLE message_join_diagnostics AS
        SELECT c.ticker, count(l.message_id) AS unique_messages,
            count(l.message_id) AS message_issuer_associations,
            count(*) FILTER (WHERE m.created_at_utc IS NOT NULL) AS messages_with_exact_timestamp,
            count(*) FILTER (WHERE m.sentiment_raw IS NOT NULL) AS messages_with_original_sentiment,
            count(*) FILTER (WHERE nullif(trim(m.message_body), '') IS NOT NULL) AS messages_with_text,
            count(DISTINCT m.user_id) AS unique_authors,
            count(*) FILTER (WHERE l.is_multi_ticker_message) AS multi_ticker_messages,
            count(*) FILTER (WHERE m.body_record_count > 1) AS ids_with_duplicate_body_records,
            count(*) FILTER (WHERE m.conflicting_bodies) AS ids_with_conflicting_body_records,
            count(*) FILTER (WHERE m.body_record_count = 0) AS unmatched_ids,
            count(*) FILTER (WHERE l.message_id IS NOT NULL AND nullif(trim(m.message_body), '') IS NULL) AS missing_bodies,
            min(m.created_at_utc) AS earliest_timestamp_utc, max(m.created_at_utc) AS latest_timestamp_utc,
            count(*) FILTER (WHERE nullif(trim(m.message_body), '') IS NOT NULL)
                / nullif(count(l.message_id), 0) AS text_availability_rate,
            count(*) FILTER (WHERE m.body_record_count > 0)
                / nullif(count(l.message_id), 0) AS body_join_success_rate
        FROM company_registry c LEFT JOIN message_issuer_links l USING (ticker)
        LEFT JOIN messages m USING (message_id) GROUP BY c.ticker ORDER BY c.ticker
    """)


def publish_tables(db, destination, config, evidence, budget):
    """Write an immutable export after comparing pinned inventory and scan receipts."""
    if db.execute(
        "SELECT count(*) FROM inventory ANTI JOIN receipts USING (key, size)"
    ).fetchone()[0]:
        raise ValueError("A pinned source is missing a complete scan receipt")
    db.execute("""
        CREATE OR REPLACE TEMP VIEW source_object_manifest AS
        SELECT i.*, r.sha256, r.rows, r.scanned_at_utc
        FROM inventory i JOIN receipts r USING (key, size) ORDER BY i.key
    """)
    destination = Path(destination)
    destination.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        staged = Path(tmp) / "export"
        staged.mkdir()
        files = {}
        for table in (*PARQUET_TABLES, *CSV_TABLES):
            file = staged / (
                table + (".parquet" if table in PARQUET_TABLES else ".csv")
            )
            encoding = (
                "FORMAT PARQUET, COMPRESSION ZSTD"
                if table in PARQUET_TABLES
                else "FORMAT CSV, HEADER"
            )
            db.execute(f"COPY {table} TO {literal(file)} ({encoding})")
            files[file.name] = {
                "sha256": file_hash(file),
                "bytes": file.stat().st_size,
                "rows": db.execute(f"SELECT count(*) FROM {table}").fetchone()[0],
            }
        save_json(
            staged / "manifest.json",
            {
                "evidence": evidence,
                "start_utc": config["start_utc"],
                "stop_utc": config["stop_utc"],
                "published_at_utc": now(),
                "source_object_count": files["source_object_manifest.csv"]["rows"],
                "source_payload_ceiling": budget,
                "source_payload_reserved": db.execute(
                    "SELECT sum(reserved_bytes) FROM attempts"
                ).fetchone()[0],
                "files": files,
            },
        )
        staged.rename(destination)


def verify_release(path):
    """Verify a transferred release before importing its tables in notebook 03."""
    path = Path(path)
    manifest = json.loads((path / "manifest.json").read_text())
    expected = {
        *(name + ".parquet" for name in PARQUET_TABLES),
        *(name + ".csv" for name in CSV_TABLES),
    }
    if set(manifest["files"]) != expected:
        raise ValueError(
            "Release manifest is missing tables or contains unexpected entries"
        )
    for name, metadata in manifest["files"].items():
        file = path / name
        if (
            not file.is_file()
            or file.stat().st_size != metadata["bytes"]
            or file_hash(file) != metadata["sha256"]
        ):
            raise ValueError(f"Release file does not match the manifest: {name}")
    return manifest
