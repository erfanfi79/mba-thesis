"""Synthetic fixtures only. No test in this module contacts a remote service."""
import csv
import hashlib
import io
import json
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import pytest

from research_pipeline.audit import choose, run
from research_pipeline.quality import complete_rows, profile
from research_pipeline.s3 import Object, PublicS3

SETTINGS = dict(shards_per_group=3, bytes_per_shard=200, total_sample_bytes=2000)


class Fixture(PublicS3):
    def __init__(self):
        super().__init__("test-bucket", "test/")
        self.data = {
            "test/messages/one.csv": b'message_id,message_body\n000123,"test\nbody"\n',
            "test/unexpected/name.csv": b'message_id,created_at\n000123,invalid\n',
        }
        self.reads = []

    def inventory(self):
        return [Object(k, len(v), '"etag-23"', "2024-01-01", k.split("/")[1])
                for k, v in self.data.items()]

    def read_prefix(self, obj, length):
        self.reads.append(obj.key)
        return self.data[obj.key][:length]


def test_paginated_listing_and_unknown_group():
    client = PublicS3("test", "p/")
    calls = []

    def page(req, limit):
        query = parse_qs(urlparse(req.full_url).query)
        calls.append(query)
        key = "a" if len(calls) == 1 else "b"
        more = "true" if key == "a" else "false"
        return f"""<ListBucketResult xmlns="urn:s3"><Contents><Key>p/actual/{key}.csv</Key>
        <Size>42</Size><ETag>"not-an-md5-2"</ETag><LastModified>date</LastModified></Contents>
        <NextContinuationToken>+/=</NextContinuationToken><IsTruncated>{more}</IsTruncated>
        </ListBucketResult>""".encode()

    with patch.object(client, "_read", side_effect=page):
        objs = client.inventory()
    assert [o.key for o in objs] == ["p/actual/a.csv", "p/actual/b.csv"]
    assert calls[1]["continuation-token"] == ["+/="]
    assert objs[1].size == 42 and objs[1].group == "actual"


def test_repeated_continuation_token():
    with patch.object(PublicS3, "_read", return_value=b"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>x</NextContinuationToken></ListBucketResult>"):
        with pytest.raises(ValueError, match="continuation"):
            PublicS3("test", "").inventory()


def test_selection():
    objs = [Object(str(i), 1, "etag", "date", "g") for i in reversed(range(7))]
    assert [o.key for o in choose(objs, 3)] == ["0", "3", "6"]
    assert len(choose(objs[:1], 3)) == 1


@pytest.mark.parametrize("cut", [b'2,"unfinished\nquoted', b'2,partial', b'2,\xe2\x82'])
def test_range_boundary(cut):
    columns, rows, bad = complete_rows(b'\xef\xbb\xbfmessage_id,body\r\n1,"first\r\nsecond"\r\n' + cut, False)
    assert rows == [{"message_id": "1", "body": "first\r\nsecond"}]
    assert columns == ["message_id", "body"] and bad == 0


def test_complete_file_and_identifier_quality():
    raw = (b'message_id,created_at,symbol,sentiment\n9007199254740993,2020-01-01T10:00:00+02:00,A,\n'
           b'9007199254740993,invalid,B,\n9007199254740993,,B,bullish\nbadwidth')
    cols, rows, broken = complete_rows(raw, True)
    q = profile("symbols", cols, rows, broken)
    assert q["duplicate_id_rows"] == 2 and q["duplicate_message_symbol_rows"] == 1
    assert q["min_date"] == "2020-01-01T08:00:00+00:00" and q["invalid_dates"] == 1
    assert q["min_numeric_id"] == "9007199254740993" and q["matches_documented_schema"] is False
    assert q["wrong_width_rows"] == 1 and q["missing"]["sentiment"] == 2
    assert q["sentiment_values"] == {"bullish": 1}


def test_malformed_complete_file():
    with pytest.raises(csv.Error):
        complete_rows(b'col\n"unclosed\n', True)


def test_modes_resume_and_integrity(tmp_path):
    source = Fixture()
    audit = run(tmp_path, source, SETTINGS, "audit")
    assert audit["status"] == "complete" and not (tmp_path / "data/raw").exists()
    sample = run(tmp_path, source, SETTINGS, "sample")
    assert sample["inventory"]["csv_shards"] == 2
    manifest = tmp_path / "data/manifests/stocktwits_downloads.json"
    initial = manifest.read_bytes()
    for entry in json.loads(initial):
        raw = (tmp_path / entry["local_path"]).read_bytes()
        assert raw == source.data[entry["remote_object_key"]]
        assert hashlib.sha256(raw).hexdigest() == entry["sha256"]
    source.reads.clear()
    assert run(tmp_path, source, SETTINGS, "sample")["status"] == "complete"
    assert not source.reads and manifest.read_bytes() == initial
    p = tmp_path / json.loads(initial)[0]["local_path"]
    p.chmod(0o600)
    p.write_bytes(b"X" * p.stat().st_size)
    result = run(tmp_path, source, SETTINGS, "sample")
    assert result["status"] == "partial" and "checksum mismatch" in str(result["errors"])
    assert p.read_bytes().startswith(b"XXX")
    assert json.loads(manifest.read_text())[-1]["download_status"] == "failed"


def test_budget_precedes_get_and_empty_listing(tmp_path):
    source = Fixture()
    report = run(tmp_path, source, dict(SETTINGS, total_sample_bytes=1), "sample")
    assert report["status"] == "failed" and not source.reads
    source.data.clear()
    assert run(tmp_path, source, SETTINGS, "audit")["status"] == "failed"


def test_listing_failure_is_unknown(tmp_path):
    source = Fixture()
    with patch.object(source, "inventory", side_effect=OSError("service unavailable")):
        report = run(tmp_path, source, SETTINGS, "sample")
    persisted = json.loads((tmp_path / "outputs/reports/stocktwits_feasibility_report.json").read_text())
    assert report == persisted and persisted["inventory"] is None
    assert report["status"] == "failed" and not source.reads


@pytest.mark.parametrize("status,content_range,etag,body", [
    (200, None, '"v"', b"ab"), (206, "bytes 0-1/4", '"v"', b"ab"),
    (206, "bytes 0-1/3", '"old"', b"ab"), (206, "bytes 0-1/3", '"v"', b"a"),
    (206, "bytes 0-1/3", '"v"', b"abc")])
def test_range_integrity(status, content_range, etag, body):
    response = io.BytesIO(body)
    response.status = status
    response.headers = {"ETag": etag, "Content-Range": content_range}
    with patch("research_pipeline.s3.urlopen", return_value=response):
        with pytest.raises(ValueError):
            PublicS3("test", "test/").read_prefix(Object("test/x", 3, '"v"', "", ""), 2)


def test_date_precision_and_multiple_tickers():
    from research_pipeline.quality import ticker_evidence

    rows = [{"message_id": "002", "symbol": "B", "symbol_list": "['B','DAL']", "created_at": "2018-01-03"},
            {"message_id": "003", "symbol": "DAL", "symbol_list": "invalid", "created_at": ""}]
    ids, stats = ticker_evidence(rows, "DAL")
    assert ids == {"002", "003"} and stats["additional_list_matches"] == 1
    assert stats["invalid_symbol_lists"] == stats["scalar_matches"] == 1
    q = profile("symbols", list(rows[0]), rows, 0)
    assert q["min_date"] == "2018-01-03" and q["inferred_types"]["created_at"] == "ISO date"
