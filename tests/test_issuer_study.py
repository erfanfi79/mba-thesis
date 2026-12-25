"""Verify exact-ID body loading through the issuer pilot and its checkpoint."""

import json

from research_pipeline.pilots.issuer.workflow import connect, ingest
from research_pipeline.storage.raw import file_hash


def test_issuer_import_preserves_exact_id_and_body_across_resume(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    metadata = source / "metadata.csv"
    bodies = source / "bodies.csv"
    message_id = "009007199254740993"
    body = "first, line\nsecond\rliteral"
    metadata.write_text(
        "message_id,user_id,created_at,sentiment,parent_message_id,"
        "in_reply_to_message_id,symbol_list\n"
        f"{message_id},demo,2021-02-01T00:00:00Z,,,,['AAA']\n"
    )
    bodies.write_bytes(f'message_id,message_body\n{message_id},"{body}"\n'.encode())
    receipts = [
        {
            "remote_object_key": f"archive/{group}/{path.name}",
            "local_path": path.name,
            "file_size": path.stat().st_size,
            "sha256": file_hash(path),
        }
        for group, path in (("feature_wo_messages", metadata), ("messages", bodies))
    ]
    (source / "stocktwits_receipts.json").write_text(json.dumps(receipts))

    output = tmp_path / "results"
    ranking = ingest(source, output).read_bytes()
    assert ingest(source, output).read_bytes() == ranking
    with connect(output / "checkpoint.duckdb") as db:
        assert db.execute("SELECT * FROM bodies").fetchall() == [
            ("archive/messages/bodies.csv", message_id, body)
        ]
        assert db.execute("SELECT count(*) FROM receipts").fetchone() == (2,)
