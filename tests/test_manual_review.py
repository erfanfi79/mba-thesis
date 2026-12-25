import errno
import os

import pytest

from research_pipeline.acquisition import Archive
from research_pipeline.manual_review import redact, validate


def test_exact_quotes_and_ids():
    posts = [{"id": "P1", "text": "Apple faces a lawsuit"}]
    result = dict(
        id="P1",
        status="exposure",
        category="legal",
        evidence="a lawsuit",
        cause="claim",
        effect="unknown",
        certainty="reported",
        note_fa="ادعا",
    )
    assert validate(posts, [result]) == [result]
    for changes in ({"evidence": "invented"}, {"id": "P2"}, {"status": "unrelated"}):
        with pytest.raises(ValueError):
            validate(posts, [result | changes])
    with pytest.raises(ValueError):
        validate(posts, [])
    assert redact("@name $AAPL https://example.com") == "[user] $AAPL [link]"


def test_raw_publication_without_hardlinks(tmp_path, monkeypatch):
    def unsupported(*args):
        raise OSError(errno.EOPNOTSUPP, "no hardlinks")

    monkeypatch.setattr(os, "link", unsupported)
    archive = Archive(tmp_path)
    for _ in range(2):
        receipt = archive.capture(
            "test", "local", "stocktwits", "test.csv", lambda: iter([b"abc"])
        )
        assert (tmp_path / receipt["local_path"]).read_bytes() == b"abc"
