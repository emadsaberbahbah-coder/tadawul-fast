"""PR 1311, head 6b6cdff1. Offline regression for whole-response replay screening.

Place beside test_research_feeds.py. The PR's World simulates the feeds and archive.
Run with python -m pytest -q tests/test_research_feeds_review_6b6cdff1.py
"""
from __future__ import annotations

import base64
import gzip
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_feeds as tf  # noqa: E402

rf = tf.rf


@pytest.mark.parametrize("encoding", ["utf-8", "utf-16"])
@pytest.mark.parametrize("kind", ["comment", "pi"])
@pytest.mark.parametrize("where", ["before", "after", "inside", "clean"])
def test_whole_document_replay(monkeypatch, tmp_path, encoding, kind, where):
    w = tf.World()
    url = tf.url_of("bls", "cpi.rss")
    text = "Copyright 2026 Example Press. All rights reserved." if where != "clean" else "Synthetic feed v1"
    note = f"<!-- {text} -->" if kind == "comment" else f"<?credit {text}?>"
    root = tf.bls_default().decode("utf-8")
    if where == "inside":
        root = root.replace("</feed>", note + "</feed>")
    elif where == "after":
        root += note
    else:
        root = note + root
    body = (f'<?xml version="1.0" encoding="{encoding}"?>\n' + root).encode(encoding)
    w.bodies[url] = body
    parsed = rf.parse_feed(body, url)
    assert not parsed["error"] and len(parsed["items"]) == 2
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    fetches = [r for r in w.table(rf.TABLE_FETCHES) if r["url"] == url]
    assert len(fetches) == 1 and fetches[0]["ok"]
    fetch = fetches[0]
    assert fetch["response_sha256"] == rf.rc.sha_bytes(body)
    if where == "clean":
        assert fetch["replayable"] and fetch["body_gz_b64"]
        assert gzip.decompress(base64.b64decode(fetch["body_gz_b64"])) == body
    else:
        if fetch["body_gz_b64"]:
            stored = gzip.decompress(base64.b64decode(fetch["body_gz_b64"]))
            assert text not in stored.decode(encoding), "restricted notice survived in the stored response"
        assert not fetch["replayable"] and fetch["body_gz_b64"] is None
