"""PR 1314 at 51c65812. Place beside the consensus tests and run with pytest.

All responses are synthetic HTTPResponse objects over memory streams.
The archive is the existing in-memory test double. No external I/O.
"""
from __future__ import annotations

import datetime as dt
import http.client
import io
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_consensus as tv  # noqa: E402
import test_research_consensus_review_20d99556 as old  # noqa: E402

rc = tv.rc
URL = rc.public_url(tv.START, tv.END)
DATA = tv.body([tv.rec(estimate=1.25)])
CLEAN = tv.body([tv.rec(estimate=2.50)])
CHUNKS = old.chunk(DATA[:11]) + old.chunk(DATA[11:]) + b"0\r\n"
RANGE = b"Content-Range: bytes 0-%d/%d" % (len(DATA) - 1, len(DATA) + 100)
CONFLICTS = [
    pytest.param(RANGE, id="range"),
    pytest.param(b"cOnTeNt-LeNgTh: 900", id="length"),
    pytest.param(b"TRANSFER-encoding: gzip", id="coding"),
]


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail("unexpected live access")

    monkeypatch.setattr(rc.ams, "_default_opener", fail)
    monkeypatch.setattr(rc.ams, "make_session", fail)


def framed(*trailers, version=b"1.1"):
    raw = b"HTTP/" + version + b" 200 OK\r\n" + old.TE + b"\r\n\r\n" + CHUNKS
    raw += b"".join(field + b"\r\n" for field in trailers) + b"\r\n"
    response = http.client.HTTPResponse(old.MemorySocket(raw))
    response.begin()
    assert response.status == 200
    return response


def fetch(response):
    return rc.fetch(URL, tv.Opener(response), lambda: tv.NOW)


@pytest.mark.parametrize("field", CONFLICTS)
@pytest.mark.parametrize("preceding", [(), (b"X-Receipt: 1",)], ids=["first", "later"])
def test_conflicting_trailer_refuses_the_answer(field, preceding):
    got = fetch(framed(*preceding, field))
    assert not got["ok"] and got["body"] == b""
    assert got["why"] in {"chunks", "partial", "framing"}


@pytest.mark.parametrize("field", CONFLICTS)
def test_only_the_clean_retry_enters_the_archive(monkeypatch, tmp_path, field):
    op = tv.Opener(framed(field), old.fixed(CLEAN))
    code, report, arc = tv.run(monkeypatch, tmp_path, op, "--write")
    assert code == 0 and report["recorded"]
    snap, = old.kept(arc, rc.TABLE_SNAPS)
    assert rc.unpack(snap["body_gz_b64"]) == CLEAN
    assert [row["estimate"] for row in old.kept(arc, rc.TABLE_ROWS)] == ["2.5"]
    run, = old.kept(arc, rc.TABLE_RUNS)
    first, last = json.loads(run["attempts"])
    assert first["why"] in {"chunks", "partial", "framing"}
    assert last["outcome"] == "accepted" and len(op.urls) == 2


def test_three_range_trailers_leave_a_failure_record_only(monkeypatch, tmp_path):
    op = tv.Opener(*(framed(RANGE) for _ in range(rc.ATTEMPTS)))
    code, report, arc = tv.run(monkeypatch, tmp_path, op, "--write")
    assert code == 1 and report["recorded"] and report["attempts"] == rc.ATTEMPTS
    assert [table for table, _ in arc.loads] == [rc.TABLE_RUNS]


def test_http_10_cannot_prove_a_chunked_message():
    response = framed(version=b"1.0")
    assert response.version == 10
    got = fetch(response)
    assert not got["ok"] and got["body"] == b""


@pytest.mark.parametrize("complete", [True, False], ids=["accepted", "refused"])
def test_retrieved_at_excludes_time_spent_parsing_chunks(monkeypatch, complete):
    clock = [tv.NOW]
    original = rc.dechunk
    parsed = []

    class TimedWire(io.BytesIO):
        def read(self, n=-1):
            data = super().read(n)
            clock[0] += dt.timedelta(seconds=1)
            return data

    def delayed(wire):
        parsed.append(True)
        clock[0] += dt.timedelta(seconds=7)
        return original(wire)

    monkeypatch.setattr(rc, "dechunk", delayed)
    response = framed()
    response.fp = TimedWire(CHUNKS + (b"\r\n" if complete else b""))
    got = rc.fetch(URL, tv.Opener(response), lambda: clock[0])
    assert parsed and got["ok"] is complete
    assert got["retrieved_at"] == rc._stamp(tv.NOW + dt.timedelta(seconds=1))


@pytest.mark.parametrize("fields", [
    (), (b"X-Receipt: 1",), (b"X-Receipt: 1", b"X-Note: Content-Range is just text"),
])
def test_benign_trailers_do_not_change_the_body(fields):
    got = fetch(framed(*fields))
    assert got["ok"] and got["body"] == DATA and got["why"] == "ok"


def test_http_10_fixed_length_is_still_usable():
    raw = b"HTTP/1.0 200 OK\r\nContent-Length: %d\r\n\r\n" % len(DATA) + DATA
    response = http.client.HTTPResponse(old.MemorySocket(raw))
    response.begin()
    got = fetch(response)
    assert got["ok"] and got["body"] == DATA
