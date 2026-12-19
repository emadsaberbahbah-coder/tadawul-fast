"""research_consensus 1.0.1: a chunked answer whose framing is proven on its wire bytes is accepted; every other
framing stays refused, and each refused 200 says why in one word. Real http.client on in-memory wire bytes; offline."""
from __future__ import annotations

import http.client
import io
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_consensus as tv  # noqa: E402

rc = tv.rc
DATA = tv.body([tv.rec(estimate=1.25), tv.rec(code="ZQB.US", estimate=0.5)])


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail("no network or cloud session here")
    monkeypatch.setattr(rc.ams, "_default_opener", fail)
    monkeypatch.setattr(rc.ams, "make_session", fail)


class MemorySocket:
    def __init__(self, wire):
        self.wire = wire

    def makefile(self, mode, *args, **kwargs):
        return io.BytesIO(self.wire)


def response(headers, wire_body, status=b"200 OK"):
    resp = http.client.HTTPResponse(MemorySocket(b"HTTP/1.1 " + status + b"\r\n" + headers + b"\r\n\r\n" + wire_body))
    resp.begin()
    return resp


def chunk(data):
    return b"%x\r\n" % len(data) + data + b"\r\n"


TE = b"Transfer-Encoding: chunked"
WHOLE = chunk(DATA) + b"0\r\n\r\n"
SPLIT = chunk(DATA[:7]) + chunk(DATA[7:40]) + chunk(DATA[40:]) + b"0\r\n\r\n"


def fetch(resp):
    return rc.fetch(rc.public_url(tv.START, tv.END), tv.Opener(resp), lambda: tv.NOW)


@pytest.mark.parametrize("wire", [WHOLE, SPLIT, chunk(DATA) + b"0\r\nX-Trailer: 1\r\n\r\n"], ids=["one", "three", "trailer"])
def test_a_chunked_answer_decoded_to_its_last_chunk_is_accepted(wire):
    got = fetch(response(TE, wire))
    assert got["ok"] is True and got["why"] == "ok" and got["body"] == DATA and got["http"] == 200


def test_a_fixed_length_answer_is_still_accepted():
    got = fetch(response(b"Content-Length: %d" % len(DATA), DATA))
    assert got["ok"] is True and got["why"] == "ok" and got["body"] == DATA


@pytest.mark.parametrize("headers,wire,why", [
    pytest.param(TE, chunk(DATA), "chunks", id="no_last_chunk"),
    pytest.param(TE, chunk(DATA)[:-9], "chunks", id="cut_inside_a_chunk"),
    pytest.param(TE + b"\r\nContent-Length: %d" % len(DATA), WHOLE, "framing", id="two_framings"),
    pytest.param(b"Transfer-Encoding: gzip, chunked", WHOLE, "framing", id="another_coding"),
    pytest.param(b"Transfer-Encoding: chunked, chunked", WHOLE, "framing", id="chunked_twice"),
    pytest.param(b"Transfer-Encoding: chunked,", WHOLE, "framing", id="empty_token"),
    pytest.param(TE + b"\r\n" + TE, WHOLE, "framing", id="header_twice"),
    pytest.param(b"Content-Length: %d" % (len(DATA) + 1), DATA, "framing", id="short_fixed_body"),
    pytest.param(b"Connection: close", DATA, "framing", id="no_framing"),
    pytest.param(TE + b"\r\nContent-Range: bytes 0-9/99", WHOLE, "partial", id="content_range"),
])
def test_every_other_framing_is_refused_with_its_reason(headers, wire, why):
    got = fetch(response(headers, wire))
    assert got["ok"] is False and got["body"] == b"" and got["why"] == why


def test_an_oversize_chunked_answer_is_refused(monkeypatch):
    monkeypatch.setattr(rc, "MAX_BYTES", 20)
    got = fetch(response(TE, WHOLE))
    assert got["ok"] is False and got["why"] == "oversize"


def test_a_non_200_says_status():
    got = fetch(response(b"Content-Length: %d" % len(DATA), DATA, status=b"203 Non-Authoritative"))
    assert got["ok"] is False and got["why"] == "status" and got["http"] == 203


def test_a_raised_exit_says_error():
    class Boom:
        def __init__(self, inner):
            self.inner = inner

        def __enter__(self):
            return self.inner

        def __exit__(self, *exc):
            raise OSError("closing failed")
    got = rc.fetch(rc.public_url(tv.START, tv.END), lambda req, timeout: Boom(response(TE, WHOLE)), lambda: tv.NOW)
    assert got["ok"] is False and got["why"] == "error" and got["body"] == b""


def test_a_chunked_answer_is_recorded_end_to_end(monkeypatch, tmp_path):
    code, rep, arc = tv.run(monkeypatch, tmp_path, tv.Opener(response(TE, SPLIT)), "--write")
    assert code == 0 and rep["recorded"] and rep["attempts"] == 1
    snap, = [r for name, rows in arc.loads if name == rc.TABLE_SNAPS for r in rows]
    assert rc.unpack(snap["body_gz_b64"]) == DATA


def test_each_refused_attempt_records_why(monkeypatch, tmp_path):
    op = tv.Opener(response(TE, chunk(DATA)), response(TE + b"\r\nContent-Length: 5", WHOLE), response(TE, WHOLE))
    code, rep, arc = tv.run(monkeypatch, tmp_path, op, "--write")
    assert code == 0 and rep["recorded"] and rep["attempts"] == 3
    run, = [r for name, rows in arc.loads if name == rc.TABLE_RUNS for r in rows]
    assert json.loads(run["attempts"]) == [
        {"http": 200, "outcome": "not a complete HTTP 200", "why": "chunks"},
        {"http": 200, "outcome": "not a complete HTTP 200", "why": "framing"},
        {"http": 200, "outcome": "accepted"}]


@pytest.mark.parametrize("wire", [
    chunk(DATA) + b"0",                                  # EOF inside the last chunk's line
    chunk(DATA) + b"0\r\n",                              # EOF before the final empty line
    chunk(DATA) + b"0\r\nX-Example: partial",            # EOF inside a trailer
    chunk(DATA)[:-2] + b"xx0\r\n\r\n",                    # a chunk not followed by CRLF
    chunk(DATA) + b"+0\r\n\r\n",                          # a signed size
    chunk(DATA) + b" 0\r\n\r\n",                          # a padded size
    chunk(DATA) + b"0;ext=1\r\n\r\n",                     # an extension
    chunk(DATA) + b"0\r\n\r\nleftover",                   # bytes after the end
    chunk(DATA) + b"0\r\nnot a field\r\n\r\n",           # a malformed trailer
    b"%x\r\n" % (len(DATA) + 5) + DATA + b"\r\n0\r\n\r\n",  # a size larger than the data
    b"",                                                # nothing at all
])
def test_dechunk_refuses_every_incomplete_or_malformed_end(wire):
    assert rc.dechunk(wire) is None
    got = fetch(response(TE, wire))
    assert got["ok"] is False and got["why"] == "chunks" and got["body"] == b""


def test_dechunk_round_trips_valid_framing():
    assert rc.dechunk(WHOLE) == rc.dechunk(SPLIT) == DATA
    assert rc.dechunk(b"0\r\n\r\n") == b""
    assert rc.dechunk(b"A\r\n0123456789\r\na\r\nabcdefghij\r\n0\r\n\r\n") == b"0123456789abcdefghij"


def test_a_response_without_wire_access_is_refused():
    got = fetch(tv.Resp(200, WHOLE, {"Transfer-Encoding": "chunked"}))
    assert got["ok"] is False and got["body"] == b""


def test_an_oversize_wire_is_refused_before_decoding(monkeypatch):
    monkeypatch.setattr(rc, "MAX_WIRE", 30)
    got = fetch(response(TE, WHOLE))
    assert got["ok"] is False and got["why"] == "oversize" and got["body"] == b""


def test_a_real_socket_round_trip_through_urllib():
    """urllib asks Connection: close, so the wire read ends where the server closes; loopback only, no network."""
    import socket
    import threading
    import urllib.request

    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    seen = {}

    def serve():
        conn, _ = srv.accept()
        with conn:
            req = b""
            while b"\r\n\r\n" not in req:
                req += conn.recv(4096)
            seen["close"] = b"connection: close" in req.lower()
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n" + TE + b"\r\n\r\n" + SPLIT)
    t = threading.Thread(target=serve, daemon=True)
    t.start()
    try:
        url = "http://127.0.0.1:%d/api/calendar/earnings" % srv.getsockname()[1]
        direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))      # never through a proxy
        got = rc.fetch(url, lambda req, timeout: direct.open(req, timeout=10), lambda: tv.NOW, timeout=10)
    finally:
        t.join(5)
        srv.close()
    assert seen["close"] is True
    assert got["ok"] is True and got["why"] == "ok" and got["body"] == DATA


# --------------------------------------------------------------------------- review of 51c65812 (own)
@pytest.mark.parametrize("field", [b"Content-Length: 5", b"content-range: bytes 0-1/2", b"Transfer-Encoding: gzip",
                                   b"CONTENT-LENGTH:5"])
def test_a_framing_or_range_trailer_is_refused(field):
    wire = chunk(DATA) + b"0\r\nX-Ok: 1\r\n" + field + b"\r\n\r\n"
    assert rc.dechunk(wire) is None
    got = fetch(response(TE, wire))
    assert got["ok"] is False and got["why"] == "chunks"


@pytest.mark.parametrize("field", [b"Content-Lengths: 5", b"X-Content-Length: 5", b"X-Note: Content-Length: 5"])
def test_names_that_only_resemble_a_framing_field_are_harmless(field):
    assert rc.dechunk(chunk(DATA) + b"0\r\n" + field + b"\r\n\r\n") == DATA


def test_chunked_from_http_10_is_not_proven():
    resp = http.client.HTTPResponse(MemorySocket(b"HTTP/1.0 200 OK\r\n" + TE + b"\r\n\r\n" + WHOLE))
    resp.begin()
    got = fetch(resp)
    assert got["ok"] is False and got["body"] == b"" and got["why"] == "framing"


def test_retrieved_at_is_the_last_byte_not_the_parse(monkeypatch):
    clock = [tv.NOW]
    real = rc.dechunk

    def slow(wire):
        clock[0] += __import__("datetime").timedelta(seconds=30)
        return real(wire)
    monkeypatch.setattr(rc, "dechunk", slow)
    got = rc.fetch(rc.public_url(tv.START, tv.END), tv.Opener(response(TE, WHOLE)), lambda: clock[0])
    assert got["ok"] is True and got["retrieved_at"] == rc._stamp(tv.NOW)
