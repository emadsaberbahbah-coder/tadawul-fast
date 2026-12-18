"""PR 1303 at 20d99556. Real http.client decoding on in-memory wire bytes only."""
from __future__ import annotations

import http.client
import io
import json
import sys
import urllib.parse
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_consensus as tv  # noqa: E402

rc = tv.rc
EARLY = tv.body([tv.rec(estimate=1.25)])
CLEAN = tv.body([tv.rec(estimate=2.50)])
TE = b"Transfer-Encoding: chunked"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail("no network or cloud session in a review test")
    monkeypatch.setattr(rc.ams, "_default_opener", fail)
    monkeypatch.setattr(rc.ams, "make_session", fail)


class MemorySocket:
    def __init__(self, wire):
        self.wire = wire

    def makefile(self, mode, *args, **kwargs):
        assert mode == "rb"
        return io.BytesIO(self.wire)


def response(headers, wire_body):
    wire = b"HTTP/1.1 200 OK\r\n" + headers + b"\r\n\r\n" + wire_body
    resp = http.client.HTTPResponse(MemorySocket(wire))
    resp.begin()
    assert resp.status == 200
    return resp


def fixed(data):
    return response(b"Content-Length: %d" % len(data), data)


def chunk(data):
    return b"%x\r\n" % len(data) + data + b"\r\n"


def kept(arc, table):
    return [r for name, rows in arc.loads if name == table for r in rows]


def assert_clean_retry(monkeypatch, tmp_path, first):
    op = tv.Opener(first, fixed(CLEAN))
    code, rep, arc = tv.run(monkeypatch, tmp_path, op, "--write")
    assert code == 0 and rep["recorded"]
    snap, = kept(arc, rc.TABLE_SNAPS)
    assert rc.unpack(snap["body_gz_b64"]) == CLEAN, "the first, invalid response became the archive"
    assert rep["attempts"] == len(op.urls) == 2
    assert [r["estimate"] for r in kept(arc, rc.TABLE_ROWS)] == ["2.5"]
    run, = kept(arc, rc.TABLE_RUNS)
    assert [a["outcome"] == "accepted" for a in json.loads(run["attempts"])] == [False, True]


# R1. A JSON value accepted by the archiver must have been checked for echoes.
@pytest.mark.parametrize("form", ["large_integer", "escaped_percent", "lowercase_hex"])
def test_credential_echo_is_refused_before_any_evidence_load(monkeypatch, tmp_path, capsys, form):
    if form == "large_integer":
        # Keep the test deterministic even in a process with a non-default integer limit.
        original = sys.get_int_max_str_digits()
        key = tv.KEY
        escaped = tv.body([tv.rec(currency=key)]).replace(key.encode(), br"\u006b" + key[1:].encode())
        assert json.loads(escaped)["earnings"][0]["currency"] == key
        data = escaped[:-1] + b',"extra":' + b"9" * 5000 + b"}"
    else:
        key = "k+y/0=="
        encoded = urllib.parse.quote(key, safe="")
        if form == "lowercase_hex":
            encoded = encoded.lower()
        data = tv.body([tv.rec(currency=encoded)])
        if form == "escaped_percent":
            data = data.replace(b"%", br"\u0025")
        assert urllib.parse.unquote(json.loads(data)["earnings"][0]["currency"]) == key
    assert key.encode() not in data
    monkeypatch.setattr(tv, "KEY", key)
    try:
        if form == "large_integer":
            sys.set_int_max_str_digits(4300)
        op = tv.Opener(*(fixed(data) for _ in range(rc.ATTEMPTS)))
        code, rep, arc = tv.run(monkeypatch, tmp_path, op, "--write")
    finally:
        if form == "large_integer":
            sys.set_int_max_str_digits(original)
    assert [name for name, _ in arc.loads] == [rc.TABLE_RUNS], "credential-bearing answer stored"
    assert code == 1 and rep["recorded"] and rep["outcome"].startswith("refused")
    assert len(op.urls) == rep["attempts"] == rc.ATTEMPTS
    row, = kept(arc, rc.TABLE_RUNS)
    assert row["snapshots_rows"] == row["rows_rows"] == 0
    assert len(json.loads(row["attempts"])) == rc.ATTEMPTS
    visible = json.dumps([arc.loads, rep, arc.sql]) + capsys.readouterr().out
    assert key not in urllib.parse.unquote(visible)


# R2. A decoded JSON document does not prove complete HTTP framing.
@pytest.mark.parametrize("header,wire", [
    pytest.param(TE, chunk(EARLY) + b"0", id="eof_inside_last_chunk_line"),
    pytest.param(TE, chunk(EARLY) + b"0\r\n", id="eof_before_final_empty_line"),
    pytest.param(TE, chunk(EARLY) + b"0\r\nX-Example: partial", id="eof_inside_trailer"),
    pytest.param(TE, chunk(EARLY)[:-2] + b"xx0\r\n\r\n", id="bad_chunk_separator"),
    pytest.param(TE, chunk(EARLY) + b"+0\r\n\r\n", id="invalid_size_line"),
    pytest.param(TE + b" ", EARLY, id="header_ows_but_body_has_no_chunks"),
])
def test_invalid_first_response_never_wins(monkeypatch, tmp_path, header, wire):
    assert_clean_retry(monkeypatch, tmp_path, response(header, wire))


# Controls for each safe policy. Valid chunking may be disabled for the entire version.
def test_control_fixed_length_round_trip(monkeypatch, tmp_path):
    code, rep, arc = tv.run(monkeypatch, tmp_path, tv.Opener(fixed(CLEAN)), "--write")
    assert code == 0 and rep["recorded"] and rep["attempts"] == 1
    snap, = kept(arc, rc.TABLE_SNAPS)
    assert rc.unpack(snap["body_gz_b64"]) == CLEAN


@pytest.mark.parametrize("header,wire", [
    pytest.param(TE, chunk(EARLY), id="no_last_chunk"),
    pytest.param(TE, chunk(EARLY)[:-8], id="cut_inside_data"),
    pytest.param(TE + b"\r\nContent-Length: %d" % len(EARLY),
                 chunk(EARLY) + b"0\r\n\r\n", id="conflicting_framing"),
    pytest.param(b"Content-Length: %d" % (len(EARLY) + 1), EARLY, id="short_body"),
])
def test_control_known_bad_responses_retry(monkeypatch, tmp_path, header, wire):
    assert_clean_retry(monkeypatch, tmp_path, response(header, wire))


def test_control_clean_chunked_is_consistent_or_length_only(monkeypatch, tmp_path):
    # The two valid streams differ only in their chunk boundaries.
    wire1 = chunk(EARLY) + b"0\r\n\r\n"
    wire2 = chunk(EARLY[:10]) + chunk(EARLY[10:]) + b"0\r\n\r\n"
    decisions = []
    for wire in (wire1, wire2):
        op = tv.Opener(response(TE, wire), fixed(CLEAN))
        code, rep, arc = tv.run(monkeypatch, tmp_path, op, "--write")
        assert code == 0 and rep["recorded"]
        snap, = kept(arc, rc.TABLE_SNAPS)
        decisions.append((rep["attempts"], rc.unpack(snap["body_gz_b64"])))
    assert decisions in ([(1, EARLY)] * 2, [(2, CLEAN)] * 2)


def test_control_case_distinct_value_survives(monkeypatch, tmp_path):
    key = "K+y/0=="
    monkeypatch.setattr(tv, "KEY", key)
    unrelated = tv.body([tv.rec(currency="k%2by%2f0%3d%3d")])
    code, rep, arc = tv.run(monkeypatch, tmp_path, tv.Opener(fixed(unrelated)), "--write")
    assert code == 0 and rep["recorded"] and rep["attempts"] == 1
    assert kept(arc, rc.TABLE_ROWS)[0]["currency"] == "k%2by%2f0%3d%3d"
