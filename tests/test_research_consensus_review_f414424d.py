"""PR 1303, f414424d. Synthetic responses, no external I/O, in-memory tables only."""
from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_consensus as tv  # noqa: E402

rc = tv.rc


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("review tests must stay offline")
    monkeypatch.setattr(rc.ams, "make_session", unexpected)
    monkeypatch.setattr(rc.ams, "_default_opener", unexpected)


def read(raw):
    return rc.parse_answer(raw, tv.START, tv.END)


def attempt(*answers):
    return rc.collect(tv.KEY, tv.START, tv.END, tv.Opener(*answers), lambda _: None, lambda: tv.NOW)


def one(rec=None):
    return tv.Resp(200, tv.body([tv.rec() if rec is None else rec]))


def rows_for(archive, table):
    return [r for name, rows in archive.loads if name == table for r in rows]


# R1. A successful, valid-looking response can itself contain a credential.
@pytest.mark.parametrize("where", ["metadata", "escaped_field"])
def test_echo_never_reaches_snapshot_or_projection(monkeypatch, tmp_path, capsys, where):
    if where == "metadata":
        doc = json.loads(tv.body([tv.rec()]))
        doc["request_url"] = rc.CALENDAR_URL + "?api_token=" + tv.KEY
        data = json.dumps(doc).encode()
    else:
        data = tv.body([tv.rec(currency=tv.KEY)]).replace(
            tv.KEY.encode(), ("\\u%04x" % ord(tv.KEY[0]) + tv.KEY[1:]).encode())
        assert tv.KEY.encode() not in data and json.loads(data)["earnings"][0]["currency"] == tv.KEY
    op = tv.Opener(*(tv.Resp(200, data) for _ in range(rc.ATTEMPTS)))
    code, report, arc = tv.run(monkeypatch, tmp_path, op, "--write")
    assert [t for t, _ in arc.loads] == [rc.TABLE_RUNS], "echoed answer reached an evidence table"
    assert code == 1 and report["recorded"] and report["outcome"].startswith("refused")
    assert report["attempts"] == len(op.urls) == rc.ATTEMPTS
    assert tv.KEY not in json.dumps([arc.loads, report, arc.sql]) + capsys.readouterr().out


def test_echo_then_clean_retry_keeps_only_the_clean_bytes(monkeypatch, tmp_path):
    bad, clean = one(tv.rec(currency=tv.KEY)), one()
    code, rep, arc = tv.run(monkeypatch, tmp_path, tv.Opener(bad, clean), "--write")
    assert code == 0 and rep["attempts"] == 2 and rep["recorded"]
    snap, = rows_for(arc, rc.TABLE_SNAPS)
    assert rc.unpack(snap["body_gz_b64"]) == tv.body([tv.rec()])
    assert tv.KEY not in json.dumps(arc.loads)


# R2. One verified response and an unambiguous JSON object at every level.
def test_http_200_without_length_does_not_prove_the_stated_contract():
    no_length = tv.Resp(200, tv.body([tv.rec()]), {})
    res = attempt(no_length, one())
    assert [a["outcome"] == "accepted" for a in res["attempts"]] == [False, True]


def test_failed_transport_exit_cannot_be_an_accepted_503():
    class BrokenExit(tv.Resp):
        def __exit__(self, *args):
            err = OSError("transport failed")
            err.code = 503
            raise err

    res = attempt(BrokenExit(200, tv.body([tv.rec()])), one())
    assert res["http"] == 200 and len(res["attempts"]) == 2
    assert res["attempts"][0]["outcome"] != "accepted"


def test_retrieval_time_is_sampled_at_read_completion():
    clock = [tv.NOW]

    class Timed(tv.Resp):
        def read(self, n=-1):
            clock[0] += dt.timedelta(seconds=1)
            return super().read(n)

        def __exit__(self, *args):
            clock[0] += dt.timedelta(seconds=5)
            return False

    got = rc.fetch(rc.public_url(tv.START, tv.END), tv.Opener(Timed(200, tv.body([]))), lambda: clock[0])
    assert got["ok"] and got["retrieved_at"] == rc._stamp(tv.NOW + dt.timedelta(seconds=1))


@pytest.mark.parametrize("which", ["earnings", "estimate", "nested"])
def test_duplicate_json_members_refuse_the_answer(which):
    raw = tv.body([tv.rec()])
    if which == "earnings":
        raw = raw[:-1] + b', "earnings": []}'
    elif which == "estimate":
        raw = raw.replace(b'"estimate": 1.29', b'"estimate": 1.29, "estim\\u0061te": -0.75')
    else:
        raw = raw[:-1] + b', "meta": {"count": 1, "count": 2}}'
    repeated = []

    def check_pairs(pairs):
        if len(dict(pairs)) != len(pairs):
            repeated.append(True)
        return dict(pairs)

    json.loads(raw, object_pairs_hook=check_pairs)
    assert repeated == [True]
    assert "refused" in read(raw), "the ambiguous response was accepted"


@pytest.mark.parametrize("change", [
    {"report_date": "2026-12-32"}, {"report_date": "2027-02-29"},
    {"report_date": "２０２６-12-22"}, {"code": "ZQA.US "},
], ids=["impossible_in_window", "non_leap_year", "non_ascii", "padded_suffix"])
def test_malformed_is_counted_and_stays_in_bytes_only(change):
    res = read(tv.body([tv.rec(**change), tv.rec()]))
    assert res["counts"]["malformed"] == 1
    assert res["counts"]["us_with_estimate"] == 1 and [r["ordinal"] for r in res["rows"]] == [1]


# R3. A published run must prove the bytes, every selected field and the run id.
@pytest.mark.parametrize("fault", ["null_to_empty", "empty_to_null", "missing_null", "run_id"])
def test_readback_must_match(monkeypatch, tmp_path, fault):
    arc, hit = tv.Archive(), []
    target = rc.TABLE_RUNS if fault == "run_id" else rc.TABLE_ROWS

    def tamper(table, rows):
        if table == target and rows:
            hit.append(table)
            row = dict(rows[0])
            if fault == "run_id":
                row["consensus_run"] = "rc-20250101T000000Z-00000000"
            elif fault == "missing_null":
                assert row.pop("currency") is None
            else:
                row["currency"] = "" if fault == "null_to_empty" else None
            return [row]
        return rows

    arc.tamper = tamper
    rec = tv.rec(currency="" if fault == "empty_to_null" else None)
    code, rep, arc = tv.run(monkeypatch, tmp_path, tv.Opener(one(rec)), "--write", arc=arc)
    assert hit and rep["outcome"] == "accepted"
    assert code == 1 and rep["recorded"] is False
    if target == rc.TABLE_ROWS:
        assert not rows_for(arc, rc.TABLE_RUNS)


@pytest.mark.parametrize("fault", ["missing", "extra", "foreign_run", "different_valid_body"])
def test_byte_verification_is_bound_to_the_snapshot(monkeypatch, tmp_path, fault):
    arc, reads, unpacked = tv.Archive(), [], []
    unpack = rc.unpack

    def trace(packed):
        if reads:
            unpacked.append(packed)
        return unpack(packed)

    monkeypatch.setattr(rc, "unpack", trace)

    def tamper(table, rows):
        if table != rc.TABLE_SNAPS or not rows:
            return rows
        reads.append(rows[0]["body_gz_b64"])
        if len(reads) == 1:
            return rows
        if fault == "missing":
            return []
        if fault == "extra":
            return rows + [dict(rows[0])]
        if fault == "foreign_run":
            return [dict(rows[0], consensus_run="rc-20250101T000000Z-00000000")]
        other = tv.body([tv.rec(estimate=-0.75)])
        return [dict(rows[0], body_gz_b64=rc.gz_b64(other), body_bytes=str(len(other)),
                     body_sha256=rc.sha_bytes(other))]

    arc.tamper = tamper
    code, rep, arc = tv.run(monkeypatch, tmp_path, tv.Opener(one()), "--write", arc=arc)
    assert reads and rep["outcome"] == "accepted"
    if len(reads) == 1:  # Also accept a single checked read, with actual unpacking of its returned bytes.
        assert reads[0] in unpacked and code == 0 and rep["recorded"]
    else:
        assert code == 1 and rep["recorded"] is False
        assert not rows_for(arc, rc.TABLE_RUNS)


# Controls. Ordinary list duplicates, NULL, exact text and refusal accounting still work.
def test_control_list_duplicates_are_real_records():
    got = read(tv.body([tv.rec(), tv.rec(estimate=-0.75)]))
    assert got["counts"]["duplicates"] == 1
    assert [r["estimate"] for r in got["rows"]] == ["1.29", "-0.75"]


def test_control_valid_leap_date_is_kept_outside_window():
    got = read(tv.body([tv.rec(day="2028-02-29")]))
    assert got["counts"]["outside_window"] == 1 and got["rows"][0]["report_date"] == "2028-02-29"


def test_control_number_spelling_survives():
    raw = tv.body([tv.rec()]).replace(b"1.29", b"-0.0012300e+5")
    assert read(raw)["rows"][0]["estimate"] == "-0.0012300e+5"


def test_control_null_and_empty_each_round_trip(monkeypatch, tmp_path):
    data = tv.body([tv.rec(currency=None), tv.rec(currency="")])
    code, rep, arc = tv.run(monkeypatch, tmp_path, tv.Opener(tv.Resp(200, data)), "--write")
    assert code == 0 and rep["recorded"]
    assert [r["currency"] for r in rows_for(arc, rc.TABLE_ROWS)] == [None, ""]
    assert rc.unpack(rows_for(arc, rc.TABLE_SNAPS)[0]["body_gz_b64"]) == data


def test_control_failed_collection_is_recorded_without_data(monkeypatch, tmp_path):
    op = tv.Opener(*(tv.Resp(503, b"unavailable") for _ in range(rc.ATTEMPTS)))
    code, rep, arc = tv.run(monkeypatch, tmp_path, op, "--write")
    assert code == 1 and rep["recorded"] and rep["outcome"].startswith("refused")
    assert [table for table, _ in arc.loads] == [rc.TABLE_RUNS]
