"""Offline review of PR 1307 at 5418eba0.

Run beside test_research_catalyst_edgar.py and the unchanged 335ae6cc file.
Synthetic data only. No SEC, BigQuery, repository or broker access.
If the SQL changes, extend the PR's World.query to implement the new projections,
date predicates and pagination. Keep the behavioral checks below.
"""
from __future__ import annotations

import datetime as dt
import gzip
import http.client
import io
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_catalyst_edgar as tv  # noqa: E402
import test_research_catalyst_edgar_review_335ae6cc as prev  # noqa: E402

ce = tv.ce
D, ACC = "20261217", tv.ACC1
A = ("999001", "ONE", "8-K", D, ACC)
B = ("999002", "TWO", "8-K", D, ACC)
OTHER = ("999002", "TWO", "8-K", D, tv.ACC2)
TENDER = ("999001", "BIDDER", "SC TO-T", D, ACC)
SECONDARY = ("999002", "SUBJECT", "SC 13E3", D, ACC)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*a, **kw):
        pytest.fail("live access attempted")
    monkeypatch.setattr(ce.ams, "make_session", unexpected)
    monkeypatch.setattr(ce.ams, "_default_opener", unexpected)
    monkeypatch.setattr(ce.urllib.request, "urlopen", unexpected)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_dispatch")


def sweep(monkeypatch, w, days=None, *, now=tv.NOW, write=False, carry=False, **kw):
    tv.install(monkeypatch, w)
    return ce.run(object(), "p", "d", "US", tv.UA, days if days is not None else [tv.DAY],
                  opener=kw.pop("opener", w.opener), sleep=kw.pop("sleep", lambda delay: None),
                  now_fn=kw.pop("now_fn", lambda: now), write=write, carry=carry, **kw)


def filing(body):
    return prev.read_filing(body)[0]


def day(res):
    return res["rows"][ce.TABLE_DAYS][0]


# R1. Mixed semantic fields, and a paired correct/incorrect location for the form.
@pytest.mark.parametrize("body", [
    prev.public_style().replace(b"FILED AS OF DATE:", b"<ITEMS>1.01\nFILED AS OF DATE:"),
    tv.submission(ACC).replace(b"<TYPE>8-K\n", b"<TYPE>8-K\nCONFORMED SUBMISSION TYPE:\t425\n", 1),
], ids=["tag-item-in-colon", "colon-form-in-tagged"])
def test_r1_reject_mixed_semantic_fields_without_a_second_accession(body):
    assert filing(body)["status"] == "failed"


@pytest.mark.parametrize("layout", ["colon", "tagged"])
@pytest.mark.parametrize("proper", [True, False], ids=["filing-values-control", "address"])
def test_r1_secondary_form_must_belong_to_filing_values(layout, proper):
    if layout == "colon":
        body = prev.public_style(True).replace(b"SCHEDULE 13D/A", b"SC TO-T")
        section = b"FILING VALUES" if proper else b"BUSINESS ADDRESS"
        body = body.replace(b"FILED BY:", b"\t" + section + b":\n\t\tFORM TYPE:\tSC 13E3\n\nFILED BY:")
    else:
        body = tv.submission(ACC, form="SC TO-T", subject="999002", items=())
        section = b"FILING-VALUES" if proper else b"BUSINESS-ADDRESS"
        block = b"<" + section + b">\n<FORM-TYPE>SC 13E3\n</" + section + b">\n"
        body = body.replace(b"</SUBJECT-COMPANY>", block + b"</SUBJECT-COMPANY>")
    e = {"pairs": {("999001", "SC TO-T"), ("999002", "SC 13E3")}, "date": D}
    row, _ = ce.filing_rows(ACC, e, tv.ok(body), tv.LOG, ce.rc._stamp(tv.NOW), lambda: tv.NOW)
    assert (row["status"] == "complete") is proper, row["reason"]


# R2. An extra envelope or nested submission-level markup cannot disappear as body text.
@pytest.mark.parametrize("before,after", [
    (b"<SEC-HEADER>", b"</SEC-DOCUMENT>\n<SEC-DOCUMENT>x\n<SEC-HEADER>"),
    (b"<TEXT>\n", b"<TEXT>\n<DOCUMENT>\n<TYPE>EX-99.2\n<SEQUENCE>8\n<FILENAME>x.txt\n<TEXT>\n"),
    (b"<html><body>Quarter revenue rose.</body></html>", b"  \t"),
], ids=["extra-envelope", "nested-document", "empty-exhibit"])
def test_r2_invalid_inventory_never_complete(before, after):
    raw = tv.submission(ACC)
    assert before in raw
    assert filing(raw.replace(before, after, 1))["status"] != "complete"


def test_r2_canonicalisation_failure_is_local_to_one_filing(monkeypatch):
    original = ce.content_sha

    def fail_once(filename, raw):
        if b"TEST_CANON_ERROR" in raw:
            raise ValueError("synthetic conversion failure")
        return original(filename, raw)

    monkeypatch.setattr(ce, "content_sha", fail_once)
    index = [A, OTHER]
    w = tv.World({D: tv.daily_index(index)}, tv.full_index(index),
                 {ACC: tv.submission(ACC).replace(b"Results announced.", b"TEST_CANON_ERROR"),
                  tv.ACC2: tv.submission(tv.ACC2, cik="999002")})
    result = sweep(monkeypatch, w, write=True)
    statuses = {f["accession"]: f["status"] for f in result["rows"][ce.TABLE_FILINGS]}
    assert statuses == {ACC: "failed", tv.ACC2: "complete"}
    assert not day(result)["final"]
    assert {d["accession"] for d in result["rows"][ce.TABLE_DOCS]} == {tv.ACC2}


# R3. Decide scope across both sources before filtering an accession's pairs.
@pytest.mark.parametrize("swapped", [False, True], ids=["secondary-in-full", "secondary-in-daily"])
def test_r3_companion_only_on_one_side_still_requires_its_party(monkeypatch, swapped):
    daily, full = ([SECONDARY], [TENDER]) if swapped else ([TENDER], [SECONDARY])
    w = tv.World({D: tv.daily_index(daily)}, tv.full_index(full),
                 {ACC: tv.submission(ACC, form="SC TO-T", items=())})
    result = sweep(monkeypatch, w)
    assert not day(result)["final"]
    row, = result["rows"][ce.TABLE_FILINGS]
    assert json.loads(row["index_pairs"]) == [["999001", "SC TO-T"], ["999002", "SC 13E3"]]
    assert row["status"] == "failed" and not day(result)["collection_complete"]


@pytest.mark.parametrize("form", ["", "8-K "], ids=["blank", "padded"])
def test_r3_bad_form_cannot_turn_a_listing_into_a_final_empty_day(monkeypatch, form):
    index = [("999001", "ONE", form, D, ACC)]
    w = tv.World({D: tv.daily_index(index)}, tv.full_index(index), {ACC: tv.submission(ACC)})
    res = sweep(monkeypatch, w)
    if day(res)["final"]:
        assert form.strip() == "8-K"
        assert [f["accession"] for f in res["rows"][ce.TABLE_FILINGS] if f["status"] == "complete"] == [ACC]


def test_r3_conflicting_last_data_received_cannot_certify(monkeypatch):
    w = tv.standard_world()
    w.daily[D] = w.daily[D].replace(b"Comments:", b"Last Data Received:    Dec 11, 2026\nComments:")
    assert not day(sweep(monkeypatch, w))["final"]


# R4. A corrected index creates a new binding, even when the actual revision is unchanged.
def test_r4_corrected_binding_reuses_one_verified_document_inventory(monkeypatch):
    w = tv.World({D: tv.daily_index([A])}, None, {ACC: tv.submission(ACC, subject="999002")})
    one = sweep(monkeypatch, w, write=True)
    assert not day(one)["final"] and one["report"]["filings"]["complete"] == 1
    original = tv.rows(w, ce.TABLE_DOCS)
    assert len(original) == 4
    w.daily[D], w.full = tv.daily_index([A, B]), tv.full_index([A, B])
    two = sweep(monkeypatch, w, write=True, now=tv.NOW + dt.timedelta(days=1))
    assert day(two)["final"]
    current = tv.rows(w, ce.TABLE_DOCS)
    keys = [(d["accession"], d["revision_id"], d["sequence"]) for d in current]
    assert len(set(keys)) == len(keys) == len(original), "the same canonical inventory was appended twice"


# R5. The session may see an accession before reaching the corresponding daily request.
@pytest.mark.parametrize("both", [True, False], ids=["full-earlier-than-daily", "daily-only-control"])
def test_r5_first_receipt_when_quarter_is_cached(monkeypatch, both):
    earlier = tv.DAY - dt.timedelta(days=1)
    prior = ("999003", "THREE", "10-Q", "20261216", tv.ACC3)
    w = tv.World({"20261216": tv.daily_index([prior], last="Dec 16, 2026"), D: tv.daily_index([A])},
                 tv.full_index([prior, A] if both else [prior]), {ACC: tv.submission(ACC)})
    clock = [tv.NOW]

    def op(req, timeout):
        clock[0] += dt.timedelta(seconds=1)
        return w.opener(req, timeout)

    res = sweep(monkeypatch, w, [earlier, tv.DAY], opener=op, now_fn=lambda: clock[0])
    target = res["rows"][ce.TABLE_DAYS][-1]
    assert target["full_retrieved_at"] < target["retrieved_at"]
    f, = res["rows"][ce.TABLE_FILINGS]
    assert f["first_seen_at"] == target["full_retrieved_at" if both else "retrieved_at"]


def test_r5_committed_index_preserves_sighting_when_submission_deferred(monkeypatch):
    index = [A, OTHER]
    w = tv.World({D: tv.daily_index(index)}, tv.full_index(index),
                 {ACC: tv.submission(ACC), tv.ACC2: tv.submission(tv.ACC2, cik="999002")})
    first = sweep(monkeypatch, w, max_filings=1, write=True)
    assert day(first)["selected"] == 2 and not day(first)["final"]
    second = sweep(monkeypatch, w, now=tv.NOW + dt.timedelta(days=1), write=True)
    f, = [f for f in second["rows"][ce.TABLE_FILINGS] if f["accession"] == tv.ACC2 and f["status"] == "complete"]
    assert f["first_seen_at"] == day(first)["retrieved_at"] < f["retrieved_at"]


# R6. Exercise the actual Python 3.11 response reader. Its chunked mode depends on the wire header.
@pytest.mark.parametrize("header,framed", [
    (b"chunked", True), (b"chunked", False), (b"chunked ", False), (b"chunked,", False)
], ids=["whole-control", "missing-chunks-control", "trailing-space", "empty-token"])
def test_r6_a_gzip_member_cannot_replace_chunk_framing(header, framed):
    z = gzip.compress(b"index", mtime=0)
    payload = ("%x\r\n" % len(z)).encode() + z + b"\r\n0\r\n\r\n" if framed else z
    raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: " + header + b"\r\nContent-Encoding: gzip\r\n\r\n" + payload

    class FakeSocket:
        def makefile(self, *args, **kw):
            return io.BytesIO(raw)

    response = http.client.HTTPResponse(FakeSocket())
    response.begin()
    got = tv.fetch_with(response)
    assert got["ok"] is framed and got["body"] == (b"index" if framed else b"")


@pytest.mark.parametrize("delay", ["0000000121", "1000000000", "121"], ids=["zeros", "large", "ordinary-control"])
def test_r6_503_pause_over_120_ends_requests(monkeypatch, delay):
    w, clock, calls = tv.standard_world(), [tv.NOW], []

    def op(req, timeout):
        calls.append(req.full_url)
        if len(calls) == 1:
            raise prev.http_error(req, 503, delay)
        return w.opener(req, timeout)

    def wait(seconds):
        clock[0] += dt.timedelta(seconds=seconds)

    try:
        sweep(monkeypatch, w, now_fn=lambda: clock[0], opener=op, sleep=wait)
    except ce.Stop:
        pass
    assert len(calls) == 1, "another request was sent despite the long cooldown"


# R7. Exercise forward scheduling separately from explicit historical dispatches.
def scheduled(monkeypatch, w, tmp_path, now):
    tv.install(monkeypatch, w)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    code = ce.main(["--write", "--out", str(tmp_path / "daily.json")], session=object(),
                   opener=w.opener, sleep=lambda delay: None, now_fn=lambda: now)
    assert code == 0
    return tv.rows(w, ce.TABLE_RUNS)[-1]


def test_r7_gap_longer_than_the_rolling_window(monkeypatch, tmp_path):
    w = tv.World()
    first = dt.datetime(2027, 1, 13, 11, 17, tzinfo=dt.timezone.utc)
    scheduled(monkeypatch, w, tmp_path, first)
    w.urls.clear()
    new = scheduled(monkeypatch, w, tmp_path, first + dt.timedelta(days=28))
    # Jan 14 is a normal Thursday after the first run, outside the second run's ten weekdays.
    assert "2027-01-14" in json.loads(new["open_days"]) or any("master.20270114.idx" in u for u in w.urls)


def test_r7_41st_pending_day_is_not_starved_by_40_permanent_gaps(monkeypatch):
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    w = tv.World()
    start = dt.date(2027, 1, 4)
    dates = [start + dt.timedelta(days=i) for i in range(80)]
    closed = ce.load_calendar()["closed"]
    pending = [d for d in dates if d.weekday() < 5 and d.isoformat() not in closed][:41]
    first_time = dt.datetime(2027, 3, 4, 11, 17, tzinfo=dt.timezone.utc)
    seed = sweep(monkeypatch, w, pending, now=first_time, carry=True, write=True)
    assert len(seed["open_days"]) == 41 and pending[-1] == dt.date(2027, 3, 3)
    # Only day 41 has recovered. A well-formed index with zero selected filings can close it.
    other = [("999002", "TWO", "10-Q", "20270303", tv.ACC2)]
    w.daily["20270303"] = tv.daily_index(other, last="Mar 3, 2027")
    w.full = tv.full_index(other, last="March 3, 2027")
    w.urls.clear()
    for i in range(3):
        now = dt.datetime(2027, 4, 6 + i, 11, 17, tzinfo=dt.timezone.utc)
        current = now.date() - dt.timedelta(days=1)
        result = sweep(monkeypatch, w, [current], now=now, carry=True, write=True)
        assert result["report"]["carried"] <= 40
        if "2027-03-03" not in result["open_days"]:
            break
    assert any("master.20270303.idx" in u for u in w.urls)
    assert any(d["index_date"] == "2027-03-03" and d["final"] for d in tv.rows(w, ce.TABLE_DAYS))


def test_r7_no_silent_reset_when_ten_newest_checkpoints_are_invalid(monkeypatch):
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    w = tv.World()
    old = dt.date(2027, 1, 12)
    start = dt.datetime(2027, 1, 13, 11, 17, tzinfo=dt.timezone.utc)
    for i in range(11):
        sweep(monkeypatch, w, [old], now=start + dt.timedelta(days=i), write=True, carry=True)
    manifests = tv.rows(w, ce.TABLE_RUNS)
    assert len(manifests) == 11 and old.isoformat() in json.loads(manifests[0]["open_days"])
    for row in manifests[1:]:
        row["manifest_sha256"] = "0" * 64
    w.urls.clear()
    try:
        res = sweep(monkeypatch, w, [dt.date(2027, 2, 9)], now=start + dt.timedelta(days=28),
                    write=True, carry=True)
    except ce.Stop:
        assert not w.urls and len(tv.rows(w, ce.TABLE_RUNS)) == 11
        return
    assert old.isoformat() in res["open_days"], "a search limit must not certify an empty backlog"
