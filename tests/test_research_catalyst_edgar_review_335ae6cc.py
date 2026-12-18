"""PR 1307, 335ae6cc. Put beside test_research_catalyst_edgar.py and run with pytest.

All issuers and filings here are invented. Header layouts follow the SEC .txt
submissions 0001018724-26-000038 and 0001213900-26-116089. No network or cloud.
The PR's World models REST reads. Teach that adapter any new projections (for
example a fresh SQL hash of the stored payload) or state columns on refactoring.
Keep the behavioral assertions. All dates below are synthetic test inputs.
"""
from __future__ import annotations

import datetime as dt
import gzip
import http.client
import io
import json
import sys
import urllib.error
from email.message import Message
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_catalyst_edgar as tv  # noqa: E402

ce = tv.ce
ACC, D = tv.ACC1, "20261217"
A = ("999001", "ONE", "8-K", D, ACC)
B = ("999002", "TWO", "8-K", D, ACC)
C = ("999001", "ONE", "425", D, ACC)
DAILY = ce.DAILY_URL.format(y=2026, q=4, d=D)
FULL = ce.FULL_URL.format(y=2026, q=4)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*args, **kw):
        pytest.fail("a live request was attempted")
    monkeypatch.setattr(ce.ams, "make_session", unexpected)
    monkeypatch.setattr(ce.ams, "_default_opener", unexpected)
    monkeypatch.setattr(ce.urllib.request, "urlopen", unexpected)


def read_filing(body, **kw):
    return ce.filing_rows(ACC, tv.entry(**kw), tv.ok(body), tv.LOG,
                          "2026-12-18T11:17:00.000000Z", lambda: tv.NOW + dt.timedelta(seconds=2))


def world(daily, full, **submission_args):
    return tv.World({D: tv.daily_index(daily)}, tv.full_index(full), {ACC: tv.submission(ACC, **submission_args)})


def collect(monkeypatch, w, *, now=tv.NOW, write=False, opener=None, sleep=None, now_fn=None):
    tv.install(monkeypatch, w)
    return ce.run(object(), "p", "d", "US", tv.UA, [tv.DAY], write=write,
                  opener=opener or w.opener, sleep=sleep or (lambda delay: None), now_fn=now_fn or (lambda: now))


def day(res):
    return res["rows"][ce.TABLE_DAYS][0]


# R1. The complete submission is a different representation from .hdr.sgml.
def public_style(ownership=False):
    def party(role, name, cik):
        return (f"{role}:\n\n\tCOMPANY DATA:\n\t\tCOMPANY CONFORMED NAME:\t\t\t{name}\n"
                f"\t\tCENTRAL INDEX KEY:\t\t\t{cik}\n\n")
    if ownership:
        form = "SCHEDULE 13D/A"
        items = ""
        parties = party("SUBJECT COMPANY", "TWO", "0000999002") + party("FILED BY", "ONE", "0000999001")
        fn, text = "primary_doc.xml", "<XML>\n<data><amount>20</amount></data>\n</XML>"
    else:
        form = "8-K"
        items = ("CONFORMED PERIOD OF REPORT:\t20261216\n"
                 "ITEM INFORMATION:\t\tResults of Operations and Financial Condition\n"
                 "ITEM INFORMATION:\t\tFinancial Statements and Exhibits\n")
        parties = party("FILER", "ONE", "0000999001")
        fn, text = "main.htm", "<html><body>Quarterly results.</body></html>"
    return (f"<SEC-DOCUMENT>{ACC}.txt : {D}\n<SEC-HEADER>{ACC}.hdr.sgml : {D}\n"
            f"<ACCEPTANCE-DATETIME>20261217094530\nACCESSION NUMBER:\t\t{ACC}\n"
            f"CONFORMED SUBMISSION TYPE:\t{form}\nPUBLIC DOCUMENT COUNT:\t\t1\n"
            f"{items}FILED AS OF DATE:\t\t{D}\nDATE AS OF CHANGE:\t\t{D}\n\n{parties}"
            f"</SEC-HEADER>\n<DOCUMENT>\n<TYPE>{form}\n<SEQUENCE>1\n<FILENAME>{fn}\n"
            f"<TEXT>\n{text}\n</TEXT>\n</DOCUMENT>\n</SEC-DOCUMENT>\n").encode()


def test_r1_complete_submission_8k_and_priority_items():
    row, docs = read_filing(public_style())
    assert row["status"] == "complete", row["reason"]
    assert row["published_at"] == "2026-12-17" and row["accepted_at"] == "2026-12-17T14:45:30.000000Z"
    assert set(json.loads(row["priority_items"])) == {"2.02", "9.01"}
    assert len(json.loads(row["items"])) == 2
    assert [(p["role"], p["cik"]) for p in json.loads(row["parties"])] == [("FILER", "999001")]
    assert len(docs) == 1 and docs[0]["disposition"] == "kept"


def test_r1_complete_submission_ownership_roles():
    row, docs = read_filing(public_style(True), form="SCHEDULE 13D/A", ciks=("999001", "999002"))
    assert row["status"] == "complete", row["reason"]
    assert {(p["role"], p["cik"]) for p in json.loads(row["parties"])} == {
        ("SUBJECT-COMPANY", "999002"), ("FILED-BY", "999001")}
    assert len(docs) == 1 and docs[0]["disposition"] == "kept"


def test_r1_wrong_accession_in_public_header_still_fails():
    body = public_style().replace(b"ACCESSION NUMBER:\t\t" + ACC.encode(),
                                  b"ACCESSION NUMBER:\t\t" + tv.ACC2.encode())
    row, docs = read_filing(body)
    assert row["status"] == "failed" and not docs


# R2. Primary, inventory boundaries, field validation and canonicalization.
@pytest.mark.parametrize("body", [
    tv.submission(ACC, docs=[]),
    tv.submission(ACC, docs=[("EX-99.1", "2", "deck.htm", "DECK", "slides")]),
    tv.submission(ACC, docs=[("8-K", "1", "main.htm", "FORM", "  ")]),
    tv.submission(ACC).replace(b"<FILENAME>main.htm", b"<FILENAME>main.htm\n<FILENAME>other.htm"),
    tv.submission(ACC).replace(b"</SEC-DOCUMENT>", b"</DOCUMENT>\n</SEC-DOCUMENT>"),
    tv.submission(ACC, accepted="20260230173234"),
    tv.submission(ACC, count="\xb2"),
], ids=["zero-docs", "exhibit-only", "blank-primary", "two-filenames", "extra-close", "bad-time", "bad-count"])
def test_r2_bad_submission_is_a_failed_row(body):
    row, docs = read_filing(body)
    assert row["status"] == "failed" and row["reason"] and not docs


def test_r2_crlf_keeps_exact_text_bytes():
    body = tv.submission(ACC).replace(b"\n", b"\r\n")
    row, docs = read_filing(body)
    assert row["status"] == "complete", row["reason"]
    assert docs[0]["raw_sha256"] == ce.rc.sha_bytes(body.split(b"<TEXT>", 1)[1].split(b"</TEXT>", 1)[0])


@pytest.mark.parametrize("file_name,before,after", [
    ("release.txt", "Revenue < 20 for quarter > 5", "Revenue < 30 for quarter > 5"),
    ("data.xml", '<data><value currency="USD">100</value></data>',
     '<data><value currency="EUR">100</value></data>'),
])
def test_r2_material_non_html_edit_changes_revision(file_name, before, after):
    def revision(x):
        docs = [("8-K", "1", "main.htm", "FORM", "<p>Report</p>"), ("EX-99.1", "2", file_name, "DETAIL", x)]
        f, ds = read_filing(tv.submission(ACC, docs=docs))
        assert f["status"] == "complete" and ds[1]["disposition"] == "kept"
        return f["revision_id"], ds[1]["content_sha256"], ds[1]["raw_sha256"]
    x, y = revision(before), revision(after)
    assert x[2] != y[2]
    assert x[0] != y[0] and x[1] != y[1]


def test_r2_control_html_formatting_only():
    assert ce.content_sha("a.htm", b"<p>One   two</p>")[1] == ce.content_sha("a.htm", b"<div>One two</div>")[1]


# R3. Reconcile bindings even for identical accession sets.
@pytest.mark.parametrize("daily,full", [
    ([A], [A, B]), ([A], [B]), ([A], [C]), ([A, B], [A]),
    ([A, ("999001", "ONE", "S-4", D, ACC)], [A, ("999001", "ONE", "S-4", D, ACC)]),
], ids=["added-cik", "replaced-cik", "form", "removed-cik", "inconsistent-form-within-index"])
def test_r3_disagreeing_bindings_never_final(monkeypatch, daily, full):
    res = collect(monkeypatch, world(daily, full, subject="999002" if B in daily else None))
    assert not day(res)["final"], "comparing accession sets misses the form or CIK disagreement"


@pytest.mark.parametrize("bad_date", ["20260231", "20261218"])
def test_r3_full_index_cannot_certify_with_impossible_or_post_cutoff_date(monkeypatch, bad_date):
    other = ("999003", "THREE", "425", bad_date, tv.ACC3)
    assert not day(collect(monkeypatch, world([A], [A, other])))["final"]


def test_r3_control_two_ciks_one_fetch(monkeypatch):
    w = world([A, B], [B, A], subject="999002")
    res = collect(monkeypatch, w)
    assert day(res)["final"] and len([u for u in w.urls if u.endswith(".txt")]) == 1


@pytest.mark.parametrize("new", [[A, B], [C]], ids=["new-cik", "changed-form"])
def test_r3_prior_complete_filing_cannot_certify_changed_listing(monkeypatch, new):
    w = world([A], [A])
    w.full = None
    one = collect(monkeypatch, w, write=True)
    assert not day(one)["final"] and one["report"]["filings"]["complete"] == 1
    w.daily[D], w.full = tv.daily_index(new), tv.full_index(new)
    two = collect(monkeypatch, w, write=True)
    assert not day(two)["final"] and not day(two)["collection_complete"]


# R4. Verify the actual payload and all external dependencies of a final day.
@pytest.mark.parametrize("damage", ["replace", "remove", "inject-listed"])
def test_r4_digest_column_unchanged_but_actual_body_changed(monkeypatch, damage):
    w = tv.standard_world()
    assert day(collect(monkeypatch, w, write=True))["final"]
    docs = tv.rows(w, ce.TABLE_DOCS)
    if damage == "inject-listed":
        next(d for d in docs if d["disposition"] == "listed")["body_gz_b64"] = docs[0]["body_gz_b64"]
    else:
        docs[0]["body_gz_b64"] = docs[1]["body_gz_b64"] if damage == "replace" else None
    w.urls.clear()
    collect(monkeypatch, w, write=True)
    assert any(u.endswith(".txt") for u in w.urls), "damaged origin skipped as final"


@pytest.mark.parametrize("damage", [True, False], ids=["lost-origin", "intact-control"])
def test_r4_day_depends_on_a_filing_committed_in_an_earlier_run(monkeypatch, damage):
    w = tv.standard_world()
    full, w.full = w.full, None
    first = collect(monkeypatch, w, write=True)
    assert not day(first)["final"] and first["report"]["filings"]["complete"] == 1
    w.full = full
    second = collect(monkeypatch, w, write=True)
    assert day(second)["final"] and second["report"]["filings"]["complete"] == 0
    if damage:
        tv.rows(w, ce.TABLE_RUNS)[0]["manifest_sha256"] = "0" * 64
    w.urls.clear()
    collect(monkeypatch, w, write=True)
    assert bool([u for u in w.urls if u.endswith(".txt")]) == damage, "revalidate the filing's own origin"


def test_r4_wrong_run_id_returned_at_publication(monkeypatch):
    w = tv.standard_world()
    w.tamper = lambda t, rows: [dict(r, edgar_run="ce-20261218T120000Z-deadbeef") for r in rows] \
        if t == ce.TABLE_RUNS else rows
    with pytest.raises(ce.Stop):
        collect(monkeypatch, w, write=True)


# R5. Record the receipt of the source that actually contained the accession.
def test_r5_full_only_uses_full_receipt(monkeypatch):
    other = ("999003", "THREE", "425", D, tv.ACC3)
    w = world([A], [A, other])
    w.subs[tv.ACC3] = tv.submission(tv.ACC3, form="425", cik="999003", items=())
    clock, receipts = [tv.NOW], {}

    def op(req, timeout):
        clock[0] += dt.timedelta(seconds=1)
        receipts[req.full_url] = ce.rc._stamp(clock[0])
        return w.opener(req, timeout)

    res = collect(monkeypatch, w, opener=op, now_fn=lambda: clock[0])
    assert receipts[DAILY] < receipts[FULL]
    seen = {f["source"]: f["first_seen_at"] for f in res["rows"][ce.TABLE_FILINGS]}
    assert seen == {"daily": receipts[DAILY], "full": receipts[FULL]}


def test_r5_first_sighting_survives_a_failed_download(monkeypatch):
    w = tv.standard_world()
    url = ce.SUB_URL.format(cik="999001", acc=ACC.replace("-", ""), accession=ACC)
    w.fail[url] = ce.ATTEMPTS
    one = collect(monkeypatch, w, write=True)
    f1 = one["rows"][ce.TABLE_FILINGS][0]
    assert f1["status"] == "failed"
    two = collect(monkeypatch, w, now=tv.NOW + dt.timedelta(days=1), write=True)
    f2 = two["rows"][ce.TABLE_FILINGS][0]
    assert f2["status"] == "complete" and f2["retrieved_at"] > f1["retrieved_at"]
    assert f2["first_seen_at"] == f1["first_seen_at"]


@pytest.mark.parametrize("url", [DAILY, FULL], ids=["daily", "quarterly"])
def test_r5_failed_index_attempt_survives_successful_retry(monkeypatch, url):
    w = tv.standard_world()
    monkeypatch.setenv("GITHUB_RUN_ID", "12345")
    w.fail[url] = 1
    res = collect(monkeypatch, w, write=True)
    assert w.urls.count(url) == 2 and day(res)["final"]

    # Search persisted fields, including JSON strings, without prescribing a column name.
    def contains_503(value):
        if isinstance(value, dict):
            return any(contains_503(x) for x in value.values())
        if isinstance(value, (list, tuple)):
            return any(contains_503(x) for x in value)
        if isinstance(value, str) and value.startswith(("[", "{")):
            return contains_503(json.loads(value))
        return str(value) == "503"
    assert contains_503(w.loads), "a request count cannot recover the first index response"


# R6. Use the same exceptions and dechunking layer as urllib.
def http_error(req, code, retry=None):
    headers = Message()
    if retry is not None:
        headers["Retry-After"] = str(retry)
    return urllib.error.HTTPError(req.full_url, code, "synthetic status", headers, io.BytesIO(b""))


def test_r6_urllib_404_is_absent_once_and_stays_open(monkeypatch):
    w = tv.World()

    def op(req, timeout):
        w.urls.append(req.full_url)
        raise http_error(req, 404)

    res = collect(monkeypatch, w, opener=op)
    assert day(res)["http"] == 404 and day(res)["outcome"] == "absent"
    assert not day(res)["final"] and w.urls.count(DAILY) == 1


def test_r6_throttled_request_waits_or_stops_across_urls(monkeypatch):
    w, clock, calls = tv.standard_world(), [tv.NOW], []

    def op(req, timeout):
        calls.append(clock[0])
        if len(calls) == 1:
            raise http_error(req, 429, 60)
        return w.opener(req, timeout)

    def wait(seconds):
        clock[0] += dt.timedelta(seconds=seconds)

    try:
        collect(monkeypatch, w, opener=op, sleep=wait, now_fn=lambda: clock[0])
    except ce.Stop:
        pass
    assert calls and all((t - calls[0]).total_seconds() >= 60 for t in calls[1:])


@pytest.mark.parametrize("transfer", ["both", "unsupported", "duplicate"])
def test_r6_good_gzip_does_not_repair_bad_http_framing(transfer):
    z = gzip.compress(b"index", mtime=0)
    headers = Message()
    headers["Content-Encoding"] = "gzip"
    headers["Transfer-Encoding"] = "unknown" if transfer == "unsupported" else "chunked"
    if transfer == "both":
        headers["Content-Length"] = str(len(z))
    if transfer == "duplicate":
        headers["Transfer-Encoding"] = "chunked"
    assert not tv.fetch_with(tv.Resp(200, z, headers))["ok"]


@pytest.mark.parametrize("finish,expected", [(True, True), (False, False)], ids=["whole", "missing-last-chunk"])
def test_r6_control_chunked_gzip_through_http_client(finish, expected):
    z = gzip.compress(b"index", mtime=0)
    raw = (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Encoding: gzip\r\n\r\n"
           + ("%x\r\n" % len(z)).encode() + z + b"\r\n" + (b"0\r\n\r\n" if finish else b""))

    class FakeSocket:
        def makefile(self, *args, **kwargs):
            return io.BytesIO(raw)

    response = http.client.HTTPResponse(FakeSocket())
    response.begin()
    result = tv.fetch_with(response)
    assert result["ok"] is expected and result["body"] == (b"index" if expected else b"")


# R7. A failed forward day cannot age out. No historical --since in this test.
def test_r7_schedule_revisits_a_previously_open_day_outside_ten_weekdays(monkeypatch, tmp_path):
    date = dt.date(2027, 1, 12)
    d = date.strftime("%Y%m%d")
    acc = "0009990001-27-000001"
    idx = [("999001", "ONE", "8-K", d, acc)]
    old = ce.DAILY_URL.format(y=2027, q=1, d=d)
    w = tv.World({d: tv.daily_index(idx, last="Jan 12, 2027")}, None,
                 {acc: tv.submission(acc, filed=d, accepted=d + "100000")})
    tv.install(monkeypatch, w)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    early = dt.datetime(2027, 1, 13, 11, 17, tzinfo=dt.timezone.utc)
    first = ce.run(object(), "p", "d", "US", tv.UA, [date], write=True, opener=w.opener,
                   sleep=lambda delay: None, now_fn=lambda: early)
    assert not day(first)["final"] and day(first)["index_complete"]
    w.urls.clear()
    w.full = tv.full_index(idx, last="January 12, 2027")
    later = early + dt.timedelta(days=28)
    code = ce.main(["--out", str(tmp_path / "later.json"), "--write"], session=object(), opener=w.opener,
                   sleep=lambda delay: None, now_fn=lambda: later)
    assert code == 0
    assert old in w.urls or any(r["index_date"] == date.isoformat() and r["final"]
                                for r in tv.rows(w, ce.TABLE_DAYS)), "open day silently dropped"
