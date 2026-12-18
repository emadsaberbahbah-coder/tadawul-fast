"""PR 1307, 40fa024c. Offline tests for the four remaining review findings.

Place beside the EDGAR suite and both earlier review files. All data synthetic.
The cap is lowered in R4 so CI needs only a few hundred bytes per submission.
No live SEC, archive, repository or broker requests.
"""
from __future__ import annotations

import datetime as dt
import gzip
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_catalyst_edgar as tv  # noqa: E402
import test_research_catalyst_edgar_review_335ae6cc as first  # noqa: E402
import test_research_catalyst_edgar_review_5418eba0 as last  # noqa: E402

ce = tv.ce
D, ACC, A = last.D, last.ACC, last.A
YESTERDAY = tv.DAY - dt.timedelta(days=1)
OUTSIDE = ("999003", "THREE", "10-Q", D, tv.ACC3)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("unexpected live access")
    monkeypatch.setattr(ce.ams, "make_session", unexpected)
    monkeypatch.setattr(ce.ams, "_default_opener", unexpected)
    monkeypatch.setattr(ce.urllib.request, "urlopen", unexpected)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_dispatch")


def yesterday(row):
    return (*row[:3], YESTERDAY.strftime("%Y%m%d"), row[4])


# R3. A date conflict must survive the scope filter. Unrelated accessions stay out.
@pytest.mark.parametrize("daily,quarter", [
    (last.SECONDARY, last.TENDER),
    (last.TENDER, last.SECONDARY),
    (A, last.B),
    (A, A),
], ids=["only-quarter-in-scope", "only-daily-in-scope", "other-cik", "same-pair"])
def test_r3_check_all_quarter_dates_for_a_daily_accession(monkeypatch, daily, quarter):
    rows = [yesterday(quarter), OUTSIDE]
    w = tv.World({D: tv.daily_index([daily])}, tv.full_index(rows),
                 {ACC: tv.submission(ACC, form=daily[2], cik=daily[0], items=())})
    result = last.sweep(monkeypatch, w, write=True)
    d = last.day(result)
    assert d["index_complete"] and d["full_last_data"] == tv.DAY.isoformat()
    assert not d["final"], "the other date hid the only in-scope form"
    assert d["date_conflicts"] == 1, "same accession on two dates must be a conflict"
    assert tv.DAY.isoformat() in result["open_days"]
    for f in result["rows"][ce.TABLE_FILINGS]:
        if f["status"] == "complete":
            assert {tuple(p) for p in json.loads(f["index_pairs"])} == {
                (daily[0], daily[2]), (quarter[0], quarter[2])}


def test_r3_control_unrelated_quarter_accession_does_not_enter_today(monkeypatch):
    w = tv.World({D: tv.daily_index([OUTSIDE])}, tv.full_index([yesterday(A), OUTSIDE]))
    result = last.sweep(monkeypatch, w)
    d = last.day(result)
    assert d["final"] and d["date_conflicts"] == 0 and d["selected"] == 0
    assert not any(u.endswith(".txt") for u in w.urls)


# R4. A verified partial inventory can be referenced but can never close a day.
def with_exhibit(payload):
    return tv.submission(ACC, docs=[("8-K", "1", "main.htm", "FORM", "<p>Form</p>"),
                                    ("EX-99.1", "2", "ex.txt", "RELEASE", payload)])


def retry(monkeypatch, w, i):
    return last.sweep(monkeypatch, w, now=tv.NOW + dt.timedelta(days=i), write=True, carry=True)


def test_r4_identical_over_cap_retry_keeps_attempts_and_one_inventory(monkeypatch):
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    monkeypatch.setattr(ce, "MAX_DOC", 100)
    w = tv.standard_world()
    w.subs[ACC] = with_exhibit("X" * 101)
    for i in range(3):
        out = retry(monkeypatch, w, i)
        assert not last.day(out)["final"] and not last.day(out)["collection_complete"]
        assert tv.DAY.isoformat() in out["open_days"]
    files = tv.rows(w, ce.TABLE_FILINGS)
    assert len(files) == 3 and all(f["status"] == "incomplete" and f["attempts"] == 1 for f in files)
    assert len({f["revision_id"] for f in files}) == 1 and files[0]["revision_id"]
    docs = tv.rows(w, ce.TABLE_DOCS)
    assert len(docs) == 2, "each retry re-appended the identical inventory and retained primary"
    assert sorted(d["disposition"] for d in docs) == ["kept", "over_cap"]
    assert all(f["documents_run"] == files[0]["edgar_run"] for f in files[1:])


@pytest.mark.parametrize("change", ["different", "now-fits", "damaged-holder"])
def test_r4_control_new_or_untrusted_inventory_is_stored_again(monkeypatch, change):
    monkeypatch.setattr(ce, "MAX_DOC", 100)
    w = tv.standard_world()
    w.subs[ACC] = with_exhibit("X" * 101)
    one = retry(monkeypatch, w, 0)
    assert not last.day(one)["final"]
    if change == "damaged-holder":
        tv.rows(w, ce.TABLE_DOCS)[0]["body_gz_b64"] = "broken"
    else:
        w.subs[ACC] = with_exhibit("Y" * (20 if change == "now-fits" else 101))
    two = retry(monkeypatch, w, 1)
    assert len(two["rows"][ce.TABLE_DOCS]) == 2
    assert last.day(two)["final"] is (change == "now-fits")
    f, = two["rows"][ce.TABLE_FILINGS]
    assert f["documents_run"] is None
    assert f["status"] == ("complete" if change == "now-fits" else "incomplete")


# R5. The cache may contain rows parsed before the quarterly index was rejected.
@pytest.mark.parametrize("fault", ["bad-row", "ambiguous-cutoff", None],
                         ids=["bad-row", "ambiguous-cutoff", "valid-cached-control"])
def test_r5_only_accepted_index_receipts_supply_verified_sightings(monkeypatch, fault):
    prior = yesterday(OUTSIDE)
    clean = tv.full_index([prior, A])
    raw = gzip.decompress(clean)
    if fault == "bad-row":
        raw += b"not an index row\n"
    elif fault == "ambiguous-cutoff":
        raw = raw.replace(b"Comments:", b"Last Data Received:    December 10, 2026\nComments:")
    w = tv.World({"20261216": tv.daily_index([prior], last="Dec 16, 2026"), D: tv.daily_index([A])},
                 gzip.compress(raw, mtime=0), {ACC: tv.submission(ACC)})
    clock = [tv.NOW]

    def op(req, timeout):
        clock[0] += dt.timedelta(seconds=1)
        return w.opener(req, timeout)

    out = last.sweep(monkeypatch, w, [YESTERDAY, tv.DAY], write=True, opener=op, now_fn=lambda: clock[0])
    d = out["rows"][ce.TABLE_DAYS][-1]
    assert d["index_complete"] and d["reconciled"] is (fault is None)
    assert d["full_retrieved_at"] < d["retrieved_at"]
    expected = d["full_retrieved_at"] if fault is None else d["retrieved_at"]
    if fault:
        w.full = clean
        again = last.sweep(monkeypatch, w, now=tv.NOW + dt.timedelta(days=1), write=True)
        assert last.day(again)["final"]
    f = next(r for r in tv.rows(w, ce.TABLE_FILINGS) if r["accession"] == ACC)
    assert f["first_seen_at"] == expected, "a rejected quarterly index supplied the trusted timestamp"


def test_r5_deferred_is_seen_without_submission_retrieval(monkeypatch):
    index = [A, last.OTHER]
    w = tv.World({D: tv.daily_index(index)}, tv.full_index(index),
                 {ACC: tv.submission(ACC), tv.ACC2: tv.submission(tv.ACC2, cik="999002")})
    out = last.sweep(monkeypatch, w, write=True, max_filings=1)
    f, = [r for r in out["rows"][ce.TABLE_FILINGS] if r["status"] == "deferred"]
    assert f["first_seen_at"] == last.day(out)["retrieved_at"]
    assert f["attempts"] == 0 and json.loads(f["attempt_log"]) == [] and f["http"] is None
    assert not any(u.endswith(f["accession"] + ".txt") for u in w.urls)
    assert f["retrieved_at"] is None and f["verified_at"] is None
    field, = [s for s in ce.SCHEMAS[ce.TABLE_FILINGS] if s["name"] == "retrieved_at"]
    assert field["mode"] == "NULLABLE"


# R1. Colon headers must enforce the same section counts as tagged headers.
@pytest.mark.parametrize("fault", ["company", "filing", None],
                         ids=["split-company", "split-filing-values", "one-of-each-control"])
def test_r1_colon_party_fields_cannot_be_spliced_across_sections(fault):
    raw = first.public_style()
    if fault == "company":
        raw = raw.replace(b"\t\tCENTRAL INDEX KEY:", b"\tCOMPANY DATA:\n\t\tCENTRAL INDEX KEY:")
    filing = b"\tFILING VALUES:\n\t\tFORM TYPE:\t8-K\n"
    if fault == "filing":
        filing = b"\tFILING VALUES:\n\t\tSEC ACT:\t1934 Act\n" + filing
    raw = raw.replace(b"</SEC-HEADER>", filing + b"</SEC-HEADER>")
    assert raw.count(b"\tCOMPANY DATA:") == (2 if fault == "company" else 1)
    assert raw.count(b"\tFILING VALUES:") == (2 if fault == "filing" else 1)
    row, docs = first.read_filing(raw)
    if fault:
        assert row["status"] == "failed" and not docs
    else:
        assert row["status"] == "complete" and len(docs) == 1
