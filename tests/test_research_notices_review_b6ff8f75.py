"""Independent offline checks for PR 1300, b6ff8f75. Place beside test_research_notices.py.
Uses the PR's public fixtures and fake I/O. No SEC or Nasdaq calls, no BigQuery.
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_notices as tv  # noqa: E402

rn = tv.rn


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("TFB_RESEARCH_NOTICES", "on")
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB offline review test@example.invalid")

    def unexpected(*a, **kw):
        pytest.fail("Unexpected live I/O")
    monkeypatch.setattr(rn.ams, "_default_opener", unexpected)
    monkeypatch.setattr(rn.ams, "make_session", unexpected)


def sec(s):
    return rn.parse_sec(s.encode("utf-8"))["events"]


def accepted(events):
    return [e for e in events if e.get("status") == "official"]


def test_positive_two_sentence_replacement():
    events = sec("On March 3, 2025, our Class A common stock began trading under the new ticker "
                 "symbol 'ZQB'. It replaced the ticker symbol 'ZQA'.")
    assert [(e["old_code"], e["new_code"], e["effective_date"], e["event_state"]) for e in events] == [
        ("ZQA", "ZQB", "2025-03-03", "confirmed")]


@pytest.mark.parametrize("body", [
    "Our Class A common stock began trading under the new ticker symbol 'ZQB' on March 3, 2025. "
    "Our Class B common stock will retain its current ticker symbol 'ZQA'.",
    "We have not changed our common stock ticker symbol from 'ZQA' to 'ZQB' as of March 3, 2025.",
    "On March 3, 2025 our Class A common stock changed its ticker symbol from 'ZQA' to 'ZQA'.",
], ids=["different_classes", "explicit_negation", "same_code"])
def test_sec_no_change(body):
    assert not accepted(sec(body)), "These statements do not establish an official symbol change"


def test_sec_past_name_change_cannot_confirm_a_future_symbol_change():
    events = sec("On March 3, 2025, we changed our corporate name. Our Class A common stock will "
                 "change its ticker symbol from 'ZQA' to 'ZQB' effective March 10, 2025.")
    assert [(e["event_state"], e["effective_date"]) for e in accepted(events)] == [
        ("proposed", "2025-03-10")]


def test_sec_prefers_explicit_effective_date_to_announcement():
    events = sec("On March 3, 2025, we announced that our Class A common stock will change its "
                 "ticker symbol from 'ZQA' to 'ZQB' effective March 10, 2025.")
    assert [(e["event_state"], e["effective_date"]) for e in accepted(events)] == [
        ("proposed", "2025-03-10")]


def test_sec_cancellation_cannot_create_an_active_proposal():
    events = sec("On March 3, 2025, we cancelled the previously announced change of our Class A "
                 "common stock ticker symbol from 'ZQA' to 'ZQB'.")
    assert not [e for e in accepted(events) if e["event_state"] in {"confirmed", "proposed"}]


def test_sec_recorded_class_has_exact_span():
    body = tv.fx("meta-10k-2022-item5.frag.htm")
    event, = rn.parse_sec(body)["events"]
    assert event["security_class"] == "Class A common stock"
    assert "security_class" in event["extract"]
    # ADAPTED (Claude, 18 Dec 2026): the fixture's bytes write the class as "Class&#160;A common stock", so no raw slice
    # can equal the decoded "Class A common stock". The span covers exactly those raw characters and reads back
    # (entities decoded, spaces collapsed) as the stored class - both checked.
    assert tv.at(body, event["extract"]["security_class"]) == "Class&#160;A common stock"
    assert rn.span_text(body, event["extract"]["security_class"]) == event["security_class"]


def test_eca_three_dates_from_original_fixture():
    alert = rn.parse_eca(tv.fx("eca2022-125.frag.html"))
    event, = alert["events"]
    assert (event["announcement_date"], alert["published_at"], event["effective_date"]) == (
        "2022-05-31", "2022-06-03", "2022-06-09")


def test_eca_two_explicit_identifiers():
    body = tv._alert(block="Company Name/Issue: Zeta Class A Common Stock Current CUSIP: 34385P207 "
                           "New CUSIP: 89469J105 Current Symbol: ZQA New Symbol: ZQB "
                           "Effective Date: March 3, 2025")
    event, = rn.parse_eca(body)["events"]
    assert (event["old_cusip"], event["new_cusip"]) == ("34385P207", "89469J105")
    for field in ("old_cusip", "new_cusip"):
        assert tv.at(body, event["extract"][field]) == event[field]


def test_eca_two_issues_keep_both_identifier_pairs():
    # Synthetic issuers and codes. Structure and identifier pairs from Nasdaq ECA2026-895.
    def issue(kind, old, new, c1, c2):
        fields = [("Current Company Name & Issue Type", "Alpha " + kind),
                  ("New Company Name & Issue Type", "Beta " + kind),
                  ("Current CUSIP", c1), ("New CUSIP", c2), ("Current Symbol", old),
                  ("New Symbol", new), ("Marketplace Effective Date", "December 3, 2026")]
        return "<table>" + "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in fields) + "</table>"
    body = ("<h3>Wednesday, December 2, 2026</h3><h1>Equity Corporate Actions Alert #2026 - 895</h1>"
            + issue("Class A Ordinary Shares", "ZQA", "ZQB", "G2296M103", "290165109")
            + issue("Warrant", "ZQAW", "ZQBW", "G2296M129", "290165117")).encode()
    events = rn.parse_eca(body)["events"]
    assert [(e["old_code"], e["new_code"], e["old_cusip"], e["new_cusip"]) for e in events] == [
        ("ZQA", "ZQB", "G2296M103", "290165109"), ("ZQAW", "ZQBW", "G2296M129", "290165117")]


def test_eca_two_different_issues_cannot_supply_half_a_switch_each():
    body = tv._alert(block="<table><tr><td>Company Name: Alpha Corp.</td><td>Current Symbol: ZQA</td>"
                           "</tr></table><table><tr><td>Issuer: Beta Ltd.</td><td>New Symbol: ZQB</td>"
                           "<td>Effective Date: March 3, 2025</td></tr></table>")
    assert not accepted(rn.parse_eca(body)["events"])


@pytest.mark.parametrize("marker", ["(WITHDRAWN)", "(RESCINDED)"])
def test_eca_withdrawal_never_confirmed(marker):
    events = accepted(rn.parse_eca(tv._alert(marker))["events"])
    assert not [e for e in events if e["event_state"] == "confirmed"]


def test_eca_correcting_a_proposal_does_not_confirm_it():
    body = tv._alert("(CORRECTED: date)", block="The proposed symbol change remains subject to "
                    "shareholder approval. Company Name: Zeta Corp. Current Symbol: ZQA New Symbol: ZQB "
                    "Effective Date: March 10, 2025")
    events = rn.parse_eca(body)["events"]
    assert [(e["revision_action"], e["event_state"]) for e in events] == [("correction", "proposed")]


def test_eca_explicit_update_date_stays_separate():
    alert = rn.parse_eca(tv._alert("(UPDATED on March 4, 2025)"))
    assert (alert["published_at"], alert["revision_at"]) == ("2025-03-03", "2025-03-04")


@pytest.mark.parametrize("body", [b"", b"<html><title>Access Denied</title><p>Request rejected.</p></html>"],
                         ids=["empty", "error_page"])
def test_sec_http_success_is_insufficient(body):
    r = rn.read_sec("1326801/0001326801-22-000070/may312022-exhibit991.htm",
                    tv.opener_for(tv.Resp(200, body)), sleep=lambda s: None)
    assert not r["ok"], "An empty or error page must not count as a fetched issuer document"


def test_efts_lower_bound_cannot_certify_complete():
    data = {"hits": {"total": {"value": 1, "relation": "gte"}, "hits": [
        {"_id": "0001326801-23-000013:meta-20221231.htm", "_source": {"form": "10-K"}}]}}
    r = rn.efts_search("test", "", "", "", tv.opener_for(tv.Resp(200, json.dumps(data).encode())))
    assert not r.get("complete", False)


def test_efts_discovery_survives_main_in_a_private_result(monkeypatch, tmp_path, capsys):
    # The present interfaces are a private DB record or a dedicated local result.
    # Adapt only this sink lookup if the patch adds a different private output.
    acc = "0001326801-23-000013"
    data = {"hits": {"total": {"value": 1, "relation": "eq"}, "hits": [
        {"_id": acc + ":meta-20221231.htm", "_source": {"form": "10-K", "ciks": ["0001326801"],
                                                       "file_date": "2023-02-02"}}]}}
    db = tv.Store()
    rc, rep = tv.run_main(monkeypatch, tmp_path, db, "--efts", "example", "--write",
                          opener=tv.opener_for(tv.Resp(200, json.dumps(data).encode())))
    assert rc == 0 and rep["recorded"] and rep["searches"][0]["hits"] == 1
    assert acc not in json.dumps(rep) + capsys.readouterr().err, "Keep public outputs counts-only"
    private = json.dumps(db.tables) + "".join(p.read_text() for p in tmp_path.iterdir()
                                             if p.is_file() and p.name != "r.json")
    assert all(x in private for x in (acc, "meta-20221231.htm", "2023-02-02", "10-K", "1326801")), (
        "A discovery run must let the operator recover the document reference privately")


def record(monkeypatch, tmp_path, db):
    return tv.run_main(monkeypatch, tmp_path, db, "--eca", "ECA2022-125", "--write", opener=tv.by_url())


def test_valid_replay_stores_one_copy(monkeypatch, tmp_path):
    db = tv.Store()
    for _ in range(2):
        rc, rep = record(monkeypatch, tmp_path, db)
        assert rc == 0 and rep["recorded"] and rep["events"] == 1
    assert [len(db.tables[t]) for t in (rn.TABLE_DOCS, rn.TABLE_EVENTS, rn.TABLE_RUNS)] == [1, 1, 2]


@pytest.mark.parametrize("failure", ["before_event", "before_manifest"])
def test_retry_never_publishes_orphan_as_complete(monkeypatch, tmp_path, capsys, failure):
    db = tv.Store()
    load = db.load
    target = rn.TABLE_EVENTS if failure == "before_event" else rn.TABLE_RUNS

    def interrupt(s, p, d, loc, table, *a, **kw):
        if table == target:
            raise RuntimeError("simulated interruption")
        return load(s, p, d, loc, table, *a, **kw)
    db.load = interrupt
    rc, rep = record(monkeypatch, tmp_path, db)
    assert rc == 1 and rep["recorded"] is False and not db.tables.get(rn.TABLE_RUNS)
    assert len(db.tables.get(rn.TABLE_DOCS, [])) == 1
    assert len(db.tables.get(rn.TABLE_EVENTS, [])) == int(failure == "before_manifest")
    capsys.readouterr()
    db.load = load
    rc, rep = record(monkeypatch, tmp_path, db)
    if rc:
        assert rc == 1 and rep["recorded"] is False and not db.tables.get(rn.TABLE_RUNS)
        assert "Stop:" in capsys.readouterr().err, "Require a deliberate refusal, not an adapter failure"
        return
    assert rep["recorded"] is True
    assert len(db.tables.get(rn.TABLE_EVENTS, [])) == 1, "A successful retry lost the only event"
    assert len(db.tables[rn.TABLE_DOCS]) == 1, "A retry must not repeat the bytes"
    doc, event = db.tables[rn.TABLE_DOCS][0], db.tables[rn.TABLE_EVENTS][0]
    assert event["document_version_id"] == doc["document_version_id"]
    assert event["body_sha256"] == doc["body_sha256"]
    assert event["effective_date"] == "2022-06-09"
    manifests = {r["notice_run"] for r in db.tables.get(rn.TABLE_RUNS, [])}
    assert {doc["notice_run"], event["notice_run"]} <= manifests, "Orphan rows have no valid manifest"


@pytest.mark.parametrize("fault", ["lost_event", "wrong_effective", "wrong_bytes", "duplicate_doc"])
def test_corrupt_known_revision_cannot_be_reused(monkeypatch, tmp_path, capsys, fault):
    db = tv.Store()
    rc, rep = record(monkeypatch, tmp_path, db)
    assert rc == 0 and rep["recorded"] and len(db.tables[rn.TABLE_EVENTS]) == 1
    if fault == "lost_event":
        db.tables[rn.TABLE_EVENTS].clear()
    if fault == "wrong_effective":
        db.tables[rn.TABLE_EVENTS][0]["effective_date"] = "2022-06-10"
    if fault == "wrong_bytes":
        db.tables[rn.TABLE_DOCS][0]["body_b64"] = "YWJj"
    if fault == "duplicate_doc":
        db.tables[rn.TABLE_DOCS].append(dict(db.tables[rn.TABLE_DOCS][0]))
    capsys.readouterr()
    rc, rep = record(monkeypatch, tmp_path, db)
    assert rc == 1 and rep["recorded"] is False, "Existing document ID alone is insufficient"
    assert len(db.tables[rn.TABLE_RUNS]) == 1 and "Stop:" in capsys.readouterr().err


def test_first_readback_catches_retrieval_time_mutation(monkeypatch, tmp_path, capsys):
    db = tv.Store()
    load = db.load

    def mutate(s, p, d, loc, table, *a, **kw):
        n = load(s, p, d, loc, table, *a, **kw)
        if table == rn.TABLE_DOCS:
            db.tables[table][0]["retrieved_at"] = "2000-01-01T00:00:00.000000Z"
        return n
    db.load = mutate
    rc, rep = record(monkeypatch, tmp_path, db)
    assert rc == 1 and rep["recorded"] is False
    assert not db.tables.get(rn.TABLE_RUNS) and "Stop:" in capsys.readouterr().err


def test_sec_undated_retroactive_filing_cannot_be_accepted_as_verified():
    # The fragment is usable in the pure parser. It cannot supply the SEC filing
    # date or inventory. The mock refuses all auxiliary requests. An intake can
    # retain the bytes for review or fail closed when corroboration is missing.
    def op(req, timeout):
        if req.full_url.endswith("/1326801/000132680123000013/meta-20221231.htm"):
            return tv.Resp(200, tv.fx("meta-10k-2022-item5.frag.htm"))
        return tv.Resp(503, b"")
    try:
        r = rn.read_sec("1326801/0001326801-23-000013/meta-20221231.htm", op, sleep=lambda s: None)
    except rn.Stop:
        return
    if r.get("ok") and accepted(r.get("events", [])):
        assert r["document"].get("published_at"), "An unverified SEC filing has no as-of date"
