"""PR 1300 recheck at 11967889. Put next to test_research_notices.py.
Offline only. Uses the PR's own test data, fake HTTP and in-memory store.
"""
from __future__ import annotations

import copy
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

    def unexpected(*args, **kwargs):
        pytest.fail("Unexpected network or live archive access")

    monkeypatch.setattr(rn.ams, "_default_opener", unexpected)
    monkeypatch.setattr(rn.ams, "make_session", unexpected)


def active(events):
    return [e for e in events if e["status"] == "official" and e["event_state"] in {"confirmed", "proposed"}]


def sec(sentence):
    return active(rn.parse_sec(sentence.encode())["events"])


def test_control_original_date_thread():
    event, = sec("On May 31, 2022, the company announced it will change its ticker symbol "
                 "from 'ZQA' to 'ZQB' effective June 9, 2022.")
    assert (event["announcement_date"], event["effective_date"], event["event_state"]) == (
        "2022-05-31", "2022-06-09", "proposed")


def test_control_cdn_changes_reuse_first_bytes(monkeypatch, tmp_path):
    db = tv.Store()
    for name in ("meta-8k-ex991.htm", "meta-8k-ex991.retrieval2.htm"):
        site = tv.sec_site(swap={"/1326801/000132680122000070/may312022-exhibit991.htm": tv.fx(name)})
        rc, report = tv.run_main(monkeypatch, tmp_path, db, "--sec", tv.EX991, "--write", opener=site)
        assert rc == 0 and report["recorded"] and report["events"] == 1
    doc, = db.tables[rn.TABLE_DOCS]
    event, = db.tables[rn.TABLE_EVENTS]
    assert doc["body_sha256"] == event["body_sha256"] == rn.sha_bytes(tv.fx("meta-8k-ex991.htm"))
    assert doc["body_sha256"] != rn.sha_bytes(tv.fx("meta-8k-ex991.retrieval2.htm"))
    assert json.loads(db.tables[rn.TABLE_RUNS][1]["reused"]) == [doc["document_version_id"]]


def partitioned(at_label):
    joined = tv._block(tv.BASE)
    label = b"<tr><th>" + at_label.encode() + b":"
    assert joined.count(label) == 1
    divided = joined.replace(label, b"</table><table>" + label)
    # The strings of words match. Only the issue grouping has changed.
    assert rn.plain_text(joined.decode())[0] == rn.plain_text(divided.decode())[0]
    return joined, divided


def shape(events):
    return [(e["old_code"], e["new_code"], e["old_cusip"], e["new_cusip"],
             e["security_class"], e["effective_date"], e["event_state"]) for e in events]


def test_control_partition_changes_the_evidence():
    joined, divided = partitioned("New Symbol")
    assert len(rn.parse_eca(joined)["events"]) == 1
    assert rn.parse_eca(divided)["events"] == []


def publish(monkeypatch, tmp_path, db, body):
    return tv.run_main(monkeypatch, tmp_path, db, "--eca", "ECA2025-7", "--write",
                       opener=tv.opener_for(tv.Resp(200, body)))


@pytest.mark.parametrize("label,reverse", [
    ("New Symbol", True), ("New Symbol", False), ("Current Symbol", False),
], ids=["zero_to_one", "one_to_zero", "identifier_and_class_change"])
def test_replay_changed_issue_boundaries(monkeypatch, tmp_path, capsys, label, reverse):
    first, fresh = partitioned(label)
    if reverse:
        first, fresh = fresh, first
    expected = shape(rn.parse_eca(fresh)["events"])
    assert shape(rn.parse_eca(first)["events"]) != expected
    db = tv.Store()
    rc, report = publish(monkeypatch, tmp_path, db, first)
    assert rc == 0 and report["recorded"]
    before = copy.deepcopy(db.tables)
    capsys.readouterr()
    rc, report = publish(monkeypatch, tmp_path, db, fresh)
    # Both policies are safe. Either stop before writing or store a distinct revision.
    if rc:
        assert rc == 1 and not report["recorded"] and "Stop:" in capsys.readouterr().err
        assert db.tables == before
        return
    assert report["recorded"] and report["events"] == len(expected)
    latest = db.tables[rn.TABLE_RUNS][-1]
    assert not json.loads(latest["reused"]), "Reused a revision whose freshly parsed event facts differ"
    docs = db.tables[rn.TABLE_DOCS]
    assert len(docs) == 2 and docs[0]["document_version_id"] != docs[1]["document_version_id"]
    assert docs[1]["body_sha256"] == rn.sha_bytes(fresh)
    rows = [e for e in db.tables.get(rn.TABLE_EVENTS, []) if e["document_version_id"] == docs[1]["document_version_id"]]
    assert shape(rows) == expected


def test_same_batch_must_not_silently_discard_a_different_read(monkeypatch, tmp_path, capsys):
    joined, divided = partitioned("New Symbol")
    db, calls = tv.Store(), []

    def op(req, timeout):
        calls.append(req.full_url)
        return tv.Resp(200, divided if len(calls) == 1 else joined)

    rc, report = tv.run_main(monkeypatch, tmp_path, db, "--eca", "ECA2025-7,ECA2025-7", "--write", opener=op)
    if rc:
        assert rc == 1 and "Stop:" in capsys.readouterr().err and not any(db.tables.values())
        return
    assert report["recorded"]
    # Fetching a duplicate request once is also acceptable.
    if len(calls) == 1:
        assert report["events"] == 0 and not db.tables.get(rn.TABLE_EVENTS)
        return
    assert len(calls) == 2 and report["events"] == 1
    assert len(db.tables.get(rn.TABLE_EVENTS, [])) == 1, "One event reported, no event committed"
    assert len({d["document_version_id"] for d in db.tables[rn.TABLE_DOCS]}) == 2


def test_sec_split_date_cannot_replace_symbol_change_date():
    result = sec("We changed our Class A common stock ticker symbol from 'ZQA' to 'ZQB' on March 10, 2025, "
                 "following a stock split effective March 3, 2025.")
    # Abstaining on an ambiguous compound statement is safe.
    assert not result or [(e["effective_date"], e["event_state"]) for e in result] == [
        ("2025-03-10", "confirmed")]


@pytest.mark.parametrize("text", [
    "On March 3, 2025, we changed our name and proposed changing our Class A common stock "
    "ticker symbol from 'ZQA' to 'ZQB'.",
    "Our common stock began trading under the new ticker symbol 'ZQB' on March 3, 2025, "
    "while our warrants trade under their current ticker symbol 'ZQA'.",
    "Our Class A common stock will change its ticker symbol from 'ZQA' to 'ZQB' "
    "effective March 3, 2025 or March 10, 2025.",
    "In a press release on March 3, 2025, we said we will change our ticker symbol from 'ZQA' to 'ZQB'.",
], ids=["name_change_only", "stock_vs_warrants", "alternative_dates", "press_release_only"])
def test_sec_no_unambiguous_dated_switch(text):
    assert not sec(text)


def test_eca_withdrawal_names_the_first_issue():
    first = tv._block(tv.BASE)
    other = tv._block([(k, v.replace("ZQA", "ZQC").replace("ZQB", "ZQD").replace(
        "Zeta Corp.", "Omega Corp.").replace("98765X109", "30303M102")) for k, v in tv.BASE])
    second_table = other[other.index(b"<table>"):other.index(b"</table>") + 8]
    body = first.replace(b"</table>", b"</table><p>The change from ZQA to ZQB has been withdrawn.</p>"
                         + second_table)
    events = rn.parse_eca(body)["events"]
    assert not [e for e in active(events) if e["old_code"] == "ZQA"]
    assert not [e for e in events if e["old_code"] == "ZQC" and e["event_state"] == "cancelled"]


@pytest.mark.parametrize("field", [b"ZQA, ZQC", b"ZQA-W"], ids=["two_symbols", "truncated_suffix"])
def test_eca_never_silently_shortens_a_symbol_field(field):
    body = tv._block(tv.BASE).replace(b"<td>ZQA</td>", b"<td>" + field + b"</td>")
    assert not [e for e in active(rn.parse_eca(body)["events"]) if e["old_code"] == "ZQA"]


@pytest.mark.parametrize("fault", ["wrong_index_directory", "wrong_filename_after_whitespace"])
def test_sec_conflicting_filing_evidence(fault):
    base = "/1326801/000132680122000070/"
    if fault == "wrong_index_directory":
        index = json.loads(tv.fx("meta-8k-2022.index.json"))
        assert index["directory"]["name"].endswith(base.rstrip("/"))
        index["directory"]["name"] = "/Archives/edgar/data/1326801/000132680122000071"
        swap = {base + "index.json": json.dumps(index).encode()}
    else:
        body = tv.fx("meta-8k-ex991.htm")
        assert body.startswith(b"<DOCUMENT>") and b"<FILENAME>may312022-exhibit991.htm" in body
        swap = {base + "may312022-exhibit991.htm":
                b"\n" + body.replace(b"<FILENAME>may312022-exhibit991.htm", b"<FILENAME>other.htm")}
    result = rn.read_sec(tv.EX991, tv.sec_site(swap=swap), sleep=lambda _: None)
    assert result["ok"] is False and "document" not in result
