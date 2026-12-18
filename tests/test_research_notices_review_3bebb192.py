"""PR 1300, 3bebb192. Offline checks. Place beside test_research_notices.py.

Uses the PR's fixtures and injected HTTP only. No BigQuery and no network.
Extraction tests allow abstention on ambiguous evidence.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_notices as tv  # noqa: E402

rn = tv.rn


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB offline review test@example.invalid")

    def unexpected(*args, **kwargs):
        pytest.fail("Unexpected live I/O")

    monkeypatch.setattr(rn.ams, "_default_opener", unexpected)
    monkeypatch.setattr(rn.ams, "make_session", unexpected)


def active_sec(text):
    return [(e["old_code"], e["new_code"], e["effective_date"], e["event_state"])
            for e in rn.parse_sec(text.encode())["events"]
            if e["status"] == "official" and e["event_state"] in ("confirmed", "proposed")]


def test_control_announcement_thread():
    body = (b"On May 31, 2022, the company announced it will change its ticker symbol "
            b"from 'FB' to 'META' effective June 9, 2022.")
    e, = rn.parse_sec(body)["events"]
    assert (e["announcement_date"], e["effective_date"], e["event_state"]) == (
        "2022-05-31", "2022-06-09", "proposed")


def test_sec_two_actions_do_not_borrow_dates():
    rows = active_sec("On March 3, 2025, we changed our common stock ticker symbol from 'ZQA' to "
                      "'ZQB' pursuant to a board resolution effective February 24, 2025.")
    assert not rows or rows == [("ZQA", "ZQB", "2025-03-03", "confirmed")], rows


def test_sec_successive_switches_cannot_borrow_each_others_dates():
    rows = active_sec("We changed our common stock ticker symbol from 'ZQA' to 'ZQB' on March 3, 2025, "
                      "and from 'ZQB' to 'ZQC' effective March 10, 2025.")
    allowed = {("ZQA", "ZQB", "2025-03-03", "confirmed"), ("ZQB", "ZQC", "2025-03-10", "confirmed")}
    assert set(rows) <= allowed, rows


@pytest.mark.parametrize("text", [
    "On March 3, 2025, we informed shareholders that we had changed our common stock ticker symbol "
    "from 'ZQA' to 'ZQB' the previous week.",
    "On March 3, 2025, we notified Nasdaq that we will change our common stock ticker symbol "
    "from 'ZQA' to 'ZQB' next month.",
], ids=["past_change", "future_change"])
def test_sec_no_absolute_effective_date(text):
    assert not active_sec(text), "Only the notification has an absolute date"


def alert_states(body):
    return [(e["event_state"], e["effective_date"]) for e in rn.parse_eca(body)["events"]
            if e["status"] == "official"]


def test_control_plain_issue():
    assert alert_states(tv._block(tv.BASE)) == [("confirmed", "2025-03-03")]


@pytest.mark.parametrize("qualifier,expected", [
    ("This action has been withdrawn.", "cancelled"),
    ("This action remains subject to shareholder approval.", "proposed"),
], ids=["withdrawn", "conditional"])
def test_eca_qualifier_after_named_change(qualifier, expected):
    intro = f"<p>Zeta announced a symbol change from ZQA to ZQB. {qualifier}</p>"
    body = tv._block(tv.BASE).replace(b"<table>", intro.encode() + b"<table>", 1)
    assert qualifier.encode() in body
    states = alert_states(body)
    assert not states or states == [(expected, "2025-03-03")], states


@pytest.mark.parametrize("cell,allowed", [
    ("March 3, 2025 (subject to shareholder approval)", {("proposed", "2025-03-03")}),
    ("March 3, 2025 or March 10, 2025", set()),
    ("March 3, 2025 (revised to March 10, 2025)", {("confirmed", "2025-03-10")}),
], ids=["conditional_cell", "alternative_dates", "corrected_cell"])
def test_eca_whole_effective_date_field(cell, allowed):
    # Only change the table cell. The header publication date stays the same.
    body = tv._block([(k, cell if k == "Marketplace Effective Date for Change" else v) for k, v in tv.BASE])
    assert cell.encode() in body
    states = alert_states(body)
    assert set(states) <= allowed, states


_BASE = "/1326801/000132680122000070/"
_HEADER = _BASE + "0001326801-22-000070.hdr.sgml"
_FILE = _BASE + "may312022-exhibit991.htm"


def fetch_exhibit(swap):
    return rn.read_sec(tv.EX991, tv.sec_site(swap=swap), sleep=lambda _: None)


def test_control_filing_metadata():
    result = fetch_exhibit({})
    assert result["ok"]
    doc = result["document"]
    assert (doc["published_at"], doc["accepted_at"]) == ("2022-05-31", "2022-05-31T20:18:52.000000Z")


@pytest.mark.parametrize("field", [
    b"<FILING-DATE>20220531",
    b"<ACCEPTANCE-DATETIME>20220531161852",
], ids=["seven_digit_date", "thirteen_digit_timestamp"])
def test_sec_truncated_edgar_field(field):
    header = tv.fx("meta-8k-2022.hdr.sgml")
    assert header.count(field) == 1
    result = fetch_exhibit({_HEADER: header.replace(field, field[:-1])})
    doc = result.get("document", {})
    assert not result["ok"] and not doc, (doc.get("published_at"), doc.get("accepted_at"))


def test_sec_one_filename_means_one_occurrence():
    body = tv.fx("meta-8k-ex991.htm")
    line = b"<FILENAME>may312022-exhibit991.htm"
    assert body.count(line) == 1
    result = fetch_exhibit({_FILE: body.replace(line, line + b"\n" + line)})
    assert not result["ok"] and "document" not in result
