"""PR 1300 at 475724fa. Run beside test_research_notices.py, offline only.
All qualifications are synthetic mutations. The captured notices are controls.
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
    monkeypatch.setenv("TFB_RESEARCH_NOTICES", "on")

    def unexpected(*args, **kwargs):
        pytest.fail("Unexpected live access")

    monkeypatch.setattr(rn.ams, "_default_opener", unexpected)
    monkeypatch.setattr(rn.ams, "make_session", unexpected)


def confirmed(events):
    return [(e["event_state"], e["effective_date"]) for e in events
            if e["status"] == "official" and e["event_state"] == "confirmed"]


def test_control_date_thread():
    body = (b"On May 31, 2022, the company announced it will change its ticker symbol "
            b"from 'FB' to 'META' effective June 9, 2022.")
    e, = rn.parse_sec(body)["events"]
    assert (e["announcement_date"], e["effective_date"], e["event_state"]) == (
        "2022-05-31", "2022-06-09", "proposed")


def cell(value):
    return tv._block([(k, value if k.startswith("Marketplace Effective Date") else v)
                      for k, v in tv.BASE])


def test_control_plain_and_conditional_cells():
    assert confirmed(rn.parse_eca(cell("March 3, 2025"))["events"]) == [("confirmed", "2025-03-03")]
    assert not confirmed(rn.parse_eca(cell("March 3, 2025 (subject to shareholder approval)"))["events"])


@pytest.mark.parametrize("inner", [
    "March 3, 2025<br/>(subject to shareholder approval)",
    "March 3, 2025<br>WITHDRAWN",
    "March 3, 2025<div>or March 10, 2025</div>",
    "<p>March 3, 2025</p><p>(revised to March 10, 2025)</p>",
], ids=["conditional", "withdrawn", "alternative", "corrected"])
def test_eca_formatting_inside_one_cell_cannot_confirm_the_first_date(inner):
    body = cell(inner)
    assert b"<td>" + inner.encode() + b"</td>" in body
    assert ("confirmed", "2025-03-03") not in confirmed(rn.parse_eca(body)["events"])


@pytest.mark.parametrize("notice,fixture,date", [
    ("ECA2022-125", "eca2022-125.frag.html", "June 9, 2022"),
    ("ECA2026-89", "eca2026-89.frag.html", "February 26, 2026"),
])
def test_first_read_cannot_publish_a_conditional_change(monkeypatch, tmp_path, notice, fixture, date):
    orig = tv.fx(fixture)
    # The second document has several identical dates. Touch only the
    # symbol-change date span, leaving every other action unchanged.
    event, = rn.parse_eca(orig)["events"]
    assert event["event_state"] == "confirmed"
    raw = orig.decode("utf-8")
    start, end = event["extract"]["effective_date"]
    assert raw[start:end] == date and raw[end:].startswith("</td>")
    body = (raw[:end] + "<br/>(subject to shareholder approval)" + raw[end:]).encode("utf-8")
    db = tv.Store()
    rc, report = tv.run_main(monkeypatch, tmp_path, db, "--eca", notice, "--write",
                             opener=tv.opener_for(tv.Resp(200, body)))
    assert rc == 0 and report["recorded"] and report["documents"] == 1
    assert not confirmed(db.tables.get(rn.TABLE_EVENTS, [])), "First ingestion stored a false confirmation"
    assert report["event_state"].get("confirmed", 0) == 0


@pytest.mark.parametrize("qualifier", [
    "The symbol change will not take place.",
    "The symbol change has been postponed until further notice.",
], ids=["will_not_take_place", "postponed"])
def test_explicit_nonoccurrence_cannot_confirm_the_original_date(qualifier):
    intro = f"<p>Zeta announced a symbol change from ZQA to ZQB. {qualifier}</p>"
    body = tv._block(tv.BASE).replace(b"<table>", intro.encode() + b"<table>", 1)
    assert qualifier.encode() in body
    assert not confirmed(rn.parse_eca(body)["events"])
