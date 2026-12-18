"""R3 regressions for PR 1300 at fb6c3d66. Synthetic Nasdaq alerts only."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_notices as tv  # noqa: E402

rn = tv.rn
FIRST = ("ZQA", "ZQB")
SECOND = ("ZQC", "ZQD")
DEFER = "The symbol change from ZQC to ZQD has been postponed."
WITHDRAW = "The symbol change from ZQC to ZQD has now been withdrawn."
BOTH = "The symbol change from ZQC to ZQD was previously postponed. " + WITHDRAW


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("TFB_RESEARCH_NOTICES", "on")

    def unexpected(*args, **kwargs):
        pytest.fail("Unexpected live access")

    monkeypatch.setattr(rn.ams, "_default_opener", unexpected)
    monkeypatch.setattr(rn.ams, "make_session", unexpected)


def alert(prose, *, second_cell="March 3, 2025", single=False):
    def table(fields):
        rows = "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in fields)
        return f"<table>{rows}</table>"

    other = [("Company Name/Issue", "Omega Corp. Common Stock"), ("CUSIP#", "12345X107"),
             ("Current Symbol", SECOND[0]), ("New Symbol", SECOND[1]),
             ("Marketplace Effective Date for Change", second_cell)]
    blocks = ("" if single else table(tv.BASE)) + f"<p>{prose}</p>" + table(other)
    return tv._alert(block="PLACEHOLDER").replace(b"<p>PLACEHOLDER</p>", blocks.encode())


def states(events, pair):
    return [e["event_state"] for e in events if (e["old_code"], e["new_code"]) == pair]


@pytest.mark.parametrize("prose,second", [
    ("", ["confirmed"]),
    (DEFER, []),
    (WITHDRAW, ["cancelled"]),
], ids=["plain", "defer_only", "withdraw_only"])
def test_two_issue_controls(prose, second):
    events = rn.parse_eca(alert(prose))["events"]
    assert states(events, FIRST) == ["confirmed"]
    assert states(events, SECOND) == second


@pytest.mark.parametrize("prose", [
    BOTH,
    DEFER + " This action remains subject to shareholder approval.",
    DEFER + " The symbol change from ZQC to ZQD is on hold until further notice.",
], ids=["withdrawn", "conditional_reference", "repeated_deferral"])
def test_later_sentence_must_not_retarget_another_issue(prose):
    events = rn.parse_eca(alert(prose))["events"]
    assert states(events, FIRST) == ["confirmed"]
    assert "confirmed" not in states(events, SECOND)


def test_withdrawal_of_issue_with_qualified_cell_is_still_scoped_to_that_issue():
    body = alert(WITHDRAW, second_cell="March 3, 2025<br>WITHDRAWN")
    events = rn.parse_eca(body)["events"]
    assert states(events, SECOND) == []
    assert states(events, FIRST) == ["confirmed"]


def test_first_read_and_reuse_cannot_record_a_cancellation_on_the_other_issue(monkeypatch, tmp_path):
    body = alert(BOTH)
    store = tv.Store()
    for _ in range(2):
        rc, report = tv.run_main(monkeypatch, tmp_path, store, "--eca", "ECA2025-7", "--write",
                                 opener=tv.opener_for(tv.Resp(200, body)))
        assert rc == 0 and report["recorded"] and report["failed"] == 0
    assert len(store.tables[rn.TABLE_DOCS]) == 1
    assert len(store.tables[rn.TABLE_RUNS]) == 2
    rows = store.tables.get(rn.TABLE_EVENTS, [])
    assert states(rows, FIRST) == ["confirmed"]
    assert "confirmed" not in states(rows, SECOND)


@pytest.mark.parametrize("verb", ["taken place", "occurred", "been implemented"])
def test_explicit_nonoccurrence_in_present_perfect_cannot_confirm(verb):
    # Non-occurrence does not by itself imply permanent cancellation.
    body = alert(f"The symbol change from ZQC to ZQD has not {verb}.", single=True)
    events = rn.parse_eca(body)["events"]
    assert "confirmed" not in states(events, SECOND)
