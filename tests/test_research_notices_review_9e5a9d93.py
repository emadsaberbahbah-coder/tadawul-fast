"""PR 1300 at 9e5a9d93. Synthetic Nasdaq alerts, offline only."""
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


def alert(phrase):
    # The alert is dated March 4. The sentence refers to the exact March 3
    # effective date in the clean table. Only the predicate changes.
    body = tv._block(tv.BASE).replace(b"Monday, March 3, 2025", b"Tuesday, March 4, 2025")
    prose = f"<p>The symbol change from ZQA to ZQB {phrase} on March 3, 2025.</p>"
    body = body.replace(b"<p><table>", (prose + "<table>").encode(), 1).replace(b"</table></p>", b"</table>", 1)
    assert prose.encode() in body and b"<td>March 3, 2025</td>" in body
    return body


@pytest.mark.parametrize("phrase,states", [
    ("was implemented", ["confirmed"]),
    ("was effective", ["confirmed"]),
    ("has not been implemented", []),
    ("was not completed", []),
    ("will not take place", ["cancelled"]),
])
def test_control_states(phrase, states):
    doc = rn.parse_eca(alert(phrase))
    assert doc["published_at"] == "2025-03-04"
    assert [e["event_state"] for e in doc["events"]] == states


@pytest.mark.parametrize("phrase", ["was not implemented", "was not effective", "was not yet effective"])
def test_negated_implementation_or_effect_on_the_table_date_withholds(phrase):
    events = rn.parse_eca(alert(phrase))["events"]
    assert [(e["event_state"], e["effective_date"]) for e in events] == []


def test_first_ingestion_cannot_record_a_date_explicitly_denied(monkeypatch, tmp_path):
    store = tv.Store()
    body = alert("was not implemented")
    rc, report = tv.run_main(monkeypatch, tmp_path, store, "--eca", "ECA2025-7", "--write",
                             opener=tv.opener_for(tv.Resp(200, body)))
    assert rc == 0 and report["recorded"] and report["failed"] == 0
    assert len(store.tables[rn.TABLE_DOCS]) == len(store.tables[rn.TABLE_RUNS]) == 1
    rows = store.tables.get(rn.TABLE_EVENTS, [])
    assert [(e["source_kind"], e["event_state"], e["effective_date"]) for e in rows] == []
    assert report["events"] == 0 and report["event_state"].get("confirmed", 0) == 0
