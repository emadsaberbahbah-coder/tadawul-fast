"""Freeze and recovery probes. Install beside test_paper_publication_45b4e3e6.py."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_publication_45b4e3e6 import paper, asd, pr, after_close  # noqa: E402,F401


def test_no_capture_backfill_cannot_displace_committed_trade(paper):
    store, run = paper
    initial = pr._iso(after_close("2026-11-06"))
    store.caps[0]["captured_at"] = initial
    store.labels[0]["captured_at"] = initial
    assert run(17) == 0
    first = store.tables[pr.TABLE_RUNS][0]
    original = store.tables[pr.TABLE_EPISODES][0]
    assert original["formation"] == "2026-11-06" and original["state"] == "closed"
    assert json.loads(first["report"])["per_formation"][0]["status"] == "no_capture"
    backfill = pr._iso(after_close("2026-10-30"))
    store.caps.append(dict(store.caps[0], captured_at=backfill))
    store.labels.append(dict(store.labels[0], captured_at=backfill))
    if run(18) == 0:
        _, eps = pr.last_complete(lambda sql: store.query(None, None, None, sql), "p", "d")
        assert [(e["formation"], e["state"]) for e in eps] == [("2026-11-06", "closed")]


def test_duplicate_run_marker_is_not_accepted_on_retry(paper, monkeypatch):
    store, run = paper
    def load(*a, **kw):
        n = store.load(*a, **kw)
        if a[4] == pr.TABLE_RUNS:
            store.tables[pr.TABLE_RUNS].append(dict(store.tables[pr.TABLE_RUNS][-1]))
        return n
    monkeypatch.setattr(asd, "load", load)
    assert run() != 0
    monkeypatch.setattr(asd, "load", store.load)
    assert run() != 0, "duplicate rejected on publication must also be rejected on restoration"


def test_capture_unverified_persists_on_identical_retry(paper):
    store, run = paper
    store.caps[0]["rows_n"] = None
    assert run() == 0
    first = store.tables[pr.TABLE_RUNS][0]
    assert json.loads(first["report"])["flags"]["capture_unverified"] == 1
    assert run() == 0
    last = store.tables[pr.TABLE_RUNS][-1]
    assert json.loads(last["report"])["flags"].get("capture_unverified") == 1
    assert len(store.tables[pr.TABLE_RUNS]) == 1


def test_dry_read_does_not_treat_missing_episode_table_as_fresh_install(paper, monkeypatch, tmp_path):
    import capture_safety as cs
    import datetime as dt
    store, run = paper
    assert run(17) == 0
    assert store.tables[pr.TABLE_RUNS][0]["episodes_n"] == 1
    store.tables[pr.TABLE_EPISODES].clear()
    store.caps.clear()
    store.labels.clear()
    monkeypatch.setattr(cs, "table_present", lambda *a: a[-1] == pr.TABLE_RUNS)
    clock = lambda: dt.datetime(2026, 12, 18, 7, 37, tzinfo=dt.timezone.utc)
    rc = pr.main(["--out", str(tmp_path / "dry.json")], session=object(), now_fn=clock)
    assert rc != 0


def test_frozen_identical_capture_is_idempotent(paper):
    store, run = paper
    assert run() == run() == 0
    assert len(store.tables[pr.TABLE_RUNS]) == 1
