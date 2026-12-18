"""Synthetic recovery probes for PR #1287. No archive access."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_publication_45b4e3e6 import paper, asd, pr, after_close


def test_run_time_cannot_select_older_unverified_snapshot(paper):
    store, run = paper
    deep = store.deep
    store.deep = []
    assert run(17) == 0
    assert store.tables[pr.TABLE_EPISODES][-1]["state"] == "no_bars"
    store.deep = deep
    assert run(18) == 0
    assert store.tables[pr.TABLE_EPISODES][-1]["gross"] == 0
    rows = store.tables[pr.TABLE_RUNS]
    assert len(rows) == 2
    rows[-1]["made_at"] = "2026-12-16T00:00:00Z"
    for b in store.deep:
        if b["date"] == "2026-11-30" and b["symbol"] == "ZP1.US":
            b.update(open=200, close=200, adj_close=200)
    if run(19) == 0:
        assert store.tables[pr.TABLE_EPISODES][-1]["gross"] == 0


def test_mismatched_membership_pair_on_restore(paper):
    store, run = paper
    assert run(17) == 0
    row = store.tables[pr.TABLE_RUNS][0]
    # Suppose membership + its own digest are accidentally replaced together by a different valid pair.
    row["membership"] = "{}"
    row["membership_sha256"] = pr._sha(row["membership"])
    # Same original capture and symbol plus one new label outside the frozen roster.
    store.labels.append(dict(store.labels[0], symbol="ZP2.US"))
    if run(18) == 0:
        assert store.tables[pr.TABLE_RUNS][-1]["episodes_n"] == 1


def test_changed_row_count_is_detected_on_restore(paper):
    store, run = paper
    assert run(17) == 0
    store.caps[0]["rows_n"] = "100"
    if run(18) == 0:
        import json
        rep = json.loads(store.tables[pr.TABLE_RUNS][-1]['report'])
        assert rep['flags'].get('capture_changed') or rep['flags'].get('capture_unverified')
