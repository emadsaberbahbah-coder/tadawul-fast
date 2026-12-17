"""PR 1287 synthetic durability tests. Put beside test_paper_recommendations.py."""
import datetime as dt
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_recommendations import _Store, GM, FORMS, bars, after_close, UTC, pr  # noqa: E402
import capture_safety as cs  # noqa: E402
import archive_symbol_deep as asd  # noqa: E402


@pytest.fixture
def paper(monkeypatch, tmp_path):
    t = pr._iso(after_close(FORMS[0][0]))
    page = {"source_page": GM, "captured_at": t}
    labels = [dict(page, symbol="ZP1.US")]
    def flat(s):
        return bars(s, lambda _i, _d: 100)
    store = _Store([dict(page, rows_n="6000")], labels, flat("ZP1.US") + flat("ZP2.US") + flat("SPY.US") + flat("RSP.US"))
    monkeypatch.setenv("TFB_PAPER_RECS","on")
    monkeypatch.setattr(cs,"query_all",store.query)
    monkeypatch.setattr(asd,"ensure_table",lambda *a,**kw: None)
    monkeypatch.setattr(asd,"load",store.load)
    def run(day=18):
        clock = lambda: dt.datetime(2026, 12, day, 7, 37, tzinfo=UTC)
        return pr.main(["--write","--out",str(tmp_path / "p.json")],session=object(),now_fn=clock)
    return store,run


def test_complete_identical_run_is_not_repeated(paper):
    store, run = paper
    assert run() == run() == 0
    assert len(store.tables[pr.TABLE_RUNS]) == 1


@pytest.mark.parametrize("table,field,value", [
    (pr.TABLE_EPISODES, "symbol", "ZP2.US"),
    (pr.TABLE_EPISODES, "gross", -.50),
    (pr.TABLE_RUNS, "report", "{}"),
    (pr.TABLE_RUNS, "episodes_digest", "0"*64),
])
def test_bad_write_is_not_acknowledged(paper,monkeypatch,table,field,value):
    store, run = paper
    def load(*a,**kw):
        n = store.load(*a,**kw)
        if a[4] == table:
            store.tables[table][-1][field] = value
        return n
    monkeypatch.setattr(asd,"load",load)
    assert run() != 0


def test_bad_report_cannot_be_restored(paper):
    store, run = paper
    assert run() == 0
    store.tables[pr.TABLE_RUNS][0]["report"] = "{}"
    try:
        prior,_ = pr.last_complete(lambda sql: store.query(None,None,None,sql),"p","d")
    except pr.Stop:
        return
    assert prior is None


def test_frozen_name_does_not_change_at_same_capture(paper):
    store, run = paper
    assert run(17) == 0
    original = store.tables[pr.TABLE_EPISODES][0]
    assert original["state"] == "closed"
    store.labels[0]["symbol"] = "ZP2.US"
    # Reject a changed snapshot or at least retain the frozen name.
    if run(18) == 0:
        prior,eps = pr.last_complete(lambda sql: store.query(None,None,None,sql),"p","d")
        assert [e["episode_id"] for e in eps] == [original["episode_id"]]


def test_swapped_open_names_do_not_get_false_noop(paper):
    store,run = paper
    t = pr._iso(after_close("2026-12-11"))
    store.caps[0]["captured_at"] = t
    store.labels = [dict(store.labels[0], symbol=s, captured_at=t) for s in ("ZP1.US", "ZP2.US")]
    def mark(a,b):
        for row in store.deep:
            if row["date"] == "2026-12-17" and row["symbol"] in ("ZP1.US", "ZP2.US"):
                v = a if row["symbol"] == "ZP1.US" else b
                row.update(open=v,close=v,adj_close=v)
    mark(90,110)
    assert run() == 0
    mark(110,90)
    if run() == 0:
        assert len(store.tables[pr.TABLE_RUNS]) == 2


def test_missing_frozen_capture_does_not_erase_closed_episode(paper):
    store, run = paper
    assert run(17) == 0
    original = store.tables[pr.TABLE_EPISODES][0]
    assert original['state'] == 'closed'
    store.caps.clear()
    store.labels.clear()
    if run(18) == 0:
        prior, eps = pr.last_complete(lambda sql: store.query(None, None, None, sql), "p", "d")
        assert [(e["episode_id"], e["state"]) for e in eps] == [(original["episode_id"], "closed")]


def test_wrong_universe_rank_is_not_accepted_as_a_matching_write(paper, monkeypatch):
    store, run = paper
    def alter(*a, **kw):
        n = store.load(*a, **kw)
        if a[4] == pr.TABLE_EPISODES:
            store.tables[pr.TABLE_EPISODES][-1]['universe_percentile'] = 0.99
        return n
    monkeypatch.setattr(asd, "load", alter)
    assert run() != 0


@pytest.mark.parametrize("matched", [True, False])
def test_counts_only_universe_replay_reconciles_symbol(paper, monkeypatch, tmp_path, matched):
    import json
    store, _run = paper
    original = store.query
    f = FORMS[0][0]
    def with_pool(session, project, location, sql, **kw):
        if "AS ret" in sql and "AS formation" in sql:
            pool = [{"formation": f, "symbol": s, "ret": "-0.1"} for s in ("ZP3.US", "ZP4.US")]
            if matched:
                pool.append({"formation": f, "symbol": "ZP1.US", "ret": "0.0"})
            return pool
        return original(session, project, location, sql, **kw)
    monkeypatch.setattr(cs, "query_all", with_pool)
    monkeypatch.setattr(cs, "table_present", lambda *a, **kw: False)
    out = tmp_path / "public.json"
    clock = lambda: dt.datetime(2026, 12, 18, 7, 37, tzinfo=UTC)
    rc = pr.main(["--universe", "--out", str(out)], session=object(), now_fn=clock)
    assert store.loads == []
    if not matched and rc != 0:
        return
    assert rc == 0
    text = out.read_text()
    assert "ZP1.US" not in text and "digest" not in text
    report = json.loads(text)
    assert report["closed"]["n"] == 1
    u = report["universe"]
    assert (u["closed_ranked"], u["closed_unranked"]) == ((1, 0) if matched else (0, 1))
