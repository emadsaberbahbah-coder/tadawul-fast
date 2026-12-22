"""Offline PR 1336 probes, reconstructed from de978e8e and extended at 686a4088."""
from datetime import timedelta
import json

import pytest

from test_paper_forward_130 import CAL, FWD, GM, H, ML, asd, cs, pr, proof
from test_paper_forward_130 import store as store  # noqa: F401

F = pr.FORWARD_START
C, O = CAL.close_at(F), CAL.open_at(FWD)


def test_lost_winner_cannot_lower_its_own_threshold():
    a, b, c = C - H, C + 7 * H, C + 31 * H
    pf = {a: proof(a, symbols=1000), b: proof(b, symbols=1000), c: proof(c, symbols=900)}
    sizes = {a: 1000, b: 1000, c: 900}
    assert pr.page_capture(sizes, {}, pf, C, O, True)[0] == b
    pf[b]["held"] = False
    sizes[b] = 50
    assert pr.page_capture(sizes, {}, pf, C, O, True)[4]


@pytest.mark.parametrize("forward", [False, True])
def test_gap_before_apparent_winner(forward):
    p, a, b, c = C - H, C + 7 * H, C + 9 * H, C + 31 * H
    sizes = {p: 1000, b: 900, c: 900}
    pf = {p: proof(p, symbols=1000), a: proof(a, held=False, symbols=1000),
          b: proof(b, symbols=900, replaced=[a]), c: proof(c, symbols=900)}
    assert pr.page_capture(sizes, {}, pf, C, O, forward)[4]
    del pf[a]
    assert pr.page_capture(sizes, {}, pf, C, O, forward)[4]


def test_replaced_stamp_in_another_partition():
    a, missing, b = O - 11 * H, O - 6 * H, O + H
    pf = {a: proof(a), b: proof(b, day="2027-01-03", replaced=[missing])}
    assert pr.page_capture({a: 6600, b: 6600}, {}, pf, C, O, True)[4]


@pytest.mark.parametrize("size,live", [(0, None), (1000, 50), (1000, None)])
def test_forward_requires_global_page(size, live):
    t = O - 3 * H
    counts = {ML: {t: 400}, GM: {} if live is None else {t: live}}
    pf = {GM: {t: proof(t, symbols=size)}, ML: {t: proof(t, symbols=400)}}
    rows = pr.memberships([(F, FWD)], CAL, counts, {(ML, t): ["ZQ1.US"]},
                          O + H, proofs=pf, since=C - H)
    assert rows[0]["status"] != "final" and not rows[0]["names"]


def test_restore_has_identical_flags():
    a, b = C + 7 * H, O - H
    caps = {GM: {a: 1000, b: 1000}}
    done = {GM: {a: O + H, b: O + H}}
    pf = {GM: {a: proof(a, symbols=1000), b: proof(b, symbols=1000, minutes=120)}}
    args = ([(F, FWD)], CAL, caps, {(GM, a): ["ZQ1.US"]}, O + H)
    first = pr.memberships(*args, None, done, pf)
    again = pr.memberships(*args, pr.frozen_membership(first), done, pf)
    assert first[0]["status"] == "final"
    assert first[0]["flags"] == again[0]["flags"]


def test_commit_requires_its_run_even_if_last_run_disappears(store):
    assert store.run("--write") == 0
    assert store.tables[pr.TABLE_COMMITS]
    store.tables[pr.TABLE_RUNS].clear()
    store.labels.clear()
    store.loads.clear()
    assert store.run("--write", day=24) == 1
    assert not store.loads


def test_all_frozen_names_missing(store):
    assert store.run("--write") == 0
    store.tables[pr.TABLE_UNIVERSE].clear()
    assert store.run("--write", day=24) == 1
    assert len(store.tables[pr.TABLE_RUNS]) == 1


def test_no_retroactive_universe(store):
    assert store.run("--write", universe=False) == 0
    store.eligible = ["ZQ1.US"]
    assert store.run("--write", day=24) == 0
    assert store.tables[pr.TABLE_EPISODES][-1]["universe_status"] == "not_frozen"


@pytest.mark.parametrize("price_return", [-0.42, 0.33])
def test_rehearsal_uses_one_archive_price_read(store, monkeypatch, price_return):
    reads = []

    def query(*args, **kwargs):
        if "AS ret" in args[3]:
            if reads:
                store.returns["ZQ2.US"] = price_return
            reads.append(1)
        return store.query(*args, **kwargs)

    monkeypatch.setattr(cs, "query_all", query)
    assert store.run("--rehearse") == 0
    assert len(reads) == 1 and len(store.tables[pr.REHEARSAL[0]]) == 1
    assert not any(store.tables[t] for t in pr.LIVE)


@pytest.mark.parametrize("late,replace", [(True, False), (False, True), (False, False)])
def test_two_pages_at_first_freeze(store, monkeypatch, late, replace):
    clock = [C - timedelta(seconds=1)]
    args = ["--write", "--universe", "--out", str(store.out)]

    def load(*a, **kw):
        if late and a[4] == pr.TABLE_RUNS:
            clock[0] = C + timedelta(seconds=30)
        return store.load(*a, **kw)

    monkeypatch.setattr(asd, "load", load)
    assert pr.main(args, session=object(), now_fn=lambda: clock[0]) == 0
    t = O - 7 * H
    evidence = []
    for pg, name in [(GM, "ZQ1.US"), (ML, "ZQ2.US")]:
        page = dict(source_page=pg, captured_at=pr._iso(t))
        stamp = pr._iso(t + H / 4)
        store.caps.append(dict(page, completed_at=stamp, rows_n="6000"))
        store.labels.append(dict(page, symbol=name))
        evidence.append(dict(page, completed_at=stamp, partition_day="2027-01-04",
                             symbols_n="6000", replaced="[]", held="true"))

    def query(*a, **kw):
        if "capture_completions" in a[3]:
            return [dict(x) for x in evidence]
        if replace and "status = 'INVESTABLE'" in a[3]:
            evidence[1]["held"] = "false"
            store.caps.pop()
            store.labels.pop()
            store.eligible = ["ZQ1.US"]
        return store.query(*a, **kw)

    monkeypatch.setattr(cs, "query_all", query)
    monkeypatch.setattr(cs, "table_present", lambda *a: True)
    store.loads.clear()
    rc = pr.main(args, session=object(), now_fn=lambda: O + 2 * H)
    if replace:
        assert rc == 1 and not store.loads
    else:
        assert rc == 0
        week = json.loads(store.tables[pr.TABLE_RUNS][-1]["membership"])[F]
        assert week["origin"] == ("replay" if late else "forward")
        assert len(week["names"]) == 2
