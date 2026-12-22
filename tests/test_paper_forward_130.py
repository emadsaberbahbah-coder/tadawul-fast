"""paper_recommendations 1.3.0 - ChatGPT's readiness ruling and design review of 22 Dec 2026. Invented symbols (ZQ...).

F1 a capture is used only when it was finished before the entry open, and a late one is out of the completeness median
F2 a capture that was finished and then lost, or may have been replaced, leaves its week unverified for good; an older
   capture never takes its place
F3 the forward trial: a completion row is required, a run must have been recorded before the close, its own book and
   figures; replay and forward are never added together
F4 the eligible universe is frozen with the roster and read back; ranks come from the frozen names alone
F5 the rehearsal: a new run with episodes, restored, repeated with the same digests and no write; an earlier rehearsal
   does not count; a real paper table stops it
F6 the workflow's words, and the queries
"""
import datetime as dt
import json
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_recommendations import CAL, FORMS, GM, LATE, ML, ROOT, SESS, UTC, _Store, after_close, bars, pr  # noqa: E402
import archive_symbol_deep as asd  # noqa: E402
import capture_safety as cs  # noqa: E402

H = dt.timedelta(hours=1)
F0, E0 = FORMS[0]
CLOSE, OPEN = CAL.close_at(F0), CAL.open_at(E0)
A, B = CLOSE + 5 * H, OPEN - 20 * H                   # two captures of the first week's window
FWD = dict(FORMS)[pr.FORWARD_START]


def proof(t, minutes=2, held=True, day=None, symbols=6600, replaced=()):
    return {"completed_at": t + dt.timedelta(minutes=minutes), "day": day or t.date().isoformat(), "held": held,
            "symbols": symbols, "replaced": None if replaced is None else list(replaced)}


def pick(counts, done=None, proofs=None, forward=False, start=CLOSE - 60 * 24 * H):
    return pr.page_capture(counts, done or {}, proofs or {}, CLOSE, OPEN, forward, start)


# F1
def test_f1_a_capture_finished_after_the_open_is_not_used():
    done = {A: A + H, B: OPEN + H}
    t, finished, evidence, flags, bad = pick({A: 6600, B: 6600}, done, {A: proof(A), B: proof(B, minutes=60 * 21)})
    assert (t, finished, evidence, flags, bad) == (A, A + dt.timedelta(minutes=2), "completion row", ["capture_late"], False)
    assert pick({A: 6600, B: 6600}, {A: A + H, B: B + H})[:3] == (B, B + H, "partition")
    assert pick({A: 6600}, {A: OPEN})[0] is None                     # finished at the open itself: too late


def test_f1_the_cutoff_comes_before_the_reference_median():
    """ChatGPT's case: 1000 and 900 rows give a median of 950, so 900 is not complete; a late capture of 50 rows would
    pull the median to 900 and let it through."""
    first = CLOSE - 30 * H
    counts = {first: 1000, A: 900, B: 50}
    late = {first: proof(first, symbols=1000), A: proof(A, symbols=900), B: proof(B, minutes=60 * 21, symbols=50)}
    assert pr.complete_by(counts, OPEN) == [first, A]                # what the median would do with the late one in
    t, *_rest, bad = pick(counts, {}, late)
    assert t is None and bad is False
    late[A]["symbols"] = 990
    assert pick({first: 1000, A: 990, B: 50}, {}, late)[0] == A


@pytest.mark.parametrize("forward", [False, True])
def test_f1_an_altered_capture_keeps_its_original_size_in_the_reference(forward):
    """ChatGPT's P1-1: 1000, 1000 and 900 choose the middle one. Its stored count falls to 50: the last one must not
    become complete by that, and the week is unverified."""
    first, mid, last = CLOSE - 30 * H, A, B
    size = {first: 1000, mid: 1000, last: 900}
    proofs = {t: proof(t, symbols=n) for t, n in size.items()}
    assert pick(size, {}, proofs, forward)[0] == mid
    proofs[mid]["held"] = False
    assert pick({**size, mid: 50}, {}, proofs, forward) == (None, None, None, ["capture_lost"], True)
    assert pick({first: 1000, last: 900}, {}, proofs, forward)[4]        # gone altogether: the same
    # without completion rows the size at the deadline is not known: refused, not guessed
    done = {first: OPEN + H, mid: mid + H, last: last + H}
    assert pick({first: 50, mid: 1000, last: 900}, done) == (None, None, None, ["reference_unknown"], True)


def test_f1_a_capture_without_a_known_size_is_no_forward_evidence():
    t, *_x, flags, bad = pick({A: 6600}, {}, {A: proof(A, symbols=None)}, forward=True)
    assert t is None and bad and flags == ["capture_unproven"]


# F2
@pytest.mark.parametrize("still_there", [False, True])
def test_f2_a_lost_or_altered_capture_leaves_the_week_unverified(still_there):
    counts = {A: 6600, **({B: 6600} if still_there else {})}
    t, _d, _e, flags, bad = pick(counts, {}, {A: proof(A), B: proof(B, held=False)})
    assert t is None and bad and flags == ["capture_lost"]           # A is never put in B's place
    t, _d, _e, flags, bad = pick({B: 6600}, {}, {A: proof(A, held=False), B: proof(B)})
    assert t == B and not bad                                        # an older one that went makes no difference


def test_f2_a_partition_written_after_the_open_may_have_replaced_one():
    after = OPEN + 9 * H                                             # the same UTC day as the entry open
    assert after.date() == OPEN.date()
    t, _d, _e, flags, bad = pick({A: 6600, after: 6600}, {A: A + H, after: after + H})
    assert t is None and bad and flags == ["capture_maybe_replaced"]
    # the archive's own rows of that day show that nothing was there before
    t, *_x, bad = pick({A: 6600, after: 6600}, {A: A + H, after: after + H}, {after: proof(after)})
    assert t == A and not bad
    next_day = OPEN + 12 * H
    assert next_day.date() > OPEN.date() and pick({A: 6600, next_day: 6600}, {A: A + H, next_day: next_day + H})[0] == A


def test_f2_a_row_after_the_open_does_not_prove_that_nothing_was_there_before():
    """ChatGPT's P1-2: the first capture's row could not be written, the page is replaced after the open and that load's
    row is written. The row names what it replaced, so the hole is seen."""
    morning, after = OPEN - 4 * H, OPEN + 9 * H
    counts = {A: 6600, after: 6600}
    base = {A: proof(A)}
    for forward in (False, True):
        got = pick(counts, {}, {**base, after: proof(after, replaced=[morning])}, forward)
        assert got == (None, None, None, ["capture_unaccounted"], True)
        got = pick(counts, {}, {**base, after: proof(after, replaced=None)}, forward)          # what it replaced is not known
        assert got[3:] == (["capture_unaccounted"], True)
        whole = {**base, morning: proof(morning, held=False), after: proof(after, replaced=[morning])}
        assert pick(counts, {}, whole, forward)[3:] == (["capture_lost"], True)                # known, and lost
        small = {**base, morning: proof(morning, held=False, symbols=40), after: proof(after, replaced=[morning])}
        assert pick(counts, {}, small, forward)[0] == A                                        # known, and never complete
        assert pick(counts, {}, {**base, after: proof(after)}, forward)[0] == A                # nothing was there
    # a hole on the chosen capture's own day
    day_two = A + 2 * H
    assert day_two.date() == A.date()
    assert pick({day_two: 6600}, {}, {day_two: proof(day_two, replaced=[A])}, True)[3:] == (["capture_unaccounted"], True)
    assert pick({day_two: 6600}, {}, {day_two: proof(day_two, replaced=[A]), A: proof(A, held=False)}, True)[0] == day_two


def test_f2_a_hole_in_the_reference_refuses_whatever_day_it_is_on():
    """After ChatGPT's HOLD on 686a4088: the range runs from the oldest reference capture, not from the winner's day."""
    old = [CLOSE - (30 + 24 * k) * H for k in range(5)]
    counts = {**{t: 6600 for t in old}, A: 6600, B: 6600}
    good = {t: proof(t) for t in counts}
    for forward in (False, True):
        assert pick(counts, {}, good, forward)[0] == B
        for t in old:
            assert pick(counts, {}, {**good, t: proof(t, replaced=None)}, forward)[3:] == (["capture_unaccounted"], True)
            gone = t - H
            assert pick(counts, {}, {**good, t: proof(t, replaced=[gone])}, forward)[3:] == (["capture_unaccounted"], True)
    without = {k: v for k, v in good.items() if k != old[2]}
    assert pick(counts, {}, without, True)[3:] == (["capture_unproven"], True)
    # what is older than the last twenty captures, or later than the deadline's day, bears on nothing
    long_ago = {CLOSE - 24 * k * H: 6600 for k in range(1, 30)}
    lp = {t: proof(t) for t in long_ago}
    lp[min(long_ago)]["replaced"] = None
    assert pick({**counts, **long_ago}, {}, {**good, **lp}, True)[0] == B
    far = OPEN + 48 * H
    assert pick({**counts, far: 6600}, {}, {**good, far: proof(far, replaced=None)}, True)[0] == B


def test_f2_a_hole_at_the_very_start_counts_until_twenty_later_captures_displace_it():
    """ChatGPT's P1-1 on 39f4bf2c: 1000, replaced the same day by 950, then 900 as the candidate. Whole, the median is
    950 and 900 is refused; without the first row it would be 925 and 900 would pass."""
    zero = CLOSE - 9 * 24 * H
    one, two = zero + H, A
    whole = {zero: proof(zero, held=False, symbols=1000), one: proof(one, symbols=950, replaced=[zero]), two: proof(two, symbols=900)}
    counts = {one: 950, two: 900}
    for forward in (False, True):
        assert pick(counts, {}, whole, forward) == (None, None, None, [], False)           # known, and not complete
        hole = {k: v for k, v in whole.items() if k != zero}
        assert pick(counts, {}, hole, forward) == (None, None, None, ["capture_unaccounted"], True)
        # the replacement itself, n more and the candidate: nineteen later ones do not displace it, twenty do
        for n in (16, 17, 18):
            later = {zero + (2 + k) * 6 * H: 950 for k in range(n)}
            assert max(later) < CLOSE
            got = pick({**counts, **later, two: 950}, {}, {**hole, **{t: proof(t, symbols=950) for t in [*later, two]}}, forward)
            assert got[4] is (n < 18) and (n < 18 or got[0] == two)
    # what is from before the start of the forward evidence is neither a reference nor a hole
    assert pick(counts, {}, {two: proof(two, symbols=900)}, True, start=two)[0] == two
    assert pick(counts, {}, {one: proof(one, symbols=1000), two: proof(two, symbols=900)}, True, start=two)[0] == two
    assert pick(counts, {}, {two: proof(two, symbols=900)}, True)[3:] == (["capture_unproven"], True)
    assert pr.FORWARD_EVIDENCE < CAL.close_at(pr.FORWARD_START)


def test_f2_a_page_without_a_symbol_column_makes_no_replay_week():
    """ChatGPT's P1-2 on 39f4bf2c: the page said "Loading..."; its row had no size and the view no row of it."""
    caps, lab = {ML: {A: 255}}, {(ML, A): ["ZQ1.US"]}
    for size in (None, 0):
        proofs = {GM: {A: proof(A, symbols=size)}, ML: {A: proof(A, symbols=255)}}
        row = pr.memberships(FORMS[:1], CAL, caps, lab, LATE, None, {}, proofs)[0]
        assert row["status"] == "unverified" and row["names"] == [] and pr.ledger([row], FORMS, lambda r: None) == []


def test_f2_an_empty_or_shrunken_choice_is_refused():
    assert pick({A: 0}, {}, {A: proof(A, symbols=0)}, True)[3:] == (["capture_empty"], True)
    assert pick({A: 0}, {A: A + H})[3:] == (["capture_empty"], True)
    assert pick({A: 50}, {}, {A: proof(A)}, True)[3:] == (["capture_mismatch"], True)


def test_f2_an_unverified_week_is_frozen_and_counted():
    caps, lab = {GM: {A: 6600}}, {(GM, A): ["ZQ1.US"]}
    proofs = {GM: {A: proof(A), B: proof(B, held=False)}}
    rows = pr.memberships(FORMS[:1], CAL, caps, lab, LATE, None, {}, proofs)
    assert rows[0]["status"] == "unverified" and rows[0]["names"] == [] and rows[0]["flags"] == ["capture_lost"]
    assert pr.ledger(rows, FORMS, lambda r: None) == []
    frozen = pr.frozen_membership(rows)
    assert frozen[F0] == {"status": "unverified", "origin": "replay", "flags": ["capture_lost"]}
    healed = pr.memberships(FORMS[:1], CAL, caps, lab, LATE, frozen, {}, {GM: {A: proof(A)}})
    assert healed[0]["status"] == "unverified" and healed[0]["flags"] == ["capture_changed", "capture_lost"]
    rep = pr.report(healed, [], "2027-02-26")
    assert rep["formations_unverified"] == 1 and rep["formations"] == rep["recommendations"] == 0
    assert "1 unverified" in "\n".join(pr.summary(rep))
    early = pr.memberships(FORMS[:1], CAL, caps, lab, OPEN - H, None, {}, proofs)
    assert early[0]["status"] == "provisional"                       # nothing is final before the open


def test_f2_a_frozen_capture_written_again_keeps_its_roster():
    caps, lab = {GM: {A: 6600}}, {(GM, A): ["ZQ1.US"]}
    frozen = pr.frozen_membership(pr.memberships(FORMS[:1], CAL, caps, lab, LATE, None, {GM: {A: A + H}}))
    assert frozen[F0]["captures"][GM] == {"captured_at": pr._iso(A), "rows": 6600, "completed_at": pr._iso(A + H),
                                          "evidence": "partition"}
    for done, proofs in (({GM: {A: OPEN + H}}, {}), ({GM: {A: A + H}}, {GM: {A: proof(A, held=False)}})):
        row = pr.memberships(FORMS[:1], CAL, caps, lab, LATE, frozen, done, proofs)[0]
        assert row["status"] == "final" and row["names"] == [("ZQ1.US", GM)] and "capture_rewritten" in row["flags"]


def test_f2_a_late_capture_is_told_the_same_way_by_the_next_run():
    caps, lab = {GM: {A: 6600, B: 6600}}, {(GM, A): ["ZQ1.US"], (GM, B): ["ZQ2.US"]}
    done = {GM: {A: A + H, B: OPEN + H}}
    after = {GM: {OPEN + 9 * H: proof(OPEN + 9 * H), **{A: proof(A), B: proof(B, minutes=60 * 21)}}}
    first = pr.memberships(FORMS[:1], CAL, caps, lab, LATE, None, done, after)
    assert first[0]["flags"] == ["capture_late"] and first[0]["names"] == [("ZQ1.US", GM)]
    again = pr.memberships(FORMS[:1], CAL, caps, lab, LATE, pr.frozen_membership(first), done, after)
    drop = ("deadline",)
    assert {k: v for k, v in again[0].items() if k not in drop} == {k: v for k, v in first[0].items() if k not in drop}
    assert pr.frozen_membership(again) == pr.frozen_membership(first)


# F3
def forward_world(since, proofs=True):
    ix = [f for f, _e in FORMS].index(pr.FORWARD_START)
    t0, t1 = after_close(FORMS[ix - 1][0]), after_close(pr.FORWARD_START)
    caps = {GM: {t0: 6600, t1: 6600}}
    lab = {(GM, t0): ["ZQ1.US"], (GM, t1): ["ZQ1.US", "ZQ2.US"]}
    done = {GM: {t: t + H / 4 for t in (t0, t1)}}
    pf = {GM: {t0: proof(t0), **({t1: proof(t1)} if proofs else {})}}
    return pr.memberships(FORMS[ix - 1:ix + 1], CAL, caps, lab, LATE, None, done, pf, since), ix


def test_f3_forward_needs_a_run_recorded_before_the_close_and_a_completion_row():
    close = CAL.close_at(pr.FORWARD_START)
    assert pr.FORWARD_START == "2026-12-31" and FWD == "2027-01-04"
    rows, _ix = forward_world(close - H)
    assert [r["origin"] for r in rows] == ["replay", "forward"] and rows[1]["status"] == "final" and rows[1]["flags"] == []
    for since in (None, close, close + dt.timedelta(seconds=30), close + H):
        rows, _ix = forward_world(since)
        assert rows[1]["origin"] == "replay" and rows[1]["flags"] == ["not_prospective"]
    rows, _ix = forward_world(close - H, proofs=False)
    assert rows[0]["status"] == "final" and rows[1]["status"] == "unverified" and rows[1]["flags"] == ["capture_unproven"]
    # the origin is frozen with the roster: a later run cannot make a replayed week forward, or the reverse
    was_replay, _ix = forward_world(None)
    ix = [f for f, _e in FORMS].index(pr.FORWARD_START)
    again = pr.memberships(FORMS[ix:ix + 1], CAL, {}, {}, LATE, pr.frozen_membership(was_replay), {}, {}, close - H)
    assert again[0]["origin"] == "replay"


def test_f3_an_older_forward_capture_with_a_row_does_not_replace_the_latest_without_one():
    t, _d, _e, flags, bad = pick({A: 6600, B: 6600}, {A: A + H, B: B + H}, {A: proof(A)}, forward=True)
    assert t is None and bad and flags == ["capture_unproven"]


def test_f3_two_books_and_no_mixed_figure():
    rows, ix = forward_world(CAL.close_at(pr.FORWARD_START) - H)
    price = {"ZQ1.US": 1.10, "ZQ2.US": 0.80}

    def resolve(r):
        g = price[r["symbol"]] - 1.0
        r.update(state="closed", gross=g, net=g, spy=0.0, rsp=0.0, flags=[])
    recs = pr.ledger(rows, FORMS[ix - 1:], resolve)
    assert [(r["origin"], r["symbol"]) for r in recs] == [("replay", "ZQ1.US"), ("forward", "ZQ1.US"), ("forward", "ZQ2.US")]
    assert len({r["episode_id"] for r in recs}) == 3
    rep = pr.report(rows, recs, "2027-02-26")
    assert rep["closed"]["n"] == 1 and rep["closed"]["mean_net"] == pytest.approx(0.10) and rep["recommendations"] == 1
    fwd = rep["forward"]
    assert fwd["closed"]["n"] == 2 and fwd["closed"]["mean_net"] == pytest.approx(-0.05) and fwd["by_origin"] == {"forward": 2}
    assert [x["formation"] for x in rep["per_formation"]] == [FORMS[ix - 1][0]]
    assert [x["formation"] for x in fwd["per_formation"]] == [pr.FORWARD_START]
    text = pr.summary(rep)
    assert text[0].startswith("paper recommendations to") and any(x.startswith("FORWARD TRIAL to") for x in text)
    assert "digest" not in json.dumps(pr.public(rep))


def test_f3_completion_rows():
    row = {"source_page": GM, "partition_day": "2026-12-23", "captured_at": "2026-12-23T01:00:00.000000Z",
           "completed_at": "2026-12-23T01:01:30.000000Z", "held": "true", "symbols_n": "6558", "replaced": "[]"}
    got = pr.completions([row])[GM]
    (t, x), = got.items()
    assert x == {"completed_at": t + dt.timedelta(seconds=90), "day": "2026-12-23", "held": True, "symbols": 6558, "replaced": []}
    before = pr.completions([dict(row, replaced='["2026-12-23T00:10:00.000000Z"]')])[GM][t]["replaced"]
    assert before == [t - dt.timedelta(minutes=50)] and pr.completions([dict(row, replaced=None)])[GM][t]["replaced"] is None
    with pytest.raises(pr.Stop):
        pr.completions([row, dict(row, completed_at="2026-12-23T09:00:00.000000Z")])
    with pytest.raises(pr.Stop):
        pr.completions([dict(row, completed_at="2026-12-23T00:59:00.000000Z")])


# F4, F5
class Store(_Store):
    """BigQuery's answers for a whole run: the pages, the bars and every paper table, the rehearsal's included."""

    def __init__(self, caps, labels, deep, eligible, returns):
        super().__init__(caps, labels, deep)
        self.tables = {t: [] for t in pr.LIVE + pr.REHEARSAL}
        self.eligible, self.returns, self.asked = eligible, returns, []

    def query(self, session, project, location, sql, label=None, **kw):
        self.asked.append(sql)
        if "research_bulk_" in sql:                                   # 1.4.0: the daily tables hold nothing here
            return []
        if "CURRENT_TIMESTAMP()" in sql:
            return [{"read_at": "2026-12-22T06:31:15.493768Z"}]
        text = lambda rows: [{k: (None if v is None else str(v)) for k, v in r.items()} for r in rows]  # noqa: E731
        if "eligible_name" in sql:
            return [{"formation": f, "eligible_name": s} for f in re.findall(r"STRUCT\(DATE '([\d-]+)' AS formation", sql)
                    for s in self.eligible]
        if "AS ret" in sql:
            runs = re.findall(r"STRUCT\(DATE '([\d-]+)' AS formation, '(pr-[^']+)' AS run", sql)
            if runs:
                table = re.search(r"\.(paper_rec_\w*universe)`", sql).group(1)
                pool = [(r["formation"], r["symbol"]) for r in self.tables[table] if (r["formation"], r["run"]) in runs]
            else:
                pool = [(f, s) for f in set(re.findall(r"STRUCT\(DATE '([\d-]+)' AS formation", sql)) for s in self.eligible]
            return [{"formation": f, "symbol": s, "ret": str(self.returns.get(s, 0.0))} for f, s in pool]
        for t, rows in self.tables.items():
            if re.search(r"\." + t + "`", sql):
                run = re.search(r"WHERE run = '([^']+)'", sql)
                return text([r for r in rows if run is None or r["run"] == run.group(1)])
        return super().query(session, project, location, sql, label=label, **kw)


@pytest.fixture
def store(monkeypatch, tmp_path):
    t = after_close(F0)
    page = {"source_page": GM, "captured_at": pr._iso(t)}
    flat = lambda s, p=100.0: bars(s, lambda _i, _d: p)  # noqa: E731
    st = Store([dict(page, rows_n="6000", completed_at=pr._iso(t + H / 6))], [dict(page, symbol="ZQ1.US")],
               flat("ZQ1.US") + flat("SPY.US") + flat("RSP.US"), ["ZQ1.US", "ZQ2.US", "ZQ3.US"], {"ZQ2.US": -0.1, "ZQ3.US": 0.2})
    monkeypatch.setenv("TFB_PAPER_RECS", "on")
    monkeypatch.setattr(cs, "query_all", st.query)
    monkeypatch.setattr(cs, "table_present", lambda s, p, d, t: bool(st.tables.get(t)))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(asd, "load", st.load)
    st.out = tmp_path / "p.json"
    st.run = lambda *args, day=23, universe=True: pr.main(
        [*args, *(["--universe"] if universe else []), "--out", str(st.out)], session=object(),
        now_fn=lambda: dt.datetime(2026, 12, day, 7, 37, tzinfo=UTC))
    return st


def test_f4_the_universe_is_frozen_once_and_ranks_use_it(store):
    assert store.run("--write") == 0
    assert store.loads == [pr.TABLE_UNIVERSE, pr.TABLE_EPISODES, pr.TABLE_RUNS, pr.TABLE_COMMITS]
    run = store.tables[pr.TABLE_RUNS][0]
    pin = json.loads(run["membership"])[F0]["eligible"]
    assert pin == {**pr.eligible_pin(["ZQ1.US", "ZQ2.US", "ZQ3.US"]), "run": run["run"]}
    ep = store.tables[pr.TABLE_EPISODES][0]
    assert ep["universe_status"] == "ranked" and ep["universe_percentile"] == pytest.approx(0.5)
    # the pages change afterwards: a list rebuilt now would differ, the frozen one does not
    store.eligible = ["ZQ1.US"] + [f"ZQX{i}.US" for i in range(20)]
    store.asked.clear()
    assert store.run("--write", day=24) == 0
    assert not any("eligible_name" in q for q in store.asked) and store.loads.count(pr.TABLE_UNIVERSE) == 1
    rep = json.loads(store.out.read_text())["universe"]
    assert rep["formations"][0]["eligible"] == 3 and rep["closed_ranked"] == 1 and "ZQ" not in store.out.read_text()


@pytest.mark.parametrize("left", [2, 0])
def test_f4_a_changed_or_missing_frozen_universe_stops(store, capsys, left):
    """ChatGPT's P1-5: also when every name is gone."""
    assert store.run("--write") == 0
    del store.tables[pr.TABLE_UNIVERSE][left:]
    assert store.run("--write", day=24) == 1 and len(store.tables[pr.TABLE_RUNS]) == 1
    assert "frozen universe does not read back" in capsys.readouterr().out


def test_f4_a_week_recorded_without_its_names_never_gets_a_list_later(store):
    assert store.run("--write", universe=False) == 0
    assert "eligible" not in json.loads(store.tables[pr.TABLE_RUNS][0]["membership"])[F0]
    store.asked.clear()
    assert store.run("--write", day=24) == 0
    assert not any("eligible_name" in q or "AS ret" in q for q in store.asked) and store.tables[pr.TABLE_UNIVERSE] == []
    last = store.tables[pr.TABLE_RUNS][-1]
    ep = [e for e in store.tables[pr.TABLE_EPISODES] if e["run"] == last["run"]][0]
    assert ep["universe_status"] == "not_frozen" and ep["universe_percentile"] is None


def test_f3_a_run_counts_as_recorded_when_it_was_seen_recorded_not_when_it_began(store):
    """ChatGPT's P1-4: begun at 20:59:59, recorded at 21:00:30: after the close."""
    close = CAL.close_at(pr.FORWARD_START)
    ticks = iter([close - dt.timedelta(seconds=1), close + dt.timedelta(seconds=30)])
    assert pr.main(["--write", "--universe", "--out", str(store.out)], session=object(), now_fn=lambda: next(ticks)) == 0
    run, commit = store.tables[pr.TABLE_RUNS][0], store.tables[pr.TABLE_COMMITS][0]
    assert pr._ts(run["made_at"]) < close < pr._ts(commit["committed_at"]) and commit["run"] == run["run"]
    seen = pr.commit_times([commit], [run])
    assert min(seen.values()) > close
    rows, _ix = forward_world(min(seen.values()))
    assert rows[1]["origin"] == "replay" and rows[1]["flags"] == ["not_prospective"]


def test_f3_commit_rows_are_checked_and_a_missing_one_is_written_by_the_next_run(store, capsys):
    assert store.run("--write") == 0
    store.tables[pr.TABLE_COMMITS].clear()
    assert store.run("--write") == 0                                  # nothing new, but the run is now seen recorded
    assert len(store.tables[pr.TABLE_RUNS]) == 1 and len(store.tables[pr.TABLE_COMMITS]) == 1
    run, good = store.tables[pr.TABLE_RUNS][0], dict(store.tables[pr.TABLE_COMMITS][0])
    for bad in ({"run": "pr-20261223T073700Z-ffffffff"}, {"content_sha256": "0" * 64}, {"committed_at": "2026-12-23T07:36:59.000000Z"}):
        with pytest.raises(pr.Stop):
            pr.commit_times([{**good, **bad}], [run])


@pytest.mark.parametrize("when", ["AS conflict", "eligible_name"])
def test_f3_a_page_replaced_while_it_was_being_read_records_nothing(store, monkeypatch, capsys, when):
    """ChatGPT's P1-3: two pages are proven, one is replaced before its labels (or its eligible names) are read."""
    t = after_close(F0)
    store.caps.append({"source_page": ML, "captured_at": pr._iso(t), "rows_n": "255", "completed_at": pr._iso(t + H / 6)})
    store.labels.append({"source_page": ML, "captured_at": pr._iso(t), "symbol": "ZQ2.US"})
    store.deep += bars("ZQ2.US", lambda _i, _d: 100.0)
    whole = store.query

    def replaced(session, project, location, sql, **kw):
        if when in sql and "FROM f JOIN" in sql or when in sql and "status = 'INVESTABLE'" in sql:
            store.caps[1] = dict(store.caps[1], captured_at=pr._iso(OPEN + 30 * H), completed_at=pr._iso(OPEN + 31 * H))
            store.labels = [x for x in store.labels if x["source_page"] != ML]
        return whole(session, project, location, sql, **kw)
    monkeypatch.setattr(cs, "query_all", replaced)
    assert store.run("--write") == 1 and store.loads == []
    assert "a page changed while it was being read" in capsys.readouterr().out
    monkeypatch.setattr(cs, "query_all", whole)
    assert store.run("--write") == 0                                  # the next run reads what is there


def test_f4_a_universe_that_does_not_read_back_records_nothing(store, monkeypatch):
    def lossy(*a, **k):
        n = store.load(*a, **k)
        if a[4] == pr.TABLE_UNIVERSE:
            store.tables[pr.TABLE_UNIVERSE].pop()
        return n
    monkeypatch.setattr(asd, "load", lossy)
    assert store.run("--write") == 1 and store.tables[pr.TABLE_RUNS] == [] == store.tables[pr.TABLE_EPISODES]


def test_f5_the_rehearsal_passes_and_never_touches_the_real_tables(store, capsys):
    store.tables[pr.TABLE_RUNS].append({"run": "not to be read"})
    assert store.run("--rehearse") == 0
    said = capsys.readouterr().out
    assert "REHEARSAL PASSED: pass 1 recorded 1 episodes and 3 universe names" in said and "ZQ" not in said
    assert store.loads == [pr.REHEARSAL[2], pr.REHEARSAL[1], pr.REHEARSAL[0], pr.REHEARSAL[3]]
    assert store.tables[pr.TABLE_RUNS] == [{"run": "not to be read"}] and store.tables[pr.TABLE_EPISODES] == []
    live = re.compile(r"\.(" + "|".join(pr.LIVE) + ")`")
    assert not any(live.search(q) for q in store.asked)
    # the pages and the bars were asked once: pass 2 had the same answers
    archive = [q for q in store.asked if "symbol_bars_daily" in q or "status = 'INVESTABLE'" in q]
    assert len(archive) == len(set(archive)) == 3                     # labels, bars, the frozen names' returns


@pytest.mark.parametrize("ret", [-0.42, 0.33])
def test_f5_prices_that_change_between_the_passes_reach_neither(store, monkeypatch, capsys, ret):
    """ChatGPT's P1-6: the returns joined to the frozen names were read live. Now pass 2 has pass 1's answer, and no
    second append is ever sent."""
    def moving(*a, **k):
        n = store.load(*a, **k)
        if a[4] == pr.REHEARSAL[3]:                                    # pass 1 has just finished
            store.returns["ZQ2.US"] = ret
        return n
    monkeypatch.setattr(asd, "load", moving)
    asked = len([q for q in store.asked if "AS ret" in q])
    assert store.run("--rehearse") == 0 and "REHEARSAL PASSED" in capsys.readouterr().out
    assert len([q for q in store.asked if "AS ret" in q]) == asked + 1 and len(store.loads) == 4


def test_f5_the_second_pass_never_sends_a_load(store, monkeypatch, capsys):
    real, n = pr.report, []

    def drift(*a, **k):
        n.append(1)
        return {**real(*a, **k), "drift": len(n)}
    monkeypatch.setattr(pr, "report", drift)
    assert store.run("--rehearse") == 1 and len(store.loads) == 4     # pass 1's four; pass 2 was stopped before sending
    assert "found something to write" in capsys.readouterr().out


def test_f5_an_earlier_rehearsal_does_not_count(store):
    assert store.run("--rehearse") == 0 and store.run("--rehearse", day=24) == 0
    runs = [r["run"] for r in store.tables[pr.REHEARSAL[0]]]
    assert len(set(runs)) == 2 and len(store.loads) == 8              # each one records a run of its own


def test_f5_a_rehearsal_without_an_episode_fails(store, capsys):
    store.labels = []
    assert store.run("--rehearse") == 1 and "REHEARSAL FAILED" in capsys.readouterr().out


@pytest.mark.parametrize("field,value", [("net", 0.5), ("symbol", "ZQ9.US")])
def test_f5_a_table_that_answers_otherwise_fails(store, monkeypatch, capsys, field, value):
    def alter(*a, **k):
        n = store.load(*a, **k)
        if a[4] == pr.REHEARSAL[3]:                                    # after pass 1's episodes were read back
            store.tables[pr.REHEARSAL[1]][-1][field] = value
        return n
    monkeypatch.setattr(asd, "load", alter)
    assert store.run("--rehearse") == 1
    assert "REHEARSAL FAILED" in capsys.readouterr().out


def test_f5_a_pass_that_finds_something_new_or_asks_something_else_fails(store, monkeypatch):
    real = pr.report
    calls = []

    def drift(*a, **k):
        calls.append(1)
        return {**real(*a, **k), "drift": len(calls)}
    monkeypatch.setattr(pr, "report", drift)
    assert store.run("--rehearse") == 1
    monkeypatch.setattr(pr, "report", real)
    sql = pr.sql_labels
    monkeypatch.setattr(pr, "sql_labels", lambda p, d: sql(p, d) + f" -- {len(calls)}{calls.append(1)}")
    assert store.run("--rehearse", day=24) == 1


def test_f5_a_real_paper_table_stops_the_rehearsal():
    io = pr.Rehearsal(object(), "p", "d", "US")
    for t in pr.LIVE:
        with pytest.raises(pr.Stop):
            io.query(f"SELECT * FROM `p.d.{t}`")
        with pytest.raises(pr.Stop):
            io.again(f"SELECT * FROM `p.d.{t}`")
        with pytest.raises(pr.Stop):
            io.load(t, [], [], None)
        with pytest.raises(pr.Stop):
            io.present(t)
    assert not set(pr.LIVE) & set(pr.REHEARSAL)


def test_f5_a_rehearsal_makes_no_forward_week(store):
    """Even with earlier rehearsal runs before a forward week's close, its rows stay replay in both passes."""
    ix = [f for f, _e in FORMS].index(pr.FORWARD_START)
    t = after_close(FORMS[ix][0])
    page = {"source_page": GM, "captured_at": pr._iso(t)}
    assert store.run("--rehearse") == 0                                          # eight days before that page exists
    store.caps.append(dict(page, rows_n="6000", completed_at=pr._iso(t + H / 6)))
    store.labels.append(dict(page, symbol="ZQ1.US"))
    late = lambda: dt.datetime(2027, 1, 5, 7, 37, tzinfo=UTC)  # noqa: E731
    assert pr.main(["--rehearse", "--universe", "--out", str(store.out)], session=object(), now_fn=late) == 0
    assert "forward" not in json.loads(store.out.read_text())


# F6
def test_f6_workflow_words_and_queries():
    wf = (ROOT / ".github" / "workflows" / "paper_recommendations.yml").read_text(encoding="utf-8")
    assert "vars.TFB_PAPER_RECS_WRITE || 'off'" in wf and "ARGS+=(--write); else ARGS+=(--rehearse)" in wf
    assert re.findall(r'cron: "([^"]+)"', wf) == ["37 7 * * 2-6", "37 16 * * 1,2"]
    sql = pr.sql_captures("p", "d")
    assert "INFORMATION_SCHEMA.PARTITIONS" in sql and "last_modified_time" in sql
    # the captures come from the archive tables; the view only counts their symbols
    assert "`p.d.global_markets`" in sql and "`p.d.market_leaders`" in sql and "FROM t LEFT JOIN u" in sql
    assert "IFNULL(n, 0) AS rows_n" in sql
    import archive_to_bigquery as arc
    done = pr.sql_completions("p", "d")
    assert pr.TABLE_COMPLETIONS == arc.COMPLETION_TABLE and set(pr.PAGES) == set(arc.COMPLETION_TABS)
    assert done.count(arc.content_digest_sql()) == 2 and "`p.d.global_markets`" in done and "`p.d.market_leaders`" in done
    with pytest.raises(pr.Stop):
        pr.sql_eligible("p", "d", [("2026-10-30", GM, "x' OR TRUE --")])
    with pytest.raises(pr.Stop):
        pr.sql_universe("p", "d", [("2026-10-30", GM, "2026-11-02T02:21:52.547923Z", "2026-11-02", "2026-11-30")],
                        (pr.TABLE_UNIVERSE, {"2026-10-30": "x' OR TRUE --"}))
    assert ML in pr.PAGES and SESS


@pytest.mark.parametrize("recorded", [True, False])
def test_f2_an_empty_page_whose_row_could_not_be_written_is_seen(store, monkeypatch, recorded):
    """ChatGPT's P1 on 0d5942a3, through the whole write path: a header-only page in the reference. With its row the
    choice is one name; without it the choice must not become another one: the week is unverified, with no episode."""
    close, open_ = CAL.close_at(pr.FORWARD_START), CAL.open_at(FWD)
    assert store.run("--write") == 0                                  # recorded before the close
    empty, full, late = close - 20 * H, close + 5 * H, open_ - 4 * H
    size = {empty: 0, full: 1000, late: 900}      # with the empty one the median is 900 and the late one is complete;
    #                                               without it the median would be 950 and the choice the other name
    rows = []
    for t, n in size.items():
        page = {"source_page": GM, "captured_at": pr._iso(t)}
        store.caps.append(dict(page, rows_n=str(n), completed_at=pr._iso(t + H / 6)))   # as sql_captures now gives it
        if t != empty or recorded:
            rows.append(dict(page, completed_at=pr._iso(t + H / 6), partition_day=t.date().isoformat(), symbols_n=str(n),
                             replaced="[]", held="true"))
    store.labels += [{"source_page": GM, "captured_at": pr._iso(full), "symbol": "ZQ1.US"},
                     {"source_page": GM, "captured_at": pr._iso(late), "symbol": "ZQ2.US"}]
    whole = store.query
    monkeypatch.setattr(cs, "query_all", lambda *a, **k: rows if "capture_completions" in a[3] else whole(*a, **k))
    monkeypatch.setattr(cs, "table_present", lambda *a: True)
    assert pr.main(["--write", "--universe", "--out", str(store.out)], session=object(), now_fn=lambda: open_ + 2 * H) == 0
    week = json.loads(store.tables[pr.TABLE_RUNS][-1]["membership"])[pr.FORWARD_START]
    if recorded:
        assert week["origin"] == "forward" and [n for n, _p in week["names"]] == ["ZQ2.US"]
    else:
        assert week == {"status": "unverified", "origin": "forward", "flags": ["capture_unproven"]}
        assert not any(e["formation"] == pr.FORWARD_START for e in store.tables[pr.TABLE_EPISODES])


def test_f3_label_conflicts_belong_to_neither_side(store):
    store.labels.append(dict(store.labels[0], symbol="ZQ7.US", conflict="true"))
    assert store.run("--write") == 0
    rep = json.loads(store.out.read_text())
    assert rep["archive_label_conflicts"] == 1 and "label_conflict" not in rep["flags"]
