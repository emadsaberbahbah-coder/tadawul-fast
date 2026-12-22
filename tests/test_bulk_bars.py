"""bulk_bars 1.0.0 and paper_recommendations 1.4.0 - the daily bulk tables as a price source. Invented symbols (ZQ...).

B1 a session counts only when the collector's own checks pass on its manifest and commit row, and the stored rows are as
   many as the manifest says; not before its commit
B2 the factor of an ex-date is the provider's own (dividend over the close before; split old / new); what cannot be told
   with certainty ends the walk there, and what lies before it stands
B3 no price crosses a session that is not committed; a day without trading is read apart from every price chain
B4 the pool's return is the same figure as the episode's, and its halts veto on their own
B5 paper recommendations: the daily tables are the third source; the latest usable mark comes before the order of sources
B6 ChatGPT's HOLD on 78cf7c08 (22 Dec 2026): his cases, his figures
B7 queries, pins and the lean lane
"""
import datetime as dt
import json
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_recommendations import CAL, FORMS, GM, ROOT, UTC, after_close, bars, pr  # noqa: E402
from test_paper_forward_130 import H, Store  # noqa: E402
import archive_symbol_deep as asd  # noqa: E402
import bulk_bars as bb  # noqa: E402
import capture_safety as cs  # noqa: E402
import research_daily_bulk as rb  # noqa: E402
import test_research_daily_bulk as w  # noqa: E402

NYSE = CAL.sessions("2026-12-01", "2027-01-29")
NOW = dt.datetime(2027, 1, 6, 7, 37, tzinfo=UTC)
DONE = {d for d in NYSE if d <= "2027-01-05"}


def day_rows(symbol, closes, opens=None, volume=1000.0):
    """closes: {session: close}. An open equal to the close unless given."""
    return [{"symbol": symbol, "session": d, "open": (opens or {}).get(d, c), "close": c, "volume": volume} for d, c in closes.items()]


def div(symbol, day, value, **more):
    return {"symbol": symbol, "session": day, "kind": "dividend", "value": value, "unadjusted_value": None, "currency": "USD",
            "split_new": None, "split_old": None, **more}


def split(symbol, day, new, old):
    return {"symbol": symbol, "session": day, "kind": "split", "split_new": new, "split_old": old, "value": None,
            "unadjusted_value": None, "currency": None}


def seal(day, bars_=(), events=(), made=NOW - dt.timedelta(hours=9), after=60):
    """(manifest, commit, stored counts) of one session, as research_daily_bulk writes them: real digests."""
    n = {k: sum(1 for e in events if e["session"] == day and e["kind"] == k) for k in ("split", "dividend")}
    held = [b for b in bars_ if b["session"] == day]
    m = {"session": day, **{f"{k}_fetch_id": f"{k}-{day}" for k in rb.KINDS}, **{f"{k}_sha256": "0" * 64 for k in rb.KINDS},
         "bars": len(held), "splits": n["split"], "dividends": n["dividend"], "bars_sha256": "b", "events_sha256": "e",
         "receipts_sha256": "r", "made_at": rb.stamp(made), "script_version": rb.__version__, "code_commit": None, "run_id": "1"}
    m["manifest_sha256"] = rb.manifest_digest(m)
    c = {"session": day, "manifest_sha256": m["manifest_sha256"], "committed_at": rb.stamp(made + dt.timedelta(seconds=after)),
         "script_version": rb.__version__, "run_id": "1"}
    c["commit_sha256"] = rb.commit_digest(c)
    text = lambda r: {k: (None if v is None else str(v)) for k, v in r.items()}  # noqa: E731  as BigQuery answers
    got = {"session": day, "bars": len(held), "names": len({b["symbol"] for b in held}), "splits": n["split"],
           "dividends": n["dividend"], "events": n["split"] + n["dividend"]}
    return text(m), text(c), text(got)


# B1
def test_b1_a_session_counts_only_when_it_is_committed():
    a, b, c = seal("2026-12-01"), seal("2026-12-02"), seal("2026-12-03", made=NOW + dt.timedelta(hours=1))
    assert bb.committed([a[0], b[0], c[0]], [a[1], c[1]], [a[2], b[2], c[2]], NOW) == {"2026-12-01"}   # no commit yet; later
    assert bb.committed([a[0]], [a[1]], [a[2]], bb._ts(a[1]["committed_at"])) == {"2026-12-01"}
    assert bb.committed([], [], [], NOW) == set()


def redo(row, digest, key, **changes):
    """The row changed, with a digest that fits: only the rule asked about is broken."""
    row = dict(row, **changes)
    return dict(row, **{key: digest(row)})


def test_b1_what_the_collector_refuses_is_refused_here():
    m, c, n = seal("2026-12-01")
    early = redo(c, rb.commit_digest, "commit_sha256", committed_at=rb.stamp(NOW - dt.timedelta(hours=10)))
    other = redo(c, rb.commit_digest, "commit_sha256", manifest_sha256="z")
    one_answer = redo(m, rb.manifest_digest, "manifest_sha256", splits_fetch_id=m["eod_fetch_id"])
    for why, ms, cs_ in (("the same manifest twice", [m, m], [c]), ("two manifests", [m, redo(m, rb.manifest_digest, "manifest_sha256", run_id="2")], [c]),
                         ("a manifest changed after its digest", [dict(m, bars="7")], [c]), ("the same commit twice", [m], [c, c]),
                         ("a commit changed after its digest", [m], [dict(c, run_id="9")]), ("a commit before its manifest", [m], [early]),
                         ("a commit of another manifest", [m], [other]), ("a commit without a manifest", [], [c]),
                         ("one answer for two kinds", [one_answer], [])):
        with pytest.raises(bb.Stop, match="nothing is measured"):
            bb.committed(ms, cs_, [n], NOW)
            pytest.fail(why)
    # the two rules agree: the collector's own check refuses the same commit rows
    for bad in ([c, c], [early], [other], [dict(c, run_id="9")]):
        with pytest.raises(rb.Stop):
            rb.check_commits(bb._Rows(bad), {"2026-12-01": m}, "2026-12-01")


@pytest.mark.parametrize("change", [{"bars": "2"}, {"names": "2"}, {"splits": "1"}, {"dividends": "0"}, {"events": "2"}, None])
def test_b1_the_stored_rows_are_as_many_as_the_manifest_says(change):
    rows = day_rows("ZQ1.US", {"2026-12-01": 1.0}) + day_rows("ZQ2.US", {"2026-12-01": 1.0}) + day_rows("ZQ3.US", {"2026-12-01": 1.0})
    m, c, n = seal("2026-12-01", rows, [div("ZQ1.US", "2026-12-01", 0.1)])
    assert bb.committed([m], [c], [n], NOW) == {"2026-12-01"}
    with pytest.raises(bb.Stop, match="not as many"):
        bb.committed([m], [c], [] if change is None else [dict(n, **change)], NOW)


def test_b1_the_reader_accepts_what_the_collector_wrote():
    """End to end: the collector's own run on its test store; the reader reads those very tables."""
    day = "2026-12-17"
    source = w.FakeSource({("splits", day): w.body([]), ("dividends", day): w.body([])}, n=6)
    rc, store, _src = w.go(source=source, first=day)
    assert rc == 0
    rows, ev = store.tables[rb.TABLE_BARS], store.tables[rb.TABLE_EVENTS]
    n = {"session": day, "bars": len(rows), "names": len({r["symbol"] for r in rows}), "splits": 0, "dividends": 0, "events": len(ev)}
    later = w.NOW + dt.timedelta(hours=1)
    assert bb.committed(store.tables[rb.TABLE_MANIFEST], store.tables[rb.TABLE_COMMITS], [n], later) == {day}


# B2
def test_b2_the_factor_is_the_providers_own():
    """The archive's own adjusted closes, read on 22 Dec 2026, give back these ten dividends to the cent with this
    formula: (close before, ratio before, ratio after, dividend) of five large companies' ex-dates."""
    seen = [(313.33, 0.99837966361344266, 0.99924090053850656, 0.27), (355.63, 0.99924078396085825, 1.0, 0.27),
            (273.04, 0.990154556108995, 0.995038075712089, 1.34), (270.05, 0.99503795593408617, 1.0, 1.34),
            (89.35, 0.9885763850027981, 0.9944752564536129, 0.53), (95.94, 0.99447571398790913, 1.0, 0.53),
            (484.31, 0.99619665090541187, 0.99807191104645132, 0.91), (508.29, 0.99807196679061161, 1.0, 0.98),
            (160.1, 0.98733479075577779, 0.99372785829307575, 1.03), (170.59, 0.99372765109326455, 1.0, 1.07)]
    for before, r0, r1, value in seen:
        assert bb.event_factor([div("ZQ1.US", "2026-12-10", value)], before, True) == pytest.approx(r0 / r1, abs=5e-7)
    assert bb.event_factor([split("ZQ1.US", "2026-12-10", 4, 1)], 100.0, True) == 0.25
    assert bb.event_factor([split("ZQ1.US", "2026-12-10", 1, 10)], 2.0, True) == 10.0
    two = [div("ZQ1.US", "2026-12-10", 1.0), div("ZQ1.US", "2026-12-10", 4.0)]
    assert bb.event_factor(two, 100.0, True) == pytest.approx(0.95) and bb.event_factor([], None, False) == 1.0
    assert bb.event_factor([div("ZQ1.US", "2026-12-10", 0.5, unadjusted_value=2.0)], 100.0, True) == pytest.approx(0.98)


@pytest.mark.parametrize("events,before,has_bar", [
    ([split("ZQ1.US", "2026-12-10", 2, 1), div("ZQ1.US", "2026-12-10", 1.0)], 100.0, True),
    ([split("ZQ1.US", "2026-12-10", 2, 1), split("ZQ1.US", "2026-12-10", 3, 1)], 100.0, True),
    ([div("ZQ1.US", "2026-12-10", 1.0, currency="CAD")], 100.0, True),
    ([div("ZQ1.US", "2026-12-10", 100.0)], 100.0, True),
    ([div("ZQ1.US", "2026-12-10", None)], 100.0, True),
    ([div("ZQ1.US", "2026-12-10", 1.0)], None, True),
    ([div("ZQ1.US", "2026-12-10", 1.0)], 100.0, False),
    ([split("ZQ1.US", "2026-12-10", 0, 1)], 100.0, True),
])
def test_b2_what_cannot_be_told_ends_the_walk_there(events, before, has_bar):
    assert bb.event_factor(events, before, has_bar) is None
    closes = {d: 100.0 for d in NYSE if d <= "2027-01-05" and (has_bar or d != "2026-12-10")}
    if before is not None:
        rows = bb.from_entry(day_rows("ZQ1.US", closes), events, DONE, NYSE, "2026-12-02")
        assert [r["date"] for r in rows] == [d for d in NYSE if "2026-12-02" <= d < "2026-12-10"]
        assert {r["adj_close"] for r in rows} == {100.0}                 # what lies before it stands
    late = bb.from_entry(day_rows("ZQ1.US", closes), events, DONE, NYSE, "2026-12-11")
    assert late[-1]["date"] == "2027-01-05"                              # an entry after it is not touched by it


# B3
def test_b3_no_price_crosses_a_missing_session():
    rows = day_rows("ZQ1.US", {d: 100.0 for d in sorted(DONE)})
    walk = lambda done, entry: [r["date"] for r in bb.from_entry(rows, [], done, NYSE, entry)]  # noqa: E731
    assert walk(DONE, "2026-12-01") == sorted(DONE)
    hole = DONE - {"2026-12-15"}
    assert walk(hole, "2026-12-07")[-1] == "2026-12-14" and walk(hole, "2026-12-16")[0] == "2026-12-16"
    assert walk(hole, "2026-12-15") == [] and walk(DONE, "2026-11-30") == [] and walk(DONE, "2026-12-13") == []
    assert walk({d for d in DONE if d <= "2026-12-31"}, "2026-12-07")[-1] == "2026-12-31"   # the newest are not loaded yet
    assert bb.from_entry([r for r in rows if r["session"] != "2026-12-07"], [], DONE, NYSE, "2026-12-07") == []
    assert bb.whole(NYSE, DONE, "2026-12-14", "2027-01-04") and not bb.whole(NYSE, hole, "2026-12-14", "2027-01-04")
    assert not bb.whole(NYSE, DONE, "2026-11-30", "2027-01-04") and not bb.whole(NYSE, DONE, "2026-12-14", "2027-01-08")
    assert not bb.whole(NYSE, DONE, "2026-12-13", "2027-01-04")      # a Sunday is no session
    with pytest.raises(bb.Stop):
        bb.from_entry(rows + rows[:1], [], DONE, NYSE, "2026-12-07")


def test_b3_a_day_without_trading_is_read_apart_from_the_chain():
    rows = day_rows("ZQ1.US", {d: 100.0 for d in sorted(DONE)})
    for r in rows:
        r["volume"] = 0.0 if r["session"] in ("2026-12-07", "2026-12-15", "2027-01-04") else (None if r["session"] == "2026-12-08" else 5.0)
    assert bb.halts(rows, DONE - {"2026-12-15"}) == {"2026-12-07", "2027-01-04"}   # only committed rows; no volume given is not known
    assert bb.halts(rows, set()) == set()


def test_b3_a_total_return_through_a_split_and_a_dividend():
    """100 -> 4-for-1 split -> 26 -> pays 1.30 -> 25: 100 of value becomes 4 x 25 with each dividend reinvested."""
    closes = {d: 100.0 for d in NYSE if d < "2026-12-10"}
    closes.update({d: 26.0 for d in NYSE if "2026-12-10" <= d < "2026-12-17"})
    closes.update({d: 25.0 for d in NYSE if "2026-12-17" <= d <= "2027-01-05"})
    events = [split("ZQ1.US", "2026-12-10", 4, 1), div("ZQ1.US", "2026-12-17", 1.30)]
    b = pr.Bars(bb.from_entry(day_rows("ZQ1.US", closes), events, DONE, NYSE, "2026-12-02"))
    assert b.open_at("2026-12-02") == 100.0                           # the entry reads as traded, whatever comes later
    assert b.close_at("2027-01-05") / 100.0 == pytest.approx(4 * 25 / 100 / (1 - 1.30 / 26))
    # an entry on the ex-date itself buys the share without the dividend
    ex = pr.Bars(bb.from_entry(day_rows("ZQ1.US", closes), events, DONE, NYSE, "2026-12-17"))
    assert ex.open_at("2026-12-17") == 25.0 and ex.close_at("2027-01-05") == 25.0


# B4
def pool_row(formation, symbol, entry, exit_day, bars_, events):
    """What sql_pool answers, from the same rows."""
    mine = sorted((b for b in bars_ if b["symbol"] == symbol), key=lambda b: b["session"])
    at = {b["session"]: b for b in mine}
    out = []
    for e in sorted((e for e in events if e["symbol"] == symbol and entry < e["session"] <= exit_day), key=lambda e: e["session"]):
        prior = [b["close"] for b in mine if entry <= b["session"] < e["session"]]
        out.append({**{k: v for k, v in e.items() if k != "symbol"}, "before": prior[-1] if e["session"] in at and prior else None,
                    "has_bar": e["session"] in at})
    x0, x1 = at.get(entry, {}), at.get(exit_day, {})
    return {"formation": formation, "symbol": symbol, "entry": entry, "exit_day": exit_day, "events": json.dumps(out or None),
            **{k + n: x.get(k) for n, x in (("0", x0), ("1", x1)) for k in ("open", "close", "volume")}}


def test_b4_the_pool_and_the_episode_give_the_same_figure():
    closes = {d: 50.0 + i for i, d in enumerate(sorted(DONE))}
    opens = {d: c - 0.7 for d, c in closes.items()}
    rows = day_rows("ZQ1.US", closes, opens)
    events = [div("ZQ1.US", "2026-12-17", 0.41), split("ZQ1.US", "2026-12-22", 3, 2), div("ZQ1.US", "2026-12-30", 0.33)]
    b = pr.Bars(bb.from_entry(rows, events, DONE, NYSE, "2026-12-07"))
    row = pool_row(F1, "ZQ1.US", "2026-12-07", "2027-01-04", rows, events)
    price = lambda r, done=DONE: bb.pool_return(r, done, NYSE)  # noqa: E731
    ret, halted = price(row)
    assert not halted and ret == pytest.approx(b.open_at("2027-01-04") / b.open_at("2026-12-07") - 1.0, abs=1e-12)
    assert price(dict(row, volume1=0)) == (None, True) and price(dict(row, open0=None)) == (None, False)
    bad = json.loads(row["events"]) + [{"session": "2026-12-22", "kind": "dividend", "value": 1, "before": 60.0, "has_bar": True}]
    assert price(dict(row, events=json.dumps(bad))) == (None, False)
    # BigQuery answered 'null' for a name without an event (tried on 22 Dec 2026): the same as an empty list
    for none in ("[]", "null", None):
        assert price(dict(row, events=none))[0] == pytest.approx(opens["2027-01-04"] / opens["2026-12-07"] - 1.0)
    # a hole between the two days takes the price, never the halt; a day that is not committed says nothing
    hole = DONE - {"2026-12-15"}
    assert price(row, hole) == (None, False) and price(dict(row, volume0=0), hole) == (None, True)
    assert price(dict(row, volume1=0), hole) == (None, True) and price(dict(row, volume1=0), DONE - {"2027-01-04"}) == (None, False)
    old = dict(row, entry="2026-11-30", volume0=None)                 # an entry before the first session there is
    assert price(old) == (None, False) and price(dict(old, volume1=0)) == (None, True)


# B5: formation 4 Dec, entry 7 Dec, exit 4 Jan
F1 = "2026-12-04"


class Daily(Store):
    daily, events, sessions, seals = [], [], sorted(DONE), None

    def query(self, session, project, location, sql, label=None, **kw):
        if "research_bulk_" not in sql:
            return super().query(session, project, location, sql, label=label, **kw)
        self.asked.append(sql)
        if "u AS (" in sql:                                          # the pool: the names in the text, every window
            names = re.findall(r"'([A-Z0-9.]+\.US)'", sql)
            windows = re.findall(r"DATE '([\d-]+)' AS formation, DATE '([\d-]+)' AS entry, DATE '([\d-]+)' AS exit_day", sql)
            rows = [pool_row(f, n, e, x, self.daily, self.events) for f, e, x in windows for n in names]
            return [r for r in rows if r["close0"] is not None or r["close1"] is not None]
        seals = self.seals if self.seals is not None else [seal(d, self.daily, self.events) for d in self.sessions]
        if "IFNULL(b.names, 0)" in sql:
            return [n for _m, _c, n in seals if n]
        if "research_bulk_manifest`" in sql and " JOIN " not in sql:
            return [m for m, _c, _n in seals]
        if "research_bulk_commits`" in sql:
            return [c for _m, c, _n in seals if c]
        held = set(self.sessions)
        return [r for r in (self.events if "research_bulk_events" in sql else self.daily) if f"'{r['symbol']}'" in sql and r["session"] in held]


@pytest.fixture
def store(monkeypatch, tmp_path):
    t = after_close(F1)
    page = {"source_page": GM, "captured_at": pr._iso(t)}
    until = [d for d in CAL.sessions("2026-10-30", "2026-12-18")]     # the two old sources stop on 18 December
    flat = lambda s: bars(s, lambda _i, _d: 100.0, days=until)  # noqa: E731
    st = Daily([dict(page, rows_n="6000", completed_at=pr._iso(t + H / 6))], [dict(page, symbol="ZQ1.US")],
               flat("ZQ1.US") + flat("SPY.US") + flat("RSP.US"), ["ZQ1.US", "ZQ2.US", "ZQ3.US"], {})
    st.returns = {s: "" for s in st.eligible}                         # not priced by the deep set or the history
    st.daily = [r for s, last in (("ZQ1.US", 110.0), ("ZQ2.US", 90.0), ("ZQ3.US", 130.0), ("SPY.US", 101.0), ("RSP.US", 102.0))
                for r in day_rows(s, {d: (last if d >= "2027-01-04" else 100.0) for d in sorted(DONE)})]
    st.events = [div("ZQ1.US", "2026-12-22", 2.0)]
    monkeypatch.setenv("TFB_PAPER_RECS", "on")
    monkeypatch.setattr(cs, "query_all", st.query)
    monkeypatch.setattr(cs, "table_present", lambda s, p, d, t: t.startswith("research_bulk_") or bool(st.tables.get(t)))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(asd, "load", st.load)
    st.out = tmp_path / "p.json"
    st.go = lambda *a: pr.main([*(a or ("--write",)), "--universe", "--out", str(st.out)], session=object(), now_fn=lambda: NOW)
    return st


def test_b5_a_week_that_ends_after_the_old_sources_is_closed_and_ranked(store):
    assert dict(FORMS)[F1] == "2026-12-07" and store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    want = 1.10 / 0.98 - 1.0                                          # 100 -> 110 with a dividend of 2 reinvested
    assert ep["state"] == "closed" and ep["source"] == "bulk" and ep["gross"] == pytest.approx(want)
    assert ep["spy"] == pytest.approx(0.01) and ep["rsp"] == pytest.approx(0.02) and ep["spy_source"] == "bulk"
    assert ep["universe_status"] == "ranked" and ep["universe_percentile"] == pytest.approx(0.5)
    rep = json.loads(store.out.read_text())
    assert rep["daily_sessions"] == {"committed": len(DONE), "last": "2027-01-05"} and "ZQ" not in store.out.read_text()
    assert rep["universe"]["formations"][0]["priced"] == 3


def test_b5_without_every_session_the_week_stays_unpriced(store):
    store.sessions = [d for d in store.sessions if d != "2026-12-15"]
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    assert ep["state"] == "exit_unpriced" and ep.get("gross") is None
    assert json.loads(store.out.read_text())["universe"]["formations"][0]["priced"] == 0


def deep_flat(last, until="2027-01-05", start="2026-10-30"):
    """The deep set to `until`: 100 and, from 4 January, `last`."""
    full = [d for d in CAL.sessions(start, until)]
    return [r for s in ("ZQ1.US", "SPY.US", "RSP.US") for r in bars(s, lambda i, d: 100.0 if d < "2027-01-04" else last, days=full)]


def test_b5_the_daily_tables_come_last_and_their_halt_counts(store):
    # the deep set holds both days: its figure stands, and another return in the daily tables is said
    store.deep = deep_flat(120.0)
    store.returns = {"ZQ1.US": 0.2, "ZQ2.US": "", "ZQ3.US": ""}
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    assert ep["source"] == "deep" and ep["gross"] == pytest.approx(0.20) and ep["universe_status"] == "ranked"
    assert "source_conflict" in ep["flags"].split(",")
    # the same prices rounded to four decimals are no conflict
    for t in store.tables.values():
        t.clear()
    store.deep, store.events = deep_flat(110.0), []
    for r in store.deep:
        if r["symbol"] == "ZQ1.US":
            r["adj_close"] = round(r["adj_close"] * 0.98765, 4)
    store.returns["ZQ1.US"] = 0.1
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    assert ep["source"] == "deep" and "source_conflict" not in ep["flags"].split(",") and ep["universe_status"] == "ranked"
    # a day without volume in the daily tables is a halt there too: the exit has no price, in the episode and in the pool
    for t in store.tables.values():
        t.clear()
    quiet(store, "ZQ1.US", "2027-01-04")
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    assert ep["state"] == "exit_unpriced" and "exit_halt" in ep["flags"].split(",")
    assert json.loads(store.out.read_text())["universe"]["formations"][0]["priced"] == 2


def quiet(store, symbol, day):
    for r in store.daily:
        if r["symbol"] == symbol and r["session"] == day:
            r["volume"] = 0.0


def test_b5_the_rehearsal_covers_the_daily_tables(store, capsys):
    assert store.go("--rehearse") == 0 and "REHEARSAL PASSED" in capsys.readouterr().out
    pools = [q for q in store.asked if "u AS (" in q and "research_bulk_bars" in q]
    assert len(pools) == 1 and "paper_rec_" not in pools[0]           # asked once: pass 2 has pass 1's answer


def test_b5_nothing_is_asked_before_the_tables_exist(store, monkeypatch):
    monkeypatch.setattr(cs, "table_present", lambda s, p, d, t: bool(store.tables.get(t)))
    assert store.go() == 0 and not any("research_bulk_" in q for q in store.asked)
    assert json.loads(store.out.read_text())["daily_sessions"] == {"committed": 0, "last": None}


# B6: ChatGPT's HOLD on 78cf7c08. Formation 4 Dec, entry 7 Dec, exit 4 Jan; 100 -> 110 with a dividend of 2 = +12.2449 %
def episode(store):
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    return ep, json.loads(store.out.read_text())["universe"]["formations"][0]


def without(store, day="2026-12-15"):
    store.sessions = [d for d in store.sessions if d != day]


def test_b6_an_event_after_the_exit_changes_nothing(store):
    store.events.append(div("ZQ1.US", "2027-01-05", 1.0, currency="CAD"))
    ep, pool = episode(store)
    assert ep["state"] == "closed" and round(ep["gross"], 6) == 0.122449 and pool["priced"] == 3


@pytest.mark.parametrize("why", ["alone", "a session missing between", "a CAD dividend between"])
def test_b6_a_halted_entry_is_unfilled_whatever_the_chain(store, why):
    """It became a closed, ranked +20 % when the 15 December commit was missing."""
    quiet(store, "ZQ1.US", "2026-12-07")
    old = [d for d in CAL.sessions("2026-10-30", "2027-01-05")]        # the deep set prices both days of it
    store.deep = [r for s in ("ZQ1.US", "SPY.US", "RSP.US") for r in bars(s, lambda i, d: 100.0 if d < "2027-01-04" else 120.0, days=old)]
    store.returns = {"ZQ1.US": 0.2, "ZQ2.US": "", "ZQ3.US": ""}
    if why.startswith("a session"):
        without(store)
    if why.startswith("a CAD"):
        store.events.append(div("ZQ1.US", "2026-12-16", 1.0, currency="CAD"))
    ep, pool = episode(store)
    assert ep["state"] == "unfilled" and ep.get("gross") is None and "halt_day_stock_2026-12-07" in ep["flags"]
    assert pool["priced"] == (0 if why.startswith("a session") else 2)


@pytest.mark.parametrize("name", ["ZQ1.US", "ZQ3.US"])
def test_b6_a_halted_exit_vetoes_the_episode_and_every_name_of_the_pool(store, name):
    """The pool still priced all three names when the days between were not whole."""
    quiet(store, name, "2027-01-04")
    without(store)
    store.deep = deep_flat(110.0)
    store.returns = {"ZQ1.US": 0.1, "ZQ2.US": -0.1, "ZQ3.US": 0.3}
    ep, pool = episode(store)
    assert pool["priced"] == 2
    assert (ep["state"], ep["universe_status"]) == (("exit_unpriced", None) if name == "ZQ1.US" else ("closed", "ranked"))


def test_b6_the_halt_counts_when_the_entry_is_older_than_the_daily_tables(store):
    """Formation 27 Nov, entry 30 Nov, exit 28 Dec: the daily tables begin on 1 December and still veto the exit."""
    b = pr.Bars([])
    d = pr.Daily.__new__(pr.Daily)
    quiet(store, "ZQ1.US", "2026-12-28")
    d._bars, d._events, d._seen = {"ZQ1.US": [r for r in store.daily if r["symbol"] == "ZQ1.US"]}, {}, {}
    d.done, d.calendar = set(DONE), CAL.sessions("2026-10-30", "2027-01-05")
    b = d.at("ZQ1.US", "2026-11-30")
    assert b.dates == [] and b.status("2026-12-28") == "halt" and d.at("ZQ9.US", "2026-11-30") is None
    deep = pr.Bars(bars("ZQ1.US", lambda i, _d: 100.0, days=CAL.sessions("2026-10-30", "2027-01-05")))
    name, got, flags = pr.choose((("deep", deep), ("bulk", b)), "2026-11-30", "2026-12-28", "2027-01-05")
    assert name == "deep" and got["state"] == "exit_unpriced" and got["exit_halt"] and flags == ["halt_conflict"]


def test_b6_a_halted_benchmark_is_not_read_in_another_source(store):
    quiet(store, "SPY.US", "2027-01-04")
    without(store)
    store.deep = deep_flat(110.0)
    store.returns = {"ZQ1.US": 0.1, "ZQ2.US": "", "ZQ3.US": ""}
    ep, _pool = episode(store)
    assert ep["state"] == "closed" and ep["spy"] is None and ep["rsp"] == pytest.approx(0.10) and "spy_missing" in ep["flags"]


def one(symbol="ZQ1.US", entry="2026-12-07", exit_="2027-01-04"):
    ix = next(i for i, (_f, e) in enumerate(FORMS) if e == entry)
    return {"episode_id": pr.episode_id(FORMS[ix][0], symbol), "symbol": symbol, "formation": FORMS[ix][0], "entry": entry,
            "exit": exit_, "exit_formation": FORMS[ix + 4][0], "reselected": 0, "blocked": 0}


def series(symbol, closes, volume=1000.0):
    return pr.Bars([{"symbol": symbol, "date": d, "open": c, "close": c, "adj_close": c, "volume": volume} for d, c in closes.items()])


def test_b6_the_latest_usable_mark_comes_before_the_order_of_sources():
    """The deep set's newest day has no trading: its own mark is 7 December, the daily tables hold 8 December at +10 %."""
    deep = {"ZQ1.US": series("ZQ1.US", {"2026-12-07": 100.0}), "SPY.US": series("SPY.US", {"2026-12-07": 200.0}),
            "RSP.US": series("RSP.US", {"2026-12-07": 200.0, "2026-12-08": 202.0, "2026-12-09": 204.0})}
    deep["ZQ1.US"].halts.add("2026-12-09")
    daily = {"ZQ1.US": series("ZQ1.US", {"2026-12-07": 100.0, "2026-12-08": 110.0}),
             "SPY.US": series("SPY.US", {"2026-12-07": 200.0, "2026-12-08": 210.0})}
    r = one()
    pr.make_resolver(deep, {}, "2026-12-09", FORMS, bulk=daily)(r)
    assert (r["state"], r["source"], r["marked_on"]) == ("open", "bulk", "2026-12-08") and r["gross"] == pytest.approx(0.10)
    assert r["spy"] == pytest.approx(0.05) and r["spy_source"] == "bulk"       # on the holding's own two dates
    assert r["rsp"] == pytest.approx(0.01) and r["rsp_source"] == "deep" and "stale_mark" in r["flags"]


@pytest.mark.parametrize("why,entry,mark,flagged", [
    ("a later dividend of 2 moved the basis", 98.0, 98.0 * 1.05, False),
    ("the same, rounded to four decimals", 98.0001, 102.8999, False),
    ("the entry was restated", 98.0, 105.0, True),
    ("the marked day was restated", 100.0, 104.0, True),
    ("a small restatement on one basis", 100.0, 105.002, True),
])
def test_b6_a_dividend_is_no_restatement(why, entry, mark, flagged):
    """Stored: 100 -> 105 on 14 December, +5 %. The outcome is compared by its return over the stored days."""
    old = {one()["episode_id"]: {"state": "open", "source": "deep", "entry_px": "100", "mark_px": "105", "marked_on": "2026-12-14",
                                 "gross": "0.05", "net": "0.0437", "flags": ""}}
    deep = {"ZQ1.US": series("ZQ1.US", {"2026-12-07": entry, "2026-12-14": mark, "2026-12-15": mark})}
    r = one()
    pr.make_resolver(deep, {}, "2026-12-15", FORMS, old)(r)
    assert ("stored_conflict" in r["flags"]) is flagged, why
    if not flagged:
        assert r["gross"] == pytest.approx(0.05, abs=3e-6) and r["marked_on"] == "2026-12-15"


def test_b6_the_daily_entry_does_not_move_with_a_dividend(store):
    """In the daily tables the entry reads as traded in every run, so nothing is restated by an ex-date."""
    rows = [r for r in store.daily if r["symbol"] == "ZQ1.US"]
    before = pr.Bars(bb.from_entry(rows, [], {d for d in DONE if d < "2026-12-22"}, NYSE, "2026-12-07"))
    after = pr.Bars(bb.from_entry(rows, store.events, DONE, NYSE, "2026-12-07"))
    assert before.open_at("2026-12-07") == after.open_at("2026-12-07") == 100.0
    assert before.close_at("2026-12-21") == after.close_at("2026-12-21") and after.close_at("2026-12-22") == pytest.approx(100 / 0.98)


def test_b6_a_closed_outcome_keeps_its_rank_when_another_source_reads_it_again(store):
    """Closed on the daily tables first; the deep set reads the same days later, its adjusted closes rounded."""
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    store.returns["ZQ1.US"] = ep["gross"] + 3e-5
    store.deep = deep_flat(110.0)
    for r in store.deep:
        if r["symbol"] == "ZQ1.US" and r["date"] < "2026-12-22":
            r["adj_close"] = 98.003
    assert store.go() == 0
    last = store.tables[pr.TABLE_RUNS][-1]["run"]
    again = [e for e in store.tables[pr.TABLE_EPISODES] if e["run"] == last][0]
    assert again["gross"] == ep["gross"] and again["universe_status"] == "ranked" and "stored_conflict" not in (again["flags"] or "")


def test_b6_a_look_reads_the_pool_by_the_same_rules(store):
    """A dry run gave 0 of 3 names where the recorded run gave 3 of 3."""
    assert store.go("--out", str(store.out)) == 0 and not store.tables[pr.TABLE_RUNS]
    look = json.loads(store.out.read_text())["universe"]["formations"][0]
    assert store.go() == 0
    assert json.loads(store.out.read_text())["universe"]["formations"][0] == look and look["priced"] == look["eligible"] == 3


@pytest.mark.parametrize("why", ["the same manifest twice", "a commit before its manifest"])
def test_b6_a_run_stops_on_such_rows(store, capsys, why):
    good = [seal(d, store.daily, store.events) for d in store.sessions]
    m, c, n = good[3]
    if why.startswith("the same"):
        store.seals = good + [(m, None, None)]
    else:
        early = redo(c, rb.commit_digest, "commit_sha256", committed_at=rb.stamp(NOW - dt.timedelta(days=9)))
        store.seals = good[:3] + [(m, early, n)] + good[4:]
    assert store.go() == 1 and not store.tables[pr.TABLE_RUNS]
    assert "reconcile" in capsys.readouterr().out


# B7
def test_b7_queries_pins_and_lane():
    for bad in ([], ["2026-13"], ["2026-12-01' OR TRUE --"]):
        with pytest.raises(bb.Stop):
            bb.sql_bars("p", "d", ["ZQ1.US"], bad)
    for bad in ([], ["ZQ1"], ["ZQ1.US' OR TRUE --"]):
        with pytest.raises(bb.Stop):
            bb.sql_events("p", "d", bad, ["2026-12-01"])
    win = ("2026-12-04", "2026-12-07", "2027-01-04")
    q = bb.sql_pool("p", "d", ["ZQ2.US", "ZQ1.US"], [win, ("2026-11-27", "2026-11-30", "2026-12-28")])
    assert "['ZQ1.US', 'ZQ2.US']" in q and "v_universe" not in q and "paper_rec_" not in q
    assert q.count("BETWEEN DATE '2026-11-30' AND DATE '2027-01-04'") == 3
    for names, windows in (([], [win]), (["ZQ1.US"], []), (["ZQ1.US' --"], [win]), (["ZQ1.US"], [("2026-12-04", "2026-12-07", "2026-12-07")]),
                           (["ZQ1.US"], [("2026-12-04' --", "2026-12-07", "2027-01-04")])):
        with pytest.raises(bb.Stop):
            bb.sql_pool("p", "d", names, windows)
    assert bb.FIRST_SESSION == rb.FIRST_SESSION and set(bb.TABLES) == {rb.TABLE_BARS, rb.TABLE_EVENTS, rb.TABLE_MANIFEST, rb.TABLE_COMMITS}
    names = {f["name"] for t in bb.TABLES for f in rb.TABLES[t][0]}
    for col in ("eod_fetch_id", "splits_fetch_id", "dividends_fetch_id", "unadjusted_value", "split_new", "committed_at", "manifest_sha256"):
        assert col in names
    for t, q in ((rb.TABLE_MANIFEST, bb.sql_manifests("p", "d")), (rb.TABLE_COMMITS, bb.sql_commits("p", "d"))):
        assert all(f["name"] in q for f in rb.TABLES[t][0])
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("bulk_bars", "%s", "daily bulk bars")' % bb.__version__ in pins
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_bulk_bars.py \\") == 1
