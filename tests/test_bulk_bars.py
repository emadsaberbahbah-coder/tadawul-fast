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
import copy
import datetime as dt
import json
import random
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

NYSE = CAL.sessions("2026-11-23", "2027-01-29")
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
    """(manifest, commit) of one session, as research_daily_bulk writes them: real digests of these very rows."""
    held, ev = [b for b in bars_ if b["session"] == day], [e for e in events if e["session"] == day]
    m = {"session": day, **{f"{k}_fetch_id": f"{k}-{day}" for k in rb.KINDS}, **{f"{k}_sha256": "0" * 64 for k in rb.KINDS},
         "bars": len(held), "splits": sum(e["kind"] == "split" for e in ev), "dividends": sum(e["kind"] == "dividend" for e in ev),
         "bars_sha256": rb.rows_digest(rb.TABLE_BARS, held), "events_sha256": rb.rows_digest(rb.TABLE_EVENTS, ev),
         "receipts_sha256": "r", "made_at": rb.stamp(made), "script_version": rb.__version__, "code_commit": None, "run_id": "1"}
    m["manifest_sha256"] = rb.manifest_digest(m)
    c = {"session": day, "manifest_sha256": m["manifest_sha256"], "committed_at": rb.stamp(made + dt.timedelta(seconds=after)),
         "script_version": rb.__version__, "run_id": "1"}
    c["commit_sha256"] = rb.commit_digest(c)
    text = lambda r: {k: (None if v is None else str(v)) for k, v in r.items()}  # noqa: E731  as BigQuery answers
    return text(m), text(c)


def stored(day, bars_=(), events=(), digests=True):
    """What sql_stored answers of the rows as they are now."""
    held, ev = [b for b in bars_ if b["session"] == day], [e for e in events if e["session"] == day]
    out = {"session": day, "bars": len(held), "names": len({b["symbol"] for b in held}), "splits": sum(e["kind"] == "split" for e in ev),
           "dividends": sum(e["kind"] == "dividend" for e in ev), "events": len(ev), "bars_sha256": None, "events_sha256": None}
    if held:
        out["bars_sha256"] = rb.rows_digest(rb.TABLE_BARS, held) if digests else "another text of the same numbers"
    if ev:
        out["events_sha256"] = rb.rows_digest(rb.TABLE_EVENTS, ev) if digests else "another text of the same numbers"
    return {k: (None if v is None else str(v)) for k, v in out.items()}


# B1
def test_b1_a_session_counts_only_when_it_is_committed():
    a, b, c = seal("2026-12-01"), seal("2026-12-02"), seal("2026-12-03", made=NOW + dt.timedelta(hours=1))
    n = [stored(d) for d in ("2026-12-01", "2026-12-02", "2026-12-03")]
    assert bb.committed([a[0], b[0], c[0]], [a[1], c[1]], n, NOW) == {"2026-12-01"}   # no commit yet; later
    assert bb.committed([a[0]], [a[1]], n[:1], bb._ts(a[1]["committed_at"])) == {"2026-12-01"}
    assert bb.committed([], [], [], NOW) == set()


def redo(row, digest, key, **changes):
    """The row changed, with a digest that fits: only the rule asked about is broken."""
    row = dict(row, **changes)
    return dict(row, **{key: digest(row)})


def test_b1_what_the_collector_refuses_is_refused_here():
    (m, c), n = seal("2026-12-01"), stored("2026-12-01")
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
    rows = [r for s in ("ZQ1.US", "ZQ2.US", "ZQ3.US") for r in day_rows(s, {"2026-12-01": 1.0})]
    events = [div("ZQ1.US", "2026-12-01", 0.1)]
    (m, c), n = seal("2026-12-01", rows, events), stored("2026-12-01", rows, events)
    assert bb.committed([m], [c], [n], NOW) == {"2026-12-01"}
    with pytest.raises(bb.Stop, match="not as many"):
        bb.committed([m], [c], [] if change is None else [dict(n, **change)], NOW)


def test_b1_the_stored_rows_are_the_manifests_own():
    """ChatGPT's P2 on 7cd84c60: a volume changed from 1,000 to 0 passed the reader and failed the collector's own check."""
    day = "2026-12-01"
    rows = day_rows("ZQ1.US", {day: 100.0}) + day_rows("ZQ2.US", {day: 50.0})
    events = [div("ZQ1.US", day, 0.1)]
    m, c = seal(day, rows, events)
    asked = []

    def read(table, d, ids):
        asked.append((table, d, tuple(ids)))
        return rows if table == rb.TABLE_BARS else events
    # BigQuery's text of a number is not Python's: the rows themselves decide
    assert bb.committed([m], [c], [stored(day, rows, events, digests=False)], NOW, read) == {day}
    assert asked == [(rb.TABLE_BARS, day, (f"eod-{day}",)), (rb.TABLE_EVENTS, day, (f"splits-{day}", f"dividends-{day}"))]
    with pytest.raises(bb.Stop, match="manifest's digest"):
        bb.committed([m], [c], [stored(day, rows, events, digests=False)], NOW)
    for change in ({"volume": 0.0}, {"open": 100.01}, {"adj_close": 99.0}):
        old = dict(rows[0])
        rows[0].update(change)
        for d in (True, False):
            with pytest.raises(bb.Stop, match="manifest's digest"):
                bb.committed([m], [c], [stored(day, rows, events, digests=d)], NOW, read)
        rows[0].clear()
        rows[0].update(old)
    events[0]["value"] = 0.2
    with pytest.raises(bb.Stop, match="manifest's digest"):
        bb.committed([m], [c], [stored(day, rows, events)], NOW, read)


def test_b1_the_reader_accepts_what_the_collector_wrote():
    """End to end: the collector's own run on its test store; the reader reads those very tables."""
    day = "2026-12-17"
    source = w.FakeSource({("splits", day): w.body([]), ("dividends", day): w.body([])}, n=6)
    rc, store, _src = w.go(source=source, first=day)
    assert rc == 0
    rows, ev = store.tables[rb.TABLE_BARS], store.tables[rb.TABLE_EVENTS]
    n = stored(day, rows, ev)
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


@pytest.mark.parametrize("raw,want", [({}, 0.995), ({"unadjustedValue": None}, 0.995), ({"unadjustedValue": 2}, 0.98),
                                      ({"unadjustedValue": 0}, None), ({"unadjustedValue": -1.5}, None), ({"unadjustedValue": "0"}, None)])
def test_b2_an_unadjusted_value_that_is_given_and_wrong_is_not_an_absent_one(raw, want):
    """The collector keeps 0 and -1.5 as none; the provider's own row still says that a value was given."""
    row = {"code": "ZQ1", "date": "2026-12-10", "dividend": 0.5, "currency": "USD", "exchange": "US", **raw}
    (e,), _n = rb.parse_events(w.body([row]), "2026-12-10", "f", "dividends")
    got = bb.event_factor([e], 100.0, True)
    assert got == (want if want is None else pytest.approx(want))
    pool = {"entry": "2026-12-07", "exit_day": "2026-12-14", "open0": 100.0, "close0": 100.0, "volume0": 1, "open1": 100.0,
            "close1": 100.0, "volume1": 1, "events": json.dumps([dict(e, before=100.0, has_bar=True)])}
    assert (bb.pool_return(pool, DONE, NYSE)[0] is None) is (want is None)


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
    assert walk(DONE, "2026-11-23") == sorted(DONE)
    # the two weeks that end after the research history: whole since the collector begins on 23 November
    assert bb.whole(NYSE, DONE, "2026-11-23", "2026-12-21") and bb.whole(NYSE, DONE, "2026-11-30", "2026-12-28")
    assert dict(FORMS)["2026-11-20"] == "2026-11-23" and dict(FORMS)["2026-11-27"] == "2026-11-30"
    assert dict(FORMS)["2026-12-18"] == "2026-12-21" and dict(FORMS)["2026-12-24"] == "2026-12-28"
    hole = DONE - {"2026-12-15"}
    assert walk(hole, "2026-12-07")[-1] == "2026-12-14" and walk(hole, "2026-12-16")[0] == "2026-12-16"
    assert walk(hole, "2026-12-15") == [] and walk(DONE, "2026-11-20") == [] and walk(DONE, "2026-12-13") == []
    assert walk({d for d in DONE if d <= "2026-12-31"}, "2026-12-07")[-1] == "2026-12-31"   # the newest are not loaded yet
    assert bb.from_entry([r for r in rows if r["session"] != "2026-12-07"], [], DONE, NYSE, "2026-12-07") == []
    assert bb.whole(NYSE, DONE, "2026-12-14", "2027-01-04") and not bb.whole(NYSE, hole, "2026-12-14", "2027-01-04")
    assert not bb.whole(NYSE, DONE, "2026-11-20", "2027-01-04") and not bb.whole(NYSE, DONE, "2026-12-14", "2027-01-08")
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
    old = dict(row, entry="2026-11-20", volume0=None)                 # an entry before the first session there is
    assert price(old) == (None, False) and price(dict(old, volume1=0)) == (None, True)


# B5: formation 4 Dec, entry 7 Dec, exit 4 Jan
F1 = "2026-12-04"


class Daily(Store):
    daily, events, sessions, seals = [], [], sorted(DONE), None

    def query(self, session, project, location, sql, label=None, **kw):
        if "research_bulk_" not in sql:
            return super().query(session, project, location, sql, label=label, **kw)
        self.asked.append(sql)
        moments = re.findall(r"research_bulk_[a-z]+`(?: [a-z])? FOR SYSTEM_TIME AS OF TIMESTAMP '([^']+)'", sql)
        assert len(moments) == len(re.findall(r"`[^`]+research_bulk_[a-z]+`", sql)) and set(moments) == {"2026-12-22T06:31:15.493768Z"}
        if "u AS (" in sql:                                          # the pool: the names in the text, every window
            names = re.findall(r"'([A-Z0-9.]+\.US)'", sql)
            windows = re.findall(r"DATE '([\d-]+)' AS formation, DATE '([\d-]+)' AS entry, DATE '([\d-]+)' AS exit_day", sql)
            rows = [pool_row(f, n, e, x, self.daily, self.events) for f, e, x in windows for n in names]
            return [r for r in rows if r["close0"] is not None or r["close1"] is not None]
        seals = self.seals if self.seals is not None else [seal(d, self.daily, self.events) for d in self.sessions]
        if "AS bars_sha256" in sql:
            return [stored(d, self.daily, self.events) for d in sorted({m["session"] for m, _c in seals})]
        if "research_bulk_manifest`" in sql and " JOIN " not in sql:
            return [m for m, _c in seals]
        if "research_bulk_commits`" in sql:
            return [c for _m, c in seals if c]
        one_day = re.search(r"WHERE session = DATE '([\d-]+)' AND fetch_id IN", sql)
        if one_day:
            return [r for r in (self.events if "research_bulk_events" in sql else self.daily) if r["session"] == one_day.group(1)]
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
    st.runs, st.now = 0, NOW

    def go(*a):                                                       # each run a minute after the one before
        st.runs += 1
        now = st.now + dt.timedelta(minutes=st.runs - 1)
        return pr.main([*(a or ("--write",)), "--universe", "--out", str(st.out)], session=object(), now_fn=lambda: now)
    st.go = go
    return st


def test_b5_a_run_hands_over_its_recommendations_and_weeks(store, monkeypatch):
    """1.4.3: what scripts/exit_replay.py takes - the episodes as the report has them and every scheduled week with its exit -
    from a run that reads and never writes."""
    monkeypatch.setattr(asd, "load", lambda *a, **k: 1 / 0)
    got = pr.one_run(pr.Tables(object(), "p", "d", "US"), False, False, str(store.out), NOW, lambda: NOW)
    assert got["word"] == "read" and got["last_day"] == cs.last_completed_session(NOW)
    (r,) = got["recs"]
    assert (r["symbol"], r["state"], r["entry"], r["exit"], r["origin"]) == ("ZQ1.US", "closed", "2026-12-07", "2027-01-04", "replay")
    assert {"episode_id", "formation", "source", "net"} <= set(r)
    assert set(r) >= {"entry_px", "exit_px", "marked_on", "gross", "spy", "spy_source", "flags"}
    weeks = {w["formation"]: w for w in got["weeks"]}
    assert weeks[r["formation"]] == {"formation": r["formation"], "status": "final", "origin": "replay"} and list(weeks) == sorted(weeks)
    assert got["halts"] == {}
    daily = object.__new__(pr.Daily)
    daily.done = {"2026-11-24", "2026-11-25"}
    daily._bars = {"ZQ1.US": [{"session": d, "volume": v} for d, v in (("2026-11-25", "0"), ("2026-11-24", 0), ("2026-11-27", 0))], "ZQ2.US": [{"session": "2026-11-24", "volume": "9"}]}
    assert daily.halts() == {"ZQ1.US": ["2026-11-24", "2026-11-25"]}                       # committed days only, before any entry too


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
    """Formation 13 Nov, entry 16 Nov, exit 14 Dec: the daily tables begin on 23 November and still veto the exit."""
    assert dict(FORMS)["2026-11-13"] == "2026-11-16" and dict(FORMS)["2026-12-11"] == "2026-12-14"
    d = pr.Daily.__new__(pr.Daily)
    quiet(store, "ZQ1.US", "2026-12-14")
    d._bars, d._events, d._seen = {"ZQ1.US": [r for r in store.daily if r["symbol"] == "ZQ1.US"]}, {}, {}
    d.done, d.calendar = set(DONE), CAL.sessions("2026-10-30", "2027-01-05")
    b = d.at("ZQ1.US", "2026-11-16")
    assert b.dates == [] and b.status("2026-12-14") == "halt" and d.at("ZQ9.US", "2026-11-16") is None
    deep = pr.Bars(bars("ZQ1.US", lambda i, _d: 100.0, days=CAL.sessions("2026-10-30", "2027-01-05")))
    name, got, flags = pr.choose((("deep", deep), ("bulk", b)), "2026-11-16", "2026-12-14", "2027-01-05")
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


def series(symbol, closes, volume=1000.0, factor=1.0, digits=None):
    """closes as traded; the adjusted close is factor times that, with `digits` decimals when given."""
    adj = lambda c: c * factor if digits is None else round(c * factor, digits)  # noqa: E731
    return pr.Bars([{"symbol": symbol, "date": d, "open": c, "close": c, "adj_close": adj(c), "volume": volume} for d, c in closes.items()])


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


@pytest.mark.parametrize("why,entry,mark,factor,flagged", [
    ("the same prices", 100.0, 105.0, 1.0, False),
    ("a later dividend of 2 moved the adjustment", 100.0, 105.0, 0.98, False),
    ("a later split divided the whole history by four", 25.0, 26.25, 1.0, False),
    ("the entry was restated by half a cent", 100.005, 105.0, 1.0, True),
    ("the marked day was restated by half a cent", 100.0, 105.005, 1.0, True),
    ("both were restated, not by one factor", 98.0, 105.0, 1.0, True),
])
@pytest.mark.parametrize("closed", [False, True])
def test_b6_a_dividend_is_no_restatement(why, entry, mark, factor, flagged, closed):
    """Stored: 100 -> 105, +5 %. A price as traded does not change; its adjustment does, by the rounding of four decimals."""
    end, last = ("2027-01-04", "2027-01-05") if closed else ("2026-12-14", "2026-12-15")
    kept = {"entry_px": "100", ("exit_px" if closed else "mark_px"): "105", "marked_on": end, "gross": "0.05", "net": "0.0437", "flags": ""}
    for source in ("deep", "bulk"):
        old = {one()["episode_id"]: {"state": "closed" if closed else "open", "source": source, **kept}}
        b = {"ZQ1.US": series("ZQ1.US", {"2026-12-07": entry, end: mark, last: mark}, factor=factor, digits=4)}
        r = one()
        pr.make_resolver(b if source == "deep" else {}, {}, last, FORMS, old, bulk=b if source == "bulk" else None)(r)
        assert ("stored_conflict" in r["flags"]) is flagged, (why, source)
        assert ("price_conflict" in r["flags"]) is flagged
        # the entry that was recorded stands, and the return is measured from it; only a shown split changes the basis
        assert r["entry_px"] == (entry if entry == 25.0 and not closed else 100.0)
        assert r["gross"] == pytest.approx(0.05 if closed or mark != 105.005 else 0.05005, abs=3e-6)


def test_b6_a_restated_adjustment_is_more_than_rounding():
    """The prices as traded stand and the return moved by 5e-5: at 100 dollars four decimals cannot do that; at 2 they can."""
    for level, flagged in ((100.0, True), (2.0, False)):
        old = {one()["episode_id"]: {"state": "closed", "source": "deep", "entry_px": str(level), "exit_px": str(level * 1.05),
                                     "marked_on": "2027-01-04", "gross": "0.05", "net": "0.0437", "flags": ""}}
        rows = [{"date": d, "open": c, "close": c, "adj_close": a, "volume": 9.0} for d, c, a in (
            ("2026-12-07", level, level), ("2027-01-04", level * 1.05, level * 1.05005))]
        r = one()
        pr.make_resolver({"ZQ1.US": pr.Bars(rows)}, {}, "2027-01-05", FORMS, old)(r)
        assert ("stored_conflict" in r["flags"]) is flagged and (r["_reading"] is None) is flagged


def test_b6_two_sources_agree_within_their_rounding():
    a, b = series("ZQ1.US", {"2026-12-07": 100.0, "2027-01-04": 105.0}, factor=0.98765, digits=4), {}
    for exit_, conflict in ((105.0, False), (105.01, True)):
        b = series("ZQ1.US", {"2026-12-07": 100.0, "2027-01-04": exit_})
        got = pr.choose((("deep", a), ("bulk", b)), "2026-12-07", "2027-01-04", "2027-01-05")
        assert got[0] == "deep" and got[2] == (["source_conflict"] if conflict else [])
        v, src, con = pr.bench_return((("deep", a), ("bulk", b)), "2026-12-07", "2027-01-04", False)
        assert src == "deep" and v == pytest.approx(0.05, abs=1e-5) and con is conflict


def test_b6_the_daily_entry_does_not_move_with_a_dividend(store):
    """In the daily tables the entry reads as traded in every run, so nothing is restated by an ex-date."""
    rows = [r for r in store.daily if r["symbol"] == "ZQ1.US"]
    before = pr.Bars(bb.from_entry(rows, [], {d for d in DONE if d < "2026-12-22"}, NYSE, "2026-12-07"))
    after = pr.Bars(bb.from_entry(rows, store.events, DONE, NYSE, "2026-12-07"))
    assert before.open_at("2026-12-07") == after.open_at("2026-12-07") == 100.0
    assert before.close_at("2026-12-21") == after.close_at("2026-12-21") and after.close_at("2026-12-22") == pytest.approx(100 / 0.98)


def newest(store):
    last = store.tables[pr.TABLE_RUNS][-1]["run"]
    return [e for e in store.tables[pr.TABLE_EPISODES] if e["run"] == last][0]


def test_b6_a_closed_outcome_keeps_its_rank_when_another_source_reads_it_again(store):
    """Closed on the daily tables first; the deep set reads the same days later, its adjusted closes rounded."""
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    store.deep = deep_flat(110.0)
    adj = lambda c, d: round(c * 0.987654 * (0.98 if d < "2026-12-22" else 1.0), 4)  # noqa: E731  a later dividend too
    for r in store.deep:
        if r["symbol"] == "ZQ1.US":
            r["adj_close"] = adj(r["close"], r["date"])
    store.returns["ZQ1.US"] = adj(110.0, "2027-01-04") / adj(100.0, "2026-12-07") - 1.0       # what the pool's query then answers
    assert 0 < abs(store.returns["ZQ1.US"] - ep["gross"]) < 1e-6 * 3
    assert store.go() == 0
    again = newest(store)
    assert again["gross"] == ep["gross"] and again["universe_status"] == "ranked" and "stored_conflict" not in (again["flags"] or "")


def test_b6_a_restated_price_takes_the_rank_and_not_the_outcome(store):
    """ChatGPT's P1-2 on 7cd84c60: the exit went from 105 to 105.005 in the same source, and the percentile from 16.7 to
    83.3 while the stored return stayed at 5 %."""
    store.sessions, store.daily, store.events = [], [], []
    store.deep = deep_flat(105.0)
    store.returns = {"ZQ1.US": 0.05, "ZQ2.US": 0.05002, "ZQ3.US": 0.05004}
    assert store.go() == 0
    first = newest(store)
    assert first["universe_status"] == "ranked" and first["universe_percentile"] == pytest.approx(1 / 6)
    store.deep, store.returns["ZQ1.US"] = deep_flat(105.005), 0.05005
    assert store.go() == 0
    again = newest(store)
    assert again["gross"] == first["gross"] and "stored_conflict" in again["flags"].split(",")
    assert again["universe_status"] == "conflicting" and again["universe_percentile"] is None


@pytest.mark.parametrize("day,state", [("2026-12-07", "contradicted"), ("2027-01-04", "exit_unpriced")])
def test_b6_a_halt_committed_later_takes_the_outcome_out_of_every_figure(store, day, state):
    """ChatGPT's P1-1 on 7cd84c60, in two writes: recorded as closed at +20 %; then the day is committed without trading."""
    store.deep = deep_flat(120.0)
    store.returns = {"ZQ1.US": 0.2, "ZQ2.US": 0.1, "ZQ3.US": 0.3}
    store.sessions = [d for d in store.sessions if d != day]
    assert store.go() == 0
    first, rep = newest(store), json.loads(store.out.read_text())
    assert first["state"] == "closed" and first["gross"] == pytest.approx(0.2) and rep["closed"]["n"] == 1
    assert rep["closed"]["spy"]["paired"] == 1 and rep["universe"]["formations"][0]["priced"] == 3
    quiet(store, "ZQ1.US", day)
    store.sessions = sorted(DONE)
    assert store.go() == 0
    again, rep = newest(store), json.loads(store.out.read_text())
    assert again["state"] == state and again["gross"] is None and again["net"] is None and again["spy"] is None
    assert {"stored_conflict", "halt_contradicts"} <= set(again["flags"].split(",")) and again["universe_status"] is None
    assert ("exit_halt" in again["flags"].split(",")) is (state == "exit_unpriced")
    assert rep["closed"]["n"] == 0 and rep["closed"]["spy"]["paired"] == 0 and rep["by_state"] == {state: 1}
    assert rep["universe"]["formations"][0]["priced"] == 2 and rep["universe"]["closed_ranked"] == 0
    # the first run stays as it was written, and a third run finds nothing new
    assert store.tables[pr.TABLE_EPISODES][0] == first and len(store.tables[pr.TABLE_RUNS]) == 2
    assert store.go() == 0 and len(store.tables[pr.TABLE_RUNS]) == 2


def runs(resolvers, weeks=FORMS[:14], labels=("2026-11-20", "2026-12-24")):
    """The ledger run after run, each on what the one before recorded: [(state and return by formation, blocked, flags)]."""
    out, stored_, decided = [], {}, []
    for deep, bulk, last, upto in resolvers:
        rows = [{"formation": f, "entry": e, "status": "final", "origin": "replay", "names": [("ZQ1.US", "GM")] if f in labels else [],
                 "new": 0, "reselected": 0, "blocked": 0, "flags": []} for f, e in weeks if f <= upto]
        recs = pr.ledger(rows, weeks, pr.make_resolver(deep, {}, last, weeks, stored_, bulk=bulk), decided, list(stored_))
        out.append(({r["formation"]: (r["state"], r.get("gross")) for r in recs}, {x["formation"]: x["blocked"] for x in rows if x["blocked"]},
                    sorted(f for x in rows for f in x["flags"])))
        stored_ = {e["episode_id"]: e for e in pr.episode_rows(recs, "pr-20261222T000000Z-00000000")}
        decided = [x["formation"] for x in rows]
    return out


def test_b6_a_late_halt_never_makes_a_buy_in_a_recorded_week():
    """ChatGPT's P1-1 on 10d05982: entry 23 November filled, exit 21 December without a price, so the label of 24 December
    was blocked. Then the entry's day is committed without trading: a buy of 28 December at +15 % appeared."""
    deep = {"ZQ1.US": series("ZQ1.US", {d: 100.0 if d <= "2026-12-28" else 115.0 for d in sorted(DONE) if d != "2026-12-21"})}
    halt = pr.Bars([])
    halt.halts = {"2026-11-23"}
    now = ("2027-01-05", "2026-12-31")
    one_, two, three = runs([(deep, None, *now)] + [(deep, {"ZQ1.US": halt}, *now)] * 2)
    assert one_ == ({"2026-11-20": ("exit_unpriced", None)}, {"2026-12-24": 1}, [])
    assert two == ({"2026-11-20": ("contradicted", None)}, {"2026-12-24": 1}, ["late_fill_withheld"]) and three == two
    # a price that arrives late closes the first holding, and still makes no second one in the recorded week
    late = {"ZQ1.US": series("ZQ1.US", {d: 100.0 for d in sorted(DONE)})}
    _one, two = runs([(deep, None, *now), (late, None, *now)])
    assert two == ({"2026-11-20": ("closed", 0.0)}, {"2026-12-24": 1}, ["late_fill_withheld"])
    # a week that was not recorded yet is free: the name is bought there
    _one, two = runs([(deep, None, "2027-01-05", "2026-12-18"), (deep, {"ZQ1.US": halt}, *now)])
    assert two[0]["2026-12-24"][0] == "open" and two[1] == {}


@pytest.mark.parametrize("first", ["open", "open_unpriced", "exit_unpriced"])
@pytest.mark.parametrize("source", ["deep", "bulk"])
def test_b6_the_recorded_entry_and_its_conflict_stay(first, source):
    """ChatGPT's P1-2 on 10d05982: recorded at 100; the run that closes it reads 100.005 in the same source."""
    kept = {"state": first, "source": source, "entry_px": "100", "flags": ""}
    if first == "open":
        kept.update(mark_px="102", marked_on="2026-12-14", gross="0.02", net="0.0139")
    old, out = {one()["episode_id"]: kept}, []
    b = {"ZQ1.US": series("ZQ1.US", {"2026-12-07": 100.005, "2026-12-14": 102.0, "2027-01-04": 105.0})}
    for last in ("2026-12-14", "2027-01-05", "2027-01-05")[first == "exit_unpriced":]:
        r = one()
        pr.make_resolver(b if source == "deep" else {}, {}, last, FORMS, old, bulk=b if source == "bulk" else None)(r)
        assert r["entry_px"] == 100.0 and {"stored_conflict", "price_conflict"} <= set(r["flags"])
        out.append((r["state"], round(r["gross"], 9)))
        assert pr.universe_rank([r], {r["formation"]: {"ZQ1.US": r["gross"], "ZQ2.US": 0.0}})["closed_ranked"] == 0
        assert r.get("universe_percentile") is None
        old = {r["episode_id"]: pr.episode_rows([r], "pr-20261222T000000Z-00000000")[0]}
    assert out[-2:] == [("closed", 0.05), ("closed", 0.05)] and (first == "exit_unpriced" or out[0] == ("open", 0.02))


def test_b6_a_source_that_comes_back_is_held_against_its_own_entry():
    """The deep set lags a day, the daily tables mark it at their own open (a cent higher), and the deep set comes back:
    the difference between two providers is no restatement; a change of the deep set's own entry is one."""
    d0, d1, d2 = "2026-12-07", "2026-12-14", "2026-12-15"
    daily = {"ZQ1.US": series("ZQ1.US", {d0: 100.01, d1: 102.0, d2: 103.0})}
    for back, conflict in ((100.0, False), (100.005, True)):
        old, seen = {}, []
        for deep, last in (({d0: 100.0, d1: 102.0}, d1), ({d0: 100.0, d1: 102.0}, d2), ({d0: back, d1: 102.0, d2: 103.0}, d2),
                           ({d0: back, d1: 102.0, d2: 103.0, "2027-01-04": 105.0}, "2027-01-05")):
            r = one()
            pr.make_resolver({"ZQ1.US": series("ZQ1.US", deep)}, {}, last, FORMS, old, bulk=daily)(r)
            seen.append((r["source"], r["entry_px"]))
            old = {r["episode_id"]: pr.episode_rows([r], "pr-20261222T000000Z-00000000")[0]}
        assert seen == [("deep", 100.0), ("bulk", 100.01), ("deep", 100.0), ("deep", 100.0)]
        assert ("price_conflict" in r["flags"]) is conflict and any(f.startswith("own_bulk_100.01_") for f in r["flags"])
        assert r["state"] == "closed" and r["gross"] == pytest.approx(0.05)
        rank = pr.universe_rank([r], {r["formation"]: {"ZQ1.US": 105 / back - 1, "ZQ2.US": 0.0}})
        assert rank["closed_ranked"] == (0 if conflict else 1)
    assert "own_" not in json.dumps(pr.report([], [dict(r, origin="replay")], "2027-01-05"))


def test_b6_a_benchmark_conflict_alone_takes_no_rank():
    """stored_conflict is also raised for SPY or RSP; only a price of the holding itself keeps it from a rank."""
    r = dict(one(), state="closed", gross=0.05, flags=["benchmark_conflict", "stored_conflict"])
    assert pr.universe_rank([r], {r["formation"]: {"ZQ1.US": 0.05, "ZQ2.US": 0.0}})["closed_ranked"] == 1
    r["flags"] = "price_conflict"
    assert pr.universe_rank([r], {r["formation"]: {"ZQ1.US": 0.05, "ZQ2.US": 0.0}})["closed_ranked"] == 0 and r["universe_status"] == "conflicting"


def test_b6_a_restated_entry_gets_no_percentile_through_three_writes(store):
    store.sessions, store.daily, store.events = [], [], []
    store.returns = {"ZQ1.US": 0.05, "ZQ2.US": 0.04998, "ZQ3.US": 0.04996}

    def deep(entry):
        rows = deep_flat(105.0)
        for r in rows:
            if r["symbol"] == "ZQ1.US" and r["date"] == "2026-12-07":
                r.update(open=entry, close=entry, adj_close=entry)
        return rows
    store.now, store.deep = dt.datetime(2026, 12, 29, 7, 37, tzinfo=UTC), deep(100.0)
    assert store.go() == 0 and newest(store)["state"] == "open"
    store.now, store.deep, store.returns["ZQ1.US"] = NOW, deep(100.005), 105 / 100.005 - 1
    for _n in range(2):
        assert store.go() == 0
        ep = newest(store)
        assert ep["state"] == "closed" and ep["entry_px"] == 100.0 and ep["gross"] == pytest.approx(0.05)
        assert ep["universe_status"] == "conflicting" and ep["universe_percentile"] is None and "price_conflict" in ep["flags"]


@pytest.mark.parametrize("day,states", [("2026-12-07", ["contradicted", "open"]), ("2027-01-04", ["exit_unpriced"])])
def test_b6_a_contradicted_exit_releases_nothing(day, states):
    """The name is labelled again at the formation of its exit. A contradicted exit was no sale: no second holding. A
    contradicted entry held nothing: the name stays taken until the recorded exit, as it was, and is free from then on."""
    weeks = FORMS[:12]
    names = {"2026-12-04": 1, "2026-12-11": 1, "2026-12-31": 1}
    rows = [{"formation": f, "entry": e, "status": "final", "origin": "replay", "names": [("ZQ1.US", "GM")] if f in names else [],
             "new": 0, "reselected": 0, "blocked": 0} for f, e in weeks]
    old = {pr.episode_id("2026-12-04", "ZQ1.US"): {"state": "closed", "source": "deep", "entry_px": "100", "exit_px": "120",
                                                   "marked_on": "2027-01-04", "gross": "0.2", "net": "0.19", "flags": ""}}
    b = series("ZQ1.US", {d: 100.0 if d < "2027-01-04" else 120.0 for d in sorted(DONE)})
    quiet_ = pr.Bars([])
    quiet_.halts = {day}
    recs = pr.ledger(rows, weeks, pr.make_resolver({"ZQ1.US": b}, {}, "2027-01-05", weeks, old, bulk={"ZQ1.US": quiet_}))
    assert [r["state"] for r in recs] == states and recs[0]["reselected"] == 1
    # recorded already: the buy after the contradicted exit is counted as withdrawn, never dropped in silence
    for row in rows:
        row.update(new=0, reselected=0, blocked=0, flags=[])
    made = [pr.episode_id(f, "ZQ1.US") for f in ("2026-12-04", "2026-12-31")]
    recs = pr.ledger(rows, weeks, pr.make_resolver({"ZQ1.US": b}, {}, "2027-01-05", weeks, old, bulk={"ZQ1.US": quiet_}), [f for f, _e in weeks], made)
    assert [r["state"] for r in recs] == (states if len(states) == 2 else states + ["withdrawn"])
    assert sum(r["blocked"] for r in rows) == 0 and sum(r["new"] for r in rows) == 2
    if len(states) == 1:
        assert recs[1]["flags"] == ["recorded_buy_withdrawn"] and recs[1].get("gross") is None and "net" not in recs[1]


def test_b6_an_open_holding_whose_entry_was_no_trading_day_leaves_the_figures():
    old = {one()["episode_id"]: {"state": "open", "source": "deep", "entry_px": "100", "mark_px": "110", "marked_on": "2026-12-14",
                                 "gross": "0.1", "net": "0.09", "flags": ""}}
    quiet_ = pr.Bars([])
    quiet_.halts = {"2026-12-07"}
    for bulk, state in (({}, "open"), ({"ZQ1.US": quiet_}, "contradicted")):
        r = one()
        pr.make_resolver({"ZQ1.US": series("ZQ1.US", {"2026-12-07": 100.0, "2026-12-15": 111.0})}, {}, "2026-12-15", FORMS, old, bulk=bulk)(r)
        assert r["state"] == state and (r.get("gross") is None) is (state == "contradicted")
    # and it stays so when the next run no longer has that source
    kept = {r["episode_id"]: {"state": r["state"], "source": "deep", "entry_px": "100", "flags": ",".join(r["flags"])}}
    again = one()
    pr.make_resolver({}, {}, "2026-12-15", FORMS, kept)(again)
    assert again["state"] == "contradicted" and again.get("gross") is None


def test_b6_a_long_ticker_is_read_by_the_collectors_rule(store):
    """The collector takes twenty characters and the reader took sixteen: a committed halt on such a name was not read."""
    long = "ZQ" + "X" * 15 + ".US"
    assert rb._code(long[:-3]) and pr._SYM.match(long) and not pr._SYM.match("Z" * 21 + ".US")
    store.eligible.append(long)
    store.returns[long] = 0.4
    store.daily += day_rows(long, {d: 100.0 for d in sorted(DONE)})
    ep, pool = episode(store)
    assert pool["eligible"] == pool["priced"] == 4
    for t in store.tables.values():
        t.clear()
    quiet(store, long, "2027-01-04")
    assert episode(store)[1]["priced"] == 3


def test_b6_a_look_reads_the_pool_by_the_same_rules(store):
    """A dry run gave 0 of 3 names where the recorded run gave 3 of 3."""
    assert store.go("--out", str(store.out)) == 0 and not store.tables[pr.TABLE_RUNS]
    look = json.loads(store.out.read_text())["universe"]["formations"][0]
    assert store.go() == 0
    assert json.loads(store.out.read_text())["universe"]["formations"][0] == look and look["priced"] == look["eligible"] == 3


@pytest.mark.parametrize("why", ["the same manifest twice", "a commit before its manifest", "a volume changed after the commit"])
def test_b6_a_run_stops_on_such_rows(store, capsys, why):
    good = [seal(d, store.daily, store.events) for d in store.sessions]
    m, c = good[3]
    if why.startswith("the same"):
        store.seals = good + [(m, None)]
    elif why.startswith("a commit"):
        store.seals = good[:3] + [(m, redo(c, rb.commit_digest, "commit_sha256", committed_at=rb.stamp(NOW - dt.timedelta(days=9))))] + good[4:]
    else:
        store.seals = good
        quiet(store, "ZQ3.US", store.sessions[3])
    assert store.go() == 1 and not store.tables[pr.TABLE_RUNS]
    assert "reconcile" in capsys.readouterr().out


def at_formation(store, formation, symbol="ZQ1.US"):
    """One more captured page that labels the name."""
    t = after_close(formation)
    page = {"source_page": GM, "captured_at": pr._iso(t)}
    store.caps.append(dict(page, rows_n="6000", completed_at=pr._iso(t + H / 6)))
    store.labels.append(dict(page, symbol=symbol))


def test_b6_a_buy_recorded_after_a_contradicted_exit_is_withdrawn_and_no_run_stops(store):
    """ChatGPT's P1-2 on 9a33874c, whole runs: bought 2 November, sold 30 November, bought again 7 December. Then 30 November
    is committed without trading: the second buy had vanished from the ledger, and every later run stopped."""
    at_formation(store, "2026-10-30")
    store.deep = [r for r in deep_flat(115.0) if r["date"] >= "2026-10-30"]
    store.returns = {"ZQ1.US": 0.0}
    store.sessions = [d for d in store.sessions if d != "2026-11-30"]
    assert store.go() == 0
    recorded = lambda: sorted((e["formation"][:10], e["state"], e["gross"]) for e in store.tables[pr.TABLE_EPISODES]  # noqa: E731
                              if e["run"] == store.tables[pr.TABLE_RUNS][-1]["run"])
    assert recorded() == [("2026-10-30", "closed", 0.0), ("2026-12-04", "closed", pytest.approx(0.15))]
    first = copy.deepcopy(store.tables[pr.TABLE_EPISODES])
    quiet(store, "ZQ1.US", "2026-11-30")
    store.sessions = sorted(DONE)
    for n in (2, 2, 2):
        assert store.go() == 0 and len(store.tables[pr.TABLE_RUNS]) == n
        assert recorded() == [("2026-10-30", "exit_unpriced", None), ("2026-12-04", "withdrawn", None)]
        rep = json.loads(store.out.read_text())
        assert rep["by_state"] == {"exit_unpriced": 1, "withdrawn": 1} and rep["closed"]["n"] == 0 and rep["reconciles"]
        assert rep["universe"]["closed_ranked"] == 0
    assert store.tables[pr.TABLE_EPISODES][:2] == first
    gone = next(e for e in store.tables[pr.TABLE_EPISODES][2:] if e["state"] == "withdrawn")
    assert (gone["net"], gone["spy"], gone["entry_px"]) == (None, None, 100.0) and "recorded_buy_withdrawn" in gone["flags"].split(",")


def test_b6_a_withdrawn_buy_never_comes_back_and_holds_no_place():
    weeks = FORMS[:14]
    row = lambda f, e, names: {"formation": f, "entry": e, "status": "final", "origin": "replay", "names": names, "new": 0,  # noqa: E731
                               "reselected": 0, "blocked": 0, "flags": []}
    rows = [row(f, e, [("ZQ1.US", "GM")] if f in ("2026-12-04", "2026-12-11") else []) for f, e in weeks[:8]]
    eid = pr.episode_id("2026-12-04", "ZQ1.US")
    made = {eid: {"state": "withdrawn", "source": "deep", "entry_px": "100", "flags": "carried,own_deep_100.0"}}
    deep = {"ZQ1.US": series("ZQ1.US", {d: 100.0 for d in sorted(DONE)})}
    recs = pr.ledger(rows, weeks, pr.make_resolver(deep, {}, "2026-12-15", weeks, made), ["2026-12-04"], made)
    assert [(r["formation"], r["state"]) for r in recs] == [("2026-12-04", "withdrawn"), ("2026-12-11", "open")]
    assert recs[0]["flags"] == ["own_deep_100.0", "recorded_buy_withdrawn"]


def after(old, last, deep=None, bulk=None):
    """One more run on what the last one recorded: (the recommendation, its stored row)."""
    r = one()
    pr.make_resolver({"ZQ1.US": deep} if deep else {}, {}, last, FORMS, old, bulk={"ZQ1.US": bulk} if bulk else None)(r)
    return r, {r["episode_id"]: pr.episode_rows([r], "pr-20261222T000000Z-00000000")[0]}


D0, D1, D2, D3, LAST = "2026-12-07", "2026-12-14", "2026-12-15", "2027-01-04", "2027-01-05"


def ranked(r, value):
    return pr.universe_rank([r], {r["formation"]: {"ZQ1.US": value, "ZQ2.US": 0.0}})["closed_ranked"]


def test_b6_a_corrected_entry_never_turns_a_result():
    """ChatGPT's P1-3 on 9a33874c: 100 -> 101 is +0.396 % net. With the entry read as 102 the figures had -1.573 %."""
    first, old = after({}, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 100.5}))
    assert first["state"] == "open"
    for _n in range(2):
        r, old = after(old, LAST, deep=series("ZQ1.US", {D0: 102.0, D1: 100.5, D3: 101.0}))
        assert r["state"] == "closed" and r["entry_px"] == 100.0 and r["gross"] == pytest.approx(0.01) and r["net"] == pytest.approx(0.00395812, abs=1e-7)
        assert {"stored_conflict", "price_conflict"} <= set(r["flags"]) and ranked(r, 101 / 102 - 1) == 0


@pytest.mark.parametrize("now,then,state,gross", [
    ({D0: 25.0, D1: 25.5, D3: 26.25}, {D0: 100.0, D1: 102.0}, "closed", 0.05),               # four for one, shown by both prices
    ({D0: 25.0, D3: 26.25}, {D0: 100.0, D1: 102.0}, "exit_unpriced", None),                  # the marked day is gone: not shown
    ({D0: 25.0, D1: 102.0, D3: 105.0}, {D0: 100.0, D1: 102.0}, "exit_unpriced", None),       # the entry alone, by a factor of four
    ({D0: 100.005, D3: 105.0}, {D0: 100.0, D1: 102.0}, "closed", 0.05),                      # no split is that small
])
def test_b6_only_a_shown_split_changes_the_basis_and_the_doubtful_gives_no_result(now, then, state, gross):
    _r, old = after({}, D1, deep=series("ZQ1.US", then))
    for _n in range(2):
        r, old = after(old, LAST, deep=series("ZQ1.US", now))
        assert r["state"] == state and (r.get("gross") is None if gross is None else r["gross"] == pytest.approx(gross))
        assert ("price_conflict" in r["flags"]) is (now != {D0: 25.0, D1: 25.5, D3: 26.25}) and (r["entry_px"] == 100.0 or gross == 0.05)
    # another source with a clean record of its own gives the result; the conflict still takes the rank
    if state == "exit_unpriced":
        r, old = after(old, LAST, deep=series("ZQ1.US", now), bulk=series("ZQ1.US", {D0: 100.0, D1: 102.0, D3: 105.0}))
        assert (r["state"], r["source"]) == ("closed", "bulk") and r["gross"] == pytest.approx(0.05) and ranked(r, r["gross"]) == 0


@pytest.mark.parametrize("back,marked", [(100.0001, True), (102.0, True), (100.0001, False), (102.0, False)])
@pytest.mark.parametrize("closed_first", [True, False])
def test_b6_a_returning_source_is_held_against_its_own_record_after_the_exit_too(back, marked, closed_first):
    """ChatGPT's P1-4 on 9a33874c: open in the deep set at 100, closed in the daily tables at +5 %, and the deep set comes back
    with another entry. That the daily tables agree with it says nothing about its own record."""
    deep = lambda e, *more: series("ZQ1.US", {D0: e, D1: 101.0, **{d: 105.0 for d in more}})  # noqa: E731
    daily = series("ZQ1.US", {D0: 100.0, D1: 101.0, D2: 101.0, D3: 105.0})
    r, old = after({}, D1, deep=deep(100.0) if marked else series("ZQ1.US", {D0: 100.0}))
    assert (r["state"], r["source"]) == ("open", "deep")
    if closed_first:
        r, old = after(old, LAST, bulk=daily)
        assert (r["state"], r["source"]) == ("closed", "bulk") and ranked(r, r["gross"]) == 1
    else:
        r, old = after(old, D2, bulk=daily)
        r, old = after(old, D2, deep=deep(back, D2), bulk=daily)
        assert r["state"] == "open" and "price_conflict" in r["flags"]
    for _n in range(2):
        r, old = after(old, LAST, deep=deep(back, D3), bulk=daily)
        assert r["state"] == "closed" and r["gross"] == pytest.approx(0.05) and r["entry_px"] == 100.0
        assert "price_conflict" in r["flags"] and ranked(r, 105 / back - 1) == ranked(r, 0.05) == 0


def test_b6_the_returning_source_through_four_writes(store):
    """The same with whole runs and the percentile: 83.33, and from the deep set's return on none."""
    store.returns = {"ZQ1.US": 0.05, "ZQ2.US": 0.04, "ZQ3.US": 0.03}
    store.daily = [r for s in ("ZQ1.US", "SPY.US", "RSP.US") for r in day_rows(s, {d: 105.0 if d >= D3 else 100.0 for d in sorted(DONE)})]
    store.events, whole = [], deep_flat(105.0)
    store.now, store.deep = dt.datetime(2026, 12, 22, 7, 37, tzinfo=UTC), [r for r in whole if r["date"] <= "2026-12-18"]
    store.sessions = [d for d in sorted(DONE) if d < "2026-12-18"]
    assert store.go() == 0 and (newest(store)["state"], newest(store)["source"]) == ("open", "deep")
    store.now, store.deep, store.sessions = NOW, [r for r in whole if r["symbol"] != "ZQ1.US"], sorted(DONE)
    assert store.go() == 0
    ep = newest(store)
    assert (ep["state"], ep["source"], ep["universe_status"]) == ("closed", "bulk", "ranked") and ep["universe_percentile"] == pytest.approx(5 / 6)
    for r in whole:
        if r["symbol"] == "ZQ1.US" and r["date"] == D0:
            r.update(open=100.0001, close=100.0001, adj_close=100.0001)
    store.deep, store.returns["ZQ1.US"] = whole, 105 / 100.0001 - 1
    for _n in range(2):
        assert store.go() == 0
        ep = newest(store)
        assert ep["gross"] == pytest.approx(0.05) and (ep["universe_status"], ep["universe_percentile"]) == ("conflicting", None)


def test_b5_the_rehearsal_keeps_one_clock_for_both_passes(store, capsys):
    """ChatGPT's P1-1 on 9a33874c: the clock names no table, so the second pass asked it anew and every question changed."""
    plain, ticks = store.query, []

    def query(session, project, location, sql, label=None, **kw):
        if "CURRENT_TIMESTAMP()" in sql:
            ticks.append(sql)
            return [{"read_at": f"2026-12-22T06:31:{14 + len(ticks)}.493768Z"}]
        return plain(session, project, location, sql, label=label, **kw)
    cs.query_all = query
    assert store.go("--rehearse") == 0 and "REHEARSAL PASSED" in capsys.readouterr().out
    assert len(ticks) == 1


def test_b6_a_source_that_only_gives_the_rank_keeps_its_own_record_too(store):
    """ChatGPT's P1-1 on ac38762e, five whole runs beside two peers at 5.00005 % and 5.00015 %: the daily tables close at
    105 (16.67), the deep set comes back with 105.0001 (50.00) and is then corrected to 105.0002 (83.33 it was; none now)."""
    store.daily = [r for s in ("ZQ1.US", "SPY.US", "RSP.US") for r in day_rows(s, {d: 105.0 if d >= D3 else 100.0 for d in sorted(DONE)})]
    store.events, out = [], []

    def deep(exit_):
        return [dict(r, open=exit_, close=exit_, adj_close=exit_) if r["symbol"] == "ZQ1.US" and r["date"] >= D3 else r for r in deep_flat(105.0)]
    store.now, store.deep = dt.datetime(2026, 12, 22, 7, 37, tzinfo=UTC), [r for r in deep(105.0) if r["date"] <= "2026-12-18"]
    store.sessions = [d for d in sorted(DONE) if d < "2026-12-18"]
    assert store.go() == 0 and newest(store)["state"] == "open"
    store.now, store.sessions = NOW, sorted(DONE)
    for exit_, rows in ((105.0, [r for r in deep(105.0) if r["symbol"] != "ZQ1.US"]), (105.0001, deep(105.0001)), (105.0002, deep(105.0002)),
                        (105.0002, deep(105.0002))):
        store.deep, store.returns = rows, {"ZQ1.US": exit_ / 100 - 1, "ZQ2.US": 0.0500005, "ZQ3.US": 0.0500015}
        assert store.go() == 0
        ep = newest(store)
        assert ep["state"] == "closed" and ep["gross"] == pytest.approx(0.05)
        out.append(ep["universe_percentile"])
    assert out == [pytest.approx(1 / 6), pytest.approx(0.5), None, None] and "price_conflict" in ep["flags"].split(",")


def no_trade(*days):
    b = pr.Bars([])
    b.halts = set(days)
    return b


@pytest.mark.parametrize("when", ["before", "with", "after", "after the exit"])
def test_b6_a_day_without_trading_shows_no_split(when):
    """ChatGPT's P1-2 on ac38762e: 100 with a mark of 100 on 14 December, then both read as 105; that day proves to have been
    without trading. The exit at 101 was recorded as -3.81 %; nothing shows it, so the holding stays without a price."""
    first = series("ZQ1.US", {D0: 100.0, D1: 100.0})
    both = series("ZQ1.US", {D0: 105.0, D1: 105.0, D3: 101.0})
    _r, old = after({}, D1, deep=first)
    if when == "before":
        _r, old = after(old, D2, deep=first, bulk=no_trade(D1))
    if when == "after":
        r, old = after(old, D2, deep=both)
        assert r["entry_px"] == 105.0 and any(f.startswith("split_deep_") for f in r["flags"])          # accepted on that day's word
    if when == "after the exit":
        r, old = after(old, LAST, deep=both)
        assert r["state"] == "closed" and r["gross"] == pytest.approx(101 / 105 - 1)
    for _n in range(2):
        r, old = after(old, LAST, deep=both, bulk=no_trade(D1))
        assert (r["state"], r["entry_px"], r.get("gross"), r.get("net")) == ("exit_unpriced", 100.0, None, None)
        assert "price_conflict" in r["flags"] and not any(f.startswith("split_") for f in r["flags"])
    # a clean source may still close it, and the conflict keeps the rank; but an outcome that was withdrawn is never replaced
    r, old = after(old, LAST, deep=both, bulk=series("ZQ1.US", {D0: 100.0, D3: 101.0}))
    if when == "after the exit":
        assert (r["state"], r.get("gross")) == ("exit_unpriced", None) and "outcome_withdrawn" in r["flags"]
    else:
        assert (r["state"], r["source"]) == ("closed", "bulk") and r["gross"] == pytest.approx(0.01) and ranked(r, 0.01) == 0


def percentile(r, value):
    """Beside two peers that never change, 0.00005 points under and over 5 %."""
    pr.universe_rank([r], {r["formation"]: {"ZQ1.US": value, "ZQ2.US": 0.0499995, "ZQ3.US": 0.0500005}})
    return r.get("universe_percentile")


def test_b6_split_proofs_are_undone_in_the_order_they_were_given():
    """ChatGPT's P1-1 on 010bdb32: 100, read as 50 and then as 49.90, both shown by 14 December, which had no trading. The
    entry went back to 50 and an exit at 51 was booked as +2 %. It goes back to 100, and nothing prices the exit."""
    _r, old = after({}, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}))
    for px in (50.0, 49.9):
        r, old = after(old, D1, deep=series("ZQ1.US", {D0: px, D1: px}))
        assert r["entry_px"] == px
    assert [f for f in r["flags"] if f.startswith("split_")] == ["split_deep_1_2026-12-14_100.0", "split_deep_2_2026-12-14_50.0"]
    for _n in range(2):
        r, old = after(old, LAST, deep=series("ZQ1.US", {D0: 49.9, D1: 49.9, D3: 51.0}), bulk=no_trade(D1))
        assert (r["state"], r["entry_px"], r.get("gross")) == ("exit_unpriced", 100.0, None) and "price_conflict" in r["flags"]


def test_b6_only_the_proofs_from_the_halted_one_on_are_undone():
    """100 is 50 by 14 December's word and 25 by 15 December's. The second proof falls: 50 is the entry again."""
    _r, old = after({}, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}))
    _r, old = after(old, D2, deep=series("ZQ1.US", {D0: 50.0, D1: 50.0, D2: 50.0}))
    r, old = after(old, D2, deep=series("ZQ1.US", {D0: 25.0, D1: 25.0, D2: 25.0}))
    assert r["entry_px"] == 25.0 and [f for f in r["flags"] if f.startswith("split_")] == ["split_deep_1_2026-12-14_100.0", "split_deep_2_2026-12-15_50.0"]
    for e in (25.0, 50.0, 49.9):                                        # that source's basis is not known any more, whatever it gives
        r, old = after(old, LAST, deep=series("ZQ1.US", {D0: e, D1: e, D2: e, D3: e * 1.04}), bulk=no_trade(D2))
        assert (r["state"], r["entry_px"], r.get("gross")) == ("exit_unpriced", 50.0, None) and "out_deep" in r["flags"]


@pytest.mark.parametrize("middle", [True, False])
def test_b6_a_source_that_loses_its_last_days_keeps_the_record_of_them(middle):
    """ChatGPT's P1-2 on 010bdb32: 100 / 100 / 101, then the source ends a day earlier while another one gives the mark, then
    it reads 105 / 105 / 101. The middle reading took the place of the first and made a split of the last: -3.81 %."""
    _r, old = after({}, D2, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0, D2: 101.0}))
    if middle:
        r, old = after(old, D2, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}), bulk=series("ZQ1.US", {D0: 100.0, D1: 100.0, D2: 101.0}))
        assert (r["source"], r["entry_px"], r["marked_on"], r["mark_px"]) == ("deep", 100.0, D2, 101.0) and "carried" in r["flags"]      # its record
    for _n in range(2):
        r, old = after(old, LAST, deep=series("ZQ1.US", {D0: 105.0, D1: 105.0, D2: 101.0, D3: 101.0}))
        assert (r["state"], r["entry_px"], r.get("gross")) == ("exit_unpriced", 100.0, None) and "price_conflict" in r["flags"]


def test_b6_the_private_record_outlives_the_columns_of_a_closed_outcome():
    """ChatGPT's P1-3 on 010bdb32: closed at 100 / 105; read as 200 / 210 (one factor, accepted) and then as 200 / 210.0001:
    held against 100 / 105 that was the same factor again, and the percentile went from 16.67 to 83.33."""
    seen, old = [], {}
    for e, x in ((100.0, 105.0), (200.0, 210.0), (200.0, 210.0001), (200.0, 210.0001)):
        r, old = after(old, LAST, deep=series("ZQ1.US", {D0: e, D3: x}))
        assert (r["state"], r["entry_px"], r["exit_px"]) == ("closed", 100.0, 105.0)
        seen.append((percentile(r, x / e - 1), "price_conflict" in r["flags"]))
    assert seen == [(0.5, False), (0.5, False), (None, True), (None, True)]


def test_b6_an_open_holding_shows_the_first_price_of_a_day_and_none_of_a_source_that_is_out():
    """ChatGPT's P1 on 19484aa9: 100 with a mark of 100; the same day read as 130; 105 / 100, which puts the source out; and then
    100 / 100 with a new day at 99. The open figures had +29.22 % from the second run on."""
    old, seen = {}, []
    for last, closes in ((D1, {D0: 100.0, D1: 100.0}), (D1, {D0: 100.0, D1: 130.0}), (D1, {D0: 105.0, D1: 100.0}), (D2, {D0: 100.0, D1: 100.0, D2: 99.0})):
        r, old = after(old, last, deep=series("ZQ1.US", closes))
        seen.append((r["state"], r.get("mark_px"), r.get("gross"), "out_deep" in r["flags"], r["entry_px"]))
    assert seen == [("open", 100.0, 0.0, False, 100.0)] * 2 + [("open_unpriced", None, None, True, 100.0)] * 2
    # another source that is clean prices it, from its own entry; one that is only away for a while keeps its mark
    r, old = after(old, D2, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}), bulk=series("ZQ1.US", {D0: 100.0, D1: 101.0, D2: 102.0}))
    assert (r["state"], r["source"], r["mark_px"], r["gross"]) == ("open", "bulk", 102.0, pytest.approx(0.02))
    for bulk in (None, series("ZQ1.US", {D0: 100.0, D1: 101.0})):
        r, old = after(old, D2, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0, D2: 99.0}), bulk=bulk)
        assert (r["state"], r["source"], r["marked_on"], r["mark_px"]) == ("open", "bulk", D2, 102.0) and "carried" in r["flags"]


def test_b6_the_open_figures_rest_on_first_readings_alone():
    """1,000 random histories of an open holding: two sources lose days, change one price or all of them, and find a day without
    trading. The price of a day that was shown stays, unless a split is proven; the day goes back only from a day without
    trading or a source that is out; and nothing that is shown comes from such a source."""
    days, dice, kinds = [D0, "2026-12-10", D1, D2, "2026-12-16", "2026-12-17"], random.Random(17), set()
    for seed in range(1000):
        old, given, was, factor, quiet = {}, {"deep": {}, "bulk": {}}, None, {"deep": 1.0, "bulk": 1.0}, set()
        for n in range(1, dice.randrange(3, 9)):
            last, now = days[min(n, 5)], {}
            for src in given:
                factor[src] *= dice.choice((1.0,) * 6 + (0.5,))
                given[src] = {d: given[src].get(d, round(dice.uniform(90, 110), 2)) for d in days if d <= last}
                read = {d: px * factor[src] for d, px in given[src].items()}
                if dice.random() < 0.3:
                    read[dice.choice(list(read))] *= dice.choice((1.3, 1.05, 0.98))
                keep = days[:dice.choice((n + 1,) * 4 + (max(2, n), 2))]
                now[src] = None if dice.random() < 0.15 else series("ZQ1.US", {d: px for d, px in read.items() if d in keep})
            if dice.random() < 0.08:
                quiet.add(dice.choice(days[1:]))
            told = {d for d in quiet if now["bulk"] and d in now["bulk"].raw_closes}
            if told:
                now["bulk"] = pr.Bars([{"symbol": "ZQ1.US", "date": d, "open": now["bulk"].raw_opens[d], "close": c, "adj_close": c,
                                        "volume": 0.0 if d in told else 1000.0} for d, c in now["bulk"].raw_closes.items()])
            r, old = after(old, last, **now)
            out = {f[4:] for f in r["flags"] if f.startswith("out_")}
            if r["state"] == "open":
                assert r["source"] not in out and r["marked_on"] not in told, seed
                splits = sorted(f for f in r["flags"] if f.startswith("split_" + r["source"]))
                if was and was[0] == r["source"] and was[1] == r["marked_on"] and was[4] == splits:
                    assert (r["mark_px"], r["entry_px"]) == was[2:4], seed
                    kinds.add("same")
                if was and was[1] > r["marked_on"]:
                    assert was[0] in out or was[1] in quiet, seed
                    kinds.add("back")
                was = (r["source"], r["marked_on"], r["mark_px"], r["entry_px"], splits)
            else:
                kinds.add(r["state"])
                assert r.get("gross") is None or r["state"] == "closed", seed
    assert kinds >= {"same", "back", "open_unpriced"}


def test_b6_a_later_dividend_does_not_carry_a_pick_past_its_neighbours():
    """ChatGPT's P1-4 on 010bdb32: 100 / 105 as traded all along; a later dividend multiplies the adjusted closes by 0.987654,
    four decimals each. The percentile went from 16.67 to 83.33."""
    seen, old = [], {}
    for factor in (1.0, 0.987654, 0.987654, 0.9123457):
        deep = series("ZQ1.US", {D0: 100.0, D3: 105.0}, factor=factor, digits=4)
        value = deep.open_at(D3) / deep.open_at(D0) - 1.0
        r, old = after(old, LAST, deep=deep)
        near = {"ZQ1.US": value, "ZQ2.US": 0.05 + 1e-7, "ZQ3.US": 0.05 + 2e-7}
        pr.universe_rank([r], {r["formation"]: near})
        assert "price_conflict" not in r["flags"] and near["ZQ1.US"] == value
        seen.append((round(value, 9), r["universe_percentile"], r["universe_excess"]))
    assert len({v for v, _p, _x in seen}) == 3 and [p for _v, p, _x in seen] == [pytest.approx(1 / 6)] * 4 and len({x for _v, _p, x in seen}) == 1


@pytest.mark.parametrize("factor", [1.0, 0.9123457, 0.987654])
def test_b6_the_picks_of_a_week_take_their_places_together(factor):
    """ChatGPT's P1-1 on 22818dcc: three picks at 100 / 105 each and a fourth name at zero. Each pick was set at its first return
    among the others' new ones: 62.5, 87.5 or 37.5, by the rounding of a later dividend alone."""
    deep = lambda f: {s: series(s, {D0: 100.0, D3: 105.0}, factor=f, digits=4) for s in ("ZQ1.US", "ZQ2.US", "ZQ3.US")}  # noqa: E731
    stored_: dict = {}
    for f in (1.0, factor):
        recs = [one(s) for s in ("ZQ1.US", "ZQ2.US", "ZQ3.US")]
        resolve = pr.make_resolver(deep(f), {}, LAST, FORMS, stored_)
        for r in recs:
            resolve(r)
        stored_ = {e["episode_id"]: e for e in pr.episode_rows(recs, "pr-20261222T000000Z-00000000")}
        b = deep(f)["ZQ1.US"]
        out = pr.universe_rank(recs, {recs[0]["formation"]: {**dict.fromkeys(("ZQ1.US", "ZQ2.US", "ZQ3.US"), b.open_at(D3) / b.open_at(D0) - 1.0), "ZQ4.US": 0.0}})
        assert [r["universe_percentile"] for r in recs] == [0.625] * 3 and out["top_quartile"] == 0
        assert out["formations"][0]["median"] == recs[0]["universe_median"] == pytest.approx(0.05) and {r["universe_excess"] for r in recs} == {0.0}


def test_b6_rounding_never_changes_a_weeks_ranks():
    """Random weeks with one to eight picks set closely together: today's reading of each differs from its first by up to 1e-6."""
    dice = random.Random(8)
    for _n in range(300):
        first = {f"ZQ{i}.US": round(0.05 + dice.randrange(6) * 3e-7, 9) for i in range(10)}
        picks = dice.sample(sorted(first), dice.randrange(1, 9))
        seen = []
        for _run in range(3):
            today = {s: v + (dice.uniform(-9e-7, 9e-7) if s in picks else 0.0) for s, v in first.items()}
            recs = [{"state": "closed", "gross": first[s], "symbol": s, "formation": F1, "flags": [], "_reading": today[s], "_rank": first[s]} for s in picks]
            out = pr.universe_rank(recs, {F1: today})
            seen.append(json.dumps([out, sorted((r["symbol"], r["universe_percentile"], r["universe_excess"]) for r in recs)], sort_keys=True))
        assert len(set(seen)) == 1 and out["closed_ranked"] == len(picks)
        assert all(r["universe_percentile"] == pytest.approx(v6_place(first, r["symbol"])) for r in recs)


def v6_place(vals, s):
    return (sum(v < vals[s] for v in vals.values()) + sum(v == vals[s] for v in vals.values()) / 2) / len(vals)


@pytest.mark.parametrize("between", [True, False])
def test_b6_a_corrected_mark_proves_no_split_later(between):
    """ChatGPT's P1-2 on 22818dcc: 100 with a mark of 100; the same mark read as 101; then 105 / 106.05 and an exit at 108. The
    corrected mark took the place of the first and made a split of the third reading: +2.857 %."""
    _r, old = after({}, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}))
    if between:
        r, old = after(old, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 101.0}))
        assert "price_conflict" in r["flags"] and (r["entry_px"], r["marked_on"], r["mark_px"], r["gross"]) == (100.0, D1, 100.0, 0.0)
    for _n in range(2):
        r, old = after(old, LAST, deep=series("ZQ1.US", {D0: 105.0, D1: 106.05, D3: 108.0}))
        assert (r["state"], r["entry_px"], r.get("gross")) == ("exit_unpriced", 100.0, None) and "out_deep" in r["flags"]
    # nor does the mark of a later day, once a recorded price has been changed: that source shows no split any more
    if between:
        _r, old = after({}, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}))
        _r, old = after(old, D2, deep=series("ZQ1.US", {D0: 100.0, D1: 101.0, D2: 102.0}))
        r, old = after(old, LAST, deep=series("ZQ1.US", {D0: 50.0, D1: 50.5, D2: 51.0, D3: 52.0}))
        assert (r["state"], r.get("gross")) == ("exit_unpriced", None) and {"doubt_deep", "out_deep"} <= set(r["flags"])


def test_b6_a_withdrawn_outcome_is_never_replaced():
    """ChatGPT's P1-3 on 22818dcc, five runs: the history's split is shown by 14 December and closes at +5 %; the deep set gives
    100 / 105 of its own; then that day proves to have had no trading, and the deep set reads 109: it closed at +9 % for good."""
    def run(old, last, deep=None, research=None, bulk=None):
        r = one()
        pr.make_resolver({"ZQ1.US": deep} if deep else {}, {"ZQ1.US": research} if research else {}, last, FORMS, old, bulk={"ZQ1.US": bulk} if bulk else None)(r)
        return r, {r["episode_id"]: pr.episode_rows([r], "pr-20261222T000000Z-00000000")[0]}
    split = series("ZQ1.US", {D0: 50.0, D1: 50.0, D3: 52.5})
    _r, old = run({}, D1, research=series("ZQ1.US", {D0: 100.0, D1: 100.0}))
    r, old = run(old, LAST, research=split)
    assert (r["state"], r["source"]) == ("closed", "research") and r["gross"] == pytest.approx(0.05)
    r, old = run(old, LAST, deep=series("ZQ1.US", {D0: 100.0, D3: 105.0}), research=split)
    assert r["gross"] == pytest.approx(0.05) and any(f.startswith("own_deep_100.0_2027-01-04_o_105.0") for f in r["flags"])
    for exit_ in (109.0, 109.0, 105.0):
        r, old = run(old, LAST, deep=series("ZQ1.US", {D0: 100.0, D3: exit_}), research=split, bulk=no_trade(D1))
        assert (r["state"], r["entry_px"], r.get("gross"), r.get("net")) == ("exit_unpriced", 100.0, None, None)
        assert {"outcome_withdrawn", "price_conflict", "out_research"} <= set(r["flags"])


def test_b6_the_old_prices_again_do_not_heal_a_source():
    """Unclear once (105 for 100), then the recorded prices again: no result from it; another source still may give one."""
    good, bad = {D0: 100.0, D1: 100.0, D3: 104.0}, {D0: 105.0, D1: 100.0}
    _r, old = after({}, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}))
    _r, old = after(old, D1, deep=series("ZQ1.US", bad))
    r, old = after(old, LAST, deep=series("ZQ1.US", good))
    assert (r["state"], r.get("gross")) == ("exit_unpriced", None) and "out_deep" in r["flags"]
    r, old = after(old, LAST, deep=series("ZQ1.US", good), bulk=series("ZQ1.US", {D0: 100.0, D3: 104.0}))
    assert (r["state"], r["source"]) == ("closed", "bulk") and r["gross"] == pytest.approx(0.04) and ranked(r, 0.04) == 0


def test_b6_an_unpriced_holding_shows_the_entry_that_its_record_has():
    """ChatGPT's P2 on 010bdb32: the split is undone after the holding had become exit_unpriced: private 100, public 50."""
    _r, old = after({}, D1, deep=series("ZQ1.US", {D0: 100.0, D1: 100.0}))
    r, old = after(old, LAST, deep=series("ZQ1.US", {D0: 50.0, D1: 50.0}))
    assert (r["state"], r["entry_px"]) == ("exit_unpriced", 50.0)
    for deep in (series("ZQ1.US", {D0: 50.0, D1: 50.0}), None):
        r, old = after(old, LAST, deep=deep, bulk=no_trade(D1))
        assert (r["state"], r["entry_px"]) == ("exit_unpriced", 100.0) and "price_conflict" in r["flags"]
        assert not any(f.startswith("own_") for f in r["flags"]) and pr.own_of(r, r["flags"])["deep"][0] == 100.0


@pytest.mark.parametrize("was,now,priced", [(16.25, 16.90, False), (10.75, 10.32, False), (100.0, 104.0, False), (100.0, 96.0, False),
                                            (16.25, 16.89, True), (100.0, 103.99, True)])
def test_b6_four_per_cent_itself_is_on_the_doubtful_side(was, now, priced):
    """ChatGPT's P1-3 on ac38762e: 16.25 -> 16.90 and 10.75 -> 10.32 are 4 % exactly, and binary division put them under it."""
    _r, old = after({}, D1, deep=series("ZQ1.US", {D0: was, D1: was}))
    r, _old = after(old, LAST, deep=pr.Bars([{"date": d, "open": o, "close": was, "adj_close": was, "volume": 9.0}
                                             for d, o in ((D0, now), (D1, was), (D3, was * 1.05))]))
    assert r["state"] == ("closed" if priced else "exit_unpriced") and r["entry_px"] == was
    assert r.get("gross") == (pytest.approx(0.05) if priced else None)


def test_b6_the_same_halt_again_is_nothing_new(store):
    """ChatGPT's P2 on ac38762e: the deep set lost the name, and the daily tables hold nothing of it but the exit's halt."""
    store.now, store.sessions, store.events = dt.datetime(2026, 12, 22, 7, 37, tzinfo=UTC), [], []
    store.deep = [r for r in deep_flat(100.0) if r["date"] <= "2026-12-18"]
    counts = []
    assert store.go() == 0
    store.now, store.deep = NOW, [r for r in deep_flat(100.0) if r["symbol"] != "ZQ1.US"]
    store.sessions = sorted(DONE)
    store.daily = day_rows("ZQ1.US", {D3: 100.0}) + [r for s in ("SPY.US", "RSP.US") for r in day_rows(s, {d: 100.0 for d in sorted(DONE)})]
    quiet(store, "ZQ1.US", D3)
    for _n in range(3):
        assert store.go() == 0
        counts.append(len(store.tables[pr.TABLE_RUNS]))
        ep = newest(store)
        assert ep["state"] == "exit_unpriced" and "exit_halt" in ep["flags"].split(",") and "stored_conflict" not in ep["flags"].split(",")
    assert counts == [2, 2, 2]


def history(seed, seen):
    """Seven runs on random prices: sources come and go, are corrected, split or halted; the last run repeats the one before.
    Each closed holding is ranked beside peers that never change, set closely around its first return."""
    dice = random.Random(seed)
    days, labels, weeks = sorted(DONE), ("2026-11-20", "2026-12-04", "2026-12-18", "2026-12-24"), FORMS[:14]
    first = {d: (round(100 + dice.gauss(0, 3), 2), round(100 + dice.gauss(0, 3), 2)) for d in days}
    src = {n: {d: first[d] for d in days if dice.random() > 0.05} for n in pr.SOURCES}
    halts, have, stored_, decided, peers, ranks, paid = {n: set() for n in src}, {}, {}, [], {}, {}, {}
    lasts = sorted(dice.sample(days, 5))
    for k, last in enumerate(lasts + lasts[-1:] * 2):
        if k < 6:
            for n, px in src.items():
                x, day = dice.random(), dice.choice([*days, *["2026-12-21", "2027-01-04"] * 12])     # the two exits more often
                if x < 0.15 and day in px:
                    f = dice.choice([1.0000002, 1.0000005, 1.00001, 1.003, 1.02, 1.2, 0.25])
                    px[day] = tuple(v * f for v in px[day])
                elif x < 0.20:
                    f = dice.choice([0.25, 0.5, 1.1])
                    px.update({d: tuple(v * f for v in both) for d, both in px.items()})
                elif x < 0.28:
                    halts[n].add(day)
            have = {n: dice.random() > 0.35 for n in src}
            paid = {n: dice.choice([1.0, paid[n] if k else 1.0, 0.987654, 0.9123457]) for n in src}      # later dividends
        b = {n: {"ZQ1.US": pr.Bars([{"date": d, "open": o, "close": c, "adj_close": round(c * paid[n], 4), "volume": 0.0 if d in halts[n] else 9.0}
                                    for d, (o, c) in src[n].items() if d <= last])} if have[n] else {} for n in src}
        rows = [{"formation": f, "entry": e, "status": "final", "origin": "replay", "names": [("ZQ1.US", "GM")] if f in labels else [],
                 "new": 0, "reselected": 0, "blocked": 0, "flags": []} for f, e in weeks if f < last]
        recs = pr.ledger(rows, weeks, pr.make_resolver(b["deep"], b["research"], last, weeks, stored_, bulk=b["bulk"]), decided, stored_)
        for r in recs:                                                       # the pool reads the first source with both prices today
            if r["state"] == "closed":
                name, got, _f = pr.choose([(n, b[n].get("ZQ1.US")) for n in pr.SOURCES], r["entry"], r["exit"], last)
                near = peers.setdefault(r["episode_id"], {f"ZQ{i}.US": r["gross"] + v for i, v in ((2, -1e-7), (3, 1e-7), (4, 3e-7), (5, -3e-7))})
                pr.universe_rank([r], {r["formation"]: {"ZQ1.US": (got or {}).get("gross"), **near}})
                ranks.setdefault(r["episode_id"], []).append((name, r.get("universe_percentile")))
        now = {e["episode_id"]: e for e in pr.episode_rows(recs, "pr-20261222T000000Z-00000000")}
        yield stored_, now, rows, decided, k == 6, ranks
        seen.update(e["state"] for e in now.values())
        stored_, decided = now, [x["formation"] for x in rows]


def test_b6_random_histories_never_break_what_was_recorded():
    seen = set()
    for seed in range(300):
        for was, now, rows, decided, repeat, ranks in history(seed, seen):
            for given in ranks.values():                                             # one source, the same peers: one percentile, or none
                for n in pr.SOURCES:
                    assert len({pct for name, pct in given if name == n and pct is not None}) <= 1, seed
                seen.update(f"{len({n for n, pct in given if pct is not None})} sources ranked it" for _ in (0,))
            assert set(was) <= set(now), seed                                        # no episode leaves the ledger
            assert not [e for e in now.values() if e["formation"] in decided and e["episode_id"] not in was], seed      # none is made later
            assert all(len(x["names"]) == x["new"] + x["reselected"] + x["blocked"] for x in rows), seed
            for e in now.values():                                                   # what is shown is what is kept
                if e["state"].endswith("_unpriced") and e["entry_px"] is not None:
                    assert pr.own_of(e, pr._flags(e["flags"]))[e["source"]][0] == e["entry_px"], seed
            for i, o in was.items():
                n, before, after_ = now[i], pr._flags(o["flags"]), pr._flags(now[i]["flags"])
                assert "price_conflict" not in before or "price_conflict" in after_, seed      # a conflict never heals
                assert not {"outcome_withdrawn"} & set(before) or (n["state"] != "closed" and "outcome_withdrawn" in after_), seed
                if o["state"] == "closed":                                           # an outcome stands or is withdrawn whole, for good
                    assert n["state"] in ("exit_unpriced", "contradicted", "withdrawn") or \
                        [n[f] for f in ("state", "source", "entry_px", "exit_px", "gross", "net")] == \
                        [o[f] for f in ("state", "source", "entry_px", "exit_px", "gross", "net")], seed
                assert o["state"] not in ("withdrawn", "contradicted") or n["state"] == o["state"], seed
                assert {f.split("_")[1] for f in before if f.startswith("own_")} <= \
                    {f.split("_")[1] for f in after_ if f.startswith("own_")} | {n["source"]}, seed       # nor a source's own record
            if repeat:                                                               # the same evidence: nothing new to record
                plain = lambda es: sorted(pr._canon_episode(e, content=True) for e in es.values())  # noqa: E731
                assert plain(was) == plain(now), seed
    assert {"open", "closed", "open_unpriced", "exit_unpriced", "unfilled", "contradicted", "withdrawn", "no_bars",
            "2 sources ranked it"} <= seen


def test_b6_random_corrections_beside_a_plain_record_of_them():
    """The same question put another way: three sources are cut short, rescaled, corrected and halted at random; beside the
    ledger runs a plain list of the prices that each source gave at its last recorded end. An entry and an end that no longer
    move by one factor are a conflict, and there is one closed outcome in a holding's life: it stands, or it is withdrawn."""
    days = [d for d in sorted(DONE) if d >= D0]
    kinds = set()
    for seed in range(1500):
        dice, old, prior, gone = random.Random(seed), {}, None, False
        base = {d: round(100 + dice.gauss(0, 3), 2) for d in days}
        src = {n: {d: base[d] for d in days if dice.random() > 0.03} for n in pr.SOURCES}
        halts, plain = {n: set() for n in src}, {n: None for n in src}
        for last in sorted(dice.sample(days, 4)) + [LAST] * 3:
            now = {}
            for n, px in src.items():
                x, day = dice.random(), dice.choice(days + [D0, D3] * 4)
                if x < 0.10 and day in px:
                    px[day] *= dice.choice([1.0000002, 1.0005, 1.02, 1.05, 0.5])
                elif x < 0.22:
                    f = dice.choice([0.5, 0.25, 1.1, 0.998, 2.0])
                    px.update({d: c * f for d, c in px.items()})
                elif x < 0.27:
                    halts[n].add(day)
                cut = min(last, dice.choice(days)) if dice.random() < 0.2 else last
                if dice.random() > 0.25:
                    now[n] = pr.Bars([{"date": d, "open": c, "close": c, "adj_close": c, "volume": 0.0 if d in halts[n] else 9.0}
                                      for d, c in px.items() if d <= cut])
            r = one()
            pr.make_resolver(*({"ZQ1.US": now[n]} if n in now else {} for n in pr.SOURCES[:2]), last, FORMS, old,
                             bulk={"ZQ1.US": now["bulk"]} if "bulk" in now else None)(r)
            old = {r["episode_id"]: pr.episode_rows([r], "pr-20261222T000000Z-00000000")[0]}
            quiet_days = {f.split("_")[-1] for f in r["flags"] if f.startswith("halt_day_stock_")}
            for n, b in now.items():
                if r["state"] not in pr.HOLDING or D0 not in b.raw_opens:
                    continue
                if plain[n] and plain[n][1] not in quiet_days and plain[n][1] in b.raw_closes:
                    e, end, end_px = plain[n]
                    if abs((b.raw_opens[D0] / e) / (b.raw_closes[end] / end_px) - 1.0) > 1e-5:
                        assert "price_conflict" in r["flags"], (seed, n)
                        kinds.add("conflict")
                usable = [d for d in b.raw_closes if D0 <= d <= min(last, D3) and d not in quiet_days]
                if usable and (last < D3 or max(usable) == D3) and (plain[n] is None or max(usable) > plain[n][1]):
                    plain[n] = (b.raw_opens[D0], max(usable), b.raw_closes[max(usable)])
            assert not gone or r["state"] in ("exit_unpriced", "contradicted"), seed
            if prior and prior["state"] == "closed":
                gone = r["state"] != "closed"
                assert gone or r["gross"] == prior["gross"], seed
                kinds.update({"outcome_withdrawn", "exit_halt"} & set(r["flags"]) if gone else ())
            prior = dict(r)
    assert kinds == {"conflict", "outcome_withdrawn", "exit_halt"}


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
    q = bb.sql_rows("p", "d", rb.TABLE_BARS, "2026-12-01", ["eod-1"])
    assert "WHERE session = DATE '2026-12-01' AND fetch_id IN ('eod-1')" in q and "adj_close" in q
    for bad in ((rb.TABLE_BODIES, "2026-12-01", ["a"]), (rb.TABLE_BARS, "2026-12-01", ["a' --"]), (rb.TABLE_BARS, "x", ["a"])):
        with pytest.raises(bb.Stop):
            bb.sql_rows("p", "d", *bad)


def test_b7_every_question_of_a_run_is_about_one_moment():
    """ChatGPT's P2 on 10d05982: rows corrected between the check of their digest and their use changed a return."""
    at = "2026-12-22T06:31:15.493768Z"
    said = f" FOR SYSTEM_TIME AS OF TIMESTAMP '{at}'"
    for q, n in ((bb.sql_manifests("p", "d"), 1), (bb.sql_commits("p", "d"), 1), (bb.sql_stored("p", "d"), 3),
                 (bb.sql_rows("p", "d", rb.TABLE_BARS, "2026-12-01", ["a"]), 1), (bb.sql_bars("p", "d", ["ZQ1.US"], ["2026-12-01"]), 2),
                 (bb.sql_events("p", "d", ["ZQ1.US"], ["2026-12-01"]), 2),
                 (bb.sql_pool("p", "d", ["ZQ1.US"], [("2026-12-04", "2026-12-07", "2027-01-04")]), 3)):
        b = bb.bound(q, at)
        assert b.count(said) == n == len(re.findall(r"`p\.d\.\w+`", q)) and b.replace(said, "") == q
        assert not re.search(r"` FOR SYSTEM_TIME[^']*'[^']*' [a-z] ", b)       # an alias comes before the moment
    for bad in ("", "2026-12-22", at + "' --"):
        with pytest.raises(bb.Stop):
            bb.bound(bb.sql_commits("p", "d"), bad)
    with pytest.raises(bb.Stop):
        bb.bound("SELECT 1", at)


def test_b7_the_pools_halted_entry_is_told_apart_from_its_halted_exit(store):
    """1.4.1: read_weeks() hands scripts/selection_arms.py the names that were never bought, apart from those without an exit."""
    quiet(store, "ZQ2.US", D0)
    quiet(store, "ZQ3.US", D3)
    got = pr.read_weeks(pr.Tables(None, "p", "d", "US"), NOW, "2026-10-30", "2026-12-24", True)
    assert got["unfilled"] == {"2026-12-04": ["ZQ2.US"]} and got["benchmark"]("2026-12-07", "2027-02-01") is None
    assert got["returns"]["2026-12-04"]["ZQ2.US"] is None and got["returns"]["2026-12-04"]["ZQ3.US"] is None
    assert store.go() == 0 and got["returns"]["2026-12-04"]["ZQ1.US"] == pytest.approx(store.tables[pr.TABLE_EPISODES][0]["gross"])
    q = pr.sql_universe("p", "d", [("2026-12-04", GM, "2026-12-05T05:30:00Z", D0, D3)])
    assert "px.date = u.entry) AS unfilled" in q and "IFNULL(unfilled, FALSE) AS unfilled" in q


def test_b7_the_digest_of_the_query_is_the_collectors_own():
    """rows_digest() joins a row's fields with 0x1f and the sorted rows with 0x1e. The query's text was run on BigQuery on
    22 Dec 2026: over 1,659 stored rows of one session, and over a dividend and a split with their empty fields. Both gave
    Python's digest of the same rows. FORMAT('%t', NULL) is the word NULL there, so each field is asked first."""
    q = bb.sql_stored("p", "d")
    for t in (rb.TABLE_BARS, rb.TABLE_EVENTS):
        line = bb._line(t)
        assert line in q and re.findall(r"IF\((\w+) IS NULL, '~', ", line) == [f["name"] for f in rb.TABLES[t][0]]
        assert line.count("|| '\\x1f' ||") == len(rb.TABLES[t][0]) - 1 and line.count("'~'") == len(rb.TABLES[t][0])
        for f in rb.TABLES[t][0]:
            assert (f"FORMAT('%t', {f['name']})" in line) is (f["type"] == "FLOAT")
    assert q.count("STRING_AGG(line, '\\x1e' ORDER BY line)") == 2
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("bulk_bars", "%s", "daily bulk bars")' % bb.__version__ in pins
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_bulk_bars.py \\") == 1
