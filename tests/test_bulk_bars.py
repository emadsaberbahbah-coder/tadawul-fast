"""bulk_bars 1.0.0 and paper_recommendations 1.4.0 - the daily bulk tables as a price source. Invented symbols (ZQ...).

B1 a session counts only with one manifest and a commit row that names it, written by the caller's clock
B2 the factor of an ex-date is the provider's own (dividend over the close before; split old / new); what cannot be told
   with certainty ends the chain
B3 no price joins two days across a session that is not committed
B4 the pool's return is the same figure as the episode's, and a day without volume vetoes
B5 paper recommendations: the daily tables only where the others fall short, their halts always; ranks use them too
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


# B1
def test_b1_a_session_counts_only_when_it_is_committed():
    at = lambda h: (NOW + dt.timedelta(hours=h)).isoformat()  # noqa: E731
    rows = [{"session": "2026-12-01", "manifest_sha256": "a", "committed_sha256": "a", "committed_at": at(-9)},
            {"session": "2026-12-02", "manifest_sha256": "b", "committed_sha256": None, "committed_at": None},
            {"session": "2026-12-03", "manifest_sha256": "c", "committed_sha256": "c", "committed_at": at(1)},
            {"session": "2026-12-04", "manifest_sha256": "d", "committed_sha256": "d", "committed_at": str(NOW.timestamp())}]
    assert bb.committed(rows, NOW) == {"2026-12-01", "2026-12-04"}
    with pytest.raises(bb.Stop):
        bb.committed(rows + [dict(rows[0], committed_sha256="z")], NOW)
    with pytest.raises(bb.Stop):
        bb.committed(rows + [dict(rows[0], manifest_sha256="z", committed_sha256="z")], NOW)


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
def test_b2_what_cannot_be_told_ends_the_chain(events, before, has_bar):
    assert bb.event_factor(events, before, has_bar) is None
    closes = {d: 100.0 for d in NYSE if d <= "2027-01-05" and (before is not None or d >= "2026-12-10") and (has_bar or d != "2026-12-10")}
    rows = bb.adjusted(day_rows("ZQ1.US", closes), events, DONE, NYSE)
    assert rows and min(r["date"] for r in rows) >= "2026-12-10"


# B3
def test_b3_no_price_crosses_a_missing_session():
    closes = {d: 100.0 for d in sorted(DONE)}
    rows = bb.adjusted(day_rows("ZQ1.US", closes), [], DONE, NYSE)
    assert [r["date"] for r in rows] == sorted(DONE, reverse=True)
    hole = DONE - {"2026-12-15"}
    rows = bb.adjusted(day_rows("ZQ1.US", closes), [], hole, NYSE)
    assert min(r["date"] for r in rows) == "2026-12-16"
    late = {d for d in DONE if d <= "2026-12-31"}                    # the newest sessions are not loaded yet
    assert max(r["date"] for r in bb.adjusted(day_rows("ZQ1.US", closes), [], late, NYSE)) == "2026-12-31"
    assert bb.whole(NYSE, DONE, "2026-12-14", "2027-01-04") and not bb.whole(NYSE, hole, "2026-12-14", "2027-01-04")
    assert not bb.whole(NYSE, DONE, "2026-11-30", "2027-01-04") and not bb.whole(NYSE, DONE, "2026-12-14", "2027-01-08")
    assert not bb.whole(NYSE, DONE, "2026-12-13", "2027-01-04")      # a Sunday is no session
    with pytest.raises(bb.Stop):
        bb.adjusted(day_rows("ZQ1.US", {"2026-12-14": 1.0}) * 2, [], DONE, NYSE)


def test_b3_a_total_return_through_a_split_and_a_dividend():
    """100 -> 4-for-1 split -> 26 -> pays 1.30 -> 25: 100 of value becomes 4 x 25 with each dividend reinvested."""
    closes = {d: 100.0 for d in NYSE if d < "2026-12-10"}
    closes.update({d: 26.0 for d in NYSE if "2026-12-10" <= d < "2026-12-17"})
    closes.update({d: 25.0 for d in NYSE if "2026-12-17" <= d <= "2027-01-05"})
    rows = bb.adjusted(day_rows("ZQ1.US", closes), [split("ZQ1.US", "2026-12-10", 4, 1), div("ZQ1.US", "2026-12-17", 1.30)], DONE, NYSE)
    adj = {r["date"]: r["adj_close"] for r in rows}
    assert adj["2027-01-05"] / adj["2026-12-02"] == pytest.approx(4 * 25 / 100 / (1 - 1.30 / 26))
    b = pr.Bars(rows)
    assert b.open_at("2026-12-02") == pytest.approx(100 * 0.25 * 0.95) and b.status("2026-12-02") == "price"
    assert pr.Bars(bb.adjusted(day_rows("ZQ1.US", closes, volume=0.0), [], DONE, NYSE)).status("2026-12-02") == "halt"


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
    return {"formation": formation, "symbol": symbol, "events": json.dumps(out or None),
            **{k + n: x.get(k) for n, x in (("0", x0), ("1", x1)) for k in ("open", "close", "volume")}}


def test_b4_the_pool_and_the_episode_give_the_same_figure():
    closes = {d: 50.0 + i for i, d in enumerate(sorted(DONE))}
    opens = {d: c - 0.7 for d, c in closes.items()}
    rows = day_rows("ZQ1.US", closes, opens)
    events = [div("ZQ1.US", "2026-12-17", 0.41), split("ZQ1.US", "2026-12-22", 3, 2), div("ZQ1.US", "2026-12-30", 0.33)]
    b = pr.Bars(bb.adjusted(rows, events, DONE, NYSE))
    row = pool_row(F1, "ZQ1.US", "2026-12-07", "2027-01-04", rows, events)
    ret, halted = bb.pool_return(row)
    assert not halted and ret == pytest.approx(b.open_at("2027-01-04") / b.open_at("2026-12-07") - 1.0, abs=1e-12)
    assert bb.pool_return(dict(row, volume1=0)) == (None, True) and bb.pool_return(dict(row, open0=None)) == (None, False)
    bad = json.loads(row["events"]) + [{"session": "2026-12-22", "kind": "dividend", "value": 1, "before": 60.0, "has_bar": True}]
    assert bb.pool_return(dict(row, events=json.dumps(bad))) == (None, False)
    # BigQuery answered 'null' for a name without an event (tried on 22 Dec 2026): the same as an empty list
    for none in ("[]", "null", None):
        assert bb.pool_return(dict(row, events=none))[0] == pytest.approx(opens["2027-01-04"] / opens["2026-12-07"] - 1.0)


# B5: formation 4 Dec, entry 7 Dec, exit 4 Jan
F1 = "2026-12-04"


class Daily(Store):
    daily, events, sessions = [], [], sorted(DONE)

    def query(self, session, project, location, sql, label=None, **kw):
        if "research_bulk_" not in sql:
            return super().query(session, project, location, sql, label=label, **kw)
        self.asked.append(sql)
        if "AS committed_sha256" in sql:
            return [{"session": d, "manifest_sha256": d, "committed_sha256": d, "committed_at": "2027-01-06T01:00:00Z"} for d in self.sessions]
        if sql.startswith("WITH w AS"):
            f, run, e, x = re.search(r"DATE '([\d-]+)' AS formation, '([^']+)' AS run, DATE '([\d-]+)' AS entry, DATE '([\d-]+)'", sql).groups()
            table = re.search(r"\.(paper_rec_\w*universe)`", sql).group(1)
            return [pool_row(f, r["symbol"], e, x, self.daily, self.events) for r in self.tables[table] if r["run"] == run and r["formation"] == f]
        return [r for r in (self.events if "research_bulk_events" in sql else self.daily) if f"'{r['symbol']}'" in sql]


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
    assert ep["state"] == "exit_unpriced" and ep.get("gross") is None and not any(q.startswith("WITH w AS") for q in store.asked)


def test_b5_the_daily_tables_come_last_and_their_halt_counts(store):
    # the deep set holds both days: its figure stands, whatever the daily tables say
    full = [d for d in CAL.sessions("2026-10-30", "2027-01-05")]
    store.deep = [r for s in ("ZQ1.US", "SPY.US", "RSP.US") for r in bars(s, lambda i, d: 100.0 if d < "2027-01-04" else 120.0, days=full)]
    store.returns = {"ZQ1.US": 0.2, "ZQ2.US": "", "ZQ3.US": ""}
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    assert ep["source"] == "deep" and ep["gross"] == pytest.approx(0.20) and ep["universe_status"] == "ranked"
    assert not {"source_conflict", "stored_conflict"} & set((ep["flags"] or "").split(","))
    # a day without volume in the daily tables is a halt there too: the exit has no price, in the episode and in the pool
    for t in store.tables.values():
        t.clear()
    for r in store.daily:
        if r["symbol"] == "ZQ1.US" and r["session"] == "2027-01-04":
            r["volume"] = 0.0
    assert store.go() == 0
    ep = store.tables[pr.TABLE_EPISODES][0]
    assert ep["state"] == "exit_unpriced" and "exit_halt" in ep["flags"].split(",")
    assert json.loads(store.out.read_text())["universe"]["formations"][0]["priced"] == 2


def test_b5_the_rehearsal_covers_the_daily_tables(store, capsys):
    assert store.go("--rehearse") == 0 and "REHEARSAL PASSED" in capsys.readouterr().out
    pools = [q for q in store.asked if q.startswith("WITH w AS")]
    assert len(pools) == 1 and pr.REHEARSAL[2] in pools[0]            # asked once: pass 2 has pass 1's answer


def test_b5_nothing_is_asked_before_the_tables_exist(store, monkeypatch):
    monkeypatch.setattr(cs, "table_present", lambda s, p, d, t: bool(store.tables.get(t)))
    assert store.go() == 0 and not any("research_bulk_" in q for q in store.asked)
    assert json.loads(store.out.read_text())["daily_sessions"] == {"committed": 0, "last": None}


# B6
def test_b6_queries_pins_and_lane():
    for bad in ([], ["2026-13"], ["2026-12-01' OR TRUE --"]):
        with pytest.raises(bb.Stop):
            bb.sql_bars("p", "d", ["ZQ1.US"], bad)
    for bad in ([], ["ZQ1"], ["ZQ1.US' OR TRUE --"]):
        with pytest.raises(bb.Stop):
            bb.sql_events("p", "d", bad, ["2026-12-01"])
    with pytest.raises(bb.Stop):
        bb.sql_pool("p", "d", "t`", [("2026-12-04", "pr-20261222T000000Z-00000000", "2026-12-07", "2027-01-04")])
    with pytest.raises(bb.Stop):
        bb.sql_pool("p", "d", "t", [("2026-12-04", "x' --", "2026-12-07", "2027-01-04")])
    import research_daily_bulk as rb
    assert bb.FIRST_SESSION == rb.FIRST_SESSION and set(bb.TABLES) == {rb.TABLE_BARS, rb.TABLE_EVENTS, rb.TABLE_MANIFEST, rb.TABLE_COMMITS}
    names = {f["name"] for t in bb.TABLES for f in rb.TABLES[t][0]}
    for col in ("eod_fetch_id", "splits_fetch_id", "dividends_fetch_id", "unadjusted_value", "split_new", "committed_at", "manifest_sha256"):
        assert col in names
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("bulk_bars", "%s", "daily bulk bars")' % bb.__version__ in pins
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_bulk_bars.py \\") == 1
