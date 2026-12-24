"""scripts/paper_ledger.py 1.0.0: what became of every sealed decision. Invented symbols (KD...).

  L1 the names of a receipt, bought or passed over, one convention for all; the entry of a name without a ticket
  L2 the hypothetical ticket: the live first stop, whole shares, a tenth of the equity with the commission
  L3 the outcome after 1, 5, 20 and 60 sessions beside SPY, by the rule, and nothing that has not happened yet
  L4 what cannot be measured says why
  L5 a second run appends nothing; a later one adds; a figure that changed is one restatement and the first row stays
  L6 rehearsals and decisions of record are never in one portfolio
  L7 prices that are only late are waited for
  L9 the review of c138a6f8: events on a day without trading, own equity, what the ledger is bound to, the whole read-back
  L8 main(): off writes nothing, on appends once and reads back; the log names no symbol and no amount
"""
import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import pytest

from scripts import decision_receipt as dr
from scripts import paper_portfolio as pf
from scripts import paper_ledger as L
from scripts import paper_portfolio as P
from tests.test_paper_portfolio import DAYS, E, NONE, flat, market, name

ROOT = Path(__file__).resolve().parents[1]
X = dict(P.RULES, share_of_volume=1.0)


@pytest.fixture(autouse=True)
def _live(monkeypatch):
    for n in list(__import__("os").environ):
        if n.startswith("TFB_"):
            monkeypatch.delenv(n)


def receipt(day=E, primary=(), rebound=(), kind="economic", cls="of record", prices=None):
    def d(sym, dec="BUY", **kw):
        row = {"Entry": 100.0, "Qty": 20, "Zone High": 101.0, "Stop": 92.0, "Rank": 1, "Ccy": "USD"} if dec == "BUY" else {"Ccy": "USD"}
        return {"symbol": sym, "decision": dec, "waits_for": "" if dec == "BUY" else "the risk limit", "original": dict(row, **kw)}
    return {"kind": kind, "class": cls, "session": day.isoformat(), "built_at": day.isoformat() + "T13:00:00+00:00", "evidence": {"publication": {"cut": {"sizing": {"names": {k: {"price": v} for k, v in (prices or {}).items()}}}}},
            "sources": {source: {"day": "technical" if kind != "economic" else "BUY" if any(x[1] == "BUY" for x in found) else "NO BUY",
                                 "decisions": [d(*x[:2], **(x[2] if len(x) > 2 else {})) for x in found]} for source, found in (("primary", primary), ("rebound_list", rebound))}}


def names(*syms, **more):
    return dict({s: name(flat()) for s in (*syms, L.SPY)}, **more)


def rows(got, kind="name", sym=None, event=None):
    return [r for r in got["rows"] if r["row_kind"] == kind and sym in (None, r["symbol"]) and event in (None, r["event"])]


def body(r):
    return json.loads(r["body"])


# ---------------------------------------------------------------- L1, L2
def test_l1_every_name_of_the_receipt():
    r = receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], rebound=[("KD1.US", "BUY")], prices={"KD2.US": 50.0})
    got = L.names_of(r)
    assert [(n["source"], n["symbol"], n["decision"], n["reason"], n["entry"], n["price"]) for n in got] == [
        ("primary", "KD1.US", "BUY", "", 100.0, None), ("primary", "KD2.US", "NO BUY", "the risk limit", None, 50.0), ("rebound_list", "KD1.US", "BUY", "", 100.0, None)]
    half = dict(r, kind="technical", sources=dict(r["sources"], primary=dict(r["sources"]["primary"], day="technical")))
    assert [(n["source"], n["symbol"]) for n in L.names_of(half)] == [("rebound_list", "KD1.US")]        # one source failed, the other's day stands
    assert L.names_of(receipt(primary=[("KD1.US", "BUY")], kind="technical")) == []


def test_l1_receipts_as_they_are_built_sealed_and_put_together():
    """The list recovers after the primary list was sealed and withdrew its purchase: each source is followed by its own receipt."""
    from tests import test_decision_receipt as T
    two, day = [T.row(), T.GONE[1]], "2027-01-04"
    no_list = {"sources": {"primary": dict(T.WHOLE), "rebound_list": {"mode": "on", "whole": False}}}
    second = T.row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)
    s = T.Store()
    dr.record(s, T.receipt(T.run(two, pub=T.publication(two, cut=no_list))), "1")
    dr.record(s, T.gone(cut=no_list), "2")
    first = L.receipts_of({day: s.data})[0]
    assert [(o["source"], o["symbol"], bool(o["withdrawn"])) for o in pf.orders_of(first[0], first[0]["withdrawn"], True)] == [("primary", "QQA.US", True)]
    dr.record(s, T.receipt(T.run([*two, second])), "3")
    (got,), conflict = L.receipts_of({day: s.data})
    assert conflict == [] and got["kind"] == "economic" and [(o["source"], o["symbol"], bool(o["withdrawn"]), o["qty"], o["fault"]) for o in pf.orders_of(got, got["withdrawn"], True)] == [
        ("primary", "QQA.US", True, 20, ""), ("rebound_list", "QQR.US", False, 20, "")]
    assert [(n["source"], n["symbol"], n["decision"], n["price"]) for n in L.names_of(got)] == [("primary", "QQA.US", "BUY", 50.0), ("primary", "QQP.US", "NO BUY", 50.0), ("rebound_list", "QQR.US", "BUY", 50.0)]


def test_l2_one_convention_for_a_pick_and_for_a_name_passed_over():
    n = {"session": E.isoformat(), "source": "primary", "symbol": "KD1.US", "decision": "BUY", "class": "of record", "reason": "", "usd": True, "issued": True}
    m = market(names("KD1.US"))
    pick = L.ticket(dict(n, entry=100.0, price=None), m, 20000.0, X)
    other = L.ticket(dict(n, entry=None, price=100.0, decision="NO BUY"), m, 20000.0, X)
    assert pick == other and pick["limit"] == 101.0 and pick["qty"] == 19                                     # 19 x 101 + 2.29 <= 2,000 < 20 x 101
    assert pick["stop"] == pytest.approx(92.0)                                                               # the band's floor of 8 % for a quiet share
    assert L.ticket(dict(n, entry=100.0, price=None), m, 2 * 1010.0 + 22.9, X)["qty"] == 2 and L.ticket(dict(n, entry=100.0, price=None), m, 2 * 1010.0 + 22.8, X)["qty"] == 1
    paid = {"dividends": {E: [(Decimal("2.00"), "ordinary")]}, "splits": {}}
    m = market(names(**{"KD1.US": name(flat(), events=paid)}))
    assert L.ticket(dict(n, entry=None, price=100.0), m, 20000.0, X)["limit"] == pytest.approx(98 * 1.01)
    assert L.ticket(dict(n, entry=100.0, price=100.0), m, 20000.0, X)["limit"] == 101.0                       # a pick's own entry has it already


def test_l2_nothing_of_the_session_or_later_moves_the_ticket():
    n = {"session": E.isoformat(), "source": "primary", "symbol": "KD1.US", "usd": True, "issued": True, "entry": 100.0, "price": None}
    wild = flat(d25=(60, 200, 50, 180), d26=(10, 11, 9, 10))
    assert L.ticket(n, market(names(**{"KD1.US": name(wild)})), 20000.0, X) == L.ticket(n, market(names("KD1.US")), 20000.0, X)


# ---------------------------------------------------------------- L3
def test_l3_the_horizons_and_spy():
    up = {"d%d" % k: (100 + (k - 25), 100.4 + (k - 25), 99.6 + (k - 25), 100 + (k - 25)) for k in range(26, 60)}
    m = market(dict(names(), **{"KD1.US": name(flat(**up)), "KD2.US": name(flat())}))
    r = receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], prices={"KD2.US": 100.0})
    got = L.compute([r], m, 20000.0, DAYS[50])
    after = {x["event"]: body(x) for x in rows(got, sym="KD1.US")}
    assert set(after) == {"filled", "after_1", "after_5", "after_20", "by_the_rule"} or set(after) == {"filled", "after_1", "after_5", "after_20"}      # 60: not yet
    n, fee = after["filled"]["shares"], float(P.fee_of(after["filled"]["shares"], P.RULES))
    assert after["after_5"]["net"] == pytest.approx((n * 105 - fee) / (n * 100 + fee) - 1) and after["after_5"]["spy"] == pytest.approx(0.0)
    assert rows(got, sym="KD1.US", event="after_5")[0]["session"] == DAYS[30].isoformat()
    other = {x["event"]: body(x) for x in rows(got, sym="KD2.US")}
    assert other["filled"]["decision"] == "NO BUY" and other["filled"]["reason"] == "the risk limit" and other["after_20"]["net"] < 0
    assert [x["symbol"] for x in rows(got, "portfolio")] and all(x["symbol"] in ("KD1.US", None) for x in rows(got, "portfolio"))       # a name passed over is in no portfolio
    assert {x["event"] for x in rows(L.compute([r], m, 20000.0, E), sym="KD1.US")} == {"filled"}


def test_l3_a_stop_ends_the_rule_and_not_the_horizon():
    fall = {"d%d" % k: (80, 81, 79, 80) for k in range(27, 60)}
    got = L.compute([receipt(primary=[("KD1.US", "BUY")])], market(names(**{"KD1.US": name(flat(**fall))})), 20000.0, DAYS[40])
    rule = body(rows(got, event="by_the_rule")[0])
    n, fee = body(rows(got, event="filled")[0])["shares"], float(P.fee_of(body(rows(got, event="filled")[0])["shares"], P.RULES))
    assert rule["how"] == "stopped" and rule["sessions"] == 2 and rule["net"] == pytest.approx((n * 80 * 0.998 - fee) / (n * 100 + fee) - 1)
    assert rows(got, event="by_the_rule")[0]["session"] == DAYS[27].isoformat() and body(rows(got, event="after_5")[0])["net"] == pytest.approx((n * 80 - fee) / (n * 100 + fee) - 1)


def test_l3_a_limit_that_is_not_reached():
    got = L.compute([receipt(primary=[("KD1.US", "BUY")])], market(names(**{"KD1.US": name(flat(d25=(105, 106, 104, 105)))})), 20000.0, DAYS[40])
    assert [x["event"] for x in rows(got)] == ["not_filled"]


# ---------------------------------------------------------------- L4
@pytest.mark.parametrize("change,why", [
    ({"names": {}}, "no prices for the name"), ({"row": {"Entry": None}}, "the plan had no price"), ({"row": {"Ccy": "SAR"}}, "not in US dollars"),
    ({"row": {"Entry": 50000.0}}, "one share is larger"), ({"names": {"KD1.US": name(flat()[15:])}}, "too few days"),
    ({"names": {"KD1.US": name([r for r in flat() if r[0] != E])}}, "a session without a bar"), ({"names": {"KD1.US": name(flat(), events=None)}}, "no prices for the name")])
def test_l4_not_measurable(change, why):
    m = market(names(**change.get("names", {"KD1.US": name(flat())})))
    got = L.compute([receipt(primary=[("KD1.US", "BUY", change.get("row", {}))])], m, 20000.0, DAYS[40])
    mine = rows(got)
    assert [x["event"] for x in mine] == ["not_measurable"] and why in body(mine[0])["why"] and body(mine[0])["decision"] == "BUY"


# ---------------------------------------------------------------- L5
def latest(table):
    """What a reader takes: the highest revision of each stream."""
    top = {}
    for x in table:
        top[L.stream_of(x)] = max(top.get(L.stream_of(x), 0), x["revision"])
    return {x["ref"]: x["body"] for x in table if x["row_kind"] != "revision" and x["revision"] == top[L.stream_of(x)]}


def test_l5_appended_once_and_told_again_as_a_whole():
    r = [receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], prices={"KD2.US": 100.0}), receipt(DAYS[27], primary=[("KD3.US", "BUY")])]
    m = market(names("KD1.US", "KD2.US", "KD3.US"))
    early, late = L.compute(r[:1], m, 20000.0, DAYS[26])["rows"], L.compute(r, m, 20000.0, DAYS[40])["rows"]
    assert len({x["ref"] for x in late}) == len(late)
    table = L.to_append([], early)
    assert len(table) == len(early) and {x["revision"] for x in table} == {0} and L.to_append(table, early) == []
    more = L.to_append(table, late)
    assert {x["revision"] for x in more} == {0} and {x["ref"] for x in more} == {x["ref"] for x in late} - {x["ref"] for x in early}
    table += more
    assert latest(table) == {x["ref"]: x["body"] for x in late}
    # one close of one name is another now: its streams are told again whole, the others stay
    m2 = market(names("KD1.US", "KD2.US", **{"KD3.US": name(flat(d32=(100, 104, 99.5, 103)))}))
    other = L.compute(r, m2, 20000.0, DAYS[40])["rows"]
    third = L.to_append(table, other)
    told = {L.stream_of(x) for x in third if x["row_kind"] == "revision"}
    assert ("name", "of record", "primary", "one convention", DAYS[27].isoformat(), "KD3.US") in told and ("portfolio", "of record", "primary", "primary") in told
    assert not any(k[0] == "name" and k[-1] != "KD3.US" for k in told) and all(x["revision"] == 1 for x in third)
    note = body(next(x for x in third if x["row_kind"] == "revision" and x["way"] == "primary"))
    assert note["first_changed"] == DAYS[32].isoformat() and note["other_figures"] > 0
    first = [dict(x) for x in table]
    table += third
    assert table[: len(first)] == first and latest(table) == {x["ref"]: x["body"] for x in other} and L.to_append(table, other) == []
    assert len({x["id"] for x in table}) == len(table)
    # back again: a third telling, never a mixture
    fourth = L.to_append(table, late)
    assert {x["revision"] for x in fourth} == {2} and latest(table + fourth) == {x["ref"]: x["body"] for x in late}


def test_l5_a_run_that_looks_less_far_changes_nothing():
    r = [receipt(primary=[("KD1.US", "BUY")])]
    m = market(names("KD1.US"))
    table = L.to_append([], L.compute(r, m, 20000.0, DAYS[40])["rows"])
    assert L.to_append(table, L.compute(r, m, 20000.0, DAYS[35])["rows"], DAYS[35].isoformat()) == []


def test_l5_a_close_alone_is_a_change():
    r = [receipt(primary=[("KD1.US", "BUY")])]
    table = L.to_append([], L.compute(r, market(names("KD1.US")), 20000.0, DAYS[30])["rows"])
    again = L.to_append(table, L.compute(r, market(names(**{"KD1.US": name(flat(d29=(100, 100.5, 99.5, 99.99)))})), 20000.0, DAYS[30])["rows"])
    assert any(x["row_kind"] == "revision" and x["way"] == "primary" for x in again)


def test_l5_a_withdrawn_purchase_and_the_feasibility_arm():
    r = receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "BUY", {"Rank": 2})])
    r["withdrawn"] = {("primary", "KD1.US"): E.isoformat() + "T14:00:00+00:00"}
    got = L.compute([r], market(names("KD1.US", "KD2.US")), 20000.0, DAYS[30])
    assert [x["event"] for x in rows(got, "portfolio", "KD1.US") if x["way"] == "primary"] == ["withdrawn"]
    assert body(rows(got, "name", "KD1.US", "filled")[0])["withdrawn"]                                       # its outcome is told, with that word
    two = L.compute([receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "BUY", {"Rank": 2})])], market(names("KD1.US", "KD2.US")), 40000.0, DAYS[30])
    f1 = [(x["symbol"], x["event"]) for x in rows(two, "portfolio") if x["way"] == "F1" and x["symbol"]]
    # (with 20,000 the arm's largest ticket is 1,400, and a purchase with two minimum-fee sales is over 0.35 % of it: the arm says so of both)
    small = L.compute([receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "BUY", {"Rank": 2})])], market(names("KD1.US", "KD2.US")), 20000.0, DAYS[30])
    assert [body(x)["why"].rpartition(": ")[2] for x in rows(small, "portfolio") if x["way"] == "F1" and x["event"] == "turned_away"] == ["infeasible under the tariff"] * 2
    assert ("KD1.US", "bought") in f1 and ("KD2.US", "turned_away") in f1 and not [x for x in rows(two, "portfolio") if x["way"] == "F1" and x["source"] != "primary"]


# ---------------------------------------------------------------- L6
def test_l6_a_rehearsal_is_apart():
    a, b = receipt(primary=[("KD1.US", "BUY")], cls="rehearsal"), receipt(DAYS[27], primary=[("KD2.US", "BUY")])
    m = market(names("KD1.US", "KD2.US"))
    got = L.compute([a, b], m, 20000.0, DAYS[40])
    assert {(x["symbol"], x["class"]) for x in rows(got, "portfolio") if x["symbol"]} == {("KD2.US", "of record")}
    assert {(x["symbol"], x["class"]) for x in rows(got)} == {("KD1.US", "rehearsal"), ("KD2.US", "of record")}
    alone = L.compute([a], m, 20000.0, DAYS[40])
    assert {x["class"] for x in alone["rows"]} == {"rehearsal"} and rows(alone, "portfolio")
    assert not {x["ref"] for x in alone["rows"] if x["event"] == "close"} & {x["ref"] for x in got["rows"] if x["event"] == "close"}


# ---------------------------------------------------------------- L7
def test_l7_late_prices_are_waited_for():
    upto = lambda n: name([r for r in flat() if r[0] <= DAYS[n]])  # noqa: E731
    m = lambda **k: market(names(**k), sessions=DAYS[:51])  # noqa: E731
    assert L.settled(m(**{"KD1.US": upto(50)}), DAYS[50]) == DAYS[50] and L.settled(m(**{"KD1.US": upto(48)}), DAYS[50]) == DAYS[48]
    assert L.settled(m(**{"KD1.US": upto(40), "KD2.US": upto(49)}), DAYS[50]) == DAYS[49]                     # stopped long ago: not waited for
    assert L.settled(m(**{"KD1.US": upto(48)._replace(halts={DAYS[49], DAYS[50]})}), DAYS[50]) == DAYS[50]
    assert L.settled(m(**{"KD1.US": P.Name([], {}, set(), NONE)}), DAYS[50]) == DAYS[50]


def test_l7_one_source_a_name_and_a_day_without_volume():
    raw = lambda days, v=5.0: [{"date": d.isoformat(), "open": 10, "high": 11, "low": 9, "close": 10, "adj_close": 10, "volume": v} for d in days]  # noqa: E731
    got = L.one_source({"deep": raw(DAYS[:10]), "research": raw(DAYS[:12]) + raw(DAYS[12:13], 0)}, [], NONE, DAYS[:13])
    assert len(got.rows) == 12 and got.halts == {DAYS[12]}
    assert len(L.one_source({"deep": raw(DAYS[:10]), "research": raw(DAYS[1:11])}, [], NONE, DAYS[:13]).rows) == 10 and L.one_source({}, [], NONE, DAYS[:13]) is None


# ---------------------------------------------------------------- L9 the review of c138a6f8
RAW = lambda days, v=5.0: [{"date": d.isoformat(), "open": 100, "high": 101, "low": 99, "close": 100, "adj_close": 100, "volume": v} for d in days]  # noqa: E731


def test_l9_a_dividend_of_a_day_without_trading_is_not_paid_in_a_horizon():
    """The portfolio stops there, and a horizon of the name or of SPY paid it at the next open."""
    day = DAYS[27]
    rows_ = [(d, *((100, 100.4, 99.6, 100, 0.98) if d < day else (98, 98.4, 97.6, 98, 1.0))) for d in DAYS if d != day]
    paid = {"dividends": {day: [(Decimal("2"), "ordinary")]}, "splits": {}}
    shut = name(rows_, events=paid)._replace(halts={day})
    for sym, m in (("KD1.US", {"KD1.US": shut}), (L.SPY, {L.SPY: shut})):
        with pytest.raises(L.xr.Unresolved, match="an event on a day without trading"):
            L.held_return(sym, market(m), E, 100.0, 10, 5, X)
    whole = name([(d, *((100, 100.4, 99.6, 100, 0.98) if d < day else (98, 98.4, 97.6, 98, 1.0))) for d in DAYS], events=paid)
    assert L.held_return("KD1.US", market({"KD1.US": whole}), E, 100.0, 10, 5, dict(X, fee_min=0.0, fee_per_share=0.0, keep=1.0)) == pytest.approx(0.0)


def test_l9_a_bar_on_a_verified_day_without_trading_is_told():
    got = L.one_source({"deep": RAW(DAYS[:40])}, [DAYS[30]], NONE)
    assert DAYS[30] in {r[0] for r in got.rows} and got.halts == {DAYS[30]}
    m = market({"KD1.US": got._replace(volume={d: 1e9 for d in DAYS[:40]}), L.SPY: name(flat())}, sessions=DAYS[:40])
    made = L.compute([receipt(primary=[("KD1.US", "BUY")])], m, 20000.0, DAYS[33])
    assert [r["session"] for r in rows(made, "portfolio", "KD1.US", "contradiction") if r["way"] == "primary"] == [DAYS[30].isoformat()]


def test_l9_each_source_by_its_own_equity():
    """A rebound name was sized by the primary portfolio, and by its last value after that portfolio had ended."""
    up = name(flat(**{"d%d" % k: (200, 200.4, 199.6, 200) for k in range(26, 60)}))
    r = [receipt(primary=[("KD1.US", "BUY", {"Qty": 15})]), receipt(DAYS[30], primary=[("KD2.US", "NO BUY")], rebound=[("KD3.US", "BUY")], prices={"KD2.US": 100.0})]
    got = L.compute(r, market(names("KD2.US", "KD3.US", **{"KD1.US": up})), 20000.0, DAYS[31])
    size = {s: body(rows(got, sym=s, event="filled")[0])["ticket"]["qty"] for s in ("KD2.US", "KD3.US")}
    assert size["KD3.US"] == 19 and size["KD2.US"] > 19                      # 20,000 for the one, what the primary portfolio had become for the other
    gap = name([x for x in flat() if x[0] != DAYS[28]])                      # a session without evidence: the primary portfolio ends there
    got = L.compute(r, market(names("KD2.US", "KD3.US", **{"KD1.US": gap})), 20000.0, DAYS[31])
    assert body(rows(got, sym="KD2.US", event="not_measurable")[0])["why"].startswith("the equity") and rows(got, sym="KD3.US", event="filled")


def test_l9_a_shorter_look_and_a_silent_source_change_nothing():
    r = [receipt(primary=[("KD1.US", "BUY")])]
    m, m2 = market(names("KD1.US")), market(names(**{"KD1.US": name(flat(d29=(100, 100.5, 99.5, 99.99)))}))
    table = L.to_append([], L.compute(r, m, 20000.0, DAYS[40])["rows"])
    held = []
    assert L.to_append(table, L.compute(r, m2, 20000.0, DAYS[35])["rows"], DAYS[35].isoformat(), held) == [] and {w for _k, w in held} == {"it would end before what stands"}
    held = []
    silent = market({"KD1.US": name(flat())._replace(events=None), L.SPY: name(flat())})
    assert L.to_append(table, L.compute(r, silent, 20000.0, DAYS[41])["rows"], DAYS[41].isoformat(), held) == [] and "evidence that an earlier run had is missing" in {w for _k, w in held}
    assert any(x["row_kind"] == "revision" for x in L.to_append(table, L.compute(r, m2, 20000.0, DAYS[41])["rows"], DAYS[41].isoformat()))         # a changed price is told


def test_l9_bound_to_its_settings_and_to_each_receipt():
    r = dict(receipt(primary=[("KD1.US", "BUY")]), parts={"primary": {"receipt_id": "r1"}}, withdrawn={})
    has = L.settings_of(20000.0, E.isoformat(), "s")
    ties = L.bind([], [r], [r], has, "of record")
    assert [x["event"] for x in ties] == ["settings", "decision"] and L.bind(ties, [r], [r], has, "of record") == []
    assert set(ties[0]) == {c["name"] for c in L.SCHEMA} - {"written_at", "run_id", "script_version"}
    for every, settings, why in (([r], dict(has, capital=200000.0), "settings"), ([], has, "cannot be proven"), ([dict(r, parts={"primary": {"receipt_id": "r2"}})], has, "another one"),
                                 ([dict(r, withdrawn={("primary", "KD1.US"): "x"})], has, "another one")):
        with pytest.raises(L.Unbound, match=why):
            L.bind(ties, every, every, settings, "of record")
    assert L.to_append(ties, []) == []                                       # what binds is no stream
    assert [x["event"] for x in L.bind(ties, [r], [r], dict(has, capital=1.0), "rehearsal")] == ["settings"]        # the rehearsals have settings of their own


def test_l9_the_name_carries_its_receipt():
    r = dict(receipt(primary=[("KD1.US", "BUY")]), parts={"primary": {"receipt_id": "r1", "evidence": {}}})
    assert {body(x)["receipt"] for x in rows(L.compute([r], market(names("KD1.US")), 20000.0, DAYS[30]))} == {"r1"}


def test_l9_the_read_back_compares_every_column_and_the_number_of_rows():
    one = {k["name"]: "a" for k in L.SCHEMA}
    one.update(revision=0, symbol=None)
    assert L.read_back([dict(one, revision="0")], [one])
    for back in ([], [one, one], [dict(one, body="b")], [dict(one, symbol="x")]):
        assert not L.read_back(back, [one])


def test_l9_the_summary_keeps_apart_what_is_not_the_same():
    r = receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "BUY", {"Rank": 2}), ("KD3.US", "NO BUY")], rebound=[("KD4.US", "BUY", {"Entry": 90.0, "Zone High": 90.9, "Stop": 82.0})], prices={"KD3.US": 100.0})
    r["withdrawn"] = {("primary", "KD2.US"): E.isoformat() + "T14:00:00+00:00"}
    said = "\n".join(L.summary(L.compute([r], market(names("KD1.US", "KD2.US", "KD3.US", "KD4.US")), 20000.0, DAYS[30]), [r], [], []))
    for line in ("names, of record, primary, recommended: the simulated order filled (1)", "names, of record, primary, recommended and withdrawn: the simulated order filled (1)",
                 "names, of record, primary, not recommended: the simulated order filled (1)", "names, of record, rebound_list, recommended: the simulated order did not fill (1)"):
        assert line in said, said
    assert "KD" not in said and "bought:" not in said


def test_l9_the_source_is_chosen_by_the_days_before_the_first_decision():
    """The research tables end where their one load ended: a name with a short deep history and a long research one was followed on prices that stop."""
    need = DAYS[5:26]
    pick = lambda deep, research: max(r[0] for r in L.one_source({"deep": RAW(deep), "research": RAW(research)}, [], NONE, need).rows)  # noqa: E731
    assert pick(DAYS[4:40], DAYS[:39]) == DAYS[39]                           # fewer days in all, every day that is needed: the deep history
    assert pick(DAYS[20:40], DAYS[:30]) == DAYS[29]                          # it lacks days before the decision
    assert pick(DAYS[20:60], DAYS[:30]) == DAYS[29]                          # and later days do not move it
    halted = L.one_source({"deep": RAW([d for d in DAYS[5:40] if d != DAYS[10]]), "research": RAW(DAYS[:30])}, [DAYS[10]], NONE, need)
    assert max(r[0] for r in halted.rows) == DAYS[39]                        # a verified day without trading is held


def test_l9_the_entry_of_a_name_that_waits_is_less_the_dividend_of_the_day():
    """PIPELINE 100 with a dividend of 2 this morning: the ticket stood at 101 beside a price of 98. A pick's entry is less it already."""
    paid = {"dividends": {E: [(Decimal("2"), "ordinary")]}, "splits": {}}
    day = name([(d, *((100, 100.4, 99.6, 100, 0.98) if d < E else (98, 98.4, 97.6, 98, 1.0))) for d in DAYS], events=paid)
    m = market({"KD1.US": day, "KD2.US": day, "KD3.US": day, L.SPY: name(flat())})
    r = receipt(primary=[("KD1.US", "BUY", {"Entry": 98.0, "Zone High": 98.98, "Kind": "PICK"}), ("KD2.US", "NO BUY", {"Entry": 100.0, "Kind": "PIPELINE"}), ("KD3.US", "NO BUY")], prices={"KD3.US": 100.0})
    assert {n["symbol"]: L.ticket(n, m, 20000.0, X)["limit"] for n in L.names_of(r)} == {"KD1.US": 98.98, "KD2.US": 98.98, "KD3.US": 98.98}


def test_l9_a_name_stays_on_the_source_it_was_first_followed_on():
    """A deep history that is filled in later moved the name to other prices, and every figure of it was told again."""
    need = DAYS[5:26]
    first, later = {"deep": RAW(DAYS[20:40]), "research": RAW(DAYS[:30])}, {"deep": RAW(DAYS[:60]), "research": RAW(DAYS[:30])}
    assert L.choose(first, [], need) == "research" and L.choose(later, [], need) == "deep" and L.choose({}, [], need) is None
    assert max(r[0] for r in L.one_source(later, [], NONE, need, "research").rows) == DAYS[29]
    assert L.one_source({"deep": RAW(DAYS[:60])}, [], NONE, need, "research") is None                        # it holds nothing of the name any more: no prices
    begins = {"KD1.US": E.isoformat(), "KD2.US": E.isoformat()}
    ties = L.bind_sources([], {"KD1.US": "research", "KD2.US": None}, begins, "rehearsal")
    assert [(r["symbol"], body(r)) for r in ties] == [("KD1.US", {"source": "research"})] and L.bind_sources(ties, {"KD1.US": "deep"}, begins, "rehearsal") == []
    apart = L.bind_sources([], {"KD1.US": "deep"}, begins, "of record")      # P1-7: what a rehearsal chose is nothing to the decisions of record
    assert [(r["class"], body(r)) for r in apart] == [("of record", {"source": "deep"})] and apart[0]["id"] != ties[0]["id"]
    assert set(ties[0]) == {c["name"] for c in L.SCHEMA} - {"written_at", "run_id", "script_version"} and L.to_append(ties, []) == []


# ---------------------------------------------------------------- L8
class Tables:
    project, dataset, location, session = "p", "d", "US", None

    def __init__(self, sealed, bars, ledger=None):
        self.sealed, self.bars, self.ledger, self.loads = sealed, bars, ledger, 0

    def present(self, t):
        return self.sealed is not None if t == dr.TABLE else self.ledger is not None

    def query(self, sql):
        if L.TABLE in sql:
            return [dict(r) for r in self.ledger]
        return self.sealed if dr.TABLE in sql else self.bars


def _run(monkeypatch, capsys, tables, now, lost=False, **env):
    import archive_market_series as ams
    import archive_symbol_deep as asd
    import paper_recommendations as pr
    from scripts import exit_plan as ep
    monkeypatch.setattr(ams, "make_session", lambda: None)
    monkeypatch.setattr(asd, "eodhd_get", lambda *a: [])
    monkeypatch.setattr(pr, "Tables", lambda *a: tables)
    monkeypatch.setattr(pr, "Daily", lambda *a: type("H", (), {"halts": lambda self: {}})())
    monkeypatch.setattr(ep, "read_states", lambda *a: {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS}})

    def append(t, new):
        t.loads += 1
        t.ledger = (t.ledger or []) + [{k: v for k, v in r.items() if k != "written_at"} for r in new]
    if not lost:
        monkeypatch.setattr(L, "append", append)
    rc = L.main([], now=now, env=dict({"EODHD_API_KEY": "k-e-y", "TFB_PAPER_LEDGER_FROM": "2026-11-02"}, **env))
    return rc, capsys.readouterr().out


def _sealed(day, r, proofs=True):
    """The rows of one sealed receipt, under the kinds of its own class."""
    b = dr.canonical(r)
    sha, start = dr.digest(b), dr.window_of(day.isoformat())[0]
    rid = dr.receipt_id(day.isoformat(), sha)
    kinds = [(dr.REHEARSAL if r.get("class") == "rehearsal" else "") + k for k in dr.SOURCES]
    mk = lambda what, minutes, **kw: dict({"session": day.isoformat(), "row_kind": what, "receipt_id": rid, "kind": r["kind"], "sha256": sha, "body": None, "run_id": "1",  # noqa: E731
                                           "script_version": "1.0.0", "written_at": int((start + dt.timedelta(minutes=minutes)).timestamp() * 1e6)}, **kw)
    return [{"row_json": json.dumps(x)} for x in (mk("body", 1, body=b, kind=dr.row_kind_of(r)), *(mk("seal", 2, kind=k) for k in kinds),
                                                *(mk("proof", 3, kind=k, body=json.dumps({"job": "j", "read_at": (start + dt.timedelta(minutes=2)).isoformat()})) for k in kinds if proofs))]


def test_l8_main(monkeypatch, capsys):
    day = E
    bars = [{"source": "deep", "symbol": s, "date": r[0].isoformat(), "open": r[1], "high": r[2], "low": r[3], "close": r[4], "adj_close": r[4], "volume": 1e6}
            for s in ("KD1.US", "KD2.US", L.SPY) for r in flat()]
    r = receipt(day, primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], prices={"KD2.US": 100.0})
    now = dt.datetime.combine(DAYS[33], dt.time(23, 50), tzinfo=dt.timezone.utc)
    assert dr.decision_of([dict(json.loads(x["row_json"]), written_at=dr._micros(json.loads(x["row_json"])["written_at"])) for x in _sealed(day, r)], day.isoformat())
    t = Tables(None, bars)
    assert _run(monkeypatch, capsys, t, now)[0] == 0 and t.loads == 0
    t = Tables(_sealed(day, r), bars)
    rc, said = _run(monkeypatch, capsys, t, now)
    assert rc == 0 and "nothing written" in said and t.loads == 0 and t.ledger is None
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and t.loads == 1 and "read them back" in said, said
    for word in ("KD1", "KD2", "k-e-y", "21333", "80000"):
        assert word not in said
    n = len(t.ledger)
    tied = [r["event"] for r in t.ledger if r["row_kind"] == "bound"]
    without = dr.missing_sessions([day.isoformat()], dt.date(2026, 11, 2), DAYS[33])
    assert {e: tied.count(e) for e in set(tied)} == {"decision": 1, "settings": 1, "source": 3, "ties": 1, "missing": len(without)} and len(without) > 5
    assert {r["class"] for r in t.ledger} == {"of record"} and L.verify(t.ledger) == [] and "rehearsal: no decision of a finished session since 2026-11-02" in said
    kept = next(r for r in t.ledger if r["event"] == "source" and r["symbol"] == "KD1.US")
    kept["body"] = json.dumps({"source": "research"})                                                         # it was first followed there, and those prices are gone
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and len(t.ledger) == n and "0 stream(s) told again" in said and "evidence that an earlier run had is missing" in said
    kept["body"] = json.dumps({"source": "deep"})
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_START_SAR="800000")
    assert rc == 1 and "the settings are not those" in said and len(t.ledger) == n
    seal, t.sealed = t.sealed, _sealed(DAYS[26], receipt(DAYS[26], primary=[("KD1.US", "BUY")]))
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "cannot be proven any more" in said and len(t.ledger) == n
    t.sealed = seal
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and t.loads == 1 and len(t.ledger) == n and "0 new; 0 stream(s) told again" in said
    t.ledger = None
    monkeypatch.setattr(L, "append", lambda *a: setattr(t, "ledger", []))
    assert _run(monkeypatch, capsys, t, now, lost=True, TFB_PAPER_LEDGER_WRITE="on")[0] == 1                                                         # not read back: a failure
    monkeypatch.setattr(L, "compute", lambda *a: (_ for _ in ()).throw(RuntimeError("KD1.US and k-e-y")))
    rc, said = _run(monkeypatch, capsys, t, now)
    assert rc == 1 and "KD1" not in said and "k-e-y" not in said


def test_l8_the_load_job_has_one_name_for_the_same_rows(monkeypatch):
    from scripts import archive_to_bigquery as bq
    seen = []
    monkeypatch.setattr(bq, "_load", lambda *a: seen.append(a))
    t = Tables([], [], ledger=[])
    new = [{"id": "b", "x": 1}, {"id": "a", "x": 2}]
    L.append(t, new)
    L.append(t, new[::-1])
    assert seen[0][7] == seen[1][7] and seen[0][9] == "WRITE_APPEND" and seen[0][4] == L.TABLE


def test_l8_the_workflow_is_off_by_default_and_ci_runs_this_suite():
    wf = (ROOT / ".github" / "workflows" / "paper_ledger.yml").read_text(encoding="utf-8")
    assert "TFB_PAPER_LEDGER_WRITE: ${{ vars.TFB_PAPER_LEDGER_WRITE || 'off' }}" in wf and "contents: read" in wf and "write" not in wf.split("permissions:")[1].split("defaults:")[0]
    assert "tests/test_paper_ledger.py" in (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert '("paper_ledger", "%s"' % L.__version__ in (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")


# ---------------------------------------------------------------- L10: bound before anything is said (P1-8 of 81057265)
def _ledger(monkeypatch, capsys, *receipts, days=None, **env):
    """A ledger that was begun and written once: (the tables, the bars' last day as `now`, what the run said)."""
    bars = [{"source": "deep", "symbol": s, "date": r[0].isoformat(), "open": r[1], "high": r[2], "low": r[3], "close": r[4], "adj_close": r[4], "volume": 1e6}
            for s in ("KD1.US", "KD2.US", L.SPY) for r in flat()]
    now = dt.datetime.combine(DAYS[33], dt.time(23, 50), tzinfo=dt.timezone.utc)
    t = Tables([x for d, r in receipts for x in _sealed(d, r)], bars)
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", **env)
    assert rc == 0, said
    return t, now, said


BUY1 = lambda day=E, **kw: receipt(day, primary=[("KD1.US", "BUY")], **kw)  # noqa: E731


def test_l10_a_decision_whose_proofs_are_gone_is_not_no_decision(monkeypatch, capsys):
    """ChatGPT's first case: the only receipt's proofs were removed, and the run said "no decision" and ended well."""
    t, now, _said = _ledger(monkeypatch, capsys, (E, BUY1()))
    n = len(t.ledger)
    t.sealed = _sealed(E, BUY1(), proofs=False)
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "of record: stopped: Unbound: a decision that the ledger follows cannot be proven any more" in said and len(t.ledger) == n and t.loads == 1
    assert "no decision of a finished session" not in said.split("rehearsal:")[0] and "%" not in said      # no figure of the class was said
    t.sealed = []                                                            # and with every receipt gone
    assert _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")[0] == 1
    t.sealed = None                                                          # and with the table of the receipts gone
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "cannot be proven any more" in said and "nothing to follow" not in said


def test_l10_a_session_without_a_decision_never_gets_one_afterwards(monkeypatch, capsys):
    """Its second case: a session's receipt was left out and then put back: a purchase of an earlier day, and six streams told again."""
    later = DAYS[DAYS.index(E) + 2]
    t, now, _said = _ledger(monkeypatch, capsys, (later, BUY1(later)))
    held = {r["session"]: r["event"] for r in t.ledger if r["event"] in L.WITHOUT}
    assert held[E.isoformat()] == "missing" and later.isoformat() not in held and json.loads(next(r["body"] for r in t.ledger if r["event"] == "missing"))["why"]
    n, both = len(t.ledger), [*_sealed(E, BUY1()), *_sealed(later, BUY1(later))]
    t.sealed = both
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "a session that the ledger holds as without a decision has one now" in said and len(t.ledger) == n and t.loads == 1
    t.sealed = _sealed(later, BUY1(later))                                   # as it was: nothing new, nothing told again
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and "0 new; 0 stream(s) told again" in said and len(t.ledger) == n
    two = [*_sealed(E, BUY1()), *_sealed(E, receipt(E, primary=[("KD2.US", "BUY")]))]      # two receipts sealed for one session: a conflict is no missing day
    t.sealed = [*two, *_sealed(later, BUY1(later))]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "for another cause" in said and len(t.ledger) == n


@pytest.mark.parametrize("gone,word", [("settings", "not those that it sealed last"), ("decision", "not those that it sealed last"), ("missing", "not those that it sealed last"),
                                       ("source", "not those that it sealed last"), ("ties", "were never sealed")])
def test_l10_a_tie_that_is_taken_away_is_not_made_again(gone, word, monkeypatch, capsys):
    """Its third case: the settings row was removed and the capital changed: the run ended well and told seven streams again."""
    t, now, _said = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = list(t.ledger)
    t.ledger = [r for r in whole if r is not next(x for x in whole if x["event"] == gone)]
    n = len(t.ledger)
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_START_SAR="800000")
    assert rc == 1 and word in said and len(t.ledger) == n and t.loads == 1 and "%" not in said.split("rehearsal:")[0]
    assert _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")[0] == 1      # with the capital it was begun with too
    t.ledger = whole
    assert _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")[0] == 0


def test_l10_the_ties_are_complete_by_themselves():
    r = dict(BUY1(), parts={"primary": {"receipt_id": "r1"}}, withdrawn={})
    has = L.settings_of(20000.0, E.isoformat(), "s")
    ties = L.bind([], [r], [r], has, "of record", {DAYS[DAYS.index(E) + 1].isoformat(): "missing"})
    assert [x["event"] for x in ties] == ["settings", "decision", "missing"] and L.verify(ties) == ["the ledger's ties were never sealed"]
    one = L.seal([], ties, "of record")
    said = json.loads(one[0]["body"])
    assert said["n"] == 3 and said["previous"] is None and len(said["sha256"]) == 64 and L.verify(ties + one) == [] and L.seal(ties + one, [], "of record") == []
    src = L.bind_sources(ties + one, {"KD1.US": "deep"}, {"KD1.US": E.isoformat()}, "of record")
    two = L.seal(ties + one, src, "of record")
    table = ties + one + src + two
    assert json.loads(two[0]["body"])["previous"] == one[0]["id"] and json.loads(two[0]["body"])["n"] == 4 and L.verify(table) == []
    L.check(table, [r], {DAYS[DAYS.index(E) + 1].isoformat(): "missing"}, has)            # nothing wrong: it says nothing
    assert L.verify(ties + src + two) == ["the seals of the ledger's ties are not one chain"]                 # the first seal is gone
    assert "the ledger's ties are not those that it sealed last" in L.verify(ties + one + two)             # a tie that was sealed is gone
    assert "the ledger's ties are not those that it sealed last" in L.verify(table[1:])
    name_row = {"id": "x", "ref": "x", "revision": 0, "row_kind": "name", "decision_session": DAYS[DAYS.index(E) + 3].isoformat(), "session": "", "symbol": "KD9.US", "class": "of record", "event": "filled", "body": "{}"}
    assert L.verify(table + [name_row]) == ["a row of the ledger follows a decision that is not bound", "a name of the ledger has no bound price source"]
    assert L.verify([name_row])[0] == "the ledger holds rows and nothing that binds them" and L.verify([]) == []
    assert "each class is verified by itself" in " ".join(L.verify(table + [dict(name_row, **{"class": "rehearsal"})]))
    for every, without, settings, why in (([r], {}, has, "has one now, or is without one for another cause"), ([], {DAYS[DAYS.index(E) + 1].isoformat(): "missing"}, has, "cannot be proven"),
                                          ([dict(r, session=DAYS[DAYS.index(E) + 1].isoformat()), r], {}, has, "has one now"), ([r], {DAYS[DAYS.index(E) + 1].isoformat(): "conflict"}, has, "another cause"),
                                          ([dict(r, withdrawn={("primary", "KD1.US"): "x"})], {DAYS[DAYS.index(E) + 1].isoformat(): "missing"}, has, "another one"),
                                          ([], {}, dict(has, capital=1.0), "the settings are not those")):      # the settings are said first
        with pytest.raises(L.Unbound, match=why):
            L.check(table, every, without, settings)


# ---------------------------------------------------------------- L11: each class of evidence is a ledger of its own (P1-7 of 81057265)
def test_l11_a_decision_of_record_changes_nothing_of_the_rehearsal(monkeypatch, capsys):
    """A rehearsal's names were sized on the equity of the one portfolio, and a later decision of record changed that portfolio."""
    later = DAYS[DAYS.index(E) + 2]
    trial = receipt(E, primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], cls="rehearsal", prices={"KD2.US": 100.0})
    t, now, said = _ledger(monkeypatch, capsys, (E, trial))
    assert {r["class"] for r in t.ledger} == {"rehearsal"} and "1 decision(s) (rehearsal)" in said and "of record: no decision of a finished session" in said
    first = [dict(r) for r in t.ledger]
    t.sealed = [*_sealed(E, trial), *_sealed(later, BUY1(later))]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and "rehearsal: %d row(s) written before; 0 new; 0 stream(s) told again" % len(first) in said, said
    assert t.ledger[: len(first)] == first                                     # not one row of the rehearsal moved
    mine = lambda c: [r for r in t.ledger if r["class"] == c]  # noqa: E731
    record = mine("of record")
    assert record and L.verify(record) == [] and L.verify(mine("rehearsal")) == []
    count = lambda rows_, e: sum(1 for r in rows_ if r["event"] == e)  # noqa: E731
    assert (count(record, "settings"), count(record, "decision"), count(record, "ties")) == (1, 1, 1) and count(mine("rehearsal"), "settings") == 1
    assert {r["symbol"] for r in record if r["event"] == "source"} == {"KD1.US", L.SPY} and {r["symbol"] for r in mine("rehearsal") if r["event"] == "source"} == {"KD1.US", "KD2.US", L.SPY}
    assert {r["decision_session"] for r in record if r["row_kind"] == "name"} == {later.isoformat()} and {r["decision_session"] for r in mine("rehearsal") if r["row_kind"] == "name"} == {E.isoformat()}
    held = {(r["class"], r["session"]): r["event"] for r in t.ledger if r["event"] in L.WITHOUT}
    assert held[("of record", E.isoformat())] == "missing" and ("rehearsal", E.isoformat()) not in held and held[("rehearsal", later.isoformat())] == "missing"
    assert "1 decision(s) (of record)" in said and "1 decision(s) (rehearsal)" in said      # the counts are of each class
    for line in said.splitlines():
        assert not ("(of record)" in line and "rehearsal" in line.split("(of record)")[0])


def test_l11_what_stops_one_class_leaves_the_other(monkeypatch, capsys):
    later = DAYS[DAYS.index(E) + 2]
    trial = receipt(E, primary=[("KD1.US", "BUY")], cls="rehearsal")
    t, now, _said = _ledger(monkeypatch, capsys, (E, trial))
    n = len(t.ledger)
    t.sealed = [*_sealed(E, trial), *_sealed(later, BUY1(later))]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_REHEARSAL_FROM="2026-11-03")      # the rehearsals were begun from another day
    assert rc == 1 and "rehearsal: stopped: Unbound: the settings are not those that the ledger was begun with" in said
    assert "of record: appended" in said and len(t.ledger) > n and {r["class"] for r in t.ledger[n:]} == {"of record"} and [r for r in t.ledger[:n]] == [r for r in t.ledger if r["class"] == "rehearsal"]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")          # as they were begun: both go on
    assert rc == 0 and "rehearsal: %d row(s) written before; 0 new" % n in said and "of record: appended 0 row(s)" in said
    assert L.CLASSES == ("of record", "rehearsal") and [r["class"] for r in L.receipts_of({E.isoformat(): [dict(json.loads(x["row_json"]), written_at=dr._micros(json.loads(x["row_json"])["written_at"])) for x in _sealed(E, trial)]}, "rehearsal")[0]] == ["rehearsal"]
    assert L.receipts_of({E.isoformat(): [dict(json.loads(x["row_json"]), written_at=dr._micros(json.loads(x["row_json"])["written_at"])) for x in _sealed(E, trial)]}, "of record") == ([], [])
