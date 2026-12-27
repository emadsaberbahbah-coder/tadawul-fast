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
import random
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


def receipt(day=E, primary=(), rebound=(), kind="economic", cls="of record", prices=None, planned=None):
    """`prices`: the plan's price of a name at its cut, which is also the entry that the plan sealed for it unless `planned` gives another."""
    def d(sym, dec="BUY", **kw):
        row = {"Entry": 100.0, "Qty": 20, "Zone High": 101.0, "Stop": 92.0, "Rank": 1, "Ccy": "USD"} if dec == "BUY" else {"Ccy": "USD"}
        return {"symbol": sym, "decision": dec, "waits_for": "" if dec == "BUY" else "the risk limit", "original": dict(row, **kw)}
    return {"kind": kind, "class": cls, "session": day.isoformat(), "built_at": day.isoformat() + "T13:00:00+00:00", "evidence": {"publication": {"cut": {"sizing": {"names": {k: {"price": v, "planned": {"entry": (planned or {}).get(k, v), "price": v}} for k, v in (prices or {}).items()}}}}},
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
    other = L.ticket(dict(n, entry=None, price=100.0, decision="NO BUY", planned={"entry": 100.0}), m, 20000.0, X)
    assert pick == other and pick["limit"] == 101.0 and pick["qty"] == 19                                     # 19 x 101 + 2.29 <= 2,000 < 20 x 101
    assert pick["stop"] == pytest.approx(92.0)                                                               # the band's floor of 8 % for a quiet share
    assert L.ticket(dict(n, entry=100.0, price=None), m, 2 * 1010.0 + 22.9, X)["qty"] == 2 and L.ticket(dict(n, entry=100.0, price=None), m, 2 * 1010.0 + 22.8, X)["qty"] == 1
    paid = {"dividends": {E: [(Decimal("2.00"), "ordinary")]}, "splits": {}}
    m = market(names(**{"KD1.US": name(flat(), events=paid)}))
    assert L.ticket(dict(n, entry=None, price=100.0, planned={"entry": 98.0}), m, 20000.0, X)["limit"] == 98.98      # what the plan sealed, whatever the list of today says
    assert L.ticket(dict(n, entry=None, price=100.0, planned={"entry": 100.0}), m, 20000.0, X)["limit"] == 101.0
    assert L.ticket(dict(n, entry=100.0, price=100.0), m, 20000.0, X)["limit"] == 101.0                       # a pick's own entry has it already


def test_l2_nothing_of_the_session_or_later_moves_the_ticket():
    n = {"session": E.isoformat(), "source": "primary", "symbol": "KD1.US", "usd": True, "issued": True, "decision": "BUY", "entry": 100.0, "price": None}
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
    got = L.one_source({"deep": RAW(DAYS[:40])}, [DAYS[30]], NONE, DAYS[:26])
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
    assert L.to_append(table, L.compute(r, m2, 20000.0, DAYS[35])["rows"], DAYS[35].isoformat(), held) == [] and {w for _k, w in held} == {"the evidence of this run ends before what stands"}
    held = []
    silent = market({"KD1.US": name(flat())._replace(events=None), L.SPY: name(flat())})
    more = L.to_append(table, L.compute(r, silent, 20000.0, DAYS[41])["rows"], DAYS[41].isoformat(), held)
    assert {x["way"] for x in more} == {"F1"} and "evidence that an earlier run had is missing" in {w for _k, w in held}      # the arm that the tariff shuts asks nothing of the name: its days go on
    assert any(x["row_kind"] == "revision" for x in L.to_append(table, L.compute(r, m2, 20000.0, DAYS[41])["rows"], DAYS[41].isoformat()))         # a changed price is told


def test_l9_bound_to_its_settings_and_to_each_receipt():
    r = dict(receipt(primary=[("KD1.US", "BUY")]), parts={"primary": {"receipt_id": "r1"}}, withdrawn={})
    has = L.settings_of(20000.0, E.isoformat(), "s")
    ties = L.bind([], [r], [r], has, "of record")
    assert [x["event"] for x in ties] == ["settings", "decision"] and L.bind(ties, [r], [r], has, "of record") == []
    assert set(ties[0]) == {c["name"] for c in L.SCHEMA} - {"written_at", "run_id", "script_version"}
    for every, settings, why in (([r], dict(has, capital=200000.0), "settings"), ([dict(r, parts={"primary": {"receipt_id": "r2"}})], has, "another one"),
                                 ([dict(r, withdrawn={("primary", "KD1.US"): "x"})], has, "another one")):
        with pytest.raises(L.Unbound, match=why):
            L.bind(ties, every, every, settings, "of record")
    later = dict(receipt(DAYS[27], primary=[("KD2.US", "BUY")]), parts={"primary": {"receipt_id": "r3"}}, withdrawn={})      # the first one's proof is away: the other is bound, and no session with a decision is called one without
    assert [(x["event"], x["session"]) for x in L.bind(ties, [later], [later], has, "of record", {E.isoformat(): "missing", DAYS[26].isoformat(): "conflict"})] == [
        ("decision", DAYS[27].isoformat()), ("conflict", DAYS[26].isoformat())]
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
    r = receipt(primary=[("KD1.US", "BUY", {"Entry": 98.0, "Zone High": 98.98, "Kind": "PICK"}), ("KD2.US", "NO BUY", {"Entry": 100.0, "Kind": "PIPELINE"}), ("KD3.US", "NO BUY")],
                prices={"KD2.US": 100.0, "KD3.US": 100.0}, planned={"KD2.US": 98.0, "KD3.US": 98.0})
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
    project, dataset, location, session, states = "p", "d", "US", None, None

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
    monkeypatch.setattr(ams, "make_session", lambda: None)
    monkeypatch.setattr(asd, "eodhd_get", lambda *a: [])
    monkeypatch.setattr(pr, "Tables", lambda *a: tables)
    monkeypatch.setattr(pr, "Daily", lambda *a: type("H", (), {"halts": lambda self: {}})())
    monkeypatch.setattr(L, "read_market", lambda *a: tables.states or {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS}})

    def append(t, new):
        t.loads += 1
        t.ledger = (t.ledger or []) + [dict(r) for r in new]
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
    assert rc == 0 and t.loads == 2 and "read them back" in said, said        # what is bound first, and what became of it
    for word in ("KD1", "KD2", "k-e-y", "21333", "80000"):
        assert word not in said
    n = len(t.ledger)
    tied = [r["event"] for r in t.ledger if r["row_kind"] == "bound"]
    without = dr.missing_sessions([day.isoformat()], dt.date(2026, 11, 2), DAYS[33])
    assert {e: tied.count(e) for e in set(tied)} == {"decision": 1, "settings": 1, "source": 3, "ties": 2, "missing": len(without), "state": 10} and len(without) > 5      # the session before the decision, and the nine told
    assert {r["class"] for r in t.ledger} == {"of record"} and L.verify(t.ledger) == [] and "rehearsal: no decision of a finished session since 2026-11-02" in said
    t.bars = [x for x in bars if x["symbol"] != "KD1.US"] + [dict(x, source="research") for x in bars if x["symbol"] == "KD1.US"]      # the source that it was first followed on is gone: another one takes no place of it
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    marks = t.ledger[n:]
    assert rc == 0 and {r["row_kind"] for r in marks} == {"evidence", "bound"} and {r["event"] for r in marks} == {"absent", "ties"} and "0 stream(s) told again" in said and "evidence that an earlier run had is missing" in said
    assert "primary, primary: no figure is said today" in said and "%" not in said.split("primary, primary:")[1].splitlines()[0]
    t.bars, t.ledger, t.loads = bars, t.ledger[:n], 2
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_START_SAR="800000")
    assert rc == 1 and "the settings are not those" in said and len(t.ledger) == n
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and t.loads == 2 and len(t.ledger) == n and "0 new; 0 stream(s) told again" in said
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
    assert _run(monkeypatch, capsys, t, now)[0] == 1 and len(t.ledger) == n          # with the switch off nothing is written, not even the stop
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "of record: stopped: Unbound: a decision that the ledger follows cannot be proven any more" in said and [r["event"] for r in t.ledger[n:]] == ["absent", "ties"] and t.loads == 3
    assert "no decision of a finished session" not in said.split("rehearsal:")[0] and "%" not in said      # no figure of the class was said
    t.sealed = []                                                            # and with every receipt gone
    assert _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")[0] == 1
    t.sealed = None                                                          # and with the table of the receipts gone
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "cannot be proven any more" in said and "nothing to follow" not in said
    assert len(t.ledger) == n + 2 and L.verify(t.ledger) == []               # marked once
    t.sealed = _sealed(E, BUY1())                                            # it answers again within ten sessions: the ledger goes on, and says that it was away
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and [r["event"] for r in t.ledger[n + 2:]] == ["answers", "ties"] and "0 stream(s) told again" in said and L.verify(t.ledger) == []


def test_l10_evidence_that_stays_away_is_withdrawn_for_good(monkeypatch, capsys):
    """Ruling Q1 of 81057265. Marked at once; after ten sessions of the exchange "withdrawn", and then it does not count when it comes back."""
    t, now, _said = _ledger(monkeypatch, capsys, (E, BUY1()))
    n = len(t.ledger)
    at = lambda k: dt.datetime.combine(DAYS[k], dt.time(23, 50), tzinfo=dt.timezone.utc)  # noqa: E731
    t.sealed = []
    for k, more in ((33, ["absent", "ties"]), (38, []), (43, ["withdrawn", "ties"]), (44, [])):
        before = len(t.ledger)
        rc, said = _run(monkeypatch, capsys, t, at(k), TFB_PAPER_LEDGER_WRITE="on")
        assert rc == 1 and [r["event"] for r in t.ledger[before:]] == more, (k, said)
    assert "stopped for good: the evidence of a decision has been away since %s" % DAYS[33].isoformat() in said and len(t.ledger) == n + 4 and L.verify(t.ledger) == []
    t.sealed = _sealed(E, BUY1())
    rc, said = _run(monkeypatch, capsys, t, at(45), TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "only a registered amendment goes on from there" in said and len(t.ledger) == n + 4


def test_l10_a_session_without_a_decision_never_gets_one_afterwards(monkeypatch, capsys):
    """Its second case: a session's receipt was left out and then put back: a purchase of an earlier day, and six streams told again."""
    later = DAYS[DAYS.index(E) + 2]
    t, now, _said = _ledger(monkeypatch, capsys, (later, BUY1(later)))
    held = {r["session"]: r["event"] for r in t.ledger if r["event"] in L.WITHOUT}
    assert held[E.isoformat()] == "missing" and later.isoformat() not in held and json.loads(next(r["body"] for r in t.ledger if r["event"] == "missing"))["why"]
    n, both = len(t.ledger), [*_sealed(E, BUY1()), *_sealed(later, BUY1(later))]
    t.sealed = both
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "a session that the ledger holds as without a decision has one now" in said and [r["event"] for r in t.ledger[n:]] == ["contradicted", "ties"] and t.loads == 3
    t.sealed = _sealed(later, BUY1(later))                                   # as it was: "an established contradiction stays blocked even if the evidence returns"
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "stopped for good: a session that the ledger holds as without a decision has one now" in said and len(t.ledger) == n + 2 and L.verify(t.ledger) == []
    t.ledger = t.ledger[:n]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and "0 new; 0 stream(s) told again" in said and len(t.ledger) == n
    two = [*_sealed(E, BUY1()), *_sealed(E, receipt(E, primary=[("KD2.US", "BUY")]))]      # two receipts sealed for one session: a conflict is no missing day
    t.sealed = [*two, *_sealed(later, BUY1(later))]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 1 and "for another cause" in said and [r["event"] for r in t.ledger[n:]] == ["contradicted", "ties"]


@pytest.mark.parametrize("gone,word", [("settings", "not those that it sealed last"), ("decision", "not those that it sealed last"), ("missing", "not those that it sealed last"),
                                       ("source", "not those that it sealed last"), ("ties", "are not one chain")])
def test_l10_a_tie_that_is_taken_away_is_not_made_again(gone, word, monkeypatch, capsys):
    """Its third case: the settings row was removed and the capital changed: the run ended well and told seven streams again."""
    t, now, _said = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = list(t.ledger)
    t.ledger = [r for r in whole if r is not next(x for x in whole if x["event"] == gone)]
    n = len(t.ledger)
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_START_SAR="800000")
    assert rc == 1 and word in said and len(t.ledger) == n and t.loads == 2 and "%" not in said.split("rehearsal:")[0]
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
    L.check(table, [r], {DAYS[DAYS.index(E) + 1].isoformat(): "missing"}, has, DAYS[33].isoformat())      # nothing wrong: it says nothing
    assert L.verify(ties + src + two) == ["the seals of the ledger's ties are not one chain"]                 # the first seal is gone
    assert "the ledger's ties are not those that it sealed last" in L.verify(ties + one + two)             # a tie that was sealed is gone
    assert "the ledger's ties are not those that it sealed last" in L.verify(table[1:])
    named = lambda r: dict(r, id=L._id(r))  # noqa: E731
    name_row = {"ref": "x", "revision": 0, "row_kind": "name", "decision_session": DAYS[DAYS.index(E) + 3].isoformat(), "session": "", "symbol": "KD9.US", "class": "of record", "event": "filled", "body": "{}"}
    name_row = named(name_row)
    assert L.verify(table + [dict(name_row, id="x")])[0] == "a row of the ledger does not say what it was written with"
    assert L.verify(table + [name_row]) == ["a row of the ledger follows a decision that is not bound", "a name of the ledger has no bound price source"]
    assert L.verify([name_row])[0] == "the ledger holds rows and nothing that binds them" and L.verify([]) == []
    assert "each class is verified by itself" in " ".join(L.verify(table + [named(dict(name_row, **{"class": "rehearsal"}))]))
    for every, without, settings, why in (([r], {}, has, "has one now, or is without one for another cause"), ([], {DAYS[DAYS.index(E) + 1].isoformat(): "missing"}, has, "cannot be proven"),
                                          ([dict(r, session=DAYS[DAYS.index(E) + 1].isoformat()), r], {}, has, "has one now"), ([r], {DAYS[DAYS.index(E) + 1].isoformat(): "conflict"}, has, "another cause"),
                                          ([dict(r, withdrawn={("primary", "KD1.US"): "x"})], {DAYS[DAYS.index(E) + 1].isoformat(): "missing"}, has, "another one"),
                                          ([], {}, dict(has, capital=1.0), "the settings are not those")):      # the settings are said first
        with pytest.raises(L.Unbound, match=why):
            L.check(table, every, without, settings, DAYS[33].isoformat())


# ---------------------------------------------------------------- L11: each class of evidence is a ledger of its own (P1-7 of 81057265)
def test_l11_a_decision_of_record_changes_nothing_of_the_rehearsal(monkeypatch, capsys):
    """A rehearsal's names were sized on the equity of the one portfolio, and a later decision of record changed that portfolio."""
    later = DAYS[DAYS.index(E) + 2]
    trial = receipt(E, primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], cls="rehearsal", prices={"KD2.US": 100.0})
    before = {"TFB_PAPER_REHEARSAL_FROM": "2026-11-02"}
    t, now, said = _ledger(monkeypatch, capsys, (E, trial), TFB_PAPER_LEDGER_FROM="2027-01-04", **before)      # the decisions of record have not begun
    assert {r["class"] for r in t.ledger} == {"rehearsal"} and "1 decision(s) (rehearsal)" in said and "of record: no decision of a finished session" in said
    first = [dict(r) for r in t.ledger]
    t.sealed = [*_sealed(E, trial), *_sealed(later, BUY1(later))]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", **before)
    assert rc == 0 and "rehearsal: %d row(s) written before; 0 new; 0 stream(s) told again" % len(first) in said, said
    assert t.ledger[: len(first)] == first                                     # not one row of the rehearsal moved
    mine = lambda c: [r for r in t.ledger if r["class"] == c]  # noqa: E731
    record = mine("of record")
    assert record and L.verify(record) == [] and L.verify(mine("rehearsal")) == []
    count = lambda rows_, e: sum(1 for r in rows_ if r["event"] == e)  # noqa: E731
    assert (count(record, "settings"), count(record, "decision"), count(record, "ties")) == (1, 1, 2) and count(mine("rehearsal"), "settings") == 1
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
    t, now, _said = _ledger(monkeypatch, capsys, (E, trial), TFB_PAPER_LEDGER_FROM="2027-01-04", TFB_PAPER_REHEARSAL_FROM="2026-11-02")
    n = len(t.ledger)
    t.sealed = [*_sealed(E, trial), *_sealed(later, BUY1(later))]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_REHEARSAL_FROM="2026-11-03")      # the rehearsals were begun from another day
    assert rc == 1 and "rehearsal: stopped: Unbound: the settings are not those that the ledger was begun with" in said
    assert "of record: appended" in said and len(t.ledger) > n and {r["class"] for r in t.ledger[n:]} == {"of record"} and [r for r in t.ledger[:n]] == [r for r in t.ledger if r["class"] == "rehearsal"]
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")          # as they were begun: both go on
    assert rc == 0 and "rehearsal: %d row(s) written before; 0 new" % n in said and "of record: appended 0 row(s)" in said
    assert L.CLASSES == ("of record", "rehearsal") and [r["class"] for r in L.receipts_of({E.isoformat(): [dict(json.loads(x["row_json"]), written_at=dr._micros(json.loads(x["row_json"])["written_at"])) for x in _sealed(E, trial)]}, "rehearsal")[0]] == ["rehearsal"]
    assert L.receipts_of({E.isoformat(): [dict(json.loads(x["row_json"]), written_at=dr._micros(json.loads(x["row_json"])["written_at"])) for x in _sealed(E, trial)]}, "of record") == ([], [])


# ---------------------------------------------------------------- L12: the other findings of 81057265
def split(k, ratio):
    return {"dividends": {}, "splits": {DAYS[k]: ratio}}


def steps(*parts):
    """Bars at each price from each day on, with the adjustment that the later ones ask: parts = ((day number, price, adjustment), ...)."""
    out = []
    for n, d in enumerate(DAYS[:60]):
        _k, price, adj = [x for x in parts if x[0] <= n][-1]
        out.append((d, price, price * 1.004, price * 0.996, price, adj))
    return out


def test_l12_a_horizon_settles_a_split_as_the_portfolio_does():
    """P1-1: 19 shares at 100, 1 for 25 at 2,500, then 2 for 1: held as 0.76 of a share, the horizon of five sessions said +99.64 %."""
    both = {"dividends": {}, "splits": {DAYS[27]: 1 / 25, DAYS[28]: 2.0}}
    m = market({"KD1.US": name(steps((0, 100, 50.0), (27, 2500, 2.0), (28, 2500, 1.0)), events=both)})
    fee, free = float(P.fee_of(19, P.RULES)), dict(X, fee_min=0.0, fee_per_share=0.0)
    assert L.held_return("KD1.US", m, E, 100.0, 19, 5, X) == pytest.approx(1900 / (1900 + fee) - 1, abs=1e-12)      # 0.76 x 2,500 paid at that open, and nothing read or sold after it
    assert L.held_return("KD1.US", m, E, 100.0, 19, 5, free) == 0.0
    gone = m._replace(names={"KD1.US": name([r for r in steps((0, 100, 50.0), (27, 2500, 2.0)) if r[0] <= DAYS[27]], events=both)})
    assert L.held_return("KD1.US", gone, E, 100.0, 19, 5, free) == 0.0                                              # no later price is asked for
    kept = market({"KD1.US": name(steps((0, 100, 3.0), (27, 300, 1.0)), events=split(27, 1 / 3))})
    assert L.held_return("KD1.US", kept, E, 100.0, 20, 5, free) == 0.0                                              # 6 shares and two thirds of one
    got = P.run("primary", [{"withdrawn": None, "session": E.isoformat(), "source": "primary", "symbol": "KD1.US", "rank": 1, "qty": 20, "limit": 101.0, "stop": 92.0, "fault": ""}], kept, 100000.0,
                DAYS[30], dict(P.RULES, share_of_volume=1.0, fee_min=0.0, fee_per_share=0.0, slip=0.0, floor_pct=0.0, positions=None, name_pct=None, loss_pct=None, loss_all_pct=None))
    assert got["values"][DAYS[30].isoformat()] == 100000.0


def test_l12_the_ticket_is_sized_exactly():
    """P1-5: equity 20,892.01, entry 108.75: 19 shares with the commission cost 2,089.201, a tenth of it exactly - and the ticket was 18."""
    n = {"session": E.isoformat(), "source": "primary", "symbol": "KD1.US", "decision": "BUY", "usd": True, "issued": True, "entry": 108.75, "price": None}
    m = market(names(**{"KD1.US": name(flat(108.75))}))
    for equity in (20892.01, Decimal("20892.01")):
        got = L.ticket(n, m, equity, X)
        assert (got["qty"], got["limit"]) == (19, 109.8375) and 19 * Decimal("109.8375") + P.fee_of(19, X) == Decimal("2089.201")
    assert L.ticket(n, m, Decimal("20892.00"), X)["qty"] == 18
    book = L.compute([receipt(primary=[("KD1.US", "BUY")])], market(names("KD1.US")), 20000.0, DAYS[30])["books"][("primary", "primary")]
    before = L.equity_before(book, DAYS[29].isoformat(), 20000.0)
    assert isinstance(before, Decimal) and float(before) == book["values"][DAYS[28].isoformat()]


def test_l12_a_source_is_judged_by_bars_that_can_be_used():
    """P1-6: the deep history had the entry's bar without its adjustment: it was counted, and the name was bound to it."""
    need, deep = DAYS[5:26], RAW(DAYS[:40])
    assert L.choose({"deep": deep, "research": RAW(DAYS[:30])}, [], need) == "deep"
    for key, bad in (("adj_close", None), ("volume", None), ("low", None), ("close", None)):
        hurt = [dict(r, **({key: bad} if r["date"] == E.isoformat() else {})) for r in deep]
        assert L.choose({"deep": hurt, "research": RAW(DAYS[:30])}, [], need) == "research", key


def test_l12_a_source_is_bound_with_the_first_decision_that_is_told(monkeypatch, capsys):
    """P1-6: KD2's decision is a session later, its deep history ends the day before it and the research one a day after that. The first run
    told KD1 alone, and bound KD2 to the research tables; a first run on the final evidence follows it on the deep history."""
    later = DAYS[26]
    bar = lambda sym, src, days: [{"source": src, "symbol": sym, "date": d.isoformat(), "open": 100, "high": 100.5, "low": 99.5, "close": 100, "adj_close": 100, "volume": 1e6} for d in days]  # noqa: E731
    rest = [*bar("KD1.US", "deep", DAYS[:60]), *bar(L.SPY, "deep", DAYS[:60])]
    first, whole = [*rest, *bar("KD2.US", "deep", DAYS[:25]), *bar("KD2.US", "research", DAYS[:26])], [*rest, *bar("KD2.US", "deep", DAYS[:60]), *bar("KD2.US", "research", DAYS[:26])]
    sealed = [*_sealed(E, BUY1()), *_sealed(later, receipt(later, primary=[("KD2.US", "BUY")]))]
    at = lambda k: dt.datetime.combine(DAYS[k], dt.time(23, 50), tzinfo=dt.timezone.utc)  # noqa: E731
    t = Tables(sealed, first)
    rc, said = _run(monkeypatch, capsys, t, at(26), TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and {r["symbol"] for r in t.ledger if r["event"] == "source"} == {"KD1.US"}, said      # no return has passed yet: nothing was measured on the index
    assert not [r for r in t.ledger if r["symbol"] == "KD2.US"] and [str(r["session"]) for r in t.ledger if r["event"] == "decision"] == [E.isoformat(), later.isoformat()]      # its decision is bound the same evening (P1-1 of 1724b16a)
    t.bars = whole
    assert _run(monkeypatch, capsys, t, at(33), TFB_PAPER_LEDGER_WRITE="on")[0] == 0
    alone = Tables(sealed, whole)
    assert _run(monkeypatch, capsys, alone, at(33), TFB_PAPER_LEDGER_WRITE="on")[0] == 0
    said_of = lambda tb: {(r["ref"], r["body"]) for r in tb.ledger if r["row_kind"] in ("name", "portfolio") or r["event"] == "source"}  # noqa: E731
    assert said_of(t) == said_of(alone) and [body(r) for r in t.ledger if r["event"] == "source" and r["symbol"] == "KD2.US"] == [{"source": "deep"}]


@pytest.mark.parametrize("was,now,stays", [
    ((0.01, 0.02), (None, 0.02), True), ((0.01, None), (None, None), True), ((None, 0.02), (0.01, None), True), ((0.01, None), (None, 0.02), True),
    ((0.01, None), (0.01, 0.02), False), ((None, None), (0.01, None), False), ((0.01, None), (0.03, None), False)])
def test_l12_each_figure_has_evidence_of_its_own(was, now, stays):
    """P1-9: the row lacked the index, so it was taken for one that may lose the share's own return as well."""
    row = lambda v: {"ref": "a", "revision": 0, "row_kind": "name", "decision_session": E.isoformat(), "session": DAYS[30].isoformat(), "source": "primary", "way": "one convention", "symbol": "KD1.US",  # noqa: E731
                     "event": "after_5", "class": "of record", "body": json.dumps({"net": v[0], "spy": v[1], "sessions": 5})}
    held = []
    new = L.to_append([dict(row(was), id="x")], [row(now)], DAYS[40].isoformat(), held)
    assert (new == [] and [w for _k, w in held] == ["evidence that an earlier run had is missing"]) if stays else (len(new) == 2 and not held)


def test_l12_the_plan_s_own_entry_decides_what_a_name_that_waits_would_have_cost():
    """P1-11: a dividend that the provider calls special: a pick stood at 98.98 and the same name in the pipeline at 101.00."""
    paid = {"dividends": {E: [(Decimal("2"), "special")]}, "splits": {}}
    day = name([(d, *((100, 100.4, 99.6, 100, 0.98) if d < E else (98, 98.4, 97.6, 98, 1.0))) for d in DAYS], events=paid)
    m = market({"KD1.US": day, "KD2.US": day, "KD3.US": day, L.SPY: name(flat())})
    row = {"Entry": 100.0, "Kind": "PIPELINE"}
    r = receipt(primary=[("KD1.US", "BUY", {"Entry": 98.0, "Zone High": 98.98, "Kind": "PICK"}), ("KD2.US", "NO BUY", row)], prices={"KD2.US": 100.0}, planned={"KD2.US": 98.0})
    assert [L.ticket(n, m, 20000.0, X)["limit"] for n in L.names_of(r)] == [98.98, 98.98]
    for cut, why in ((None, "the plan sealed no entry of the name"), ({"entry": None}, "the plan had no price for the name"), ({"entry": 0}, "the plan had no price"), ("x", "the plan had no price")):
        with pytest.raises(L.xr.Unresolved, match=why):
            L.ticket(dict(L.names_of(r)[1], planned=cut), m, 20000.0, X)


# ---------------------------------------------------------------- L13: the market's states (P1-10 of 81057265)
def _chart(closes, last=DAYS[33], none=()):
    from scripts import us_sessions as u
    days, d = [], last
    while len(days) < len(closes):
        if u.is_session(d):
            days.append(d)
        d -= dt.timedelta(days=1)
    days = days[::-1]
    ts = [int(dt.datetime(x.year, x.month, x.day, 14, 30, tzinfo=dt.timezone.utc).timestamp()) for x in days]
    v = [None if x in none else c for x, c in zip(days, closes)]
    return {"chart": {"result": [{"meta": {"symbol": "X", "gmtoffset": -18000}, "timestamp": ts, "indicators": {"quote": [{"open": v, "high": v, "low": v, "close": v, "volume": [1] * len(v)}], "adjclose": [{"adjclose": v}]}}]}}


def _opener(spy, vix):
    import contextlib
    import io

    def open_(req, timeout):
        got = vix if "VIX" in req.full_url else spy
        if got is None:
            raise OSError("no answer")
        return contextlib.closing(io.BytesIO(json.dumps(got).encode()))
    return open_


def test_l13_the_reading_is_the_live_rule_s_own(monkeypatch):
    from scripts import market_regime as mr
    monkeypatch.setattr(mr, "_SLEEP", lambda s: None)
    now = dt.datetime.combine(DAYS[33], dt.time(23, 50), tzinfo=dt.timezone.utc)
    spy, vix = _chart([400 + (n % 7) - (30 if n > 380 else 0) for n in range(400)]), _chart([18 + n % 9 for n in range(400)])
    ours, live = L.read_market(now, _opener(spy, vix)), mr.read_states(now, _opener(spy, vix))
    assert ours["ok"] and all(ours[k] == live[k] for k in ("by_day", "fund_days", "vix_days", "fund_unadjusted")) and set(ours["inputs"]) == set(ours["by_day"])
    one = ours["inputs"][DAYS[33]]
    assert one["fund_closes"] == 250 and len(one["fund_sha256"]) == 64 and one["vix_close"] == 18 + 399 % 9 and one["figures"]["r1"] is not None
    assert L.read_market(now + dt.timedelta(days=9), _opener(spy, vix))["ok"] is False and L.read_market(now, _opener(None, vix))["ok"] is False


def test_l13_a_state_is_bound_once_and_one_without_its_vix_is_waited_for(monkeypatch):
    from scripts import market_regime as mr
    monkeypatch.setattr(mr, "_SLEEP", lambda s: None)
    now = dt.datetime.combine(DAYS[33], dt.time(23, 50), tzinfo=dt.timezone.utc)
    spy = _chart([400 + n * 0.1 for n in range(400)])
    storm = [15.0] * 390 + [30.0] * 10
    whole = L.read_market(now, _opener(spy, _chart(storm)))
    days = DAYS[24:34]
    states, reach, rows_, other = L.state_rows([], whole, days, DAYS[33], "of record", "t")
    assert reach == DAYS[33] and len(rows_) == 10 and other == 0 and {v["state"] for v in states.values()} == {"shock"} and set(states) == set(days)
    said = body(rows_[0])
    assert said["state"]["label"] == "stress" and said["inputs"]["vix_close"] == 30.0 and said["read_at"] == "t" and "market_regime.py 1." in said["rule"]
    # the VIX does not answer: every state still reads, as another one ...
    blind = L.read_market(now, _opener(spy, None))
    assert blind["ok"] and {blind["by_day"][d]["state"] for d in days} == {"calm"}
    again, reach, new, other = L.state_rows(rows_, blind, days, DAYS[33], "of record", "u")
    assert again == states and reach == DAYS[33] and new == []                 # ... and moves nothing that was bound
    assert L.state_rows([], blind, days, DAYS[33], "of record", "u")[:3] == ({}, DAYS[24] - dt.timedelta(days=1), [])      # nor is it bound: the ledger waits for it
    part = L.state_rows(rows_[:4], blind, days, DAYS[33], "of record", "u")
    assert part[1] == DAYS[27] and len(part[0]) == 4 and part[2] == []
    # other closes today: said, and not used
    calm = L.read_market(now, _opener(spy, _chart([15.0] * 400)))
    assert L.state_rows(rows_, calm, days, DAYS[33], "of record", "v")[0] == states and L.state_rows(rows_, calm, days, DAYS[33], "of record", "v")[3] == 10
    # one that has not come after ten sessions is bound as not read, and stays so
    hole = L.read_market(now, _opener(spy, _chart(storm, none={DAYS[20]})))
    late = DAYS[19:34]
    states, reach, rows_, _o = L.state_rows([], hole, late, DAYS[33], "of record", "t")
    assert reach == DAYS[33] and DAYS[20] not in states and body(rows_[1])["state"] is None and "the VIX has no close" in body(rows_[1])["why"]
    assert DAYS[20] not in L.state_rows(rows_, L.read_market(now, _opener(spy, _chart(storm))), late, DAYS[33], "of record", "u")[0]


def test_l13_the_run_keeps_the_stop_that_the_bound_state_gave(monkeypatch, capsys):
    """An answer that turned the states of the days told moves nothing; a day that has none yet ends what is told."""
    t, now, said = _ledger(monkeypatch, capsys, (E, BUY1()))
    n = len(t.ledger)
    assert "the market's states to %s" % DAYS[33].isoformat() in said
    t.states = {"ok": True, "by_day": {d: {"state": "calm", "rising": False} for d in DAYS}}
    rc, said = _run(monkeypatch, capsys, t, now, TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and "10 bound state(s) of the market read otherwise today" in said and "0 new; 0 stream(s) told again" in said and len(t.ledger) == n
    t.states = {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS if d <= DAYS[34]}}
    rc, said = _run(monkeypatch, capsys, t, dt.datetime.combine(DAYS[36], dt.time(23, 50), tzinfo=dt.timezone.utc), TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and "prices are whole to %s, the market's states to %s" % (DAYS[36], DAYS[34]) in said and max(str(r["session"]) for r in t.ledger if r["row_kind"] == "portfolio") == DAYS[34].isoformat()
    less = [r for r in t.ledger if r["event"] != "state"]
    assert "a close of the ledger has no bound state of the market" in L.verify(less) and L.verify(t.ledger) == []


# ---------------------------------------------------------------- L14: evidence that goes and comes (ruling Q2), and the P2s
def test_l14_a_stream_s_evidence_is_marked_withdrawn_and_answers():
    key, day = ("name", "of record", "primary", "one convention", E.isoformat(), "KD1.US"), lambda k: DAYS[k].isoformat()
    table = L.evidence_rows([], [(key, "why")], day(30))
    assert [(r["event"], r["symbol"], r["session"], body(r)["since"]) for r in table] == [("absent", "KD1.US", day(30), day(30))] and set(table[0]) == {c["name"] for c in L.SCHEMA} - {"written_at", "run_id", "script_version"}
    assert L.evidence_rows(table, [(key, "why")], day(30)) == [] and L.evidence_rows(table, [(key, "why")], day(39)) == [] == list(L.shut_streams(table, day(39), day(39)))
    back = L.evidence_rows(table, [], day(39))
    assert [r["event"] for r in back] == ["answers"] and L.evidence_rows(table + back, [], day(43)) == [] and L.shut_streams(table + back, day(43), day(43)) == {}
    twice = L.evidence_rows(table + back, [(key, "why")], day(44))
    assert [(r["event"], body(r)["since"]) for r in twice] == [("absent", day(44))] and len({r["id"] for r in table + back + twice}) == 3
    assert L.to_append(table + back, []) == [] and L.verify([]) == []


def test_l14_a_stream_answers_where_it_was_measured_to_and_not_before():
    """P1-2 of 1724b16a: how far the evidence had reached is on the mark: the last session of what stands, or of the run that marked it."""
    key, day = ("name", "of record", "primary", "one convention", E.isoformat(), "KD1.US"), lambda k: DAYS[k].isoformat()
    row = {"ref": "a", "revision": 0, "row_kind": "name", "decision_session": key[4], "session": day(29), "source": key[2], "way": key[3], "symbol": key[5], "event": "after_5", "class": key[1], "body": "{}"}
    for through, reached in ((26, 29), (33, 33)):
        table = [dict(row, id=L._id(row))]
        table += L.evidence_rows(table, [(key, "why")], day(34), day(through))
        assert body(table[1])["reached"] == day(reached) and str(table[1]["session"]) == day(34)
        assert list(L.shut_streams(table, day(35), day(reached - 1))) == [key] and L.shut_streams(table, day(35), day(reached)) == {}


@pytest.mark.parametrize("there", [True, False])
def test_l14_after_ten_sessions_a_stream_is_withdrawn_for_good(there):
    """P1-2 of 1724b16a: whether it came back that day or not, and whatever comes after."""
    key, day = ("name", "of record", "primary", "one convention", E.isoformat(), "KD1.US"), lambda k: DAYS[k].isoformat()
    table = L.evidence_rows([], [(key, "why")], day(30))
    assert list(L.shut_streams(table, day(40), day(40))) == [key]
    gone = L.evidence_rows(table, [] if there else [(key, "why")], day(40))
    assert [(r["event"], body(r)["since"], r["session"]) for r in gone] == [("withdrawn", day(30), day(40))]
    for k in (41, 59):
        assert L.evidence_rows(table + gone, [], day(k)) == L.evidence_rows(table + gone, [(key, "why")], day(k)) == [] and list(L.shut_streams(table + gone, day(k), day(k))) == [key]


def test_l14_no_figure_is_said_of_what_lacks_its_evidence():
    r = receipt(primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], prices={"KD2.US": 100.0})
    got = L.compute([r], market(names("KD1.US", "KD2.US")), 20000.0, DAYS[30])
    plain = "\n".join(L.summary(got, [r], [], []))
    assert "names, of record, primary, not recommended" in plain and "primary, primary, 20" in plain
    away = [(("name", "of record", "primary", "one convention", E.isoformat(), "KD2.US"), "w"), (("portfolio", "of record", "primary", "primary"), "w")]
    said = "\n".join(L.summary(got, [r], [], [], away))
    assert "names, of record, primary, not recommended" not in said and "primary, primary: no figure is said today: w" in said and "left out of what follows: 1" in said and "names, of record, primary, recommended" in said


def test_l14_the_read_back_holds_the_time_of_the_writing():
    one = dict({k["name"]: "a" for k in L.SCHEMA}, revision=0, written_at="2026-11-06T09:41:00.000001Z")
    assert L.read_back([dict(one)], [one]) and not L.read_back([dict(one, written_at="2026-11-06T09:41:00.000002Z")], [one])
    src = (ROOT / "scripts" / "paper_ledger.py").read_text(encoding="utf-8")
    assert "FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%E6SZ', written_at)" in src


@pytest.mark.parametrize("ends,names_,fine", [(["failed", ""], 2, True), (["done"], 1, True), ([""], 1, False), (["failed"] * 4, 4, False)])
def test_l14_a_load_that_failed_for_good_goes_in_under_the_next_name(monkeypatch, ends, names_, fine):
    from scripts import archive_to_bigquery as bq
    seen, left = [], list(ends)

    def load(*a):
        seen.append(a[7])
        if not (left and left[0] == "" and len(seen) > 1):
            raise RuntimeError("load paper_ledger: start 409 Already Exists: Job p:US.x")
    monkeypatch.setattr(bq, "_load", load)
    monkeypatch.setattr(L, "_ended", lambda tables, job: left.pop(0))
    t = Tables([], [], ledger=[])
    if fine:
        L.append(t, [{"id": "a"}])
    else:
        with pytest.raises(RuntimeError, match="being loaded by another run|failed under every name"):
            L.append(t, [{"id": "a"}])
    assert len(seen) == names_ and len(set(seen)) == names_ and all(x.startswith(seen[0]) for x in seen)


def test_l14_how_a_job_ended_is_read_from_its_record():
    said = lambda code, status: type("T", (), {"project": "p", "location": "US", "session": type("S", (), {"get": lambda self, url, timeout: type("R", (), {"status_code": code, "json": lambda self: {"status": status}})()})()})  # noqa: E731
    for code, status, want in ((200, {"state": "DONE"}, "done"), (200, {"state": "DONE", "errorResult": {"message": "x"}}, "failed"), (200, {"state": "RUNNING"}, ""), (404, {}, "")):
        assert L._ended(said(code, status), "j") == want


def test_l14_a_half_day_is_over_at_its_own_close():
    at = lambda *a: L.last_session(dt.datetime(*a, tzinfo=dt.timezone.utc))  # noqa: E731
    assert at(2026, 12, 24, 17, 59) == "2026-12-23" and at(2026, 12, 24, 18, 0) == "2026-12-24" and at(2026, 12, 24, 19, 0) == "2026-12-24"
    assert at(2026, 12, 23, 20, 59) == "2026-12-22" and at(2026, 12, 23, 21, 0) == "2026-12-23" and at(2026, 12, 25, 22, 0) == "2026-12-24" and at(2026, 12, 28, 14, 0) == "2026-12-24"


# ----------------------------------------------------------------------------- L15: a name that no source has a price of
@pytest.mark.parametrize("sym", ["QQZ.US", "QQ Z"])
def test_l15_a_name_without_any_price_stops_nothing(sym, monkeypatch, capsys):
    """The finding of the automatic review of 4eeb1055: a passed-over name without one stored bar was told "not measurable", was bound to no
    source - there is none - and the ledger's own check then stopped the class on every later run, also after its prices had come."""
    bar = lambda s, days: [{"source": "deep", "symbol": s, "date": d.isoformat(), "open": 100, "high": 100.5, "low": 99.5, "close": 100, "adj_close": 100, "volume": 1e6} for d in days]  # noqa: E731
    at = lambda k: dt.datetime.combine(DAYS[k], dt.time(23, 50), tzinfo=dt.timezone.utc)  # noqa: E731
    r = receipt(E, primary=[("KD1.US", "BUY"), (sym, "PIPELINE")], prices={sym: 100.0})
    t = Tables(_sealed(E, r), [*bar("KD1.US", DAYS[:60]), *bar(L.SPY, DAYS[:60])])
    rc, said = _run(monkeypatch, capsys, t, at(33), TFB_PAPER_LEDGER_WRITE="on")
    mine = [x for x in t.ledger if x["symbol"] == sym]
    assert rc == 0 and [x["event"] for x in mine if x["row_kind"] == "name"] == ["not_measurable"] and not [x for x in mine if x["event"] == "source"], said
    assert L.verify(t.ledger) == []
    n = len(t.ledger)
    rc, said = _run(monkeypatch, capsys, t, at(34), TFB_PAPER_LEDGER_WRITE="on")
    assert rc == 0 and "stopped" not in said and L.verify(t.ledger) == [] and not [x for x in t.ledger[n:] if x["symbol"] == sym]      # the others go on, and it is told once
    t.bars = [*t.bars, *bar(sym, DAYS[:60])]                                  # its history is stored later
    n = len(t.ledger)
    rc, said = _run(monkeypatch, capsys, t, at(35), TFB_PAPER_LEDGER_WRITE="on")
    later = [x for x in t.ledger[n:] if x["symbol"] == sym]
    assert rc == 0 and L.verify(t.ledger) == [], said
    if sym == "QQZ.US":                                                       # it is bound to that source and told again, as a revision that says so
        assert [body(x) for x in later if x["event"] == "source"] == [{"source": "deep"}] and "filled" in [x["event"] for x in later] and [x for x in later if x["row_kind"] == "revision"]
    else:                                                                     # what is no symbol has no prices anywhere
        assert not later


def test_l15_a_measured_name_still_needs_its_source(monkeypatch, capsys):
    t, _now, _said = _ledger(monkeypatch, capsys, (E, receipt(E, primary=[("KD1.US", "BUY"), ("KD2.US", "PIPELINE")])))
    assert L.verify(t.ledger) == []
    without = [r for r in t.ledger if not (r["event"] == "source" and r["symbol"] == "KD1.US")]
    assert "a name of the ledger has no bound price source" in L.verify(without)


# ---------------------------------------------------------------- L15: after ChatGPT's review of 1724b16a (the reviewer's own cases: tests/test_paper_review_1724b16a.py)
AT = lambda k: dt.datetime.combine(DAYS[k], dt.time(23, 50), tzinfo=dt.timezone.utc)  # noqa: E731
OTHER = lambda day=E, **kw: receipt(day, primary=[("KD2.US", "BUY")], **kw)  # noqa: E731


def _on(monkeypatch, capsys, t, k):
    return _run(monkeypatch, capsys, t, AT(k), TFB_PAPER_LEDGER_WRITE="on")


def _events(t, kind, cls="of record"):
    return [r["event"] for r in t.ledger if r["row_kind"] == kind and r["class"] == cls and r["event"] in ("absent", "answers", "withdrawn", "contradicted")]


def test_l15_a_conflict_of_one_class_is_none_of_the_other(monkeypatch, capsys):
    """P1-1: "Separate classes before validating receipts", in both directions."""
    trial = lambda r: dict(r, **{"class": "rehearsal"})  # noqa: E731
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()), (E, trial(BUY1())))
    good = list(t.sealed)
    for extra, hurt, whole in ((trial(OTHER()), "rehearsal", "of record"), (OTHER(), "of record", "rehearsal")):
        t.sealed = good + _sealed(E, extra)
        rc, said = _on(monkeypatch, capsys, t, 33)
        assert rc == 1 and "%s: stopped: Unbound: a decision that the ledger follows is another one now" % hurt in said and "%s: appended 0 row(s)" % whole in said, said
        assert _events(t, "bound", hurt) == ["contradicted"] and _events(t, "bound", whole) == []
        t.ledger = [r for r in t.ledger if r["class"] == whole or r["event"] not in ("contradicted",)]
        t.ledger = t.ledger[:-1]                                              # the stop and its seal are taken back for the other direction
        assert L.verify([r for r in t.ledger if r["class"] == hurt]) == []


HAD = {"class": "of record", "kind": "economic", "receipts": {"primary": "r1", "rebound_list": "r1"}, "days": {"primary": "BUY", "rebound_list": "NO BUY"}, "withdrawn": [["primary", "KD1.US", "2026-11-05T14:00:00+00:00"]]}


@pytest.mark.parametrize("name,today,sort", [
    ("as it was", {}, ""), ("nothing answers", None, "absent"), ("one source's proof is away", {"receipts": {"rebound_list": "r1"}, "kind": "technical", "days": {"primary": "technical", "rebound_list": "NO BUY"}}, "absent"),
    ("the proof of a withdrawal is away", {"withdrawn": []}, "absent"), ("another receipt", {"receipts": {"primary": "r2", "rebound_list": "r1"}}, "contradiction"),
    ("another receipt, and the other's proof is away", {"receipts": {"primary": "r2"}}, "contradiction"), ("one more receipt", {"receipts": {"primary": "r1", "rebound_list": "r1", "technical": "r3"}}, "contradiction"),
    ("one more receipt, and a proof is away", {"receipts": {"primary": "r1", "technical": "r3"}}, "contradiction"), ("a withdrawal that was not there, and a proof is away", {"receipts": {"rebound_list": "r1"}, "withdrawn": [["rebound_list", "KD2.US", "2026-11-05T14:00:00+00:00"]]}, "contradiction"),
    ("another withdrawal", {"withdrawn": HAD["withdrawn"] + [["primary", "KD2.US", "2026-11-05T14:00:00+00:00"]]}, "contradiction"), ("a withdrawal of another time", {"withdrawn": [["primary", "KD1.US", "2026-11-05T14:05:00+00:00"]]}, "contradiction"),
    ("of another class", {"class": "rehearsal"}, "contradiction"), ("other words under the same names", {"days": {"primary": "NO BUY", "rebound_list": "NO BUY"}}, "contradiction")])
def test_l15_what_is_missing_is_no_contradiction(name, today, sort):
    """P1-1: "Distinguish missing proof from contradictory proof"."""
    assert L.against(HAD, None if today is None else dict(HAD, **today)) == sort, name


def test_l15_a_technical_receipt_is_bound_by_its_name(monkeypatch, capsys):
    """A day that was technical first and economic later has both receipts; a proof that goes is missing, another receipt is a contradiction."""
    def technical(word):
        doc = receipt(E, kind="technical")
        doc["sources"]["primary"]["faults"] = [word]
        parts = [json.loads(v["row_json"]) for v in _sealed(E, doc)]
        return [{"row_json": json.dumps(dict(x, kind="technical"))} for x in parts if x["row_kind"] == "body" or x["kind"] == "primary"]
    first, whole = technical("the cut was not ready"), _sealed(E, BUY1())
    t = Tables(first + whole, _ledger(monkeypatch, capsys, (E, BUY1()))[0].bars)
    assert _on(monkeypatch, capsys, t, 33)[0] == 0
    said = body(next(r for r in t.ledger if r["event"] == "decision"))
    assert said["receipts"]["technical"] == json.loads(first[0]["row_json"])["receipt_id"] != said["receipts"]["primary"] == said["receipts"]["rebound_list"]
    t.sealed = whole
    assert _on(monkeypatch, capsys, t, 34)[0] == 1 and _events(t, "bound") == ["absent"]
    t.sealed = first + whole
    assert _on(monkeypatch, capsys, t, 35)[0] == 0 and _events(t, "bound") == ["absent", "answers"]
    t.sealed = technical("the prices were not whole") + whole
    assert _on(monkeypatch, capsys, t, 36)[0] == 1 and _events(t, "bound") == ["absent", "answers", "contradicted"]


def test_l15_a_decision_is_bound_on_its_own_evening(monkeypatch, capsys):
    """P1-1: "Bind completed decisions ... independently of price readiness" - also the first one, with no price of it stored yet."""
    whole = _ledger(monkeypatch, capsys, (E, BUY1()))[0].bars
    t = Tables(_sealed(E, BUY1()), [x for x in whole if x["date"] < E.isoformat()])
    rc, said = _on(monkeypatch, capsys, t, DAYS.index(E))
    assert rc == 0 and "no decision's session has its prices yet" in said and "%" not in said
    assert [str(r["session"]) for r in t.ledger if r["event"] == "decision"] == [E.isoformat()] and not [r for r in t.ledger if r["row_kind"] in ("name", "portfolio", "evidence") or r["event"] == "source"] and L.verify(t.ledger) == []
    t.sealed = []
    assert _on(monkeypatch, capsys, t, DAYS.index(E) + 1)[0] == 1 and _events(t, "bound") == ["absent"]
    t.sealed, t.bars = _sealed(E, BUY1()), whole
    assert _on(monkeypatch, capsys, t, DAYS.index(E) + 2)[0] == 0 and _events(t, "bound") == ["absent", "answers"] and any(r["event"] == "filled" for r in t.ledger)


@pytest.mark.parametrize("back,rc,events", [(42, 0, ["absent", "answers"]), (43, 1, ["absent", "withdrawn"]), (59, 1, ["absent", "withdrawn"])])
def test_l15_a_proof_that_comes_back_after_its_time_is_not_accepted(monkeypatch, capsys, back, rc, events):
    """P1-2: "Apply the elapsed exchange-session deadline before accepting restoration" - with no run in between."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.sealed = []
    assert _on(monkeypatch, capsys, t, 33)[0] == 1
    t.sealed = _sealed(E, BUY1())
    got, said = _on(monkeypatch, capsys, t, back)
    assert (got, _events(t, "bound")) == (rc, events) and L.verify(t.ledger) == []
    if rc:
        assert "came back after more than 10 sessions" in said and "%" not in said.split("rehearsal:")[0] and "stopped for good" in _on(monkeypatch, capsys, t, 59)[1]


def _short(bars, k, sym="KD1.US"):
    return [x for x in bars if x["symbol"] != sym or x["date"] <= DAYS[k].isoformat()]


@pytest.mark.parametrize("k", [20, 25, 26, 32])
def test_l15_a_shorter_history_is_missing_evidence_and_shows_no_restoration(monkeypatch, capsys, k):
    """P1-2: "A shorter history cannot demonstrate restoration. Date the evidence assessment by the last completed session"."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole, n = t.bars, len(t.ledger)
    t.bars = _short(whole, k)
    rc, said = _on(monkeypatch, capsys, t, 34)
    marks = [r for r in t.ledger[n:] if r["row_kind"] == "evidence"]
    assert rc == 0 and marks and {(r["event"], str(r["session"])) for r in marks} == {("absent", DAYS[34].isoformat())}
    away = {tuple(body(r)["stream"]) for r in marks}
    assert ("portfolio", "of record", "primary", "primary") in away and not [r for r in t.ledger[n:] if r["row_kind"] in ("name", "portfolio", "revision") and L.stream_of(r) in away]      # (a history of before the ten sessions is waited for no longer: the other list's portfolio goes on)
    assert L.verify(t.ledger) == [] and not [r for r in t.ledger[n:] if r["event"] == "missing" and r["session"] <= DAYS[33].isoformat()]
    t.bars = _short(whole, k + 1) if k < 32 else t.bars                         # longer than the last one, and still short of what stands
    _on(monkeypatch, capsys, t, 35)
    assert "answers" not in _events(t, "evidence")
    t.bars = whole
    assert _on(monkeypatch, capsys, t, 36)[0] == 0
    last = {tuple(m["stream"]): m["event"] for m in L._marks(t.ledger).values()}
    assert last and set(last.values()) == {"answers"} and {str(r["session"]) for r in t.ledger if r["event"] == "answers"} == {DAYS[36].isoformat()}
    alone = Tables(t.sealed, whole)
    assert _on(monkeypatch, capsys, alone, 36)[0] == 0
    said_of = lambda tb: {(r["ref"], r["revision"], r["body"]) for r in tb.ledger if r["row_kind"] in ("name", "portfolio")}  # noqa: E731
    assert said_of(t) == said_of(alone)                                       # and nothing that was told differs from a ledger that never missed it


def test_l15_a_stream_that_was_withdrawn_is_told_no_more(monkeypatch, capsys):
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = t.bars
    t.bars = _short(whole, 26)
    assert _on(monkeypatch, capsys, t, 34)[0] == 0
    away = {k for k, m in L._marks(t.ledger).items() if m["event"] == "absent"}
    t.bars = whole
    n = len(t.ledger)
    rc, said = _on(monkeypatch, capsys, t, 45)                                # twelve sessions later, whole again
    assert rc == 0 and {k for k, m in L._marks(t.ledger).items() if m["event"] == "withdrawn"} == away and "it is withdrawn, and what was measured stands" in said
    assert not [r for r in t.ledger[n:] if r["row_kind"] in ("name", "portfolio", "revision") and L.stream_of(r) in away] and L.verify(t.ledger) == []


def test_l15_a_name_is_bound_to_a_source_with_the_first_thing_that_is_measured_of_it(monkeypatch, capsys):
    """P1-3: "Require usable observations within the permitted source-selection window before binding". One usable day is no measurement."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole, t.ledger = t.bars, None
    t.bars = [x if x["symbol"] != "KD1.US" or x["date"] == DAYS[10].isoformat() else dict(x, adj_close=None) for x in whole]
    rc, said = _on(monkeypatch, capsys, t, 33)
    assert rc == 0 and not [r for r in t.ledger if r["event"] == "source"] and [r["event"] for r in t.ledger if r["row_kind"] == "name"] == ["not_measurable"] and L.verify(t.ledger) == []
    t.bars = t.bars + [dict(x, source="research") for x in whole if x["symbol"] == "KD1.US"]
    assert _on(monkeypatch, capsys, t, 34)[0] == 0
    assert [body(r)["source"] for r in t.ledger if r["event"] == "source" and r["symbol"] == "KD1.US"] == ["research"] and [r["revision"] for r in t.ledger if r["event"] == "filled"] == [1]


def test_l15_no_source_without_a_usable_day_in_the_window():
    need, day = DAYS[5:26], lambda d, **kw: dict({"date": d.isoformat(), "open": 100, "high": 101, "low": 99, "close": 100, "adj_close": 100, "volume": 1e6}, **kw)
    good, blind, late = [day(d) for d in DAYS[:30]], [day(d, adj_close=None) for d in DAYS[:30]], [day(d) for d in DAYS[26:40]]
    assert L.choose({"deep": blind}, [], need) is L.choose({"deep": late}, [], need) is L.choose({"deep": blind}, need[:3], need) is None      # a day without trading is no observation of a price
    assert L.choose({"deep": blind, "research": good}, [], need) == L.choose({"deep": late, "research": good}, [], need) == "research" and L.choose({"deep": good, "research": good}, [], need) == "deep"
    assert L.one_source({"deep": late}, [], None, need) is L.one_source({}, [], None, need) is None      # P1-2 of 7293e9cf: no price of a source that cannot be chosen is anybody's


def test_l15_the_index_that_is_missing_is_said_beside_the_share_s_own_result(monkeypatch, capsys):
    """P1-3: "Preserve its measurable result and identify the missing benchmark separately"."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole, t.ledger = t.bars, None
    t.bars = [x for x in whole if x["symbol"] != L.SPY and not (x["symbol"] == "KD1.US" and x["date"] > DAYS[26].isoformat())]
    assert _on(monkeypatch, capsys, t, 27)[0] == 0
    t.bars = [x for x in whole if x["symbol"] == "KD1.US"]
    assert _on(monkeypatch, capsys, t, 33)[0] == 0
    after = [body(r) for r in t.ledger if r["row_kind"] == "name" and r["event"].startswith("after_")]
    assert after and all(b["net"] is not None and b["spy"] is None and b["spy_why"] for b in after) and "absent" not in _events(t, "evidence")
    t.bars = whole                                                            # the index comes: told again, as a revision
    assert _on(monkeypatch, capsys, t, 34)[0] == 0 and any(body(r)["spy"] is not None for r in t.ledger if r["event"] == "after_1" and r["revision"] >= 1)


@pytest.mark.parametrize("event,change", [
    ("state", {"state": {"state": "calm", "rising": False}}), ("decision", {"kind": "technical"}), ("settings", {"capital": 1.0}), ("source", {"source": "research"}), ("missing", {"why": "x"}), ("after_1", {"net": 0.5}), ("absent", {"since": "2026-12-24"})])
def test_l15_a_stored_row_says_what_it_was_written_with(monkeypatch, capsys, event, change):
    """P1-4: "Bind the canonical contents of each stored decision, state and settings record to its identity, and verify them before calculation or writing"."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = t.bars
    t.bars = _short(whole, 26)
    assert _on(monkeypatch, capsys, t, 34)[0] == 0
    t.bars, n = whole, len(t.ledger)
    row = next(r for r in t.ledger if r["event"] == event)
    was = dict(row)
    row["body"] = L._json(dict(body(row), **change))
    rc, said = _on(monkeypatch, capsys, t, 35)
    assert rc == 1 and "a row of the ledger does not say what it was written with" in said and len(t.ledger) == n and "%" not in said.split("rehearsal:")[0]
    row.update(was, id=L._id(dict(was, body=row["body"])), body=row["body"])   # ... and with a name of its own the seal does not hold it
    if event != "after_1":
        assert "the ledger's ties are not those that it sealed last" in L.verify(t.ledger)
    row.update(was)
    t.ledger.remove(row)
    assert event == "after_1" or L.verify(t.ledger) != []                      # taken away: a mark of the evidence too


# ---------------------------------------------------------------- L16: after the review of 7293e9cf
def _rows(day, r):
    return [dict(json.loads(x["row_json"]), written_at=dr._micros(json.loads(x["row_json"])["written_at"])) for x in _sealed(day, r)]


HAS = L.settings_of(20000.0, E.isoformat(), "s")
D1, D2 = DAYS[26], DAYS[27]
BEGUN = L.observe("of record", E.isoformat(), HAS, [], {E.isoformat(): _rows(E, BUY1())}, E.isoformat())["rows"]


@pytest.mark.parametrize("name,by_day,events,sort", [
    ("each session of its own", {E: BUY1(), D1: OTHER(D1)}, ["decision", "missing", "ties"], None),
    ("the older proof is away", {D1: OTHER(D1)}, ["decision", "ties", "absent", "ties"], "absent"),            # and that the 9th had none is not said by a store that has just lost the 5th
    ("it is away, and nothing else is there", {}, ["absent", "ties"], "absent"),
    ("it is away, and another one's seals conflict", {D1: (OTHER(D1), BUY1(D1))}, ["conflict", "ties", "absent", "ties"], "absent"),
    ("it is another one now", {E: OTHER(), D1: OTHER(D1)}, ["contradicted", "ties"], "contradiction")])
def test_l16_what_is_seen_is_bound_whatever_became_of_an_older_proof(name, by_day, events, sort):
    """P1-1: "A suspended class must preserve what it observes without continuing its economic simulation"."""
    store = {d.isoformat(): [x for one in (r if isinstance(r, tuple) else (r,)) for x in _rows(d, one)] for d, r in by_day.items()}
    got = L.observe("of record", E.isoformat(), HAS, BEGUN, store, D2.isoformat())
    assert [r["event"] for r in got["rows"]] == events and (got["stop"].sort if got["stop"] else None) == sort and L.verify([*BEGUN, *got["rows"]]) == [], name
    more = L.observe("of record", E.isoformat(), HAS, [*BEGUN, *got["rows"]], store, D2.isoformat())      # and once: a second run of the same evening adds nothing
    assert more["rows"] == [] and (more["stop"] is None) is (sort is None)
    back = L.observe("of record", E.isoformat(), HAS, [*BEGUN, *got["rows"]], {**store, E.isoformat(): _rows(E, BUY1())}, D2.isoformat())
    assert [r["event"] for r in back["rows"]] == {None: [], "absent": ["missing"] * (3 - len(events) // 2 - (not by_day)) + ["answers", "ties"], "contradiction": []}[sort] or sort == "absent" and back["rows"][-2]["event"] == "answers", name


def test_l16_from_the_configured_first_session_on():
    """An absence, or a conflict, is an observation like a decision - of the decisions of record always, of the rehearsals from their own first day."""
    none = L.observe("of record", E.isoformat(), HAS, [], {}, D1.isoformat())
    assert [r["event"] for r in none["rows"]] == ["settings", "missing", "missing", "ties"] and none["stop"] is None and none["every"] == []
    later = L.observe("of record", E.isoformat(), HAS, none["rows"], {E.isoformat(): _rows(E, BUY1())}, D1.isoformat())
    assert later["stop"].sort == "contradiction" and [r["event"] for r in later["rows"]] == ["contradicted", "ties"]
    assert L.observe("of record", D2.isoformat(), HAS, [], {}, D1.isoformat())["rows"] == []                   # it has not begun
    assert L.observe("rehearsal", E.isoformat(), HAS, [], {}, D1.isoformat(), False)["rows"] == [] and len(L.observe("rehearsal", E.isoformat(), HAS, [], {}, D1.isoformat(), True)["rows"]) == 4
    trial = {E.isoformat(): _rows(E, receipt(E, primary=[("KD1.US", "BUY")], cls="rehearsal"))}
    assert [r["event"] for r in L.observe("rehearsal", E.isoformat(), HAS, [], trial, D1.isoformat(), False)["rows"]] == ["settings", "decision", "missing", "ties"]


@pytest.mark.parametrize("broken", ["the market's states", "the prices", "the live rule"])
def test_l16_both_classes_are_bound_before_anything_that_can_fail(monkeypatch, capsys, broken):
    trial = receipt(E, primary=[("KD2.US", "BUY")], cls="rehearsal")
    t = Tables([*_sealed(E, BUY1()), *_sealed(D1, trial | {"session": D1.isoformat()})], [])
    if broken == "the prices":
        t.query = lambda sql, real=t.query: real(sql) if L.TABLE in sql or dr.TABLE in sql else (_ for _ in ()).throw(RuntimeError("503"))
    if broken == "the market's states":
        t.states = {"ok": False, "why": "x"}
    if broken == "the live rule":
        monkeypatch.setattr(L.xr, "rule_digest", lambda *a: "another")
    rc, said = _on(monkeypatch, capsys, t, 33)
    assert rc == 1 and "stopped: RuntimeError" in said and {(r["class"], r["event"]) for r in t.ledger if r["event"] == "decision"} == {("of record", "decision"), ("rehearsal", "decision")}, said
    assert all(L.verify([r for r in t.ledger if r["class"] == c]) == [] for c in L.CLASSES) and not [r for r in t.ledger if r["row_kind"] != "bound"]


def test_l16_nothing_is_executed_or_compared_without_a_bound_source(monkeypatch, capsys):
    """P1-2: "Verify the proposed combined ledger before appending. Extend source verification to portfolio executions and benchmark measurements"."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    lacking = lambda sym, **kw: L.verify([r for r in t.ledger if not (r["event"] == "source" and r["symbol"] == sym) and all(r[k] == v for k, v in kw.items())])  # noqa: E731
    assert "a purchase of the ledger's portfolios has no bound price source" in lacking("KD1.US") and "a name of the ledger has no bound price source" in lacking("KD1.US")
    assert "a return of the index in the ledger has no bound price source" in lacking(L.SPY) and "a purchase of the ledger's portfolios has no bound price source" not in lacking(L.SPY)
    real, t.ledger, loads = L.measured, None, t.loads
    for lost, word in (("KD1.US", "a name of the ledger has no bound price source"), (L.SPY, "a return of the index")):
        monkeypatch.setattr(L, "measured", lambda rows, lost=lost: {k: v for k, v in real(rows).items() if k != lost})
        rc, said = _on(monkeypatch, capsys, t, 33)
        assert rc == 1 and "the rows of this run would not hold: %s" % word in said and {r["row_kind"] for r in t.ledger} == {"bound"} and t.loads == loads + 1      # what was observed, and no more


def test_l16_a_source_is_chosen_for_the_first_decision_that_has_one():
    a, b = [E.isoformat(), DAYS[47].isoformat()], RAW(DAYS[26:60])
    assert L.source_of({"deep": b}, [], DAYS, a) == [(None, a[0]), ("deep", a[1])] and L.source_of({"deep": b}, [], DAYS, a[:1]) == [(None, a[0])] and L.source_of({}, [], DAYS, a) == [(None, d) for d in a]
    assert L.source_of({"deep": b, "research": RAW(DAYS[:30])}, [], DAYS, a) == [("research", a[0]), ("deep", a[1])]


def test_l16_only_what_was_measured_takes_the_ledger_back():
    """P1-3: "A new candidate with insufficient history must not move the completion date backwards for previously measured streams"."""
    upto = lambda n: name([r for r in flat() if r[0] <= DAYS[n]])  # noqa: E731
    m = lambda **by: P.Market(DAYS[:51], {k.replace("_", "."): v for k, v in by.items()}, {}, {})  # noqa: E731
    at = lambda reached, bound, **by: DAYS.index(L.settled(m(**by), DAYS[50], bound, None if reached is None else DAYS[reached]))  # noqa: E731
    assert at(None, None, KD1_US=upto(50), KD2_US=upto(44)) == 44                 # nothing told yet: every name is waited for
    assert at(48, {"KD1.US"}, KD1_US=upto(50), KD2_US=upto(44)) == 48             # a new one holds the ledger where it is, and takes nothing back
    assert at(48, {"KD1.US", "KD2.US"}, KD1_US=upto(50), KD2_US=upto(44)) == 44   # what was measured on it lacks its evidence
    assert at(48, {"KD1.US"}, KD1_US=upto(50), KD2_US=upto(50)) == 50 and at(48, {"KD1.US"}, KD1_US=upto(46), KD2_US=upto(50)) == 46


def test_l16_a_name_that_can_never_be_measured_holds_nothing_back(monkeypatch, capsys):
    """KD2 has five bars before its decision, the last of them a week old: whatever comes, its ticket cannot be made. The ledger goes on."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = t.bars
    t.sealed += _sealed(DAYS[34], receipt(DAYS[34], primary=[("KD2.US", "NO BUY")], prices={"KD2.US": 100.0}))
    t.bars = [x for x in whole if x["symbol"] != "KD2.US" or DAYS[24].isoformat() <= x["date"] <= DAYS[28].isoformat()]
    rc, said = _on(monkeypatch, capsys, t, 34)
    assert rc == 0 and "prices are whole to %s" % DAYS[34].isoformat() in said and [body(r)["why"] for r in t.ledger if r["symbol"] == "KD2.US" and r["row_kind"] == "name"] == ["too few days before the entry"]
    assert "absent" not in _events(t, "evidence")
    t.bars = [x for x in whole if x["symbol"] != "KD2.US" or x["date"] <= DAYS[33].isoformat()]      # one with a whole history whose last day is late is waited for
    t.ledger = [r for r in t.ledger if r["row_kind"] == "x"] or None
    assert "prices are whole to %s" % DAYS[33].isoformat() in _on(monkeypatch, capsys, t, 34)[1]


def test_l16_the_worth_of_a_portfolio_that_is_not_told():
    """P1-4: PURE - the closes that stand, and only the one right before the decision."""
    from decimal import Decimal
    a, b, c = (DAYS[n].isoformat() for n in (25, 26, 27))
    book = {"exact": {a: Decimal("20000.1000000000001"), b: Decimal("20100.5")}, "not_whole_from": None}
    assert L.equity_before(book, c, 20000.0) == Decimal("20100.5") and L.equity_before(book, a, 20000.0) == L.equity_before(book, a, 20000.0, {}, "") == 20000.0
    assert L.equity_before(book, b, 20000.0, {a: 20000.1}, a) == Decimal("20000.1000000000001")      # as it was calculated, when it is the figure that stands
    assert L.equity_before(book, b, 20000.0, {a: 19000.0}, a) == 19000.0 and L.equity_before(book, c, 20000.0, {a: 20000.1}, b) is None and L.equity_before(book, c, 20000.0, {}, b) is None
    assert L.equity_before(dict(book, not_whole_from=a), b, 20000.0, {a: 20000.1}, a) == Decimal("20000.1000000000001") and L.equity_before(dict(book, not_whole_from=a), b, 20000.0) is None
    row = lambda rev, day, eq, way="primary", event="close": {"row_kind": "portfolio", "way": way, "event": event, "source": "primary", "revision": rev, "session": day, "body": json.dumps({"equity": eq})}  # noqa: E731
    assert L.closes_of([row(0, a, 1.0), row(0, b, 2.0), row(1, a, 3.0), row(1, b, 4.0, "F1"), row(2, b, 5.0, event="bought")]) == {"primary": {a: 3.0}}


def test_l16_a_name_is_sized_by_the_close_that_stands_while_its_portfolio_is_away(monkeypatch, capsys):
    """KD1's prices end the day before KD2's decision, which rests on the last close that was told. KD1 comes back with another price for a day in
    between: until the portfolio is told again KD2's order is the same, and afterwards it is a revision."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = t.bars
    t.sealed += _sealed(DAYS[34], receipt(DAYS[34], primary=[("KD2.US", "NO BUY")], prices={"KD2.US": 100.0}))
    t.bars = [x for x in whole if x["symbol"] != "KD1.US" or x["date"] <= DAYS[20].isoformat()]
    assert _on(monkeypatch, capsys, t, 34)[0] == 0 and "absent" in _events(t, "evidence")
    first = [body(r)["ticket"] for r in t.ledger if r["symbol"] == "KD2.US" and r["event"] == "filled"]
    assert len(first) == 1 and L.verify(t.ledger) == []
    t.sealed += _sealed(DAYS[36], receipt(DAYS[36], primary=[("KD2.US", "NO BUY")], prices={"KD2.US": 100.0}))
    assert _on(monkeypatch, capsys, t, 36)[0] == 0
    assert [body(r)["why"] for r in t.ledger if r["symbol"] == "KD2.US" and r["decision_session"] == DAYS[36].isoformat() and r["event"] == "not_measurable"] == ["the equity of the source's own portfolio is not known"]
    t.bars = whole
    assert _on(monkeypatch, capsys, t, 37)[0] == 0 and "answers" in _events(t, "evidence")
    assert [r["revision"] for r in t.ledger if r["symbol"] == "KD2.US" and r["decision_session"] == DAYS[36].isoformat() and r["event"] == "filled"] == [1] and L.verify(t.ledger) == []

# ---------------------------------------------------------------- L17: after the review of 4892dde7: one run after the other
@pytest.mark.parametrize("seed", range(30))
def test_l17_a_proof_that_goes_and_comes_is_written_each_time(monkeypatch, capsys, seed):
    """Eight looks at random, on the same evening or later ones, with the proof there or away: each change is a row, a look that finds what the
    last one found adds nothing, and what has been away for more than ten sessions never comes back, whatever was written in between."""
    rnd = random.Random(seed)
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole, k, away, dead, want = t.sealed, 33, None, False, []
    for _look in range(8):
        k = min(k + rnd.choice([0, 0, 0, 1, 4, 9]), 60)
        there = rnd.random() < 0.5
        t.sealed = whole if there else []
        late = away is not None and k - away + 1 > L.WAIT
        if not dead and late:
            want, dead = [*want, "withdrawn"], True
        elif not dead and there and away is not None:
            want, away = [*want, "answers"], None
        elif not dead and not there and away is None:
            want, away = [*want, "absent"], k
        for again in (False, True):
            n = len(t.ledger)
            rc, said = _on(monkeypatch, capsys, t, k)
            assert rc == int(dead or not there) and _events(t, "bound") == want, (seed, want, said)
            assert not again or len(t.ledger) == n, (seed, "a look that found nothing new wrote a row")
        assert len({r["id"] for r in t.ledger}) == len(t.ledger) and L.verify([r for r in t.ledger if r["class"] == "of record"]) == []


def test_l17_each_absence_has_its_number(monkeypatch, capsys):
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = t.sealed
    for there in (0, 1, 0, 1, 0):
        t.sealed = whole if there else []
        _on(monkeypatch, capsys, t, 33)
    said = [(r["event"], body(r)["n"], r["session"]) for r in t.ledger if r["event"] in ("absent", "answers")]
    assert said == [("absent", 0, DAYS[33].isoformat()), ("answers", 0, DAYS[33].isoformat()), ("absent", 1, DAYS[33].isoformat()), ("answers", 1, DAYS[33].isoformat()), ("absent", 2, DAYS[33].isoformat())]
    assert len({r["ref"] for r in t.ledger if r["event"] in ("absent", "answers")}) == 5


STREAM = ("portfolio", "of record", "primary", "primary")


def _stands(ledger, key=None):
    """{(stream, row, figure)} of everything that stands measured in the ledger: the last revision of each stream."""
    last, out = {}, set()
    for r in ledger:
        if r["row_kind"] not in ("bound", "evidence"):
            last.setdefault(L.stream_of(r), {}).setdefault(int(r["revision"]), []).append(r)
    for k, by in last.items():
        for r in by[max(by)] if key in (None, k) else ():
            if r["row_kind"] != "revision" and "all" not in L._lacks(r):
                out |= {(k, r["ref"], f) for f in ("net", "spy") if body(r).get(f) is not None} | ({(k, r["ref"], "")} if not {"net", "spy"} & set(body(r)) else set())
    return out


@pytest.mark.parametrize("seed", range(30))
def test_l17_bars_that_go_and_come_take_nothing_away_and_add_what_they_can(monkeypatch, capsys, seed):
    """Six runs of one evening, each with other bars missing: what was measured stands, a run that reaches further is taken, one that reaches less
    far is held, and once every bar is there the ledger says what one that never missed any says."""
    rnd = random.Random(seed)
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    full, clean, t.ledger = t.bars, _stands(t.ledger), None
    best, had = 0, set()
    for turn in range(7):
        gone = {} if turn == 6 else {s: set(rnd.sample(range(25, 33), rnd.choice([0, 1, 1, 2, 3]))) for s in ("KD1.US", L.SPY)}
        t.bars = [r for r in full if DAYS.index(dt.date.fromisoformat(r["date"])) not in gone.get(r["symbol"], ())]
        rc, said = _on(monkeypatch, capsys, t, 33)
        assert rc == 0, (seed, said)
        reach = min(gone.get("KD1.US") or {99})
        now = _stands(t.ledger)
        assert had <= now, (seed, turn, "something that was measured is gone")
        away = L._marks(t.ledger).get(STREAM, {}).get("event") == "absent"
        assert away is (reach < best), (seed, turn, reach, best)
        best, had = max(best, reach), now
        closes = sorted(r["session"] for r in t.ledger if L.stream_of(r) == STREAM and r["event"] == "close" and int(r["revision"]) == max(int(x["revision"]) for x in t.ledger if x["row_kind"] == "portfolio" and L.stream_of(x) == STREAM))
        assert closes[-1:] == ([DAYS[min(best - 1, 33)].isoformat()] if best > 25 else []), (seed, turn)
    assert _stands(t.ledger) == clean and not [k for k, m in L._marks(t.ledger).items() if m["event"] == "absent"]


@pytest.mark.parametrize("was,now,lost", [
    ([("close", 5), ("unresolved", 6)], [("close", 5), ("close", 6), ("close", 9), ("unresolved", 10)], False), ([("close", 5), ("close", 6)], [("close", 5), ("unresolved", 6)], True),
    ([("close", 5), ("stopped", 6), ("unresolved", 6)], [("close", 5), ("unresolved", 6)], True), ([("close", 5), ("stopped", 6), ("unresolved", 6)], [("close", 5), ("stopped", 6), ("unresolved", 6)], False),
    ([("close", 5), ("stopped", 6), ("close", 6)], [("close", 5), ("close", 6), ("sold", 7), ("close", 7)], False), ([("unresolved", 5)], [("unresolved", 4)], False), ([("close", 4), ("unresolved", 5)], [("unresolved", 4)], True)])
def test_l17_what_a_portfolio_covers_ends_where_it_cannot_be_told(was, now, lost):
    """The seventh: a figure that changed with whole evidence is another telling, no loss."""
    mk = lambda e, d: {"row_kind": "portfolio", "event": e, "session": "2026-11-%02d" % d, "ref": "%s-%d" % (e, d), "body": "{}"}  # noqa: E731
    assert L._lost([mk(*x) for x in was], [mk(*x) for x in now]) is lost


def test_l17_a_stream_that_is_held_back_binds_nothing(monkeypatch, capsys):
    """The share lost a bar and the index came for the first time: the share's streams are held, so no return of the index is in the ledger, and
    neither is its source. The next run may take the index from the other table."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    full, t.ledger = t.bars, None
    bound = lambda: {r["symbol"]: body(r)["source"] for r in t.ledger if r["event"] == "source"}  # noqa: E731
    t.bars = [r for r in full if r["symbol"] != L.SPY]
    assert _on(monkeypatch, capsys, t, 33)[0] == 0 and bound() == {"KD1.US": "deep"}
    t.bars = [r for r in full if (r["symbol"], r["date"]) != ("KD1.US", DAYS[24].isoformat())]
    assert _on(monkeypatch, capsys, t, 33)[0] == 0 and bound() == {"KD1.US": "deep"} and not any(L._benchmark(r) for r in t.ledger)
    t.bars = [dict(r, source="research") if r["symbol"] == L.SPY else r for r in full]
    assert _on(monkeypatch, capsys, t, 33)[0] == 0 and bound() == {"KD1.US": "deep", L.SPY: "research"} and any(L._benchmark(r) for r in t.ledger)


@pytest.mark.parametrize("who", [L.SPY, "KD1.US"])
@pytest.mark.parametrize("first", ["nothing", "a few days before", "all but the session itself", "a few days and the session", "every day around it and not the session"])
def test_l17_a_window_that_measures_nothing_gives_way_to_the_next(monkeypatch, capsys, who, first):
    """Two decisions of one name. The deep history holds too little around the first one and ends there, the research tables hold the days
    of the second: the name, and the index, are followed from the second on, and what cannot be told of the first says so."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, receipt(E, primary=[("KD1.US", "NO BUY")], prices={"KD1.US": 100.0})))      # passed over: the portfolio waits for no price of it
    at, t.ledger = DAYS.index(E), None
    keep = {"nothing": range(0), "a few days before": range(at - 5, at), "a few days and the session": range(at - 5, at + 1), "every day around it and not the session": [*range(at), at + 1], "all but the session itself": range(at) if who == L.SPY else range(at - 5, at)}[first]
    old = [r for r in t.bars if r["symbol"] == who and DAYS.index(dt.date.fromisoformat(r["date"])) in keep]
    t.bars = [r for r in t.bars if r["symbol"] != who] + old + [dict(r, source="research") for r in t.bars if r["symbol"] == who and r["date"] > E.isoformat()]
    t.sealed += _sealed(DAYS[47], BUY1(DAYS[47]))
    assert _on(monkeypatch, capsys, t, 49)[0] == 0
    after = {r["decision_session"]: body(r) for r in t.ledger if r["event"] == "after_1"}
    assert after[DAYS[47].isoformat()]["net"] is not None and after[DAYS[47].isoformat()]["spy"] is not None
    assert [(body(r)["source"], r["session"]) for r in t.ledger if r["event"] == "source" and r["symbol"] == who] == [("research", DAYS[47].isoformat())]
    assert (after.get(E.isoformat()) or {}).get("spy") is None and (who == L.SPY or E.isoformat() not in after)


def test_l17_the_index_is_bound_for_the_first_decision_when_it_can_be(monkeypatch, capsys):
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()), (DAYS[27], BUY1(DAYS[27])))
    assert [(body(r)["source"], r["session"]) for r in t.ledger if r["event"] == "source" and r["symbol"] == L.SPY] == [("deep", E.isoformat())]
    assert L.source_of({"deep": []}, [], DAYS, ["2026-11-05", "2026-11-06"]) == [(None, "2026-11-05"), (None, "2026-11-06")]
    full, t.ledger = t.bars, None
    t.bars = [r for r in full if r["symbol"] != L.SPY or r["date"] >= DAYS[6].isoformat()]      # it needs no days for a first stop, as a share does
    assert _on(monkeypatch, capsys, t, 33)[0] == 0
    assert [(body(r)["source"], r["session"]) for r in t.ledger if r["event"] == "source" and r["symbol"] == L.SPY] == [("deep", E.isoformat())]
    spy = {"deep": [r for r in full if r["symbol"] == L.SPY and r["date"] <= E.isoformat()]}
    assert L.source_of(spy, [], DAYS[:26], [E.isoformat()]) == L.source_of(spy, [], DAYS, [E.isoformat()]) == [("deep", E.isoformat())]      # on the evening of the session, and where nothing better comes
    two = {"deep": spy["deep"][-2:-1], "research": [dict(r, source="research") for r in full if r["symbol"] == L.SPY and DAYS[26].isoformat() <= r["date"] <= DAYS[27].isoformat()]}
    assert L.source_of(two, [], DAYS[:28], [E.isoformat(), DAYS[27].isoformat()])[1] == ("research", DAYS[27].isoformat())


TRIAL = lambda day=E: receipt(day, primary=[("KD1.US", "BUY")], cls="rehearsal")  # noqa: E731


def test_l17_the_rehearsals_begin_with_the_first_one_that_was_proved(monkeypatch, capsys):
    """P2 of 4892dde7: whatever the first session of record is. What has begun keeps its beginning, also when an older proof is read later."""
    first = lambda t: [body(r)["first"] for r in t.ledger or [] if r["event"] == "settings" and r["class"] == "rehearsal"]  # noqa: E731
    on = dict(TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_LEDGER_FROM="2027-01-04")
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger, two = None, DAYS[26]
    t.sealed = _sealed(two, TRIAL(two)) + _sealed(E, TRIAL(), proofs=False) + _sealed(DAYS[33], TRIAL(DAYS[33]))
    assert _run(monkeypatch, capsys, t, dt.datetime.combine(DAYS[25], dt.time(23, 50), tzinfo=dt.timezone.utc), **on)[0] == 0 and not t.ledger      # of sessions that are over alone
    rc, said = _run(monkeypatch, capsys, t, AT(32), **on)
    assert rc == 0 and first(t) == [two.isoformat()] and {r["class"] for r in t.ledger} == {"rehearsal"} and any(r["event"] == "after_1" for r in t.ledger), said
    t.sealed = _sealed(two, TRIAL(two)) + _sealed(E, TRIAL()) + _sealed(DAYS[33], TRIAL(DAYS[33]))
    rc, said = _run(monkeypatch, capsys, t, AT(33), **on)
    assert rc == 0 and first(t) == [two.isoformat()] and {r["session"] for r in t.ledger if r["event"] == "decision"} == {two.isoformat(), DAYS[33].isoformat()}, said
    rc, said = _run(monkeypatch, capsys, t, AT(33), **on, TFB_PAPER_REHEARSAL_FROM=E.isoformat())      # another beginning is another ledger: it is not taken over
    assert rc == 1 and "rehearsal: stopped: Unbound: the settings are not those" in said
    rc, said = _run(monkeypatch, capsys, t, AT(33), **on, TFB_PAPER_REHEARSAL_FROM=two.isoformat())
    assert rc == 0, said
    t.sealed = []                                                            # and a ledger that was begun does not begin anew because its proofs do not answer
    rc, said = _run(monkeypatch, capsys, t, AT(33), **on)
    assert rc == 1 and _events(t, "bound", "rehearsal") == ["absent"] and first(t) == [two.isoformat()]


def test_l17_the_two_classes_begin_each_by_itself(monkeypatch, capsys):
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger, t.sealed = None, _sealed(E, TRIAL()) + _sealed(DAYS[30], BUY1(DAYS[30]))
    rc, said = _run(monkeypatch, capsys, t, AT(33), TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_LEDGER_FROM=DAYS[30].isoformat())
    assert rc == 0 and {r["class"]: body(r)["first"] for r in t.ledger if r["event"] == "settings"} == {"rehearsal": E.isoformat(), "of record": DAYS[30].isoformat()}, said
    asked, real = [], Tables.query
    monkeypatch.setattr(Tables, "query", lambda self, sql: (asked.append(sql) if dr.TABLE in sql else None, real(self, sql))[1])
    for more, since in (({}, L.EARLIEST), ({"TFB_PAPER_REHEARSAL_FROM": E.isoformat()}, E.isoformat()), ({"TFB_PAPER_REHEARSAL_FROM": DAYS[31].isoformat()}, DAYS[30].isoformat())):      # what the store is asked for reaches back to it
        _run(monkeypatch, capsys, t, AT(33), TFB_PAPER_LEDGER_FROM=DAYS[30].isoformat(), **more)
        assert "session >= DATE" in asked[-1] and since in asked[-1], (more, asked[-1])


# ---------------------------------------------------------------- L18: after the review of 92256f6e: what is measured chooses, and dates, the source
def _bars(rnd, sym, wild):
    """The bars of one name: whole in the deep history, or two tables that begin, end and miss a day where they like."""
    base = [{"symbol": sym, "date": r[0].isoformat(), "open": r[1], "high": r[2], "low": r[3], "close": r[4], "adj_close": r[4], "volume": 1e6} for r in flat()]
    if not wild:
        return [dict(b, source="deep") for b in base]
    out = []
    for source in ("deep", "research"):
        a, b = rnd.choice([0, 0, 0, 5, 20, 24, 26, 27, 30]), rnd.choice([24, 25, 26, 27, 28, 30, 35, 60, 60, 60])
        gone, broken = {rnd.randrange(0, 50) for _ in range(rnd.choice([0, 0, 0, 1, 2]))}, {rnd.randrange(0, 50) for _ in range(rnd.choice([0, 0, 1]))}
        out += [dict(x, source=source, **({"adj_close": None} if i in broken else {})) for i, x in enumerate(base) if a <= i <= b and i not in gone]
    return out


SHAPES = {"no name": lambda d: receipt(d), "no entry": lambda d: receipt(d, primary=[("KD1.US", "NO BUY")]), "too large": lambda d: receipt(d, primary=[("KD1.US", "NO BUY")], prices={"KD1.US": 5000}),
          "passed over": lambda d: receipt(d, primary=[("KD1.US", "NO BUY")], prices={"KD1.US": 100}), "not filled": lambda d: receipt(d, primary=[("KD1.US", "NO BUY")], prices={"KD1.US": 50}),
          "bought": lambda d: BUY1(d), "two names": lambda d: receipt(d, primary=[("KD1.US", "BUY"), ("KD2.US", "NO BUY")], prices={"KD1.US": 100, "KD2.US": 100})}
MEASURED = lambda rows, who: [r for r in rows if (L._benchmark(r) if who == L.SPY else r["symbol"] == who and (r["event"] in ("bought", "not_filled") or (r["row_kind"] == "name" and r["event"] != "not_measurable")))]  # noqa: E731
SOURCES = lambda t: {r["symbol"]: (body(r)["source"], r["session"]) for r in t.ledger or [] if r["event"] == "source"}  # noqa: E731


@pytest.mark.parametrize("seed", range(60))
def test_l18_a_name_is_followed_from_the_first_decision_that_is_measured(monkeypatch, capsys, seed):
    """P1-1 and P1-2, on random ledgers of up to four decisions and three runs. The witness is the ledger itself, given the rows of one table
    alone: the first decision that it can measure on the table that choose() takes for it names the source of all of them. A tie bears
    the session of the first decision that was measured, a name without a measurement has none, and the same evidence says nothing new."""
    rnd = random.Random(seed)
    ds = sorted(rnd.sample(range(25, 34), rnd.choice([1, 2, 2, 3, 4])))
    shapes, wild = [rnd.choice(sorted(SHAPES)) for _ in ds], {"KD1.US", "KD2.US", L.SPY} if seed % 3 == 0 else {rnd.choice(["KD1.US", L.SPY])}
    full, t = [b for s in ("KD1.US", "KD2.US", L.SPY) for b in _bars(rnd, s, s in wild)], Tables([], [], None)
    for k in sorted(rnd.sample(range(ds[0], 50), rnd.choice([1, 2, 3]))):
        upto = k - rnd.choice([0, 0, 0, 1, 4])
        t.sealed, t.bars = [x for d, s in zip(ds, shapes) if d <= k for x in _sealed(DAYS[d], SHAPES[s](DAYS[d]))], [b for b in full if b["date"] <= DAYS[k].isoformat()]
        t.states = {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:upto + 1]}}
        before = [dict(r) for r in t.ledger or []]
        was = {r["symbol"] for r in before if r["event"] == "source"}
        rc, said = _on(monkeypatch, capsys, t, k)
        assert rc == 0 and not L.verify([r for r in t.ledger or [] if r["class"] == "of record"]), said
        have, new, n = SOURCES(t), (t.ledger or [])[len(before):], len(t.ledger or [])
        for who in {"KD1.US", "KD2.US", L.SPY} - was:
            assert (who in have) == bool(MEASURED(new, who)) and (who not in have or have[who][1] == min(r["decision_session"] for r in MEASURED(new, who))), (who, have, said)
        assert _on(monkeypatch, capsys, t, k)[0] == 0 and len(t.ledger or []) == n
        for who in () if len(wild) > 1 else wild - was:
            raw: dict = {}
            for b in t.bars:
                if b["symbol"] == who:
                    raw.setdefault(b["source"], []).append(b)
            want = None
            for d in (d for d in ds if d <= upto and want is None):
                on = L.choose(raw, [], DAYS[:d + 1][-22:])
                if on:
                    u = Tables(t.sealed, [b for b in t.bars if b["symbol"] != who or b["source"] == on], [dict(r) for r in before] or None)
                    u.states = t.states
                    assert _on(monkeypatch, capsys, u, k)[0] == 0
                    want = on if any(r["decision_session"] == DAYS[d].isoformat() for r in MEASURED((u.ledger or [])[len(before):], who)) else None
            assert (have.get(who) or (None,))[0] == want, (who, have, want, ds, shapes, said)


def test_l18_a_source_is_looked_at_with_the_portfolio_as_it_is_on_it(monkeypatch, capsys):
    """The purchase of the 5th cannot be told on the deep history (a day of it is missing), so the portfolio's worth is not known and no later
    name has a size - on that source. On the research tables the purchase is told, and so is what comes after."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()), (DAYS[28], BUY1(DAYS[28])))
    t.ledger, one = None, [r for r in t.bars if r["symbol"] == "KD1.US"]
    t.bars = [r for r in t.bars if r["symbol"] != "KD1.US"] + [r for r in one if r["date"] != DAYS[12].isoformat()] + [dict(r, source="research") for r in one if r["date"] >= DAYS[5].isoformat()]
    assert L.choose({s: [r for r in t.bars if r["symbol"] == "KD1.US" and r["source"] == s] for s in ("deep", "research")}, [], DAYS[:26][-22:]) == "deep"
    rc, said = _on(monkeypatch, capsys, t, 33)
    assert rc == 0 and SOURCES(t)["KD1.US"] == ("research", E.isoformat()) and SOURCES(t)[L.SPY][0] == "deep", said
    assert {r["decision_session"] for r in t.ledger if r["event"] == "bought"} == {E.isoformat()} and any(r["event"] == "after_1" and body(r)["net"] is not None for r in t.ledger if r["decision_session"] == DAYS[28].isoformat())


def test_l18_two_names_that_hold_each_other_back_are_looked_at_together(monkeypatch, capsys):
    """The same with two purchases on one day: with either of them on the deep history the portfolio cannot be told, whichever source the other has."""
    both = lambda d: receipt(d, primary=[("KD1.US", "BUY"), ("KD2.US", "BUY", {"Rank": 2})])  # noqa: E731
    t, _n, _s = _ledger(monkeypatch, capsys, (E, both(E)), (DAYS[28], both(DAYS[28])))
    t.ledger, two = None, [r for r in t.bars if r["symbol"] != L.SPY]
    t.bars = [r for r in t.bars if r["symbol"] == L.SPY] + [r for r in two if r["date"] != DAYS[12].isoformat()] + [dict(r, source="research") for r in two if r["date"] >= DAYS[5].isoformat()]
    rc, said = _on(monkeypatch, capsys, t, 33)
    assert rc == 0 and {k: v[0] for k, v in SOURCES(t).items()} == {"KD1.US": "research", "KD2.US": "research", L.SPY: "deep"}, said


@pytest.mark.parametrize("cls,name", [("rehearsal", "TFB_PAPER_REHEARSAL_FROM"), ("of record", "TFB_PAPER_LEDGER_FROM")])
@pytest.mark.parametrize("moved", ["2026-11-06", "2026-11-18", "2026-11-19", "2027-01-04"])
def test_l18_a_ledger_that_was_begun_is_held_to_its_beginning(monkeypatch, capsys, cls, name, moved):
    """P1-3: earlier, on the last session that is over, after it, or next year: the class is stopped, nothing of it is told, and the other one goes on."""
    r = TRIAL() if cls == "rehearsal" else BUY1()
    t, _n, _s = _ledger(monkeypatch, capsys, (E, r), **{name: E.isoformat()})
    n = len(t.ledger)
    rc, said = _run(monkeypatch, capsys, t, AT(33), TFB_PAPER_LEDGER_WRITE="on", **{name: moved})
    assert rc == 1 and "%s: stopped: Unbound: the settings are not those that the ledger was begun with" % cls in said and not [r for r in t.ledger[n:] if r["class"] == cls and r["row_kind"] != "bound"], said
    rc, said = _run(monkeypatch, capsys, t, AT(33), TFB_PAPER_LEDGER_WRITE="on", **{name: E.isoformat()})
    assert rc == 0 and "Unbound" not in said, said


def test_l18_a_beginning_in_the_future_begins_nothing(monkeypatch, capsys):
    t, _n, _s = _ledger(monkeypatch, capsys, (E, TRIAL()))
    t.ledger = None
    rc, said = _run(monkeypatch, capsys, t, AT(33), TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_REHEARSAL_FROM="2027-01-04", TFB_PAPER_LEDGER_FROM="2027-01-04")
    assert rc == 0 and not t.ledger, said


def test_l18_a_name_without_ten_weeks_of_history_that_was_measured_is_waited_for(monkeypatch, capsys):
    """The index has three days before the decision and ends on the 19th: a return of it is told, and so it is waited for from this run on, and
    not from the next. The same evidence told a second time said that a source was away."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger, t.bars = None, [r for r in t.bars if r["symbol"] != L.SPY or DAYS[22].isoformat() <= r["date"] <= DAYS[35].isoformat()]
    rc, said = _on(monkeypatch, capsys, t, 40)
    n = len(t.ledger)
    assert rc == 0 and SOURCES(t)[L.SPY] == ("deep", E.isoformat()) and "prices are whole to %s" % DAYS[35] in said, said
    assert _on(monkeypatch, capsys, t, 40)[0] == 0 and len(t.ledger) == n


SEEN = lambda sym, day=E, **kw: receipt(day, prices={sym: 100.0}, **{kw.get("of", "primary"): [(sym, "NO BUY")]})  # noqa: E731
CUT = lambda t, sym, keep: [r for r in t.bars if r["symbol"] != sym] + [dict(r, source=s) for s, days in keep.items() for r in t.bars if r["symbol"] == sym and dt.date.fromisoformat(r["date"]) in days]  # noqa: E731


def test_l18_a_purchase_that_a_portfolio_tells_is_a_measurement(monkeypatch, capsys):
    """Twenty days are too few for a ticket of its own, and enough for the order that the plan sealed: the portfolio's purchase binds the share on the
    evening of the day, and so it does when both decisions are read at once."""
    for runs in ((25, 49), (49,)):
        t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()), (DAYS[47], SEEN("KD1.US", DAYS[47], of="rebound")))
        t.ledger, t.bars = None, CUT(t, "KD1.US", {"deep": DAYS[5:40], "research": DAYS[26:]})
        for k in runs:
            rc, said = _on(monkeypatch, capsys, t, k)
            assert rc == 0, said
        assert SOURCES(t)["KD1.US"] == ("deep", E.isoformat()), (runs, said)


def test_l18_what_is_not_told_today_chooses_no_source(monkeypatch, capsys):
    """The share's decision of the 5th was told without the index, and its bar of the 6th is away since: its row stays as it stands, with a return of the
    share and none of the index. The deep history has the index up to that day. The first return of it that the ledger takes is the one of the 47th session, on the research tables."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, SEEN("KD1.US")))
    full, t.ledger = t.bars, None
    t.bars = [r for r in full if r["symbol"] != L.SPY]
    assert _on(monkeypatch, capsys, t, 33)[0] == 0 and SOURCES(t) == {"KD1.US": ("deep", E.isoformat())}
    t.sealed, t.bars = t.sealed + _sealed(DAYS[47], SEEN("KD2.US", DAYS[47])), full
    t.bars = CUT(t, L.SPY, {"deep": DAYS[:27], "research": DAYS[27:]})
    t.bars = CUT(t, "KD1.US", {"deep": DAYS[:26] + DAYS[27:]})
    rc, said = _on(monkeypatch, capsys, t, 49)
    after = {r["decision_session"]: body(r) for r in t.ledger if r["event"] == "after_1"}
    assert rc == 0 and SOURCES(t)[L.SPY] == ("research", DAYS[47].isoformat()) and after[DAYS[47].isoformat()]["spy"] is not None and after[E.isoformat()]["spy"] is None, said


@pytest.mark.parametrize("later", ["primary", "rebound"])
def test_l18_a_portfolio_that_is_not_told_today_chooses_by_what_stands_of_it(monkeypatch, capsys, later):
    """The portfolio of the first list lost a day of the share that it bought. A name of that list still has its size, by the close that stands
    for the evening before. When the day comes back after its ten sessions the portfolio stays withdrawn: what it would have bought since is in
    no ledger, so it chooses nothing."""
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()), (DAYS[26], receipt(DAYS[26], primary=[("KD2.US", "NO BUY")])))
    assert "KD2.US" not in SOURCES(t)
    if later == "primary":
        t.sealed += _sealed(DAYS[34], SEEN("KD2.US", DAYS[34]))
        t.bars = CUT(t, "KD2.US", {"deep": DAYS[:27], "research": DAYS[5:]})
    else:
        full, t.bars = t.bars, CUT(t, "KD1.US", {"deep": DAYS[:24] + DAYS[25:]})
        assert _on(monkeypatch, capsys, t, 34)[0] == 0
        t.bars = full
        t.sealed += _sealed(DAYS[36], receipt(DAYS[36], primary=[("KD2.US", "BUY")])) + _sealed(DAYS[57], SEEN("KD2.US", DAYS[57], of="rebound"))
        t.bars = CUT(t, "KD2.US", {"deep": DAYS[16:38], "research": DAYS[:34] + DAYS[37:]})
    if later == "primary":
        t.bars = CUT(t, "KD1.US", {"deep": DAYS[:24] + DAYS[25:]})
    rc, said = _on(monkeypatch, capsys, t, 49 if later == "primary" else 58)
    assert rc == 0 and SOURCES(t).get("KD2.US") == ("research", DAYS[34 if later == "primary" else 57].isoformat()), (SOURCES(t), said)


# ---------------------------------------------------------------- L19: after ChatGPT's review of 0e770cce (the reviewer's own cases: tests/test_paper_review_0e770cce.py)
def _follow(monkeypatch, capsys, plans, bars, evenings, **states):
    """The ledger after these evenings, each with the receipts and the bars that there were by then."""
    t = Tables([], [], None)
    for k in evenings:
        t.sealed, t.bars = [x for d, r in plans.items() if d <= k for x in _sealed(DAYS[d], r)], [b for b in bars if b["date"] <= DAYS[k].isoformat()]
        rc, said = _on(monkeypatch, capsys, t, k)
        assert rc == 0 and not L.verify([r for r in t.ledger or [] if r["class"] == "of record"]), said
    return t


def _somewhere(rnd):
    """Up to four decisions of up to three names in both lists, and their bars in two tables that begin, end and miss a day where they like."""
    three = ["KD1.US", "KD2.US", "KD3.US"]
    ds, plans = sorted(rnd.sample(range(25, 34), rnd.choice([1, 2, 2, 3, 4]))), {}
    for d in ds:
        lists = {of: [(s, "BUY", {"Rank": i + 1}) if rnd.random() < 0.6 else (s, "NO BUY") for i, s in enumerate(rnd.sample(three, rnd.choice(n)))] for of, n in (("primary", [0, 1, 2, 3]), ("rebound", [0, 0, 1, 2]))}
        plans[d] = receipt(DAYS[d], prices={s: rnd.choice([100.0, 100.0, 50.0, 5000.0]) for s in three if rnd.random() < 0.85}, **lists)
    bars = [b for s in (*three, L.SPY) for b in _bars(rnd, s, rnd.random() < 0.75)]
    for b in bars:                                                            # a price that one way needs and another does not
        if b["symbol"] != L.SPY and b["date"] in {DAYS[d].isoformat() for d in ds} and rnd.random() < 0.35:
            b.update(rnd.choice([{"open": 102, "high": 103, "low": None}, {"open": 102, "high": 103, "low": 100}, {"low": None}, {"open": 99, "low": 90}, {"high": None}, {"volume": 9e3}]))
    return plans, bars


def _crossed(rnd):
    """Up to four names that need the other table from their second decision on, each its own, bought in one list or in both."""
    names_ = ["KD1.US", "KD2.US", "KD3.US", "KD4.US"][:rnd.choice([2, 2, 3, 4])]
    ds, plans, bars = sorted({25, *rnd.sample(range(26, 34), rnd.choice([1, 1, 2]))}), {}, _bars(rnd, L.SPY, False)
    for d in ds:
        lists = {of: [(s, "BUY", {"Rank": i + 1}) if rnd.random() < 0.75 else (s, "NO BUY") for i, s in enumerate(rnd.sample(names_, rnd.randint(low, len(names_))))] for of, low in (("primary", 1), ("rebound", 0))}
        plans[d] = receipt(DAYS[d], prices={s: rnd.choice([100.0, 100.0, 100.0, 50.0]) for s in names_ if rnd.random() < 0.9}, **lists)
    for s in names_:
        base, (good, bad), gone = _bars(rnd, s, False), rnd.sample(["deep", "research"], 2), rnd.choice([12, 15, 20, 24, 26, 27])
        how = rnd.choice(["a day that is gone", "another adjustment", "ends early"])
        bars += [dict(b, source=good) for b in base[rnd.choice([0, 3, 5]):]]
        bars += [dict(b, source=bad, **({"adj_close": 99} if how == "another adjustment" and i < gone else {})) for i, b in enumerate(base) if (i <= gone if how == "ends early" else i != gone)]
    return plans, bars


@pytest.mark.parametrize("world,seed", [(w, n) for w, many in ((_somewhere, 40), (_crossed, 30)) for n in range(many)])
def test_l19_the_source_is_the_same_whenever_the_ledger_ran(monkeypatch, capsys, world, seed):
    """P1-1: "The source depends on whether the ledger ran on the earlier evening". On the evening of each decision, on one of them, or once at the end:
    each name is bound to one table and with one decision; and what is measured in the end is measured by the one word for it."""
    plans, bars = world(random.Random(seed))
    said, real = [], L.choose_sources
    monkeypatch.setattr(L, "choose_sources", lambda *a, **k: said.append(real(*a, **k)) or said[-1])
    ends = [_follow(monkeypatch, capsys, plans, bars, evenings) for evenings in ([*plans, 50], [random.Random(seed).choice([*plans]), 50], [50])]
    assert {s: v for s, v in said[-1][0].items() if s in said[-1][1]} == SOURCES(ends[2])      # what the choice says is what the telling then binds
    assert SOURCES(ends[0]) == SOURCES(ends[1]) == SOURCES(ends[2])
    assert {s: day for s, (_of, day) in SOURCES(ends[2]).items()} == L.measured(ends[2].ledger)
    assert not _events(ends[0], "evidence"), "a choice took away what was told"


@pytest.mark.parametrize("change,share", [
    ({"open": 102, "high": 103, "low": None}, True), ({"open": 102, "high": 103, "low": 102}, True), ({"open": 102, "high": 103}, True), ({"open": 100, "low": None}, True), ({"open": None}, False), ({"open": None, "low": None}, False)])
@pytest.mark.parametrize("runs", [(25, 49), (49,)])
def test_l19_what_any_way_measures_binds_the_share(monkeypatch, capsys, runs, change, share):
    """An order that did not fill at the open is told by one way alone when the low is missing: it binds the share, and not the index - the share's twenty
    days are too few for a ticket of its own, so there is no return to hold the index beside. Without an open nothing is measured of the 5th, and the later
    decision has its own table."""
    s, plans = "KD1.US", {25: BUY1(), 47: SEEN("KD1.US", DAYS[47], of="rebound")}
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    bars = CUT(t, s, {"deep": DAYS[5:40], "research": DAYS[26:]})
    for b in bars:
        if b["symbol"] == s and b["date"] == E.isoformat():
            b.update(change)
    got = _follow(monkeypatch, capsys, plans, bars, runs)
    assert SOURCES(got) == ({s: ("deep", E.isoformat())} if share else {s: ("research", DAYS[47].isoformat()), L.SPY: ("deep", DAYS[47].isoformat())}) and not _events(got, "evidence")


@pytest.mark.parametrize("shut", [None, "primary", "fills at the open"])
def test_l19_a_way_that_is_not_told_today_chooses_nothing(monkeypatch, capsys, shut):
    s, plans = "KD1.US", {25: BUY1(), 47: SEEN("KD1.US", DAYS[47], of="rebound")}
    t, _n, _s = _ledger(monkeypatch, capsys, (E, BUY1()))
    bars = CUT(t, s, {"deep": DAYS[5:40], "research": DAYS[26:]})
    for b in bars:
        if b["symbol"] == s and b["date"] == E.isoformat():
            b.update(open=102, high=103, low=None)
    if shut:
        monkeypatch.setattr(L, "shut_streams", lambda *a: {("portfolio", "of record", "primary", shut): "withdrawn"})
    got = _follow(monkeypatch, capsys, plans, bars, [49])
    assert SOURCES(got)[s] == (("research", DAYS[47].isoformat()) if shut == "fills at the open" else ("deep", E.isoformat()))
    assert not shut or not [r for r in got.ledger if r["row_kind"] == "portfolio" and (r["source"], r["way"]) == ("primary", shut)]


@pytest.mark.parametrize("wanted", ["deep research deep", "research deep research", "research research deep", "deep deep deep"])
@pytest.mark.parametrize("apart", [False, True])
def test_l19_each_of_three_purchases_finds_its_own_table(monkeypatch, capsys, wanted, apart):
    """P1-2: each of them holds the portfolio back on the other table, whichever the others have."""
    three = ["KD1.US", "KD2.US", "KD3.US"]
    buys = [(s, "BUY", {"Rank": i + 1}) for i, s in enumerate(three)]
    plans = {d: receipt(DAYS[d], primary=buys[:2] if apart else buys, rebound=buys[2:] if apart else ()) for d in (25, 28)}
    base, bars = _bars(random.Random(0), "KD1.US", False), _bars(random.Random(0), L.SPY, False)
    for s, good in zip(three, wanted.split()):
        bad = "deep" if good == "research" else "research"
        bars += [dict(b, symbol=s, source=good) for b in base[5:]] + [dict(b, symbol=s, source=bad, adj_close=99 if i < 12 else 100) for i, b in enumerate(base) if i != 27]
    for runs in ([25, 28, 33], [33]):
        got = _follow(monkeypatch, capsys, plans, bars, runs)
        assert {k: v[0] for k, v in SOURCES(got).items() if k != L.SPY} == dict(zip(three, wanted.split())), (SOURCES(got), runs)
        assert {r["symbol"] for r in got.ledger if r["event"] == "bought" and r["way"] == "primary"} == set(three)


def _cut(sym, **tables):
    """The flat bars of one name: each table without some of its days, and with others changed: {day: None or the change}. A decision's own table is the one
    that holds the most of the 22 days up to it, the deep one of two that hold as many (choose())."""
    base = _bars(random.Random(0), sym, False)
    return [dict(b, source=source, **(at.get(i) or {})) for source, at in tables.items() for i, b in enumerate(base) if at.get(i, 0) is not None]


GONE = lambda *days: dict.fromkeys(days)  # noqa: E731
NO_OPEN = {"open": None}                                                      # nothing is measured of a decision without the open of its session
PASSED = lambda k, *names_: receipt(DAYS[k], prices=dict.fromkeys(names_, 100.0), rebound=[(s, "NO BUY") for s in names_])  # noqa: E731
BOUGHT = lambda k, s: receipt(DAYS[k], primary=[(s, "BUY")])  # noqa: E731
FIRST_NOT = {"deep": {25: NO_OPEN, 26: None}, "research": {25: NO_OPEN}}      # nothing is measured of the 5th; a decision 22 sessions later has the research table
AT47 = ("research", DAYS[47].isoformat())


@pytest.mark.parametrize("runs", [(25, 47, 52), (47, 52), (25, 52), (52,)])
def test_l19_the_index_is_measured_beside_a_name_that_is_bound_already(monkeypatch, capsys, runs):
    """KD1 is bound with its order, on the evening of the 5th. The first return beside it needs the next session, which the deep history of the index does not hold;
    the second decision has the research table, and a return on it - which then tells the first one as well."""
    got = _follow(monkeypatch, capsys, {k: BOUGHT(k, "KD1.US") for k in (25, 47)}, _cut("KD1.US", deep={}) + _cut(L.SPY, deep=GONE(26), research={}), runs)
    assert SOURCES(got) == {"KD1.US": ("deep", E.isoformat()), L.SPY: ("research", E.isoformat())}


@pytest.mark.parametrize("runs", [(25, 47, 52), (47, 52), (52,)])
def test_l19_the_index_is_looked_at_after_the_names_beside_it(monkeypatch, capsys, runs):
    """The second decision of the name has the research table, and so has the index: on the deep one the name has no return of it, and the index none beside it."""
    got = _follow(monkeypatch, capsys, {k: PASSED(k, "KD1.US") for k in (25, 47)}, _cut("KD1.US", **FIRST_NOT) + _cut(L.SPY, deep=GONE(26), research={}), runs)
    assert SOURCES(got) == {"KD1.US": AT47, L.SPY: AT47}


@pytest.mark.parametrize("runs", [(25, 27, 47, 49, 54), (47, 49, 54), (49, 54), (54,)])
def test_l19_what_an_evening_has_bound_stands_for_the_next_one(monkeypatch, capsys, runs):
    """KD1 is bought on the research table, which its second decision has; KD2 two sessions later, on its own second one. Its twenty days are too few for a ticket
    of its own: only the portfolio measures it, and with KD1 on the deep table that would have ended before."""
    plans = {25: PASSED(25, "KD1.US"), 27: PASSED(27, "KD2.US"), 47: BOUGHT(47, "KD1.US"), 49: BOUGHT(49, "KD2.US")}
    bars = _cut("KD1.US", **FIRST_NOT) + _cut("KD2.US", deep={27: NO_OPEN, 28: None, 29: None}, research=GONE(*range(29))) + _cut(L.SPY, deep={})
    got = _follow(monkeypatch, capsys, plans, bars, runs)
    assert SOURCES(got) == {"KD1.US": AT47, "KD2.US": ("research", DAYS[49].isoformat()), L.SPY: ("deep", DAYS[47].isoformat())}


@pytest.mark.parametrize("runs", [(25, 47, 50, 54), (47, 54), (25, 54), (54,)])
def test_l19_a_later_decision_chooses_nothing_for_an_earlier_evening(monkeypatch, capsys, runs):
    """The second decision has the research table and is measured on it; the third would be, on the deep one."""
    got = _follow(monkeypatch, capsys, {k: PASSED(k, "KD1.US") for k in (25, 47, 50)}, _cut("KD1.US", **FIRST_NOT) + _cut(L.SPY, deep={}), runs)
    assert SOURCES(got)["KD1.US"] == AT47


@pytest.mark.parametrize("runs", [(25, 47, 52), (47, 52), (52,)])
def test_l19_a_decision_that_both_tables_measure_has_its_own(monkeypatch, capsys, runs):
    """The registered preference: the oldest of the 22 days is missing in the deep history, so the order has the research table, though the deep one would do."""
    got = _follow(monkeypatch, capsys, {25: PASSED(25, "KD1.US"), 47: BOUGHT(47, "KD1.US")}, _cut("KD1.US", **FIRST_NOT) + _cut(L.SPY, deep={}), runs)
    assert SOURCES(got)["KD1.US"] == AT47


@pytest.mark.parametrize("runs", [(25, 47, 52), (52,)])
def test_l19_a_table_that_measures_only_what_is_not_its_own_binds_nothing(monkeypatch, capsys, runs):
    """The order of the 5th has the deep history, which misses the day before; the research table could tell it, and is the one of the second decision -
    of which nothing is measured. No decision is measured on its own table: KD1 is bound to none."""
    bars = _cut("KD1.US", deep={24: None, 26: None, 47: NO_OPEN}, research={4: None, 47: NO_OPEN}) + _cut(L.SPY, deep={})
    assert SOURCES(_follow(monkeypatch, capsys, {25: BUY1(), 47: PASSED(47, "KD1.US")}, bars, runs)) == {}


def test_l19_no_name_is_moved_to_a_table_that_measures_nothing_of_it(monkeypatch, capsys):
    """KD2's order cannot be told on its first table, and ends the portfolio before KD3, which nothing else measures; on the other one it is refused for its small
    volume, and KD3 is bought. But that is no measurement of KD2: it is bound to nothing and followed on its first table, so KD3 is not measured either.
    (KD1 has no table of its own that evening: the one of its second decision would take away what the portfolio has told.)"""
    small = {i: {"volume": 100.0} for i in range(60)}
    plans = {25: receipt(E, primary=[("KD1.US", "BUY")], rebound=[("KD2.US", "NO BUY")]),
             33: receipt(DAYS[33], primary=[("KD2.US", "BUY"), ("KD3.US", "BUY", {"Rank": 2})], rebound=[("KD1.US", "NO BUY")], prices=dict.fromkeys(("KD1.US", "KD2.US", "KD3.US"), 100.0))}
    bars = [*_cut("KD1.US", deep={**small, **GONE(*range(5), *range(27, 60))}, research=GONE(*range(10))), *_cut("KD2.US", deep=GONE(*range(5), 31, 32), research={**small, **GONE(*range(13))}),
            *_cut("KD3.US", deep=GONE(*range(13))), *_cut(L.SPY, deep={})]
    said, real = [], L.choose_sources
    monkeypatch.setattr(L, "choose_sources", lambda *a, **k: said.append(real(*a, **k)) or said[-1])
    got = _follow(monkeypatch, capsys, plans, bars, [36])
    assert SOURCES(got) == {} and said[-1][1] == set(), (SOURCES(got), said[-1])
    assert {r["event"] for r in got.ledger if r["row_kind"] == "portfolio" and r["symbol"] == "KD2.US" and r["way"] == "primary"} == {"unresolved"}


def test_l19_one_name_without_a_table_of_its_own_costs_the_others_none(monkeypatch, capsys):
    """KD1 as in the case before. KD2's order can be told on both tables, and its own is the research one: it has that, though KD1 has none of its own."""
    plans = {25: receipt(E, primary=[("KD1.US", "BUY")], rebound=[("KD2.US", "NO BUY")]), 33: receipt(DAYS[33], primary=[("KD2.US", "BUY")], rebound=[("KD1.US", "NO BUY")], prices=dict.fromkeys(("KD1.US", "KD2.US"), 100.0))}
    small = {i: {"volume": 100.0} for i in range(60)}
    bars = [*_cut("KD1.US", deep={**small, **GONE(*range(5), *range(27, 60))}, research=GONE(*range(10))), *_cut("KD2.US", deep=GONE(12), research=GONE(5)), *_cut(L.SPY, deep={})]
    for runs in ([25, 33, 40], [33, 40], [40]):
        got = _follow(monkeypatch, capsys, plans, bars, runs)
        assert {k: v for k, v in SOURCES(got).items() if k != L.SPY} == {"KD2.US": ("research", DAYS[33].isoformat())}, SOURCES(got)


@pytest.mark.parametrize("runs", [(25, 47, 58), (47, 58), (58,)])
def test_l19_what_a_portfolio_tells_later_binds_no_earlier_evening(monkeypatch, capsys, runs):
    """KD2 was passed over and measured on the research table; eight sessions later it is bought, when that table has ended and the deep one goes on. On the
    evening of the first of the two nobody knew that."""
    plans = {25: receipt(E, primary=[("KD1.US", "BUY")], rebound=[("KD2.US", "NO BUY")], prices=dict.fromkeys(("KD1.US", "KD2.US"), 100.0)), 47: PASSED(47, "KD2.US"), 55: BOUGHT(55, "KD2.US")}
    bars = _cut("KD1.US", deep={}) + _cut(L.SPY, deep={}) + _cut("KD2.US", deep=FIRST_NOT["deep"], research={**FIRST_NOT["research"], **GONE(*range(51, 60))})
    got = _follow(monkeypatch, capsys, plans, bars, runs)
    assert SOURCES(got) == {"KD1.US": ("deep", E.isoformat()), "KD2.US": AT47, L.SPY: ("deep", E.isoformat())} and not _events(got, "evidence")


def test_l19_the_limit_is_of_one_evening(monkeypatch, capsys):
    """Two purchases that stand between two tables, on two evenings: two looks each, and never four."""
    bars = [b for s in ("KD1.US", "KD2.US") for b in _cut(s, deep={25: NO_OPEN, 26: None, 27: None}, research={25: NO_OPEN})] + _cut(L.SPY, deep={})
    monkeypatch.setattr(L, "COMBINATIONS", 2)
    got = SOURCES(_follow(monkeypatch, capsys, {25: PASSED(25, "KD1.US", "KD2.US"), 47: BOUGHT(47, "KD1.US"), 48: BOUGHT(48, "KD2.US")}, bars, [52]))
    assert (got["KD1.US"], got["KD2.US"]) == (AT47, ("research", DAYS[48].isoformat()))


@pytest.mark.parametrize("whole", [False, True])
@pytest.mark.parametrize("runs", [(25, 33, 49), (33, 49), (49,)])
def test_l19_no_choice_takes_away_what_a_portfolio_has_told(monkeypatch, capsys, runs, whole):
    """KD2 was refused on the 5th for its small volume, and KD1 was bought beside it. Weeks later the other list passes KD2 over, on a day that only the research
    tables hold - and those begin too late for the order of the 5th: bound to them, KD2 ended the first portfolio on its first day, in every way,
    and after ten sessions it was withdrawn for good."""
    plans = {25: receipt(E, primary=[("KD2.US", "BUY"), ("KD1.US", "BUY", {"Rank": 2})]), 33: SEEN("KD2.US", DAYS[33], of="rebound")}
    t, _n, _s = _ledger(monkeypatch, capsys, (E, plans[25]))
    t.bars = CUT(t, "KD2.US", {"deep": DAYS[5:27], "research": DAYS[10:]})
    bars = CUT(t, "KD1.US", {"deep": DAYS[0 if whole else 5:]})               # twenty days: enough for the order, too few for a ticket of its own; whole: KD1 is measured without the portfolio too
    for b in bars:
        if b["symbol"] == "KD2.US" and b["source"] == "deep":
            b["volume"] = 100.0
    got = _follow(monkeypatch, capsys, plans, bars, runs)
    assert {k: v for k, v in SOURCES(got).items() if k != L.SPY} == {"KD1.US": ("deep", E.isoformat())} and (L.SPY in SOURCES(got)) is whole and not _events(got, "evidence")
    told = [r for r in got.ledger if r["row_kind"] == "portfolio" and r["source"] == "primary" and r["way"] == "primary"]
    assert {r["event"] for r in told if r["symbol"] == "KD2.US"} == {"turned_away"} and max(r["session"] for r in told if r["event"] == "close") == DAYS[49].isoformat()


@pytest.mark.parametrize("cls", L.CLASSES)
def test_l19_a_search_that_ended_at_its_limit_is_no_finding(monkeypatch, capsys, cls):
    """"An exhausted iteration limit must be distinguishable from an established absence of evidence": nothing of that class is told or bound to a table, the run says so
    and is red, the other class goes on, and the next run without the limit says what it would have said."""
    both = lambda d, c: receipt(d, primary=[("KD1.US", "BUY"), ("KD2.US", "BUY", {"Rank": 2})], cls=c)  # noqa: E731
    base, bars = _bars(random.Random(0), "KD1.US", False), _bars(random.Random(0), L.SPY, False)
    for s, good, bad in (("KD1.US", "deep", "research"), ("KD2.US", "research", "deep")):
        bars += [dict(b, symbol=s, source=good) for b in base[5:]] + [dict(b, symbol=s, source=bad, adj_close=99 if i < 12 else 100) for i, b in enumerate(base) if i != 27]
    other = next(c for c in L.CLASSES if c != cls)
    sealed = [x for d in (25, 28) for x in _sealed(DAYS[d], both(DAYS[d], cls))] + _sealed(E, receipt(E, primary=[("KD3.US", "BUY")], cls=other))
    t = Tables(sealed, bars + [dict(b, symbol="KD3.US") for b in base], None)
    env = {"TFB_PAPER_LEDGER_WRITE": "on", "TFB_PAPER_REHEARSAL_FROM": "2026-11-02"}
    monkeypatch.setattr(L, "COMBINATIONS", 3)
    rc, said = _run(monkeypatch, capsys, t, AT(33), **env)
    mine = [r for r in t.ledger if r["class"] == cls]
    assert rc == 1 and "%s: not settled: Unsettled: the price sources of 2 purchases are not settled by the session %s: more than 3 combinations; nothing is told" % (cls, DAYS[28]) in said, said
    assert {r["row_kind"] for r in mine} == {"bound"} and not [r for r in mine if r["event"] == "source"] and "%s: stopped" % cls not in said
    assert [r["symbol"] for r in t.ledger if r["class"] == other and r["event"] == "source"] == ["KD3.US", L.SPY]
    monkeypatch.setattr(L, "COMBINATIONS", 4)
    rc, said = _run(monkeypatch, capsys, t, AT(33), **env)
    assert rc == 0 and {r["symbol"]: body(r)["source"] for r in t.ledger if r["class"] == cls and r["event"] == "source"} == {"KD1.US": "deep", "KD2.US": "research", L.SPY: "deep"}, said


# ---------------------------------------------------------------- L20: a ledger that was begun late is the one that ran every evening (found by comparing whole ledgers, 26 December)
def _standing(t):
    """What the ledger tells in the end: of each stream its last revision."""
    told, last = [r for r in t.ledger or [] if r["row_kind"] in ("portfolio", "name", "revision")], {}
    for r in told:
        last[L.stream_of(r)] = max(last.get(L.stream_of(r), 0), int(r["revision"]))
    return sorted((r["ref"], r["session"], r["event"], r["body"]) for r in told if r["row_kind"] != "revision" and int(r["revision"]) == last[L.stream_of(r)])


def _one(monkeypatch, capsys, plans, bars, *runs):
    """The sources and the telling, which have to be the same after each of these ways to run it."""
    ends = [_follow(monkeypatch, capsys, plans, bars, sorted(set(days))) for days in runs]
    assert all(SOURCES(t) == SOURCES(ends[0]) for t in ends), [SOURCES(t) for t in ends]
    assert all(_standing(t) == _standing(ends[0]) for t in ends) and not any(_events(t, "evidence") for t in ends)
    return SOURCES(ends[0])


def _tables(rnd, sym, ds, change):
    """Two tables of one name, each with gaps before the decisions, so that either can be a decision's own; after them days that are gone in one, and days without trading that one of them shows."""
    base, out = _bars(random.Random(0), sym, False), []
    dead, shows = {rnd.randrange(24, 44) for _ in range(rnd.choice([0, 1, 1, 2]))}, rnd.choice([("deep",), ("research",), ("deep", "research")])
    for source in ("deep", "research"):
        a, b = rnd.choice([0, 0, 0, 4, 5, 6, 8]), rnd.choice([60, 60, 60, 60, rnd.randrange(26, 45)])
        gone = {rnd.randrange(3, 25) for _ in range(rnd.choice([0, 1, 1, 2, 3]))} | {rnd.randrange(25, 44) for _ in range(rnd.choice([0, 0, 1, 1, 2]))}
        for i, x in enumerate(base):
            more = {"volume": 0} if i in dead else rnd.choice([{"open": 102, "high": 103, "low": 101.5}, {"open": 102, "high": 103}, NO_OPEN, NO_OPEN, {"low": None}, {"volume": 9e3}, {"adj_close": None}]) if i in ds and rnd.random() < change else {}
            if a <= i <= b and (source in shows if i in dead else i not in gone):
                out.append(dict(x, source=source, **more))
    return out


@pytest.mark.parametrize("who,seed", [("index", n) for n in range(30)] + [("shares", n) for n in range(30)])
def test_l20_the_whole_telling_is_the_same_whenever_the_ledger_ran(monkeypatch, capsys, who, seed):
    """On the evening of each decision and the one after it, on three days at random, or once at the end: the same sources, dated alike, and every row that stands the same.
    The index, or the shares as well, stand between two tables."""
    rnd = random.Random(seed)
    names_ = ["KD1.US", "KD2.US", "KD3.US", "KD4.US"][:rnd.choice([1, 1, 2, 3] if who == "index" else [2, 3, 3, 4])]
    ds, plans, p = sorted({25, *rnd.sample(range(26, 45 if rnd.random() < 0.5 else 34), rnd.choice([1, 2, 3, 4]))}), {}, rnd.choice([0.4, 0.7, 1.0])
    for d in ds:
        lists = {of: [(s, "BUY", {"Rank": i + 1}) if rnd.random() < p else (s, "NO BUY") for i, s in enumerate(rnd.sample(names_, rnd.randint(low, len(names_))))] for of, low in (("primary", 1), ("rebound", 0))}
        plans[d] = receipt(DAYS[d], prices={s: rnd.choice([100.0, 100.0, 100.0, 50.0, 5000.0]) for s in names_ if rnd.random() < 0.95}, **lists)
    bars = [b for s in (*names_, L.SPY) for b in (_tables(rnd, s, () if s == L.SPY else ds, 0.5) if s == L.SPY or who == "shares" else _bars(rnd, s, False))]
    _one(monkeypatch, capsys, plans, bars, [55], [*plans, *(d + 1 for d in plans), 55], [*rnd.sample(range(25, 55), 3), 55])


@pytest.mark.parametrize("traded", [False, True])
def test_l20_the_index_is_bound_by_the_first_return_that_a_run_could_tell(monkeypatch, capsys, traded):
    """The index did not trade on the day after the first decision, so its first return beside that one is the return after five sessions. The second decision, two
    sessions after the first, has the research tables, and a return on them after one: the run of that day binds the index to them. A run that read both
    decisions at once took the deep history, by the order of the decisions."""
    bars = _cut("KD1.US", deep={}) + _cut(L.SPY, deep=GONE(24, *(() if traded else (26,))), research={**GONE(*range(6)), **({} if traded else {26: {"volume": 0}})})
    got = _one(monkeypatch, capsys, {k: BOUGHT(k, "KD1.US") for k in (25, 27)}, bars, [50], [25, 27, 50], [28, 50], [29, 50], range(25, 51))
    assert got == {"KD1.US": ("deep", E.isoformat()), L.SPY: ("deep", E.isoformat()) if traded else ("research", DAYS[27].isoformat())}


def test_l20_what_is_measured_later_moves_no_date(monkeypatch, capsys):
    """KD2 was passed over on the 6th, when nobody knew what the first portfolio was worth: the order of KD1 could not be told on its own table. It is measured, and bound, with
    the other list's word of the 9th. On the 10th KD1 has the other table, and with it the portfolio its worth and KD2 a size on the 6th: the tie stays of the 9th."""
    plans = {25: BOUGHT(25, "KD1.US"), 26: SEEN("KD2.US", DAYS[26]), 27: PASSED(27, "KD2.US"), 28: BOUGHT(28, "KD1.US")}
    bars = _cut("KD1.US", deep=GONE(12), research=GONE(*range(5))) + _cut("KD2.US", deep={}) + _cut(L.SPY, deep={})
    got = _one(monkeypatch, capsys, plans, bars, [52], [25, 26, 27, 28, 52], [27, 52], [28, 52])
    assert got == {"KD1.US": ("research", E.isoformat()), "KD2.US": ("deep", DAYS[27].isoformat()), L.SPY: ("deep", DAYS[26].isoformat())}      # twenty days of KD1 are too few for a ticket of its own


def test_l20_a_purchase_that_comes_later_is_none_of_this_evening(monkeypatch, capsys):
    """Two names stand between two tables on the evening on which one of them is bought: two looks. The other one is bought the day after; a run that knew it counted four."""
    bars = [b for s in ("KD1.US", "KD2.US") for b in _cut(s, deep={25: NO_OPEN, 26: None, 27: None}, research={25: NO_OPEN})] + _cut(L.SPY, deep={})
    plans = {25: PASSED(25, "KD1.US", "KD2.US"), 48: BOUGHT(48, "KD2.US"),
             47: receipt(DAYS[47], primary=[("KD1.US", "BUY")], rebound=[("KD2.US", "NO BUY")], prices={"KD2.US": 100.0})}
    monkeypatch.setattr(L, "COMBINATIONS", 2)
    got = _one(monkeypatch, capsys, plans, bars, [25, 47, 48, 52], [47, 52], [52])
    assert (got["KD1.US"], got["KD2.US"]) == (AT47, AT47)


# ---------------------------------------------------------------- L21: what lies beyond the told window chooses nothing (P1-2 of ChatGPT's review of c7b6b3be)
@pytest.mark.parametrize("seed", [24, 54, 87, 131, 170, *range(11)])
def test_l21_a_decision_beyond_the_told_window_is_as_if_it_were_not_there(monkeypatch, capsys, seed):
    """One name's prices stop, so the ledger is told to the session before, and decisions come after it. The sources, their dates and every row that stands are those
    of a ledger that never had the later decisions, whether it ran once or on every evening. The first five are the worlds of 240 that the code of c7b6b3be fails."""
    rnd = random.Random(2100 + seed)
    names_ = ["KD1.US", "KD2.US", "KD3.US"][:rnd.choice([2, 3])]
    cut, gone = rnd.choice(names_), rnd.randrange(30, 45)
    last = gone + rnd.randrange(2, 9)                                         # within the sessions that a name is waited for
    ds, plans, p = sorted({25, *rnd.sample(range(26, gone), rnd.choice([0, 1, 2])), *rnd.sample(range(gone, last + 1), rnd.choice([1, 2]))}), {}, rnd.choice([0.5, 0.8, 1.0])
    for d in ds:
        lists = {of: [(s, "BUY", {"Rank": i + 1}) if rnd.random() < p else (s, "NO BUY") for i, s in enumerate(rnd.sample(names_, len(names_) if d == 25 and of == "primary" else rnd.randint(low, len(names_))))]
                 for of, low in (("primary", 1), ("rebound", 0))}
        plans[d] = receipt(DAYS[d], prices={s: rnd.choice([100.0, 100.0, 50.0]) for s in names_}, **lists)
    bars = [b for s in (*names_, L.SPY) for b in (_tables(rnd, s, () if s == L.SPY else ds, 0.5) if s != cut else _bars(rnd, s, False)) if not (s == cut and b["date"] >= DAYS[gone].isoformat())]
    end = lambda t: max(r["session"] for r in t.ledger if r["event"] == "state")  # noqa: E731
    once = _follow(monkeypatch, capsys, plans, bars, [last])
    assert end(once) < DAYS[gone].isoformat()                                 # another name's table may end earlier still
    before = {d: r for d, r in plans.items() if DAYS[d].isoformat() <= end(once)}
    assert 0 < len(before) < len(plans)
    without = _follow(monkeypatch, capsys, before, bars, [last])
    daily = _follow(monkeypatch, capsys, plans, bars, sorted(k for k in {*plans, *(d + 1 for d in plans), last} if k <= last))
    assert end(without) == end(daily) == end(once)
    assert SOURCES(once) == SOURCES(without) == SOURCES(daily), (SOURCES(once), SOURCES(without), SOURCES(daily))
    assert _standing(once) == _standing(without) == _standing(daily)


@pytest.mark.parametrize("target", ["KD1.US", "SPY"])
def test_l21_the_states_end_the_told_window_as_the_prices_do(monkeypatch, capsys, target):
    """The reviewer's case of a choice beyond the prices, with the market's states ending instead: they are read to the 45th session, and every price is there to the 48th.
    The decision of the 47th lies beyond what is told, and gives nothing a source."""
    target = L.SPY if target == "SPY" else target
    gap = {**{i: {"adj_close": 99} for i in range(12)}, 26: None}
    plans = {25: PASSED(25, "KD1.US", "KD2.US"), 47: PASSED(47, "KD1.US")}
    bars = _cut("KD2.US", deep={}) + (_cut("KD1.US", deep=gap, research={}) if target == "KD1.US" else _cut("KD1.US", deep={}))
    bars += _cut(L.SPY, deep=GONE(26), research={}) if target == L.SPY else _cut(L.SPY, deep={})
    t = Tables([x for d, r in plans.items() for x in _sealed(DAYS[d], r)], [b for b in bars if b["date"] <= DAYS[48].isoformat()])
    t.states = {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:46]}}
    rc, said = _on(monkeypatch, capsys, t, 48)
    assert rc == 0 and max(r["session"] for r in t.ledger if r["event"] == "state") == DAYS[45].isoformat(), said
    assert target not in SOURCES(t), SOURCES(t)


# ---------------------------------------------------------------- L22: the index's own rule, clause by clause (_index() is pure)
_D = lambda n: "2026-01-%02d" % n  # noqa: E731


def _returns(table):
    """returns() of _index: {(the stage's mark, source): [(decision, session of the return)]}."""
    return lambda on, source: [{"decision_session": d, "session": s} for d, s in table.get((on["stage"], source), ())]


def test_l22_a_return_is_told_from_the_first_decision_that_has_its_table():
    """The deep history is no decision's table before the 3rd. A return on it that is dated the 2nd could be told by no run before the 3rd, and from the evening of the
    3rd the shares stand otherwise and the return is gone: the research tables' own one binds."""
    window = [(None, _D(1)), ("deep", _D(3)), ("research", _D(5))]
    stages = [("", {"stage": 0}), (_D(3), {"stage": 1})]
    got = L._index(window, stages, _returns({(0, "deep"): [(_D(1), _D(2))], (1, "research"): [(_D(5), _D(6))]}))
    assert got == {L.SPY: ("research", _D(5))}


def test_l22_a_return_is_told_from_the_evening_on_which_the_share_beside_it_stands_so():
    """From the evening of the 8th the shares stand on other tables, and with them two returns are there: the research tables' one dated the 3rd, the deep history's the
    6th. Both could be told on the 8th and not before: one day, both a decision's own table, and so the older decision's. By its date alone the younger one's came first."""
    window = [("deep", _D(1)), ("research", _D(2))]
    stages = [("", {"stage": 0}), (_D(8), {"stage": 1})]
    got = L._index(window, stages, _returns({(1, "research"): [(_D(2), _D(3))], (1, "deep"): [(_D(1), _D(6))]}))
    assert got == {L.SPY: ("deep", _D(1))}


@pytest.mark.parametrize("window,want", [
    ([("deep", _D(1)), ("research", _D(2))], ("deep", _D(2))),                       # the deep history is the first table of all
    ([("research", _D(1)), ("research", _D(2)), ("deep", _D(3))], ("research", _D(2)))])
def test_l22_a_table_that_is_not_the_decisions_own_binds_only_when_it_is_the_first_of_all(window, want):
    """The earliest return is one of the second decision on the deep history, which is not that decision's own table. Where the deep history is the first table of all it
    binds, as of the first decision of which a return on it could be told by then. Where it is not, it binds nothing, and the decision's own table does, with its later return."""
    table = {(0, "deep"): [(_D(2), _D(4)), (_D(1), _D(7))], (0, "research"): [(_D(2), _D(6))]}
    assert L._index(window, [("", {"stage": 0})], _returns(table)) == {L.SPY: want}


# ---------------------------------------------------------------- L23: after ChatGPT's review of 80c66a4c (the reviewer's own cases: tests/test_paper_review_80c66a4c.py)
END = lambda t: max(r["session"] for r in t.ledger if r["event"] == "state")  # noqa: E731


def test_l23_a_name_that_was_not_measured_holds_back_from_its_decision_on():
    """P1-1, settled() by itself: the session before the decision is the furthest that such a name takes back."""
    upto = lambda n: name([r for r in flat() if r[0] <= DAYS[n]])  # noqa: E731
    m = market(names(**{"KD1.US": upto(50), "KD2.US": upto(44)}), sessions=DAYS[:51])
    for decided_, want in ((48, 47), (46, 45), (45, 44), (44, 44), (30, 44), (0, 44)):      # its own last bar counts where that is later
        assert L.settled(m, DAYS[50], set(), None, {"KD2.US": DAYS[decided_]}) == DAYS[want], decided_
    assert L.settled(m, DAYS[50]) == L.settled(m, DAYS[50], set(), None, {}) == L.settled(m, DAYS[50], set(), None, {"KD1.US": DAYS[49]}) == DAYS[44]
    assert L.settled(m, DAYS[50], {"KD2.US"}, None, {"KD2.US": DAYS[48]}) == DAYS[44]                # what the ledger was measured on is waited for as before
    assert L.settled(m, DAYS[50], {"KD2.US"}, DAYS[49], {"KD2.US": DAYS[48]}) == DAYS[44]
    assert L.settled(m, DAYS[50], {"KD1.US"}, DAYS[46], {"KD2.US": DAYS[48]}) == DAYS[47]            # of what was reached and what its decision leaves, the later one
    assert L.settled(m, DAYS[50], {"KD1.US"}, DAYS[49], {"KD2.US": DAYS[48]}) == DAYS[49]
    old = market(names(**{"KD1.US": upto(50), "KD2.US": upto(40)}), sessions=DAYS[:51])
    assert L.settled(old, DAYS[50], set(), None, {"KD2.US": DAYS[48]}) == DAYS[50]                   # stopped long ago: not waited for, with a decision or without
    two = market(names(**{"KD1.US": upto(46), "KD2.US": upto(44), "KD3.US": upto(43)}), sessions=DAYS[:51])
    assert L.settled(two, DAYS[50], set(), None, {"KD2.US": DAYS[49], "KD3.US": DAYS[46]}) == DAYS[45]      # each by its own decision; the earliest of them all ends the window
    assert L.settled(two, DAYS[50], set(), None, {"KD2.US": DAYS[49], "KD3.US": DAYS[49]}) == DAYS[46]


@pytest.mark.parametrize("order", ["buy", "pass"])
@pytest.mark.parametrize("d,last,run", [(33, 24, 33), (33, 30, 33), (33, 32, 33), (33, 33, 33), (33, 30, 35), (33, 30, 39), (33, 30, 40), (33, 23, 33), (40, 36, 41), (30, 28, 30)])
def test_l23_a_ledger_that_begins_with_a_new_names_decision_keeps_the_sessions_before_it(monkeypatch, capsys, order, d, last, run):
    """The table of KD2 ends on `last`, and its first decision is of `d`. Begun on any evening from then on, the ledger is told to the session before that decision while the
    name is waited for, and to the last session afterwards: as the one that ran on the evening before the decision, and as the one that ran on every evening."""
    plans = {25: BOUGHT(25, "KD1.US"), d: (BOUGHT if order == "buy" else PASSED)(d, "KD2.US")}
    bars = _cut("KD1.US", deep={}) + _cut(L.SPY, deep={}) + _cut("KD2.US", deep=GONE(*range(last + 1, 60)))
    ends = [_follow(monkeypatch, capsys, plans, bars, runs) for runs in ([run], [d - 1, run], [25, d - 1, d, run], range(25, run + 1))]
    waited = last >= run - L.WAIT + 1
    assert {END(t) for t in ends} == {DAYS[max(d - 1, last) if waited else run].isoformat()}, [END(t) for t in ends]
    assert all(SOURCES(t) == SOURCES(ends[0]) and _standing(t) == _standing(ends[0]) for t in ends)


@pytest.mark.parametrize("seed", range(40))
def test_l23_a_name_that_comes_later_takes_no_session_from_a_ledger_however_it_ran(monkeypatch, capsys, seed):
    """Worlds at random: names of the first evening on two tables with their gaps, and one or two names whose first decision comes later and whose only table stops
    around it, and comes back or does not. Once at the end, on the evening before each later decision, on every evening: the same end, sources and rows."""
    rnd = random.Random(2300 + seed)
    first, later = ["KD1.US", "KD2.US"][:rnd.choice([1, 2])], ["KD7.US", "KD8.US"][:rnd.choice([1, 1, 2])]
    said, bars, comes = {25: {"primary": [(s, "BUY", {"Rank": i + 1}) for i, s in enumerate(first)], "rebound": []}}, [], {s: rnd.randrange(28, 42) for s in later}
    for s, d in comes.items():
        stop = rnd.randrange(d - 7, d + 3)
        bars += _cut(s, deep=GONE(*range(stop, rnd.choice([60, 60, stop + rnd.randrange(1, 6)]))))
        for at in sorted({d, *([d + rnd.randrange(1, 5)] if rnd.random() < 0.4 else [])}):
            of = rnd.choice(["primary", "primary", "rebound"])
            said.setdefault(at, {"primary": [], "rebound": []})[of].append((s, "BUY", {"Rank": len(said[at][of]) + 1}) if rnd.random() < 0.6 else (s, "NO BUY"))
    plans = {at: receipt(DAYS[at], prices=dict.fromkeys(later, 100.0), **lists) for at, lists in said.items()}
    for s in (*first, L.SPY):
        bars += _tables(rnd, s, () if s == L.SPY else [25], 0.5) if rnd.random() < 0.5 else _cut(s, deep={})
    last = max(comes.values()) + rnd.randrange(0, 7)
    _one(monkeypatch, capsys, plans, bars, [last], [*(d - 1 for d in comes.values()), last], range(25, last + 1), [*(k for d in plans for k in (d, d + 1) if k <= last), last])


# ---------------------------------------------------------------- L24: an evening that the run cannot reach stops nothing (P1-2 of the same review)
def _beyond(n, last=48, **tables):
    """The reviewer's day: KDO is bought on the 25th; `n` names are bought one a day from the 26th, each between two tables, and passed over together on the 47th -
    one evening, 2**n looks. `tables`: KDO's own, by default one that is whole."""
    names_ = ["KD%d.US" % i for i in range(1, n + 1)]
    plans = {25: BOUGHT(25, "KDO.US"), 47: PASSED(47, *names_)}
    bars = _cut(L.SPY, deep={}) + _cut("KDO.US", **(tables or {"deep": {}}))
    for i, s in enumerate(names_, 26):
        plans[i] = BOUGHT(i, s)
        bars += _cut(s, deep={i: NO_OPEN, i + 1: None}, research={i: NO_OPEN})
    return plans, [b for b in bars if b["date"] <= DAYS[last].isoformat()]


def _told(monkeypatch, capsys, plans, bars, runs, limit, states=None):
    """(the exit code of the last run, what it said, the ledger) with at most `limit` looks an evening."""
    monkeypatch.setattr(L, "COMBINATIONS", limit)
    t = Tables([], [], None)
    t.states = states
    for k in runs:
        t.sealed, t.bars = [x for d, r in plans.items() if d <= k for x in _sealed(DAYS[d], r)], [b for b in bars if b["date"] <= DAYS[k].isoformat()]
        rc, said = _on(monkeypatch, capsys, t, k)
    return rc, said, t


@pytest.mark.parametrize("gone,want", [(46, 45), (47, 46), (48, None), (60, None)])
def test_l24_a_price_that_no_choice_moves_ends_the_run_before_the_evening_or_the_evening_stays_red(monkeypatch, capsys, gone, want):
    """KDO has one table, which ends before the evening of the 47th or does not. Where it ends before, the names are chosen within what is left, and the ledger is the
    one that an unlimited search tells. Where the evening is one that the run can tell - its last session, or the session itself - it stays what it was: not settled."""
    plans, bars = _beyond(3, deep=GONE(*range(gone, 60)))
    rc, said, t = _told(monkeypatch, capsys, plans, bars, [48], 4)
    if want is None:
        assert rc == 1 and "not settled: Unsettled: the price sources of 3 purchases are not settled by the session %s: more than 4 combinations; nothing is told" % DAYS[47].isoformat() in said, said
        return
    assert rc == 0 and END(t) == DAYS[want].isoformat(), said
    rc, _said, free = _told(monkeypatch, capsys, plans, bars, [48], 10 ** 6)
    assert rc == 0 and END(free) == END(t) and SOURCES(free) == SOURCES(t) and _standing(free) == _standing(t)


def test_l24_a_name_that_the_ledger_is_bound_to_ends_the_run_the_same_way(monkeypatch, capsys):
    """The ledger ran on the 26th and is bound to KDO's table, and to none of the three names yet. That table then ends on the 45th: the evening of the 47th is beyond
    what the run of the 48th can tell."""
    plans, bars = _beyond(3, deep=GONE(*range(46, 60)))
    _rc, _said, early = _told(monkeypatch, capsys, plans, bars, [26], 4)
    assert set(SOURCES(early)) == {"KDO.US", L.SPY}
    rc, said, t = _told(monkeypatch, capsys, plans, bars, [26, 48], 4)
    assert rc == 0 and END(t) == DAYS[45].isoformat() and SOURCES(t)["KDO.US"] == SOURCES(early)["KDO.US"], said
    rc, _said, free = _told(monkeypatch, capsys, plans, bars, [26, 48], 10 ** 6)
    assert rc == 0 and END(free) == END(t) and SOURCES(free) == SOURCES(t) and _standing(free) == _standing(t)


TWO = {"deep": GONE(27, *range(46, 60)), "research": GONE(5, *range(46, 60))}      # the 25th's own table is the deep one, the 35th's the other: KDO stands between the two


@pytest.mark.parametrize("why", ["the table that measures it goes on", "too few days before its decision", "stopped long ago", "nothing stops"])
def test_l24_what_a_choice_could_move_ends_no_run_before_its_evening(monkeypatch, capsys, why):
    """Only a price that stands whatever is chosen may set the evening aside. A name that is measured on the one of its two tables that goes on; one with too few days before its decision, which
    is not waited for; one that stopped more than ten sessions ago: the limit is the limit, and the run is red."""
    tables = {"the table that measures it goes on": dict(TWO, deep=GONE(27)), "too few days before its decision": {"deep": GONE(*range(0, 10), *range(46, 60))},
              "stopped long ago": {"deep": GONE(*range(38, 60))}, "nothing stops": {"deep": {}}}[why]
    plans, bars = _beyond(3, **tables)
    if "measures" in why:
        plans[35] = PASSED(35, "KDO.US")
    rc, said, _t = _told(monkeypatch, capsys, plans, bars, [48], 4)
    assert rc == 1 and "not settled" in said and DAYS[47].isoformat() in said, said


def test_l24_a_name_between_two_tables_that_both_end_sets_the_evening_aside_too(monkeypatch, capsys):
    """Whichever of the two is chosen for KDO, its prices end on the 45th."""
    plans, bars = _beyond(3, **TWO)
    plans[35] = PASSED(35, "KDO.US")
    rc, said, t = _told(monkeypatch, capsys, plans, bars, [48], 4)
    assert rc == 0 and END(t) == DAYS[45].isoformat(), said
    rc, _said, free = _told(monkeypatch, capsys, plans, bars, [48], 10 ** 6)
    assert rc == 0 and END(free) == END(t) and SOURCES(free) == SOURCES(t) and _standing(free) == _standing(t)


def test_l24_the_table_that_an_earlier_evening_chose_says_how_far_the_run_can_go(monkeypatch, capsys):
    """KDO's second table goes on, but the 25th measured it on the first one, which ends on the 45th: the evening of the 47th is beyond the run, once or in two."""
    plans, bars = _beyond(3, **dict(TWO, research=GONE(5)))
    plans[35] = PASSED(35, "KDO.US")
    ends = [_told(monkeypatch, capsys, plans, bars, runs, limit) for runs, limit in (([48], 4), ([36, 48], 4), ([48], 10 ** 6))]
    assert [rc for rc, _said, _t in ends] == [0, 0, 0] and {END(t) for _rc, _said, t in ends} == {DAYS[45].isoformat()}
    assert all(SOURCES(t) == SOURCES(ends[0][2]) and _standing(t) == _standing(ends[0][2]) for _rc, _said, t in ends)


@pytest.mark.parametrize("stops,red", [(45, True), (44, True), (40, True), (46, True)])
def test_l24_a_new_name_whose_table_ended_before_its_decision_sets_no_earlier_evening_aside(monkeypatch, capsys, stops, red):
    """KDF's one table ends days before its first decision, of the 47th. It holds back from that decision on (L23): the ledger is told to the 46th, the evening on which
    the three names stand together. That evening is one that the run can tell, so the limit is the limit - the table's own last day is not what ends the run."""
    plans, bars = _beyond(3)
    plans[46], plans[47] = PASSED(46, "KD1.US", "KD2.US", "KD3.US"), PASSED(47, "KDF.US")
    bars = bars + [b for b in _cut("KDF.US", deep=GONE(*range(stops, 60))) if b["date"] <= DAYS[48].isoformat()]
    rc, said, _t = _told(monkeypatch, capsys, plans, bars, [48], 4)
    assert (rc == 1) is red and DAYS[46].isoformat() in said and "not settled" in said, said
    rc, _said, free = _told(monkeypatch, capsys, plans, bars, [48], 10 ** 6)
    assert rc == 0 and END(free) == DAYS[46].isoformat()                      # and a search without a limit tells it to there


@pytest.mark.parametrize("again", [(), (47,), (45, 47)])
def test_l24_a_new_name_holds_back_from_its_first_decision_however_often_it_comes_again(monkeypatch, capsys, again):
    """KDF's one table ends on the 39th, and its decisions begin on the 44th: the run is told to the 43rd, and the evening of the 46th is beyond it, also when
    KDF is decided again after that evening."""
    plans, bars = _beyond(3)
    del plans[47]
    plans[46] = PASSED(46, "KD1.US", "KD2.US", "KD3.US")
    plans.update({k: PASSED(k, "KDF.US") for k in (44, *again)})
    bars = bars + [b for b in _cut("KDF.US", deep=GONE(*range(40, 60))) if b["date"] <= DAYS[48].isoformat()]
    rc, said, t = _told(monkeypatch, capsys, plans, bars, [48], 4)
    assert rc == 0 and END(t) == DAYS[43].isoformat(), said
    rc, _said, free = _told(monkeypatch, capsys, plans, bars, [48], 10 ** 6)
    assert rc == 0 and END(free) == END(t) and SOURCES(free) == SOURCES(t) and _standing(free) == _standing(t)


def test_l24_a_bound_name_ends_the_run_also_where_no_new_name_is_waited_for(monkeypatch, capsys):
    """The three names have too few days before their decisions to be waited for by themselves; KDO, which the ledger is bound to, ends on the 45th."""
    plans, bars = _beyond(3, deep=GONE(*range(46, 60)))
    late = DAYS[12].isoformat()
    bars = [b for b in bars if b["symbol"] in ("KDO.US", L.SPY) or b["date"] >= late]
    rc, said, t = _told(monkeypatch, capsys, plans, bars, [26, 48], 4)
    assert rc == 0 and END(t) == DAYS[45].isoformat(), said


def test_l24_a_table_of_a_decision_beyond_the_states_counts_for_nothing(monkeypatch, capsys):
    """KDO's table ends on the 40th. Its other one goes on, but it is the own table of the 47th's decision alone, and the states are read to the 46th: the evening of the
    46th is beyond KDO's prices all the same."""
    plans, bars = _beyond(3, deep=GONE(*range(41, 60)), research=GONE(5))
    plans[46], plans[47] = PASSED(46, "KD1.US", "KD2.US", "KD3.US"), PASSED(47, "KDO.US")
    read = {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:47]}}
    rc, said, t = _told(monkeypatch, capsys, plans, bars, [48], 4, read)
    assert rc == 0 and END(t) == DAYS[40].isoformat(), said
    rc, _said, free = _told(monkeypatch, capsys, plans, bars, [48], 10 ** 6, read)
    assert rc == 0 and END(free) == END(t) and SOURCES(free) == SOURCES(t) and _standing(free) == _standing(t)


def test_l24_the_states_reach_is_the_choices_own(monkeypatch, capsys):
    """The market's states are read to the 45th: the names are chosen to there from the first look on, and the evening of the 47th is not looked at."""
    plans, bars = _beyond(3)
    looked = []
    real = L.choose_sources
    monkeypatch.setattr(L, "choose_sources", lambda *a, **k: looked.append(a[5]) or real(*a, **k))
    rc, said, t = _told(monkeypatch, capsys, plans, bars, [48], 4, {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:46]}})
    assert rc == 0 and END(t) == DAYS[45].isoformat() and set(looked) == {DAYS[45]}, (said, looked)


def test_l24_the_stop_names_its_evening():
    stop = L.Unsettled("said", "2026-12-07")
    assert (str(stop), stop.evening, L.Unsettled("said").evening) == ("said", "2026-12-07", "")


@pytest.mark.parametrize("seed", range(30))
def test_l24_within_the_limit_or_beyond_it_a_ledger_that_is_told_is_the_unlimited_ones(monkeypatch, capsys, seed):
    """Days at random: two to four names between two tables, passed over together on an evening near the end; KDO with one table that stops somewhere, or two, or none
    that stops; the states read to the end or not. With three looks an evening the run is red, or it tells exactly what a search without a limit tells."""
    rnd = random.Random(2400 + seed)
    n, evening, last = rnd.choice([2, 2, 3, 4]), rnd.randrange(40, 48), 48
    names_ = ["KD%d.US" % i for i in range(1, n + 1)]
    plans = {25: BOUGHT(25, "KDO.US"), evening: PASSED(evening, *names_)}
    stop = rnd.choice([60, 60, *range(evening - 4, evening + 2)])
    kdo = {"deep": GONE(*range(stop, 60))}
    if rnd.random() < 0.4:                                                    # KDO between two tables, which end together or not
        kdo = {"deep": GONE(27, *range(stop, 60)), "research": GONE(5, *range(rnd.choice([stop, stop, 60]), 60))}
        plans[35] = PASSED(35, "KDO.US")
    bars = _cut(L.SPY, deep={}) + _cut("KDO.US", **kdo)
    for i, s in enumerate(names_, 26):
        plans[i] = BOUGHT(i, s)
        bars += _cut(s, deep={i: NO_OPEN, i + 1: None}, research={i: NO_OPEN})
    read = rnd.choice([None, None, {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:rnd.randrange(evening - 2, evening + 3)]}}])
    runs = rnd.choice([[last], [30, last], [evening - 1, last]])
    rc, said, t = _told(monkeypatch, capsys, plans, bars, runs, 3, read)
    free_rc, _said, free = _told(monkeypatch, capsys, plans, bars, runs, 10 ** 6, read)
    assert free_rc == 0
    if rc:
        assert "not settled" in said and END(free) >= DAYS[min(evening, last) - 1].isoformat(), (seed, said)      # never red for an evening far beyond what is told
    else:
        assert END(t) == END(free) and SOURCES(t) == SOURCES(free) and _standing(t) == _standing(free), seed


# ---------------------------------------------------------------- L25: a state is waited for by the sessions that are over, not by what is told (P1-3 of the same review)
def _read(missing=(), upto=60):
    return {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:upto]}, "vix_days": [d for d in DAYS if d not in missing]}


def test_l25_the_wait_of_a_state_is_counted_to_the_last_session_that_is_over():
    days = DAYS[19:34]                                                        # the last finished session is the 33rd
    for hole, bound in ((20, True), (23, True), (24, False), (30, False)):    # ten sessions with the last one: still waited for
        for through in (33, 31, 26, hole):
            states, reach, new, _other = L.state_rows([], _read([DAYS[hole]]), days, DAYS[through], "of record", "t")
            if bound:
                assert reach == DAYS[through] and DAYS[hole] not in states and len(new) == through - 18, (hole, through)
                assert [body(r)["state"] is None for r in new] == [d == DAYS[hole] for d in days[:through - 18]]
            else:
                end = min(through, hole - 1)                                  # what was asked for, and no further than the state that is waited for
                assert reach == DAYS[end] and len(new) == end - 18 and set(states) == set(days[:end - 18]), (hole, through)
    # a second state that lacks takes the first one's time back no more than a price does
    states, reach, new, _other = L.state_rows([], _read([DAYS[20], DAYS[28]]), days, DAYS[33], "of record", "t")
    assert reach == DAYS[27] and [body(r)["state"] is None for r in new] == [False, True, *[False] * 7]
    assert L.state_rows([], _read([DAYS[20]]), days, DAYS[18], "of record", "t")[1:3] == (DAYS[18], [])      # nothing asked for, nothing bound


@pytest.mark.parametrize("stops", [None, 31, 33])
@pytest.mark.parametrize("second", [None, 30, 33])
@pytest.mark.parametrize("last", [34, 35, 38])
def test_l25_a_state_that_never_comes_is_bound_as_not_read_on_the_same_evening_however_the_ledger_ran(monkeypatch, capsys, stops, second, last):
    """The VIX of the first session never comes. KD1's prices stop, or another session's state lacks as well, or neither. From the tenth session after it the state is bound
    as not read - by the ledger that began that evening, and by the one that ran on every evening before - and until then it is waited for."""
    bars = [b for b in _cut(L.SPY, deep={}) + _cut("KD1.US", deep=GONE(*range(stops + 1, 60)) if stops else {})]
    plans, read = {25: BOUGHT(25, "KD1.US")}, _read([DAYS[25], *([DAYS[second]] if second else [])])
    ends = []
    for runs in ([last], range(25, last + 1), [30, last]):
        _rc, _said, t = _told(monkeypatch, capsys, plans, bars, runs, L.COMBINATIONS, read)
        ends.append({r["session"]: body(r)["state"] is None for r in t.ledger if r["event"] == "state"})
    assert ends[0] == ends[1] == ends[2], ends
    assert ends[0].get(DAYS[25].isoformat()) == (True if last >= 35 else None)


# ---------------------------------------------------------------- L26: what the evenings before the limit measured says how far the run can go (P1-1 of the review of c7c524e8)
@pytest.mark.parametrize("seed", range(30))
def test_l26_a_run_is_red_only_for_an_evening_that_the_unlimited_one_tells(monkeypatch, capsys, seed):
    """Worlds at random: KDO on one or two tables with their holes and ends, bought or passed over once more; another name now and then; the index whole or with holes;
    the states read to the end or not. Once with the limit: red exactly where a search without one tells that evening, else its ledger. And the same in two runs."""
    rnd = random.Random(2600 + seed)
    n, evening, last = rnd.choice([2, 2, 3]), rnd.randrange(38, 48), 48
    names_, limit, stop = ["KD%d.US" % i for i in range(1, n + 1)], 2 ** n - 1, rnd.choice([*range(evening - 6, evening + 3)])

    def tables(two):
        hole = lambda: rnd.choice([(), (), tuple(range(rnd.randrange(1, 16))), (rnd.randrange(5, 40),)])  # noqa: E731
        return {of: GONE(*hole(), *range(rnd.choice([stop, stop, 60, evening - 2]), 60)) for of in ("deep", "research") if of == "deep" or rnd.random() < two}
    plans = {25: BOUGHT(25, "KDO.US"), evening: PASSED(evening, *names_)}
    bars = _cut("KDO.US", **tables(0.6)) + (_cut(L.SPY, deep={}) if rnd.random() < 0.6 else _cut(L.SPY, **tables(0.5)))
    for s, share in (("KDO.US", 0.6), ("KDX.US", 0.5)):
        k = rnd.randrange(26 + n, evening)
        if rnd.random() < share and k not in plans:
            plans[k] = rnd.choice([PASSED, PASSED, BOUGHT])(k, s)
            bars += _cut(s, **tables(0.4)) if s == "KDX.US" else []
    for i, s in enumerate(names_, 26):
        plans[i] = BOUGHT(i, s)
        bars += _cut(s, deep={i: NO_OPEN, i + 1: None}, research={i: NO_OPEN})
    read = rnd.choice([None, None, {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:rnd.randrange(evening - 3, evening + 3)]}}])
    free_rc, _said, free = _told(monkeypatch, capsys, plans, bars, [last], 10 ** 6, read)
    assert free_rc == 0
    for runs in ([last], [rnd.randrange(27, last), last]):
        rc, said, t = _told(monkeypatch, capsys, plans, bars, runs, limit, read)
        assert (rc == 1) is (END(free) >= DAYS[evening].isoformat()), (seed, runs, said)
        assert "not settled" in said if rc else (END(t), SOURCES(t), _standing(t)) == (END(free), SOURCES(free), _standing(free)), (seed, runs)


@pytest.mark.parametrize("seed", range(40))
def test_l26_nor_for_a_name_that_nothing_measures_or_a_portfolio_that_was_withdrawn(monkeypatch, capsys, seed):
    """P1-1 and P1-2 of the review of 2d8dfb61, in worlds at random: two names of one or two tables with holes at their decisions, so that now and then nothing
    measures them; and a ledger that had run before, once with a price taken away from it, so that a portfolio is withdrawn or answers."""
    rnd = random.Random(2660 + seed)
    n, evening = rnd.choice([2, 2, 3]), rnd.randrange(40, 56)
    last, limit, stop = min(58, evening + rnd.randrange(1, 4)), 2 ** n - 1, rnd.choice([*range(evening - 6, evening + 3)])
    names_ = ["KD%d.US" % i for i in range(1, n + 1)]
    plans, bars = {evening: PASSED(evening, *names_)}, []

    def tables(days, two):
        out = {}
        for of in ("deep", "research"):
            if of == "deep" or rnd.random() < two:
                gone = {d + k for d in days if rnd.random() < 0.45 for k in range(rnd.randrange(1, 4))} | set(range(rnd.randrange(1, 16)) if rnd.random() < 0.3 else ())
                out[of] = GONE(*sorted(gone), *range(rnd.choice([stop, stop, 60, evening - 2]), 60))
        return out
    for s, first in (("KDO.US", 25), ("KDX.US", rnd.randrange(26, 34))):
        days = [d for d in sorted({first, *rnd.sample(range(first + 1, last), rnd.choice([0, 1, 1, 2]))}) if d not in range(34, 34 + n) and d not in plans]
        plans.update({d: rnd.choice([PASSED, BOUGHT])(d, s) for d in days})
        bars += _cut(s, **tables(days, 0.7))
    bars += _cut(L.SPY, deep={}) if rnd.random() < 0.6 else _cut(L.SPY, **tables([25], 0.5))
    for i, s in enumerate(names_, 34):
        plans[i] = BOUGHT(i, s)
        bars += _cut(s, deep={i: NO_OPEN, i + 1: None}, research={i: NO_OPEN})
    early, who, day = rnd.randrange(27, 33), rnd.choice(["KDO.US", "KDX.US"]), DAYS[rnd.randrange(20, 30)].isoformat()
    steps = [(early, None), (early + 1, (who, day)), (last, None)] if rnd.random() < 0.6 else [(last, None)]

    def run(cap):
        monkeypatch.setattr(L, "COMBINATIONS", cap)
        t = Tables([], [], None)
        t.states = None
        for k, away in steps:
            t.sealed = [r for d, x in plans.items() if d <= k for r in _sealed(DAYS[d], x)]
            t.bars = [b for b in bars if b["date"] <= DAYS[k].isoformat() and (b["symbol"], b["date"]) != away]
            rc, said = _on(monkeypatch, capsys, t, k)
            assert rc == 0 or k == last, said
        return rc, said, t
    free_rc, _said, free = run(10 ** 6)
    assert free_rc == 0
    rc, said, t = run(limit)
    assert (rc == 1) is (END(free) >= DAYS[evening].isoformat()), (seed, said)
    assert "not settled" in said if rc else (END(t), SOURCES(t), _standing(t)) == (END(free), SOURCES(free), _standing(free)), seed


# ---------------------------------------------------------------- L27: a run that is not settled restarts no waiting period (the ruling on e9aebc11)
def _interrupted_run(monkeypatch, capsys, plans, bars, steps):
    """(exit codes, the ledger) of runs on these evenings; a step is (evening, limit, the bars that are away)."""
    t, codes = Tables([], [], None), []
    t.states = None
    for k, limit, away in steps:
        monkeypatch.setattr(L, "COMBINATIONS", limit)
        t.sealed = [r for d, x in plans.items() if d <= k for r in _sealed(DAYS[d], x)]
        t.bars = [b for b in bars if b["date"] <= DAYS[k].isoformat() and not (b["symbol"] == "KDO.US" and b["date"] in away)]
        codes.append(_on(monkeypatch, capsys, t, k)[0])
    return codes, t


_MARKS = lambda t: [(r["event"], r["session"], json.loads(r["body"])["since"]) for r in t.ledger if r["row_kind"] == "evidence" and r["source"] == r["way"] == "primary"]  # noqa: E731


@pytest.mark.parametrize("red", [(), (48,), (48, 49), (49, 50), (48, 50)])
@pytest.mark.parametrize("back", [51, 57, 58, 59])
def test_l27_the_day_on_which_the_evidence_went_stands_whether_that_run_was_settled_or_not(monkeypatch, capsys, red, back):
    """KDO's portfolio loses a price from the 48th on. Runs in between are not settled, that of the 48th among them or not. The absence is of the 48th either way, and so
    is the end of the ten sessions: back by the 57th it answers, later it is withdrawn for good."""
    plans, bars = _beyond(3, last=59)
    hole = {DAYS[24].isoformat()}
    steps = [(26, 10 ** 6, ()), (46, 10 ** 6, ()), *((k, 4 if k in red else 10 ** 6, hole if k < back else ()) for k in range(48, back + 1))]
    codes, t = _interrupted_run(monkeypatch, capsys, plans, bars, steps)
    assert codes == [0, 0, *(1 if k in red and k >= 48 else 0 for k in range(48, back + 1))]
    end = ("answers" if back <= 57 else "withdrawn", DAYS[min(back, 58)].isoformat(), DAYS[48].isoformat())
    marks = _MARKS(t)
    assert (marks[0], marks[-1]) == (("absent", DAYS[48].isoformat(), DAYS[48].isoformat()), end), marks
    assert {(e, since) for e, _day, since in marks[:-1]} == {("absent", DAYS[48].isoformat())} and (red or len(marks) == 2), marks      # more rows of one absence only where a run of it was stopped
    ways = [json.loads(r["body"])["reached"] for r in t.ledger if r["row_kind"] == "evidence" and r["event"] == "absent" and r["source"] == r["way"] == "primary"]
    assert ways == sorted(set(ways))                                          # each asks for more than the one before it
    assert L.verify([r for r in t.ledger if r["class"] == "of record"]) == []


def test_l27_a_run_that_is_not_settled_marks_what_stands_and_tells_nothing(monkeypatch, capsys):
    """Every stream that stands is marked once, with the cause; no figure, no source and no state is written; the next settled run says that each answers. The other
    class is not touched. With the writing off nothing is written."""
    plans, bars = _beyond(3, last=49)
    codes, t = _interrupted_run(monkeypatch, capsys, plans, bars, [(26, 4, ()), (46, 4, ())])
    before = list(t.ledger)
    stands = {L.stream_of(r) for r in before if r["row_kind"] not in ("bound", "evidence")}
    monkeypatch.setattr(L, "COMBINATIONS", 4)
    t.sealed = [r for d, x in plans.items() for r in _sealed(DAYS[d], x)]
    t.bars = [b for b in bars if b["date"] <= DAYS[48].isoformat()]
    rc, said = _on(monkeypatch, capsys, t, 48)
    new = t.ledger[len(before):]
    marks = [r for r in new if r["row_kind"] == "evidence"]
    assert codes == [0, 0] and rc == 1 and "the interruption is written: %d stream(s) whose evidence was not looked at" % len(stands) in said
    assert {tuple(json.loads(r["body"])["stream"]) for r in marks} == stands and len(marks) == len(stands) and {r["event"] for r in marks} == {"absent"}
    assert {json.loads(r["body"])["why"] for r in marks} == {"the run of this session was not settled: its evidence was not looked at"}
    assert {(r["row_kind"], r["event"]) for r in new} - {("evidence", "absent")} <= {("bound", "ties"), ("bound", "decision"), ("bound", "missing")} and {r["class"] for r in new} == {"of record"}
    n = len(t.ledger)
    rc, _said = _on(monkeypatch, capsys, t, 48)                               # once more on the same evening: they are marked already
    assert rc == 1 and len(t.ledger) == n
    monkeypatch.setattr(L, "COMBINATIONS", 10 ** 6)
    rc, _said = _on(monkeypatch, capsys, t, 48)
    after = [r for r in t.ledger[n:] if r["row_kind"] == "evidence"]
    assert rc == 0 and {tuple(json.loads(r["body"])["stream"]) for r in after} == stands and {r["event"] for r in after} == {"answers"}


def test_l27_where_nothing_stands_yet_nothing_is_marked():
    assert L.interrupted([], "2026-12-22") == []


def test_l27_only_the_class_that_was_stopped_is_marked_and_only_when_the_ledger_writes(monkeypatch, capsys):
    """A rehearsal of another name stands beside the decisions of record. The run that stops for the choice of record tells the rehearsals as on any evening, and
    marks nothing of them. Without the switch a run marks nothing at all."""
    plans, bars = _beyond(3, last=49)
    t = Tables([], [], None)
    t.states = None
    monkeypatch.setattr(L, "COMBINATIONS", 4)
    trial = _sealed(DAYS[25], receipt(DAYS[25], primary=[("KDR.US", "BUY")], cls="rehearsal"))
    bars = bars + [b for b in _cut("KDR.US", deep={}) if b["date"] <= DAYS[49].isoformat()]

    def run(k, **env):
        t.sealed = trial + [r for d, x in plans.items() if d <= k for r in _sealed(DAYS[d], x)]
        t.bars = [b for b in bars if b["date"] <= DAYS[k].isoformat()]
        return _run(monkeypatch, capsys, t, AT(k), **env)[0]
    assert run(46, TFB_PAPER_LEDGER_WRITE="on") == 0
    n = len(t.ledger)
    assert run(48) == 1 and len(t.ledger) == n                                # the switch is off
    assert run(48, TFB_PAPER_LEDGER_WRITE="on") == 1
    new = t.ledger[n:]
    assert {r["class"] for r in new if r["row_kind"] == "evidence"} == {"of record"} and {json.loads(r["body"])["stream"][1] for r in new if r["row_kind"] == "evidence"} == {"of record"}
    assert any(r["class"] == "rehearsal" and r["row_kind"] in ("portfolio", "name") for r in new)      # that class is told
    assert L.verify([r for r in t.ledger if r["class"] == "of record"]) == [] == L.verify([r for r in t.ledger if r["class"] == "rehearsal"])


@pytest.mark.parametrize("whole", [47, 48, 49])
def test_l27_only_evidence_through_the_stopped_session_answers(monkeypatch, capsys, whole):
    """The run of the 48th is stopped. The next one has KDO's prices to the 47th alone: they show nothing of the 48th. To the 48th they do."""
    plans, bars = _beyond(3, last=49)
    away = {DAYS[k].isoformat() for k in range(whole + 1, 50)}
    codes, t = _interrupted_run(monkeypatch, capsys, plans, bars, [(26, 10 ** 6, ()), (46, 10 ** 6, ()), (48, 4, ()), (49, 10 ** 6, away)])
    assert codes == [0, 0, 1, 0]
    assert [m[:2] for m in _MARKS(t)] == [("absent", DAYS[48].isoformat())] + [("answers", DAYS[49].isoformat())] * (whole >= 48)


def test_l27_what_a_mark_asks_for():
    """evidence_rows() by itself: the first day stands; an interruption asks for its own session; a later one, or a later look that finds the evidence missing, for more; the
    same reading again writes nothing; without an interruption an absence asks once; and the end of the ten sessions comes before all of that."""
    key, stand = ("name", "of record", "primary", "recommended", "2026-12-01", "KD1.US"), {"row_kind": "name", "class": "of record", "source": "primary", "way": "recommended",
                                                                                           "decision_session": "2026-12-01", "symbol": "KD1.US", "session": "2026-12-04", "revision": 0, "event": "x", "body": "{}"}
    assert L.stream_of(stand) == key
    written = [stand]

    def step(day, through=None, stopped=False, there=False):
        new = L.evidence_rows(written, [] if there else [(key, "w")], day, through, stopped)
        written.extend(new)
        return [(r["event"], *(json.loads(r["body"]).get(k) for k in ("since", "reached", "interrupted"))) for r in new]
    assert step("2026-12-07", "2026-12-07") == [("absent", "2026-12-07", "2026-12-07", None)] and step("2026-12-08", "2026-12-08") == []      # an ordinary absence is one row
    assert step("2026-12-09", "2026-12-09", True) == [("absent", "2026-12-07", "2026-12-09", True)] and step("2026-12-09", "2026-12-09", True) == []
    assert step("2026-12-09", "2026-12-09") == []
    assert step("2026-12-10", "2026-12-08") == [] and step("2026-12-10", "2026-12-10") == [("absent", "2026-12-07", "2026-12-10", True)]
    assert step("2026-12-11", "2026-12-11", there=True) == [("answers", "2026-12-07", "2026-12-11", None)]
    assert step("2026-12-14", "2026-12-14") == [("absent", "2026-12-14", "2026-12-14", None)] and step("2026-12-15", "2026-12-15") == []      # a new absence knows nothing of the old interruption
    assert step("2026-12-15", "2026-12-14", True) == [("absent", "2026-12-14", "2026-12-14", True)] and step("2026-12-15", "2026-12-14", True) == []      # the stop is said, though it asks for no more
    assert step("2026-12-29", "2026-12-29", True) == [("withdrawn", "2026-12-14", "2026-12-29", None)] and step("2026-12-30", "2026-12-30", True) == []
