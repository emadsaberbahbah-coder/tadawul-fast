"""tests/test_paper_book_v190_size.py - scripts/paper_book.py 1.9.0 [SIZE] (owner, 22 Dec 2026: fewer than ten holdings,
about a tenth of the account a trade, measured without real cash).

Invented names only.
  Z1 size_order(): 10 % of the arm in whole shares at the limit; under 9 % the pick waits; the loss at the stop counts
     both commissions and is measured from the limit, not from the entry; the ceiling; nine names
  Z2 the arms place A's own orders at their own size: P, Q and R differ by the ceiling alone; A does not change
  Z3 the plan's half size is not applied; a pick the arm's cash pays under 9 % of waits, it is not bought small
  Z4 nine names at most, and a name sold makes room
  Z5 the tables: what the size did, and each pick left out beside A's result for it
  Z6 a whole run: off is 1.8.0 row for row; on adds two sections; the forward one starts with the plan of 23 Dec; the
     public log carries counts only
  Z7 the switch, the workflow, the version, the pin and the CI lane
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
import yaml

from scripts import paper_book as pb
from tests.test_paper_book import BQ, COST, LEDGER, NOW, SESSIONS, Query, bar, bars_rows, ledger_row, spy_flat
from tests.test_news_board import Book, Sheet

D = dt.date
ROOT = Path(__file__).resolve().parents[1]
CAP = 100000.0                                                          # SAR; 10 % is 10,000 SAR = 2,666.67 USD


def no_fee(n):
    return 0.0


def fee(n):
    return pb.schedule_fee(0.0199, 1.99, 15.0)(n)


# ----------------------------------------------------------------------------- Z1
def test_z1_ten_percent_in_whole_shares_at_the_limit():
    assert pb.size_order(100.0, 92.0, 3.75, CAP, 0, no_fee, None) == (26, "", "")            # 2,666.67 / 100
    assert pb.size_order(100.0, 92.0, 3.75, CAP, 8, no_fee, 1.0) == (26, "", "")
    n, wait, words = pb.size_order(1400.0, 1300.0, 3.75, CAP, 0, no_fee, None)               # one share: 5.25 %
    assert (n, wait) == (1, "ticket") and "5.2 % of the arm (9 % at least)" in words
    assert pb.size_order(3000.0, 2900.0, 3.75, CAP, 0, no_fee, None)[:2] == (0, "ticket")    # not one share
    assert pb.size_order(1250.0, 1200.0, 3.75, CAP, 0, no_fee, None)[:2] == (2, "")          # 9.4 %: bought
    assert pb.size_order(0.0, 0.0, 3.75, CAP, 0, no_fee, None)[1] == "ticket"
    assert pb.size_order(10.0, 9.0, 3.75, 0.0, 0, no_fee, None)[1] == "ticket"               # an arm worth nothing
    assert pb.stop_loss_pct(10, 10.0, 9.0, 3.75, 0.0, no_fee) == 0.0


def test_z1_the_loss_is_measured_from_the_limit_with_both_commissions():
    # 26 shares, limit 100, stop 90: 26 x 10 x 3.75 = 975 SAR = 0.975 %; two orders of 8.58 SAR: 0.992 %
    assert pb.stop_loss_pct(26, 100.0, 90.0, 3.75, CAP, no_fee) == pytest.approx(0.975)
    assert pb.stop_loss_pct(26, 100.0, 90.0, 3.75, CAP, fee) == pytest.approx(0.975 + 2 * 1.99 * 1.15 * 3.75 / 1000)
    assert pb.size_order(100.0, 90.0, 3.75, CAP, 0, fee, 1.0)[1] == ""
    # one point lower: 1.0725 % before costs - P waits, Q buys
    n, wait, words = pb.size_order(100.0, 89.0, 3.75, CAP, 0, fee, 1.0)
    assert (n, wait) == (26, "loss") and words == "its stop would lose 1.09 % of the arm (1.00 % at most)"
    assert pb.size_order(100.0, 89.0, 3.75, CAP, 0, fee, 1.25)[1] == ""
    assert pb.size_order(100.0, 86.0, 3.75, CAP, 0, fee, 1.25)[1] == "loss"
    assert pb.size_order(100.0, 86.0, 3.75, CAP, 0, fee, None)[1] == ""
    # the commissions alone can take a pick over the ceiling
    edge = 100.0 - 1.0 * CAP / 100.0 / (26 * 3.75)
    assert pb.size_order(100.0, edge, 3.75, CAP, 0, no_fee, 1.0)[1] == ""
    assert pb.size_order(100.0, edge, 3.75, CAP, 0, fee, 1.0)[1] == "loss"


def test_z1_whole_shares_are_counted_exactly():
    """ChatGPT's review of c62327a5: a value of 30,012 and a limit of 100.04 USD are exactly eight shares."""
    assert 30012.0 * 10.0 / 100.0 // (100.04 * 3.75) == 7                         # what floats say
    assert pb.size_order(100.04, 92.0, 3.75, 30012.0, 0, no_fee, None) == (8, "", "")
    assert pb.size_order(100.04, 92.0, 3.75, 30012.0 - 1e-7, 0, no_fee, None)[0] == 8     # money is read to a millionth
    # exactly 9 %: nine shares at 1 % of the arm each, when the cash pays nine
    value, limit = 37500.0, 100.0
    assert pb.size_order(limit, 95.0, 3.75, value, 0, no_fee, None, room=9 * 375.0) == (9, "", "")
    assert pb.size_order(limit, 95.0, 3.75, value, 0, no_fee, None, room=9 * 375.0 - 0.01)[1] == "cash"


def test_z1_the_ceiling_is_read_on_the_shares_the_cash_pays():
    """ChatGPT's review of c62327a5: 20 shares lose 1.008 %, the 19 the cash pays 0.958 % - a pick of 19."""
    value = 80000.0
    limit = 0.0985 * value / 20 / 3.75                                             # 19 shares are 9.36 % of the arm
    stop = limit - 0.01008 * value / 20 / 3.75
    room = 19 * limit * 3.75 + 1
    assert pb.size_order(limit, stop, 3.75, value, 0, no_fee, 1.0)[1] == "loss"
    assert pb.size_order(limit, stop, 3.75, value, 0, no_fee, 1.0, room=room) == (19, "", "")
    # the cash is the limit's, commission counted: 6,958 of room does not place an order that may cost 7,500
    n, wait, words = pb.size_order(100.0, 95.0, 3.75, 75000.0, 0, no_fee, None, room=6958.0)
    assert n == 18 and wait == "" and n * 375.0 <= 6958.0
    assert pb.size_order(100.0, 95.0, 3.75, 75000.0, 0, no_fee, None, room=6700.0)[1:] == (
        "cash", "the arm's cash over its floor does not pay a ticket of 9 %")


def test_z1_nine_names():
    assert pb.size_order(100.0, 92.0, 3.75, CAP, 9, no_fee, None)[1:] == ("names", "the arm holds 9 names already")
    assert pb.SIZE_MAX_NAMES * pb.SIZE_TARGET_PCT == 90.0                 # nine tickets and the 10 % cash floor


# ----------------------------------------------------------------------------- Z2, Z3
def _order(sym, limit=101.0, stop=92.0, qty=3, plan="2026-11-03", why=""):
    return {"plan_date": plan, "cut_at": plan + " 09:00", "symbol": sym, "ccy": "USD", "qty": qty, "limit": limit,
            "stop": stop, "why": why}


def _run(a_orders, prices=None, capital=CAP, floor=10.0, **kw):
    table = {"SPY": spy_flat()}
    for o in a_orders:
        table.setdefault(o["symbol"], {d: bar(100, 101, 99, 100) for d in SESSIONS})
    table.update(prices or {})
    orders = {a: [dict(o) for o in a_orders] for a in ("A",) + pb.SIZE_ARMS}
    return pb.run_arms(orders, pb.Bars(bars_rows(table)), [], SESSIONS[0], capital, 7.5, 21, floor,
                       extra=pb.SIZE_ARMS, fee=no_fee, **kw)["arms"]


def test_z2_the_same_orders_at_the_arms_own_size():
    # the loss at 26 shares from the limit 101: stop 92 -> 0.88 %, 90 -> 1.07 %, 85 -> 1.56 %
    arms = _run([_order("AAA.US"), _order("BBB.US", stop=90.0), _order("CCC.US", stop=85.0)])
    bought = {a: sorted(o["symbol"] for o in arms[a]["orders"] if o["fill"]) for a in arms if a in ("A",) + pb.SIZE_ARMS}
    assert bought == {"A": ["AAA.US", "BBB.US", "CCC.US"], "P": ["AAA.US"], "Q": ["AAA.US", "BBB.US"],
                      "R": ["AAA.US", "BBB.US", "CCC.US"]}
    for a in pb.SIZE_ARMS:
        assert {o["shares"] for o in arms[a]["orders"] if o["fill"]} == {26}
        assert all(o["fill"] == 100.0 and o["limit"] == 101.0 for o in arms[a]["orders"] if o["fill"])
    assert {o["shares"] for o in arms["A"]["orders"]} == {3}                     # the plan's own size, unchanged
    waits = [(o["symbol"], o["wait"]) for o in arms["P"]["orders"] if o.get("wait")]
    assert waits == [("BBB.US", "loss"), ("CCC.US", "loss")]
    assert not any(o.get("wait") for o in arms["A"]["orders"] + arms["R"]["orders"])


def test_z2_the_arms_leave_like_a():
    prices = {"AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    prices["AAA.US"][SESSIONS[3]] = bar(99, 99, 91, 93)                          # through the stop 92
    arms = _run([_order("AAA.US")], prices)
    for a in ("A",) + pb.SIZE_ARMS:
        o = arms[a]["orders"][0]
        assert (o["exit"], o["exit_date"]) == (92.0, SESSIONS[3]) and o["result"].endswith("stopped"), a
    assert arms["R"]["orders"][0]["pl_sar"] == pytest.approx(26 / 3 * arms["A"]["orders"][0]["pl_sar"])


def test_z3_a_pick_the_cash_does_not_pay_whole_waits():
    # a floor of 85 %: 15,000 SAR to spend - the first ticket takes 9,750, the second would get 5,250 (5 %)
    arms = _run([_order("AAA.US"), _order("BBB.US")], floor=85.0)
    r = {o["symbol"]: o for o in arms["R"]["orders"]}
    assert r["AAA.US"]["shares"] == 26 and r["BBB.US"]["fill"] is None and r["BBB.US"]["wait"] == "cash"
    assert r["BBB.US"]["result"] == "waits: the arm's cash over its floor does not pay a ticket of 9 %"
    assert {o["symbol"]: o["shares"] for o in arms["A"]["orders"]} == {"AAA.US": 3, "BBB.US": 3}


def test_z3_a_pick_not_ordered_or_already_held_reads_as_in_a():
    late = _order("AAA.US", plan="2026-11-04")
    gone = _order("BBB.US", why="not ordered: CHECK - no price")
    arms = _run([_order("AAA.US"), late, gone])
    for a in pb.SIZE_ARMS:
        got = {(o["symbol"], o["plan_date"]): o["result"] for o in arms[a]["orders"]}
        assert got[("AAA.US", "2026-11-04")] == "not bought: already held in this arm"
        assert got[("BBB.US", "2026-11-03")] == "not ordered: CHECK - no price"


def test_z3_an_order_is_decided_before_the_open_not_by_another_fill():
    """ChatGPT's review of c62327a5: the first order fills during the session or not at all, the second at the open. The
    second must read the same either way: the first one's later low is not known at the open."""
    def second(low, **kw):
        day = SESSIONS[1]
        prices = {"AAA.US": {d: bar(103, 104, low if d == day else 102, 103) for d in SESSIONS}}
        o = _run([_order("AAA.US"), _order("BBB.US")], prices, **kw)["R"]["orders"]
        got = {x["symbol"]: x for x in o}
        return got["AAA.US"]["fill"], (got["BBB.US"]["fill"], got["BBB.US"].get("wait"), got["BBB.US"]["shares"])
    for kw in (dict(floor=85.0), dict(floor=0.0), dict(floor=81.0)):               # the cash of one ticket, of ten, of two short
        touched, untouched = second(100.0, **kw), second(102.0, **kw)
        assert touched[0] == 101.0 and untouched[0] is None, kw
        assert touched[1] == untouched[1], kw
    assert second(102.0, floor=85.0)[1] == (None, "cash", 0)                       # its cash was kept for the first order
    # the ninth place: eight names held, two orders for one place left
    names = ["N%02d.US" % i for i in range(8)]
    later = [_order(x, plan=SESSIONS[3].isoformat()) for x in ("AAA.US", "BBB.US")]
    for low in (100.0, 102.0):
        prices = {"AAA.US": {d: bar(103, 104, low, 103) for d in SESSIONS}}
        r = {o["symbol"]: o for o in _run([_order(x) for x in names] + later, prices, floor=0.0)["R"]["orders"]}
        assert r["BBB.US"]["wait"] == "names" and (r["AAA.US"]["fill"] is None) is (low == 102.0)


def test_z3_the_shares_reserved_are_the_shares_bought():
    """ChatGPT's review of fc615641: nine orders of exactly eight shares, and a float division at the ninth fill that
    read seven when the eighth order had filled at its limit - the later low of one name changed another one's opening."""
    names = ["N%02d.US" % i for i in range(9)]
    picks = [_order(x, limit=100.04, stop=92.04, plan=SESSIONS[1 + i // 3].isoformat()) for i, x in enumerate(names)]
    got = []
    for low in (101.04, 100.04):
        prices = {x: {d: bar(100.04, 101, 99, 100.04) for d in SESSIONS} for x in names}
        prices[names[7]] = {d: bar(102.04, 103, low, 102.04) for d in SESSIONS}
        table = {"SPY": spy_flat(), **prices}
        orders = {a: [dict(o) for o in picks] for a in ("A",) + pb.SIZE_ARMS}
        arms = pb.run_arms(orders, pb.Bars(bars_rows(table)), [], SESSIONS[0], 30092.0975, 7.5, 21, 10.0,
                           extra=pb.SIZE_ARMS, fee=pb.schedule_fee(0.0199, 1.99, 15.0))["arms"]
        got.append({a: {o["symbol"]: o["shares"] for o in arms[a]["orders"]} for a in pb.SIZE_ARMS})
    for a in pb.SIZE_ARMS:
        assert got[0][a][names[7]] == 0 and got[1][a][names[7]] == 8, a       # the eighth order: not filled, filled
        assert got[0][a][names[8]] == got[1][a][names[8]] == 8, a             # the ninth reads the same either way


def test_z3_a_sale_at_the_same_open_does_not_pay_or_make_room():
    gap = {"AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    gap["AAA.US"][SESSIONS[3]] = bar(90, 91, 89, 90)                               # opens under its stop: sold at the open
    again = _order("BBB.US", plan=SESSIONS[3].isoformat())
    r = {o["symbol"]: o for o in _run([_order("AAA.US"), again], gap, floor=85.0)["R"]["orders"]}
    assert r["AAA.US"]["exit"] == 90 and r["BBB.US"]["wait"] == "cash"
    back = _order("AAA.US", plan=SESSIONS[3].isoformat())
    r = _run([_order("AAA.US"), back], gap)["R"]["orders"]
    assert [o["result"] for o in r if o["plan_date"] == back["plan_date"]] == ["not bought: already held in this arm"]


def test_z3_one_order_a_name_a_session():
    twice = [_order("AAA.US", plan="2026-10-31"), _order("AAA.US", plan="2026-11-01")]   # a weekend's two plans
    r = _run(twice)["R"]["orders"]
    assert sorted(o["result"] for o in r)[0].startswith("filled at the open")
    assert any(o["result"] == "not bought: already ordered in this arm for the session" for o in r)


# ----------------------------------------------------------------------------- Z4
def test_z4_nine_names_at_most_and_a_sale_makes_room():
    names = ["N%02d.US" % i for i in range(11)]
    first = [_order(s) for s in names[:10]]
    prices = {names[0]: {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    prices[names[0]][SESSIONS[3]] = bar(99, 99, 91, 93)                          # sold at its stop on the fourth day
    again = _order(names[10], plan=SESSIONS[4].isoformat())
    arms = _run(first + [again], prices, floor=0.0)
    r = {o["symbol"]: o for o in arms["R"]["orders"]}
    assert sum(1 for o in r.values() if o["fill"]) == 10 and r[names[9]]["wait"] == "names"
    assert r[names[10]]["fill"] == 100.0 and arms["R"]["most_held"] == 9
    assert arms["A"]["most_held"] == 10                                           # A has no limit on names


# ----------------------------------------------------------------------------- Z5
def test_z5_the_two_tables():
    prices = {"CCC.US": {d: bar(100, 101, 99, 110 if d == SESSIONS[-1] else 100) for d in SESSIONS}}
    arms = _run([_order("AAA.US"), _order("CCC.US", stop=85.0)], prices)
    rows = pb.size_rows({"arms": arms}, no_fee)
    head = rows[1]
    assert head[:4] == ["What the size did", "Filled", "Average ticket USD", "Smallest"] and len(head) <= pb.WIDTH
    by = {r[0]: r for r in rows[2:6]}
    assert list(by) == [pb.ARM_NAME[a] for a in ("A",) + pb.SIZE_ARMS]
    a, p, r = by[pb.ARM_NAME["A"]], by[pb.ARM_NAME["P"]], by[pb.ARM_NAME["R"]]
    assert a[1:5] == [2, "300", "300", "300"] and a[10:] == ["", "", "", ""]
    assert p[1:5] == [1, "2,600", "2,600", "2,600"] and p[7] == 1 and p[10:] == [0, 1, 0, 0]
    assert r[1] == 2 and r[6] == pb.fmt(26 * 16 * 3.75 / CAP * 100, 2) and r[10:] == [0, 0, 0, 0]
    left = rows[7:]
    assert left[0][:3] == ["Picks that differ from A", "Plan day", "Symbol"] and len(left[0]) == 9
    assert [x[:3] for x in left[1:]] == [["P", "2026-11-03", "CCC.US"], ["Q", "2026-11-03", "CCC.US"]]
    assert left[1][5].startswith("waits: its stop would lose 1.56 %") and left[1][6] == ""
    assert left[1][7:] == ["filled at the open; open", "+10.00"]                  # what the ceiling left out, and it rose
    none = pb.size_rows({"arms": _run([_order("AAA.US")])}, no_fee)
    assert len(none) == 6                                                         # nothing left out: one table


def test_z5_a_later_difference_is_listed_in_both_directions():
    # P leaves the pick out on the first day (a far stop) and buys it on the second, when A already holds it
    first, second = _order("CCC.US", stop=85.0), _order("CCC.US", plan="2026-11-04")
    arms = _run([first, second])
    rows = pb.size_rows({"arms": arms}, no_fee)[7:]
    p = [r for r in rows if r[0] == "P"]
    assert [r[1] for r in p] == ["2026-11-03", "2026-11-04"]
    assert p[1][5].startswith("filled at the open") and p[1][7] == "not bought: already held in this arm"


def test_z5_a_name_bought_and_stopped_the_same_day_was_held():
    prices = {"AAA.US": {d: bar(100, 101, 90 if d == SESSIONS[1] else 99, 100) for d in SESSIONS}}
    arms = _run([_order("AAA.US")], prices, entry_stop=True)
    assert arms["R"]["orders"][0]["exit_date"] == SESSIONS[1] and arms["R"]["most_held"] == 1


def test_z5_the_commission_counts_the_sales_made():
    arms = _run([_order("AAA.US")])
    t = pb.size_stats(arms["R"], lambda n: 3.75)                                  # 1 USD an order
    assert t["fee_pct"] == pytest.approx(100 / 2600)                              # open: the purchase alone
    assert pb.size_stats({}, no_fee)["avg"] is None


# ----------------------------------------------------------------------------- Z6
def _whole(ledger=LEDGER, now=NOW, dry=False):
    book, bq = Book({"_Daily_Plan": Sheet(ledger), "_Portfolio_CostBasis": Sheet(COST)}), BQ()
    rc = pb.run_once(dry, book=book, session=object(), now=now, query=Query(), ensure=bq.ensure, load=bq.load)
    assert rc == 0
    return book.tabs["Paper_Book"].values


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("TFB_PAPER_BOOK", "TFB_PAPER_START_SAR", "TFB_PAPER_HORIZON", "TFB_PAPER_STOP_PCT", "TFB_PAPER_FLOOR_PCT",
              "TFB_PAPER_SIZE"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "proj-1")
    monkeypatch.setattr(pb, "_SLEEP", lambda s: None)


def test_z6_off_changes_nothing_and_on_adds_two_sections(monkeypatch, capsys):
    off = _whole()
    assert not any("THE TRADE SIZE" in str(r[0]) for r in off) and "size arms" not in capsys.readouterr().out
    monkeypatch.setenv("TFB_PAPER_SIZE", "on")
    on = _whole()
    out = capsys.readouterr().out
    assert "size arms: P " in out and "Q " in out
    for word in ("AAA", "BBB", "CCC", "HHH"):
        assert word not in out, word
    i = next(k for k, r in enumerate(on) if "THE TRADE SIZE - the plan's picks at 10 % of the arm each" in str(r[0]))
    j = next(k for k, r in enumerate(on) if "THE TRADE SIZE, FORWARD - starts with the plan of 2026-12-23" in str(r[0]))
    end = next(k for k, r in enumerate(on) if str(r[0]).startswith("P, Q and R place A's own orders at 10 %"))
    assert i < j < end and "a description and not a test" in on[i][0]
    assert [on[i + 2 + k][0] for k in range(5)] == [pb.ARM_NAME[a] for a in ("A", "P", "Q", "R", "D")]

    def bare(rows):                                                      # the section numbers alone move
        rows = list(rows)
        while not any(rows[-1]):                                         # the writer pads a page with blank rows
            rows.pop()
        return [[str(c).split(". ", 1)[-1] if k == 0 and str(c)[:1].isdigit() else c for k, c in enumerate(r)] for r in rows]
    assert bare(on[:i - 1] + on[end + 1:]) == bare(off)
    assert all(len(r) == pb.WIDTH for r in on)


def test_z6_the_forward_window_starts_on_its_day_with_or_without_a_pick(monkeypatch):
    monkeypatch.setenv("TFB_PAPER_SIZE", "on")
    monkeypatch.setattr(pb, "SIZE_FROM", D(2026, 11, 5))                          # no pick from 5 Nov on
    page = _whole()
    i = next(k for k, r in enumerate(page) if "THE TRADE SIZE, FORWARD - the plans from 2026-11-05" in str(r[0]))
    arms = {page[i + 2 + k][0]: page[i + 2 + k] for k in range(5)}
    assert "from the close of 2026-11-04" in page[i][0]
    assert arms[pb.ARM_NAME["R"]][2:4] == ["+0.00", 0] and arms[pb.ARM_NAME["D"]][1] != ""


class RangedTab(Sheet):
    """A tab that keeps its other rows: an update writes its range and nothing else, as Google Sheets does."""

    def update(self, values=None, range_name=None, value_input_option=None):
        self.updates += 1
        last = int(range_name.split(":")[1].lstrip("ABCDEFGHIJKLMNOPQRSTUVWXYZ"))
        assert len(values) == last <= self.row_count
        self.values = [list(r) for r in values] + self.values[last:]


def test_z6_switching_off_leaves_no_old_row(monkeypatch):
    """The page of today has fewer rows than yesterday's, on a tab longer than write_grid clears by itself (2,050)."""
    tab = RangedTab([["old row %d" % i] + [""] * 15 for i in range(2600)])
    tab.row_count = 2600
    book, bq = Book({"_Daily_Plan": Sheet(LEDGER), "_Portfolio_CostBasis": Sheet(COST), "Paper_Book": tab}), BQ()
    assert pb.run_once(False, book=book, session=object(), now=NOW, query=Query(), ensure=bq.ensure, load=bq.load) == 0
    assert len(tab.values) == 2600 and not any("old row" in str(r[0]) for r in tab.values)


def test_z6_the_forward_window_reads_the_plans_from_its_day(monkeypatch):
    monkeypatch.setenv("TFB_PAPER_SIZE", "on")
    monkeypatch.setattr(pb, "SIZE_FROM", D(2026, 11, 4))
    page = _whole()
    i = next(k for k, r in enumerate(page) if "THE TRADE SIZE, FORWARD - the plans from 2026-11-04" in str(r[0]))
    assert "from the close of 2026-11-03" in page[i][0]
    arms = {page[i + 2 + k][0]: page[i + 2 + k] for k in range(5)}
    assert arms[pb.ARM_NAME["A"]][3] == 2                                 # the two picks of 4 Nov, none of 3 Nov
    assert pb.SIZE_FROM == D(2026, 11, 4)


# ----------------------------------------------------------------------------- Z7
def test_z7_version_switch_workflow_pin_and_lane():
    src = (ROOT / "scripts" / "paper_book.py").read_text(encoding="utf-8")
    assert src.isascii() and pb.__version__ in ("1.9.0", "1.9.1") and "v1.9.0 (2026-12-22) - [SIZE]" in src
    assert (pb.SIZE_TARGET_PCT, pb.SIZE_MIN_PCT, pb.SIZE_MAX_NAMES, pb.SIZE_FROM) == (10.0, 9.0, 9, D(2026, 12, 23))
    assert pb.SIZE_LOSS_PCT == {"P": 1.0, "Q": 1.25, "R": None}
    assert not set(pb.SIZE_ARMS) & (set(pb.ARMS) | set(pb.TRIAL_ARMS))     # no arm of 1.8.0 is replaced
    wf = (ROOT / ".github" / "workflows" / "paper_book.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.9.0 (2026-12-22)" in wf and "TFB_PAPER_SIZE: ${{ vars.TFB_PAPER_SIZE || 'on' }}" in wf
    assert yaml.safe_load(wf)["name"]
    assert '("paper_book", "%s", "paper book")' % pb.__version__ in (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_paper_book_v190_size.py" in ci
