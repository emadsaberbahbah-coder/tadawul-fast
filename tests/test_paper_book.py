"""tests/test_paper_book.py - scripts/paper_book.py 1.3.1 (seven arms on the same money; research only).

Invented names only (AAA.US, BBB.US, CCC.US, HHH.US, KKK.SR): no holding of the account appears here.

What is tested:
  P1  the ledger and the archive: the header, the rows, the ledger winning over its archived copy
  P2  the orders: A takes OPEN / WAIT / EXECUTED picks, B reads the upside-arm label, the rest say why
  P3  the fill rule: the open, the limit, never the low; under the stop no buy
  P4  the first session after the cut, both daylight-saving regimes
  P5  the simulation: a stop with and without a gap, the horizon, held twice, the cash floor, the commission,
      a dividend, C held in its weights, D in whole SPY shares
  P6  the statistics: months, months at 5 % and 8 %, the worst month, the largest fall
  P7  the commission read from the fills
  P8  a whole run with fakes: the copy into BigQuery, the page, the public log (counts only), the switches
  P9  the source, the version, the workflow
  P10 arm E (1.1.0): the frozen rebound rows, the newer list on a shared session, a whole run with a third window
  P11 arm F (1.2.0): A's orders at the plan's entry price, the pick that never comes back to it, the pick both fill
      (F pays less), A AGAINST F counting only picks both arms tried at the plan's full shares, "too few orders"
      under 20, the page section
  P12 arm J (1.3.0): A's own orders, sold at the open after the first close under the 21-session average (adjusted
      closes, one price basis, from the session after the fill), A's stop, no horizon; a short history is not read;
      A AGAINST J counting only entries both arms bought at the same shares; the closed trades of each arm in money
      (average gain and loss, the three largest gains' share, the result without them); the page and the public log
  P13 the lots' window (1.3.1): a lot sold before the book starts is not read for prices and is not a name without
      bars; a lot sold inside the window still is, as before 1.3.0
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
import yaml

from scripts import paper_book as pb
from tests.test_news_board import Book, Sheet

D = dt.date
NOW = dt.datetime(2026, 11, 26, 6, 0, tzinfo=dt.timezone.utc)
SESSIONS = [D(2026, 11, 2), D(2026, 11, 3), D(2026, 11, 4), D(2026, 11, 5), D(2026, 11, 6), D(2026, 11, 9),
            D(2026, 11, 10), D(2026, 11, 11), D(2026, 11, 12), D(2026, 11, 13)]


def ledger_row(plan, cut, kind, sym, qty="", zlo="", zhi="", stop="", status="", reason="", labels="", rank=1,
               entry=""):
    r = [""] * len(pb.LEDGER_HEADERS)
    vals = {"Plan Date": plan, "Cut At (Riyadh)": cut, "Cut Quality": "VERIFIED", "Kind": kind, "Rank": rank,
            "Symbol": sym, "Ccy": "USD", "Entry": entry, "Zone Low": zlo, "Zone High": zhi, "Qty": qty, "Stop": stop,
            "Labels": labels, "Status": status, "Status Reason": reason}
    for k, v in vals.items():
        r[pb.LEDGER_HEADERS.index(k)] = v
    return r


LEDGER = [list(pb.LEDGER_HEADERS),
          ledger_row("2026-11-03", "2026-11-03 09:00", "PICK", "AAA.US", 10, 97, 101, 92, "OPEN", "inside", entry=100,
                     labels="[observe] upside arm: 12 share(s) at 100.00 (the plan's cash, sector and holdings checks)"),
          ledger_row("2026-11-03", "2026-11-03 09:00", "PICK", "BBB.US", 50, 19, 20, 18, "INVALIDATED", "earnings",
                     entry=19.8),
          ledger_row("2026-11-03", "2026-11-03 09:00", "PIPELINE", "CCC.US", rank=3,
                     labels="[observe] upside arm: 20 share(s) at 50.00 (the plan's cash, sector and holdings checks)"),
          ledger_row("2026-11-04", "2026-11-04 09:00", "PICK", "AAA.US", 10, 97, 101, 92, "EXECUTED", "", entry=100),
          ledger_row("2026-11-04", "2026-11-04 09:00", "PICK", "BBB.US", 50, 19, 20, 18.5, "WAIT", "above", entry=19.8),
          ["", "", "", "", "PICK", 1, "AAA.US"],                                              # no plan day: skipped
          ledger_row("2026-11-05", "2026-11-05 09:00", "PICK", "not a symbol", 1, 1, 1, 1, "OPEN")]


def bar(o, h, lo, c, a=None):
    return {"open": o, "high": h, "low": lo, "close": c, "adj_close": c if a is None else a}


def bars_rows(table):
    out = []
    for sym, by in table.items():
        for d, b in by.items():
            out.append(dict(b, symbol=sym, date=d.isoformat()))
    return out


def spy_flat(p=500.0, last=None):
    days = SESSIONS if last is None else [s for s in SESSIONS if s <= last]
    return {d: bar(p, p, p, p) for d in days}


# ----------------------------------------------------------------------------- P1
def test_p1_ledger_rows_and_the_archive():
    rows = pb.parse_ledger(LEDGER)
    assert [(r["plan_date"], r["kind"], r["symbol"]) for r in rows] == [
        ("2026-11-03", "PICK", "AAA.US"), ("2026-11-03", "PICK", "BBB.US"), ("2026-11-03", "PIPELINE", "CCC.US"),
        ("2026-11-04", "PICK", "AAA.US"), ("2026-11-04", "PICK", "BBB.US")]
    a = rows[0]
    assert a["qty"] == 10 and a["zone_high"] == 101 and a["stop"] == 92 and a["status"] == "OPEN" and a["ccy"] == "USD"
    assert pb.parse_ledger([["Plan Date", "Other"]] + LEDGER[1:]) == []                     # another layout: no row
    archived = [{"plan_date": "2026-10-20", "kind": "PICK", "symbol": "OLD.US", "qty": "5", "zone_high": "10",
                 "stop": "9", "status": "OPEN", "cut_at": "2026-10-20 09:00", "rank": "1", "labels": None},
                {"plan_date": "2026-11-03", "kind": "PICK", "symbol": "AAA.US", "qty": "999", "zone_high": "1",
                 "stop": "1", "status": "OPEN"}]
    merged = pb.merge_plans(archived, rows)
    assert merged[0]["symbol"] == "OLD.US" and merged[0]["qty"] == 5                      # dropped by the ledger, kept
    aaa = [r for r in merged if r["symbol"] == "AAA.US" and r["plan_date"] == "2026-11-03"][0]
    assert aaa["qty"] == 10                                                                 # the ledger wins
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY plan_date, kind, symbol ORDER BY snapshot_date DESC" \
        in pb.sql_plans("p.d")


# ----------------------------------------------------------------------------- P2
def test_p2_the_orders_of_a_and_b():
    o = pb.arm_orders(pb.merge_plans([], pb.parse_ledger(LEDGER)), 8.0)
    a = {(x["plan_date"], x["symbol"]): x for x in o["A"]}
    assert a[("2026-11-03", "AAA.US")]["why"] == "" and a[("2026-11-03", "AAA.US")]["limit"] == 101
    assert a[("2026-11-03", "BBB.US")]["why"] == "not ordered: INVALIDATED - earnings"
    assert a[("2026-11-04", "AAA.US")]["why"] == "" and a[("2026-11-04", "BBB.US")]["why"] == ""   # EXECUTED, WAIT
    assert ("2026-11-03", "CCC.US") not in a                                                 # a pipeline row is not A's
    b = {(x["plan_date"], x["symbol"]): x for x in o["B"]}
    assert set(b) == {("2026-11-03", "AAA.US"), ("2026-11-03", "CCC.US")}
    assert b[("2026-11-03", "AAA.US")]["qty"] == 12 and b[("2026-11-03", "AAA.US")]["limit"] == 101.0
    c = b[("2026-11-03", "CCC.US")]
    assert c["qty"] == 20 and c["limit"] == 50.5 and c["stop"] == 46.0 and c["why"] == ""
    assert pb.arm_orders([{"plan_date": "2026-11-03", "cut_at": "", "kind": "PICK", "symbol": "ZZZ.US", "ccy": "USD",
                           "qty": 0, "zone_high": 5, "stop": 4, "status": "OPEN", "status_reason": "",
                           "labels": ""}], 8.0)["A"][0]["why"].startswith("not ordered: the plan row has no shares")


# ----------------------------------------------------------------------------- P3
@pytest.mark.parametrize("b,want", [
    ((99.0, 102.0, 98.0, 100.0), (99.0, "filled at the open")),
    ((103.0, 104.0, 100.0, 103.0), (101.0, "filled at the limit during the session")),     # the limit, not the low
    ((103.0, 104.0, 101.5, 103.0), (None, "not filled: the price stayed above the limit")),
    ((91.0, 95.0, 90.0, 94.0), (None, "not bought: opened at or under the stop"))])
def test_p3_the_fill_rule(b, want):
    assert pb.fill_of(b + (b[3],), 101.0, 92.0) == want


# ----------------------------------------------------------------------------- P4
def test_p4_the_first_session_after_the_cut():
    s = [D(2026, 11, 6), D(2026, 11, 9), D(2026, 11, 10)]
    r = dt.timezone(dt.timedelta(hours=3))
    assert pb.first_session_after(dt.datetime(2026, 11, 6, 9, 0, tzinfo=r), D(2026, 11, 6), s) == D(2026, 11, 6)
    # 17:31 Riyadh is 14:31 UTC, after the 14:30 UTC open in winter: the next session
    assert pb.first_session_after(dt.datetime(2026, 11, 6, 17, 31, tzinfo=r), D(2026, 11, 6), s) == D(2026, 11, 9)
    assert pb.first_session_after(dt.datetime(2026, 11, 7, 9, 0, tzinfo=r), D(2026, 11, 7), s) == D(2026, 11, 9)
    assert pb.first_session_after(dt.datetime(2026, 11, 10, 20, 0, tzinfo=r), D(2026, 11, 10), s) is None
    assert pb.ny_open(D(2026, 7, 1)) == dt.datetime(2026, 7, 1, 13, 30, tzinfo=dt.timezone.utc)      # summer
    assert pb.ny_open(D(2026, 12, 1)) == dt.datetime(2026, 12, 1, 14, 30, tzinfo=dt.timezone.utc)    # winter
    assert pb.riyadh_time("2026-11-29 09:21").hour == 9 and pb.riyadh_time("") is None


# ----------------------------------------------------------------------------- P5
def _orders(*rows):
    return {"A": [dict({"plan_date": "2026-11-03", "cut_at": "2026-11-03 09:00", "ccy": "USD", "why": ""}, **r)
                  for r in rows], "B": []}


def test_p5_stop_gap_horizon_and_held_twice():
    table = {"SPY": spy_flat(),
             "AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS},
             "BBB.US": {d: bar(20, 20.2, 19.9, 20) for d in SESSIONS}}
    table["AAA.US"][D(2026, 11, 3)] = bar(99, 100, 98, 99.5)                 # filled at the open 99
    table["AAA.US"][D(2026, 11, 6)] = bar(95, 96, 91, 93)                    # the low reaches the stop 92: out at 92
    table["BBB.US"][D(2026, 11, 3)] = bar(19.8, 20, 19.5, 19.9)
    table["BBB.US"][D(2026, 11, 5)] = bar(17.0, 17.5, 16.8, 17.2)            # a gap under the stop: out at the open
    bars = pb.Bars(bars_rows(table))
    orders = _orders({"symbol": "AAA.US", "qty": 100, "limit": 101.0, "stop": 92.0},
                     {"symbol": "BBB.US", "qty": 100, "limit": 20.0, "stop": 18.0})
    orders["A"].append({"plan_date": "2026-11-04", "cut_at": "2026-11-04 09:00", "ccy": "USD", "why": "",
                        "symbol": "AAA.US", "qty": 5, "limit": 101.0, "stop": 92.0})
    res = pb.run_arms(orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0)
    by = {(o["plan_date"], o["symbol"]): o for o in res["arms"]["A"]["orders"]}
    a = by[("2026-11-03", "AAA.US")]
    assert a["fill"] == 99 and a["exit"] == 92.0 and a["exit_date"] == D(2026, 11, 6) and a["result"].endswith("stopped")
    assert by[("2026-11-04", "AAA.US")]["result"] == "not bought: already held in this arm"
    b = by[("2026-11-03", "BBB.US")]
    assert b["exit"] == 17.0 and "gap under the stop" in b["result"]
    # the cash: capital - costs + proceeds, each order paying the commission
    want = 100000.0 - (100 * 99 * 3.75 + 7.5) - (100 * 19.8 * 3.75 + 7.5) + (100 * 92 * 3.75 - 7.5) + \
        (100 * 17.0 * 3.75 - 7.5)
    assert res["arms"]["A"]["cash"] == pytest.approx(want)
    assert res["arms"]["A"]["values"][SESSIONS[-1]] == pytest.approx(want)
    assert a["pl_sar"] == pytest.approx(100 * 92 * 3.75 - 7.5 - (100 * 99 * 3.75 + 7.5))
    # the horizon: 3 sessions -> out at the close of the third session after the fill
    res3 = pb.run_arms(_orders({"symbol": "BBB.US", "qty": 10, "limit": 20.0, "stop": 10.0}), bars, [],
                       D(2026, 11, 2), 100000.0, 0.0, 3, 10.0)
    o = res3["arms"]["A"]["orders"][0]
    assert o["exit_date"] == D(2026, 11, 6) and o["exit"] == 20 and "the 3-session horizon" in o["result"]


def test_p5_cash_floor_commission_dividend_and_waiting():
    table = {"SPY": spy_flat(), "AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    table["AAA.US"][D(2026, 11, 3)] = bar(100, 101, 99, 100, 95.0)          # before the dividend: adj 95
    for d in SESSIONS[2:]:
        table["AAA.US"][d] = bar(100, 101, 99, 100, 100.0)                 # after it: adj = close (factor up 5.3 %)
    bars = pb.Bars(bars_rows(table))
    orders = _orders({"symbol": "AAA.US", "qty": 1000, "limit": 101.0, "stop": 50.0})
    orders["A"].append({"plan_date": "2026-11-20", "cut_at": "2026-11-20 09:00", "ccy": "USD", "why": "",
                        "symbol": "BBB.US", "qty": 1, "limit": 1.0, "stop": 0.5})
    res = pb.run_arms(orders, bars, [], D(2026, 11, 2), 10000.0, 7.5, 50, 10.0)
    a = [o for o in res["arms"]["A"]["orders"] if o["symbol"] == "AAA.US"][0]
    # 10,000 SAR, 10 % floor, one commission: (10000 - 1000 - 7.5) // 375 = 23 shares, not the plan's 1,000
    assert a["shares"] == 23 and "23 of the plan's shares" in a["result"] and a["result"].endswith("; open")
    v = res["arms"]["A"]["values"]
    assert v[D(2026, 11, 3)] == pytest.approx(10000.0 - 7.5)
    assert v[SESSIONS[-1]] == pytest.approx(10000.0 - 7.5 - 23 * 375 + 23 * 375 * (100 / 95.0))   # the dividend counts
    bbb = [o for o in res["arms"]["A"]["orders"] if o["symbol"] == "BBB.US"][0]
    assert bbb["result"] == "waiting for its first session"
    assert pb.order_counts(res["arms"]["A"]["orders"]) == {"orders": 2, "filled": 1, "open": 1, "closed": 0,
                                                           "won": 0, "unfilled": 0}


def test_p5_doing_nothing_and_spy():
    table = {"SPY": {d: bar(400 + i, 401 + i, 399 + i, 400 + i) for i, d in enumerate(SESSIONS)},
             "HHH.US": {d: bar(50, 50, 50, 50 + i) for i, d in enumerate(SESSIONS)},
             "KKK.SR": {D(2026, 11, 1): bar(10, 10, 10, 10), D(2026, 11, 8): bar(12, 12, 12, 12)}}
    bars = pb.Bars(bars_rows(table))
    lots = [{"symbol": "HHH.US", "ccy": "USD", "shares": 10, "buy": D(2026, 10, 1), "sell": None, "buy_price": 40},
            {"symbol": "KKK.SR", "ccy": "SAR", "shares": 125, "buy": D(2026, 10, 1), "sell": None, "buy_price": 9},
            {"symbol": "OLD.US", "ccy": "USD", "shares": 5, "buy": D(2026, 10, 1), "sell": D(2026, 10, 20),
             "buy_price": 9},                                                          # sold before the start
            {"symbol": "NEW.US", "ccy": "USD", "shares": 5, "buy": D(2026, 11, 9), "sell": None, "buy_price": 9}]
    res = pb.run_arms({"A": [], "B": []}, bars, lots, D(2026, 11, 2), 3750.0, 7.5, 21, 10.0)
    c = res["arms"]["C"]
    assert c["names"] == 2                                                        # HHH and KKK held on the start day
    # start: HHH 10 x 50 x 3.75 = 1,875; KKK 125 x 10 = 1,250 (its last close on or before the start)
    assert c["values"][D(2026, 11, 2)] == pytest.approx(3750.0)
    end = 10 * 59 * 3.75 + 125 * 12
    assert c["values"][SESSIONS[-1]] == pytest.approx(end * 3750.0 / (10 * 50 * 3.75 + 1250))
    d = res["arms"]["D"]["values"]
    sh = int((3750.0 - 7.5) // (400 * 3.75))                                     # whole SPY shares: 2
    assert sh == 2 and d[SESSIONS[0]] == pytest.approx(3750.0 - 7.5)
    assert d[SESSIONS[-1]] == pytest.approx(3750.0 - 7.5 - 2 * 400 * 3.75 + 2 * 409 * 3.75)


# ----------------------------------------------------------------------------- P6
def test_p6_statistics():
    vals = {D(2026, 10, 30): 100.0, D(2026, 10, 31): 106.0, D(2026, 11, 15): 120.0, D(2026, 11, 30): 99.0,
            D(2026, 12, 31): 108.0}
    s = pb.stats(vals, 100.0)
    months = dict(s["months"])
    assert months["2026-10"] == pytest.approx(6.0) and months["2026-11"] == pytest.approx(99 / 106 * 100 - 100)
    assert months["2026-12"] == pytest.approx(108 / 99 * 100 - 100)
    assert s["m5"] == 2 and s["m8"] == 1 and s["worst"] == pytest.approx(99 / 106 * 100 - 100)
    assert s["dd"] == pytest.approx(99 / 120 * 100 - 100) and s["ret"] == pytest.approx(8.0)
    assert pb.stats({}, 100.0)["ret"] is None


# ----------------------------------------------------------------------------- P7
def test_p7_the_accounts_commission():
    head = ["trade_id", "time_utc", "symbol", "name", "ccy", "sec_type", "side", "size", "price", "order_type",
            "commission", "realized_pnl", "order_id"]
    rows = [head,
            ["t1", "", "X", "", "USD", "STK", "BUY", 13, 1, "LIMIT", 0.0, 0, "o1"],
            ["t2", "", "X", "", "USD", "STK", "BUY", 57, 1, "LIMIT", 1.99, 0, "o1"],      # one order, two fills
            ["t3", "", "Y", "", "USD", "STK", "SELL", 5, 1, "LIMIT", 2.10, 0, "o2"],
            ["t4", "", "Z", "", "USD", "STK", "SELL", 5, 1, "LIMIT", 1.50, 0, "o3"],
            ["t5", "", "USD.SGD", "", "SGD", "CASH", "BUY", 1, 1, "OTHER", 9.0, 0, "o4"]]   # not a stock order
    assert pb.commission_usd(rows) == (1.99, "the account's median over 3 order(s) (_IBKR_Fills)")
    assert pb.commission_usd([])[0] == pb.DEFAULT_COMMISSION_USD
    assert pb.commission_usd([["a", "b"]])[1].startswith("default")


# ----------------------------------------------------------------------------- P8
COST = [["_Portfolio_CostBasis - INVESTMENT LEDGER"], ["Status:"], ["legend"],
        ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares", "Buy Fees", "Sell Date"],
        ["HHH", "Hotel", "USD", "Active", "2026-10-01", 40, 10, "", ""]]


class Query:
    def __init__(self, archived=None, refuse=None, rebound=None):
        self.sql, self.archived, self.refuse, self.rebound = [], archived, refuse, rebound

    def __call__(self, session, project, location, sql):
        self.sql.append(sql)
        if self.refuse and self.refuse in sql:
            raise RuntimeError("BigQuery refused the query (HTTP 403): no")
        if ".paper_book_plans`" in sql:
            if self.archived is None:
                raise RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table paper_book_plans")
            return [dict(r) for r in self.archived]
        if ".rebound_watch_log`" in sql:
            if self.rebound is None:
                raise RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table rebound_watch_log")
            return [dict(r) for r in self.rebound]
        if ".market_series_daily`" in sql:
            return bars_rows({"SPY": spy_flat(500.0)})
        if ".v_bars_clean`" in sql:
            t = {"AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS},
                 "HHH.US": {d: bar(50, 50, 50, 50) for d in SESSIONS},
                 "EEE.US": {d: bar(40, 41, 39, 40) for d in SESSIONS}}
            return [r for r in bars_rows(t) if "'%s'" % r["symbol"] in sql]
        raise AssertionError(sql)


class BQ:
    def __init__(self, fail=False):
        self.ensured, self.loads, self.fail = [], [], fail

    def ensure(self, session, project, dataset, table, spec=None):
        assert spec is pb.SPEC
        self.ensured.append(table)

    def load(self, session, project, dataset, location, table, day, rows, run_id, schema=None):
        if self.fail:
            raise RuntimeError("load refused")
        names = {f["name"] for f in schema}
        for r in rows:
            assert set(r) <= names, set(r) - names
            for f in schema:
                if f["mode"] == "REQUIRED":
                    assert r.get(f["name"]) not in (None, ""), f["name"]
        self.loads.append((table, day, rows))
        return len(rows)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("TFB_PAPER_BOOK", "TFB_PAPER_START_SAR", "TFB_PAPER_HORIZON", "TFB_PAPER_STOP_PCT",
              "TFB_PAPER_FLOOR_PCT"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "proj-1")
    monkeypatch.setenv("GITHUB_RUN_ID", "88")
    monkeypatch.setattr(pb, "_SLEEP", lambda s: None)


def run(query=None, bq=None, dry=False, ledger=LEDGER):
    query, bq = query or Query(), bq or BQ()
    book = Book({"_Daily_Plan": Sheet(ledger), "_Portfolio_CostBasis": Sheet(COST)})
    rc = pb.run_once(dry, book=book, session=object(), now=NOW, query=query, ensure=bq.ensure, load=bq.load)
    return rc, book, query, bq


def test_p8_a_whole_run_copies_scores_and_writes(capsys):
    rc, book, query, bq = run()
    assert rc == 0
    out = capsys.readouterr().out
    for word in ("AAA", "BBB", "CCC", "HHH"):                                    # the public log: counts only
        assert word not in out, word
    assert "ledger: 5 plan row(s); cost basis: 1 lot(s)" in out and "wrote the Paper_Book page" in out
    table, day, rows = bq.loads[0]
    assert table == "paper_book_plans" and day == "2026-11-26" and len(rows) == 5 and rows[0]["run_id"] == "88"
    assert rows[0]["snapshot_date"] == "2026-11-26" and rows[0]["captured_at"] == "2026-11-26T06:00:00Z"
    bars_sql = [q for q in query.sql if ".v_bars_clean`" in q][0]
    assert "'AAA.US'" in bars_sql and "'HHH.US'" in bars_sql and "date >= DATE '2026-09-19'" in bars_sql   # 45 days
    assert "date >= DATE '2026-09-19'" in [q for q in query.sql if ".market_series_daily`" in q][0]
    page = book.tabs["Paper_Book"].values
    assert page[0][0].startswith("PAPER BOOK - seven ways") and "paper_book 1.3.1 | RESEARCH ONLY" in page[1][0]
    assert page[0][0].endswith("and the Daily Plan sold under its 21-session average")
    assert "capital 80,000 SAR per arm" in page[2][0] and "the close of the 21st session" in page[2][0]
    assert "(J: the open after the first close under its 21-session average)" in page[2][0]
    firsts = [r[0] for r in page]
    assert any(str(c).startswith("1. THE WHOLE BOOK") for c in firsts)
    assert any(str(c).startswith("2. ALL FOUR ARMS TOGETHER") for c in firsts)              # B starts 3 Nov here
    head = firsts.index("Arm")
    assert [page[head + i][0] for i in range(1, 8)] == [pb.ARM_NAME[a] for a in pb.ARMS]
    assert page[head + 8][0] == ""                                                          # seven arms, then a gap
    assert page[head + 5][14] == "no rebound list frozen for these days yet"                # no E list yet
    assert not any(str(c).startswith("3. ALL FIVE ARMS") for c in firsts)
    assert any(str(c).startswith("3. A AGAINST F - THE SAME PICKS UNDER TWO LIMITS") for c in firsts)
    assert any(str(c).startswith("4. A AGAINST J - THE SAME ENTRIES UNDER TWO EXITS") for c in firsts)
    assert any(str(c) == "5. THE ORDERS OF A, B, E, F AND J (the whole book)" for c in firsts)
    assert any(str(c).startswith("6. THE CLOSED TRADES OF EACH BUYING ARM, IN MONEY") for c in firsts)
    assert any(str(c).startswith("7. THE VALUE OF EACH ARM") for c in firsts)
    orders = [r for r in page if r[0] in ("A", "B") and r[1] and str(r[1]).startswith("2026")]
    assert ["A", "2026-11-03", "AAA.US"] == orders[0][:3] and orders[0][7] == "100.00"       # filled at the open
    assert any(r[2] == "BBB.US" and r[10] == "not ordered: INVALIDATED - earnings" for r in orders)
    assert all(len(r) == pb.WIDTH for r in page)


def test_p8_switches_and_failures(monkeypatch, capsys):
    monkeypatch.setenv("TFB_PAPER_BOOK", "off")
    rc, book, query, bq = run()
    assert rc == 0 and query.sql == [] and "Paper_Book" not in book.tabs
    monkeypatch.delenv("TFB_PAPER_BOOK")
    rc, book, query, bq = run(dry=True)
    assert rc == 0 and bq.loads == [] and "Paper_Book" not in book.tabs
    rc, book, query, bq = run(bq=BQ(fail=True))                                   # the copy fails: page still written
    assert rc == 1 and "Paper_Book" in book.tabs
    assert any("were not copied into BigQuery" in str(r[0]) for r in book.tabs["Paper_Book"].values)
    rc, book, query, bq = run(query=Query(archived=[], refuse=".v_bars_clean`"))     # no prices: nothing written
    assert rc == 2 and "Paper_Book" not in book.tabs
    rc, book, query, bq = run(query=Query(refuse=".paper_book_plans`"))           # the archive refused: ledger only
    assert rc == 0 and any("archived plans were not read" in str(r[0]) for r in book.tabs["Paper_Book"].values)
    rc, book, query, bq = run(ledger=[["Other"]])
    assert rc == 2 and "Paper_Book" not in book.tabs
    capsys.readouterr()


def test_p8_an_archived_plan_is_scored_after_the_ledger_drops_it():
    old = [{"plan_date": "2026-11-02", "cut_at": "2026-11-02 09:00", "kind": "PICK", "symbol": "AAA.US",
            "qty": "3", "zone_low": "97", "zone_high": "101", "stop": "92", "status": "OPEN", "rank": "1",
            "ccy": "USD", "labels": "", "status_reason": "", "cut_quality": "VERIFIED", "entry": "100"}]
    rc, book, query, bq = run(query=Query(archived=old))
    assert rc == 0
    page = book.tabs["Paper_Book"].values
    rows = [r for r in page if r[0] == "A" and r[1] == "2026-11-02"]
    assert rows and rows[0][3] == 3 and rows[0][6] == "2026-11-02"


# ----------------------------------------------------------------------------- P9
def test_p9_source_and_workflow():
    src = Path(pb.__file__).read_text(encoding="utf-8")
    assert src.isascii() and pb.__version__ == "1.3.1" and "v1.1.0 (2026-11-29) - ARM E" in src
    assert "v1.2.0 (2026-11-30) - ARM F" in src and "v1.3.0 (2026-12-03) - ARM J" in src
    assert "v1.3.1 (2026-12-03) - A LOT SOLD BEFORE THE BOOK STARTS" in src
    assert "v1.0.0 (2026-11-29)" in src                                                     # the history is kept
    names = [f["name"] for f in pb.SCHEMA]
    assert len(names) == len(set(names)) and names[0] == "snapshot_date"
    wf = yaml.safe_load(Path(".github/workflows/paper_book.yml").read_text(encoding="utf-8"))
    on = wf[True] if True in wf else wf["on"]
    assert on["workflow_run"]["workflows"] == ["\U0001F52C BigQuery Symbol Deep Data", "\U0001F30D BigQuery Market Series"]
    assert on["workflow_run"]["branches"] == ["main"] and "schedule" not in on
    assert set(on["workflow_dispatch"]["inputs"]) == {"dry_run"}
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["book"]
    assert job["concurrency"] == {"group": "tfb-paper-book", "cancel-in-progress": False}
    assert job["if"] == "github.event_name == 'workflow_dispatch' || github.event.workflow_run.conclusion == 'success'"
    env = [s for s in job["steps"] if s.get("name", "").startswith("\U0001F4D2")][0]["env"]
    assert env["TFB_PAPER_BOOK"] == "${{ vars.TFB_PAPER_BOOK || 'on' }}"
    assert env["TFB_PAPER_START_SAR"] == "${{ vars.TFB_PAPER_START_SAR || '80000' }}"


def test_p9_the_pin_and_the_ci_lane():
    root = Path(__file__).resolve().parents[1]
    manifest = (root / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("paper_book", "%s", "paper book")' % pb.__version__ in manifest
    ci = (root / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_forecast_record.py \\\n            tests/test_paper_book.py \\" in ci
    # ci 1.1.111 (the rebound watch) keeps 1.1.110's entry as its history line
    assert "VERSION 1.1.110 (2026-11-29) -- THE PAPER BOOK" in ci or "(1.1.110, 2026-11-29: THE PAPER BOOK)" in ci


# ----------------------------------------------------------------------------- Codex P2s on #1119
def test_p5_the_session_runs_in_its_order():
    """A sale at the close pays no buy at that morning's open, and the same name is not bought back before it leaves."""
    table = {"SPY": spy_flat(), "AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS},
             "BBB.US": {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    bars = pb.Bars(bars_rows(table))
    orders = _orders({"symbol": "AAA.US", "qty": 2, "limit": 101.0, "stop": 50.0})            # fills 3 Nov
    for sym in ("AAA.US", "BBB.US"):                                                          # both due on 6 Nov
        orders["A"].append({"plan_date": "2026-11-06", "cut_at": "2026-11-06 09:00", "ccy": "USD", "why": "",
                            "symbol": sym, "qty": 2, "limit": 101.0, "stop": 50.0})
    res = pb.run_arms(orders, bars, [], D(2026, 11, 2), 1000.0, 0.0, 3, 0.0)
    by = {(o["plan_date"], o["symbol"]): o for o in res["arms"]["A"]["orders"]}
    first = by[("2026-11-03", "AAA.US")]
    assert first["exit_date"] == D(2026, 11, 6) and "the 3-session horizon" in first["result"]
    assert by[("2026-11-06", "AAA.US")]["result"] == "not bought: already held in this arm"
    assert by[("2026-11-06", "BBB.US")]["result"] == "not bought: the arm's cash is under its floor"   # 250 SAR at the open
    # a gap under the stop leaves at the open, and that cash pays the same morning's buy
    table["AAA.US"][D(2026, 11, 6)] = bar(40, 41, 39, 40)
    res = pb.run_arms(orders, pb.Bars(bars_rows(table)), [], D(2026, 11, 2), 1000.0, 0.0, 30, 0.0)
    by = {(o["plan_date"], o["symbol"]): o for o in res["arms"]["A"]["orders"]}
    assert "gap under the stop" in by[("2026-11-03", "AAA.US")]["result"]
    assert by[("2026-11-06", "BBB.US")]["fill"] == 100 and by[("2026-11-06", "BBB.US")]["shares"] == 1


def test_p5_no_position_crosses_a_price_basis_change():
    rows = bars_rows({"SPY": spy_flat()})
    for i, d in enumerate(SESSIONS):
        basis = 0 if d < D(2026, 11, 9) else 1                                              # a 3x step on 9 Nov
        price = 100.0 if basis == 0 else 300.0
        rows.append(dict(bar(price, price + 1, price - 1, price), symbol="AAA.US", date=d.isoformat(), basis=basis))
    bars = pb.Bars(rows)
    res = pb.run_arms(_orders({"symbol": "AAA.US", "qty": 2, "limit": 101.0, "stop": 50.0}), bars, [],
                      D(2026, 11, 2), 10000.0, 0.0, 30, 0.0)
    o = res["arms"]["A"]["orders"][0]
    assert o["exit"] == 100.0 and o["exit_date"] == D(2026, 11, 6) and "price-basis change" in o["result"]
    assert res["arms"]["A"]["values"][SESSIONS[-1]] == pytest.approx(10000.0)               # no fictitious gain
    lots = [{"symbol": "AAA.US", "ccy": "USD", "shares": 1, "buy": D(2026, 10, 1), "sell": None, "buy_price": 90}]
    c = pb.run_arms({"A": [], "B": []}, bars, lots, D(2026, 11, 2), 375.0, 0.0, 21, 0.0)["arms"]["C"]["values"]
    assert c[SESSIONS[-1]] == pytest.approx(375.0)                                          # held at its last close
    assert "basis" in pb.sql_bars("p.d", ["AAA.US"], D(2026, 11, 1))


def test_p8_a_read_that_fills_a_result_page_is_never_scored(monkeypatch):
    class Full(Query):
        def __call__(self, session, project, location, sql):
            rows = super().__call__(session, project, location, sql)
            if ".v_bars_clean`" in sql:
                return rows * (pb.MAX_READ // max(1, len(rows)) + 1)
            return rows
    rc, book, query, bq = run(query=Full(archived=[]))
    assert rc == 2 and "Paper_Book" not in book.tabs
    rc, book, query, bq = run(query=Query(archived=[{"plan_date": "2026-11-01", "kind": "PICK", "symbol": "X.US"}]
                                          * pb.MAX_READ))
    assert rc == 2 and "Paper_Book" not in book.tabs
    # the batch size follows the number of sessions, so one page always holds a batch
    monkeypatch.setattr(pb, "MAX_READ", 40)
    rc, book, query, bq = run(query=Query(archived=[]))
    assert rc == 0 and len([q for q in query.sql if ".v_bars_clean`" in q]) == 2              # 2 names, 1 per batch
    assert "STRPOS(IFNULL(labels, ''), 'upside arm:') > 0" in pb.sql_plans("p.d")


# ----------------------------------------------------------------------------- P10 (1.1.0: arm E)
def _e(plan, cut, sym, qty=10, zhi=40.4, stop=36.8, rank=1):
    return {"plan_date": plan, "cut_at": cut, "list_rank": str(rank), "symbol": sym, "ccy": "USD", "qty": str(qty),
            "zone_high": str(zhi), "stop": str(stop)}


def test_p10_the_frozen_rebound_rows():
    rows = [_e("2026-11-04", "2026-11-04 07:20", "EEE.US"), _e("2026-11-04", "2026-11-04 07:20", "EEE.US"),
            _e("2026-11-05", "2026-11-05 07:20", "FFF.US", qty=0, rank=2), _e("", "", "GGG.US")]
    o = pb.rebound_orders(rows)
    assert [(x["plan_date"], x["symbol"]) for x in o] == [("2026-11-04", "EEE.US"), ("2026-11-05", "FFF.US")]
    assert o[0]["qty"] == 10 and o[0]["limit"] == 40.4 and o[0]["stop"] == 36.8 and o[0]["why"] == ""
    assert o[1]["why"] == "not ordered: the frozen row has no shares, limit or stop"
    q = pb.sql_rebound("p.d")
    assert "FROM `p.d.rebound_watch_log` WHERE arm_e" in q and q.startswith("SELECT ")
    assert pb.ARMS == ("A", "B", "C", "D", "E", "F", "J") and pb.BUYING == ("A", "B", "E", "F", "J")


def test_p10_e_buys_like_a_and_the_newer_list_wins_a_shared_session():
    table = {"SPY": spy_flat(), "EEE.US": {d: bar(40, 41, 39, 40) for d in SESSIONS},
             "FFF.US": {d: bar(20, 21, 19, 20) for d in SESSIONS}}
    bars = pb.Bars(bars_rows(table))
    # a list cut on a US holiday (7 Nov is a Saturday here: its session is 9 Nov) and the 9 Nov list before the open
    e = pb.rebound_orders([_e("2026-11-07", "2026-11-07 07:20", "EEE.US"),
                           _e("2026-11-09", "2026-11-09 07:20", "FFF.US", qty=5, zhi=20.2, stop=18.4)])
    res = pb.run_arms({"A": [], "B": [], "E": e}, bars, [], D(2026, 11, 2), 10000.0, 7.5, 21, 10.0)
    by = {o["symbol"]: o for o in res["arms"]["E"]["orders"]}
    assert by["EEE.US"]["result"] == "not placed: the list of 2026-11-09 came before its session"
    f = by["FFF.US"]
    assert f["fill"] == 20 and f["fill_date"] == D(2026, 11, 9) and f["shares"] == 5 and f["result"].endswith("; open")
    assert res["arms"]["E"]["values"][SESSIONS[-1]] == pytest.approx(10000.0 - 7.5 - 5 * 20 * 3.75 + 5 * 20 * 3.75)
    assert res["arms"]["A"]["values"][SESSIONS[-1]] == pytest.approx(10000.0)                 # A untouched


def test_p10_a_whole_run_with_a_rebound_list(capsys):
    reb = [_e("2026-11-05", "2026-11-05 07:20", "EEE.US", qty=20)]
    rc, book, query, bq = run(query=Query(rebound=reb))
    assert rc == 0
    out = capsys.readouterr().out
    assert "EEE" not in out and "rebound lists: 1 arm E order(s) from 1 list day(s)" in out
    assert "'EEE.US'" in [q for q in query.sql if ".v_bars_clean`" in q][0]
    page = book.tabs["Paper_Book"].values
    firsts = [r[0] for r in page]
    assert any(str(c).startswith("3. ALL FIVE ARMS TOGETHER - from the first rebound list") for c in firsts)
    assert any(str(c).startswith("4. A AGAINST F") for c in firsts)
    assert any(str(c).startswith("5. A AGAINST J") for c in firsts)
    assert any(str(c) == "6. THE ORDERS OF A, B, E, F AND J (the whole book)" for c in firsts)
    assert any(str(c).startswith("7. THE CLOSED TRADES OF EACH BUYING ARM") for c in firsts)
    assert any(str(c).startswith("8. THE VALUE OF EACH ARM") for c in firsts)
    e = [r for r in page if r[0] == "E" and r[2] == "EEE.US"][0]
    assert e[1] == "2026-11-05" and e[3] == 20 and e[6] == "2026-11-05" and e[7] == "40.00"   # filled at the open
    w2 = [i for i, c in enumerate(firsts) if str(c).startswith("2. ALL FOUR ARMS TOGETHER")][0]
    assert [page[w2 + 1 + i][0] for i in range(1, 5)] == [pb.ARM_NAME[a] for a in ("A", "B", "C", "D")]
    assert page[w2 + 6][0] != pb.ARM_NAME["E"]                                              # four arms here
    w3 = [i for i, c in enumerate(firsts) if str(c).startswith("3. ALL FIVE ARMS TOGETHER")][0]
    assert page[w3][0].endswith("from the close of 2026-11-04")                             # the session before 5 Nov
    assert [page[w3 + 1 + i][0] for i in range(1, 6)] == [pb.ARM_NAME[a] for a in ("A", "B", "C", "D", "E")]
    assert page[w3 + 7][0] != pb.ARM_NAME["F"]                                              # five arms here, not six
    vals = firsts.index([c for c in firsts if str(c).startswith("8. THE VALUE")][0])
    assert page[vals + 1][:9] == ["Session", "A", "B", "C", "D", "E", "F", "J", ""]
    # a refused read leaves E empty and says so; a full page is never scored
    rc, book, query, bq = run(query=Query(refuse=".rebound_watch_log`"))
    assert rc == 0 and any("rebound lists were not read" in str(r[0]) for r in book.tabs["Paper_Book"].values)
    rc, book, query, bq = run(query=Query(rebound=reb * pb.MAX_READ))
    assert rc == 2 and "Paper_Book" not in book.tabs
    capsys.readouterr()


# ----------------------------------------------------------------------------- P11 (1.2.0: arm F)
def _pick(plan, sym, qty, entry, zhi, stop, status="OPEN"):
    return {"plan_date": plan, "cut_at": plan + " 09:00", "kind": "PICK", "symbol": sym, "ccy": "USD", "qty": qty,
            "entry": entry, "zone_high": zhi, "stop": stop, "status": status, "status_reason": "", "labels": ""}


def test_p11_f_is_a_at_the_plans_entry_price():
    o = pb.arm_orders([_pick("2026-11-03", "AAA.US", 10, 100.0, 101.0, 92.0),
                       _pick("2026-11-03", "BBB.US", 5, 20.0, 20.2, 18.4, status="INVALIDATED"),
                       _pick("2026-11-03", "CCC.US", 5, None, 50.5, 46.0)], 8.0)
    a, f = o["A"], o["F"]
    assert [(x["symbol"], x["qty"], x["stop"]) for x in a] == [(x["symbol"], x["qty"], x["stop"]) for x in f]
    assert (a[0]["limit"], f[0]["limit"]) == (101.0, 100.0) and a[0]["why"] == f[0]["why"] == ""
    assert f[1]["why"] == a[1]["why"] == "not ordered: INVALIDATED"                          # the plan's own status
    assert a[2]["why"] == "" and f[2]["why"] == "not ordered: the plan row has no entry price"
    assert f[0] is not a[0]                                                                 # its own row, not A's


def _two_limits():
    """AAA opens over the zone and comes down to both limits; BBB opens inside the zone and never reaches its entry."""
    aaa = {d: bar(100, 110, 100, 110) for d in SESSIONS}
    aaa[D(2026, 11, 3)] = bar(103, 104, 99, 102)
    bbb = {d: bar(40, 44, 40, 44) for d in SESSIONS}
    bbb[D(2026, 11, 3)] = bar(40.3, 44, 40.2, 44)
    table = {"SPY": spy_flat(), "AAA.US": aaa, "BBB.US": bbb}
    plans = [_pick("2026-11-03", "AAA.US", 10, 100.0, 101.0, 92.0), _pick("2026-11-03", "BBB.US", 10, 40.0, 40.4, 36.8)]
    return pb.run_arms(pb.arm_orders(plans, 8.0), pb.Bars(bars_rows(table)), [], D(2026, 11, 2), 100000.0, 7.5, 21,
                       10.0)


def test_p11_the_lower_limit_pays_less_and_misses_the_pick_that_does_not_come_back():
    res = _two_limits()
    a = {o["symbol"]: o for o in res["arms"]["A"]["orders"]}
    f = {o["symbol"]: o for o in res["arms"]["F"]["orders"]}
    assert (a["AAA.US"]["fill"], f["AAA.US"]["fill"]) == (101.0, 100.0)                      # each at its own limit
    assert a["BBB.US"]["fill"] == 40.3 and a["BBB.US"]["result"].startswith("filled at the open")
    assert f["BBB.US"]["fill"] is None and f["BBB.US"]["result"] == "not filled: the price stayed above the limit"
    c = pb.limit_compare(res["arms"]["A"]["orders"], res["arms"]["F"]["orders"])
    assert c["n"] == 2 and c["A"]["filled"] == 2 and c["F"]["filled"] == 1 and c["both"] == 1
    assert c["paid_less"] == pytest.approx(1.0 / 101.0 * 100.0)
    assert c["a_only"]["filled"] == 1 and c["a_only"]["pl"] == pytest.approx(10 * (44 - 40.3) * 3.75 - 7.5)
    assert c["F"]["pl"] == pytest.approx(10 * (110 - 100.0) * 3.75 - 7.5)
    assert c["A"]["pl"] == pytest.approx(10 * (110 - 101.0) * 3.75 - 7.5 + 10 * (44 - 40.3) * 3.75 - 7.5)
    assert not c["enough"] and pb.limit_reading(c).startswith("too few orders to read: 2 of 20 picks tried by both")


def test_p11_only_picks_both_arms_tried_are_counted():
    mk = lambda sym, fill, result, pl=None, cost=None, exit_=None: {  # noqa: E731
        "plan_date": "2026-11-03", "symbol": sym, "fill": fill, "result": result, "pl_sar": pl, "cost_sar": cost,
        "exit": exit_}
    a = [mk("AAA.US", 10.0, "filled at the open; open", 50.0, 1000.0),
         mk("BBB.US", None, "not bought: already held in this arm"),                         # the arm, not the price
         mk("CCC.US", None, "not ordered: INVALIDATED"),
         mk("DDD.US", 5.0, "filled at the open; stopped", -40.0, 500.0, 4.6),
         mk("EEE.US", None, "not bought: opened at or under the stop"),
         mk("GGG.US", 7.0, "filled at the open; open", 1.0, 700.0)]
    f = [mk("AAA.US", 10.0, "filled at the open; open", 50.0, 1000.0),
         mk("BBB.US", 9.0, "filled at the open; open", 5.0, 900.0),
         mk("CCC.US", None, "not ordered: INVALIDATED"),
         mk("DDD.US", None, "not filled: the price stayed above the limit"),
         mk("EEE.US", None, "not bought: opened at or under the stop"),
         mk("GGG.US", None, "not bought: the arm's cash is under its floor")]
    c = pb.limit_compare(a, f)
    assert c["n"] == 3                                                                      # AAA, DDD, EEE
    assert c["A"] == {"filled": 2, "closed": 1, "won": 0, "pl": 10.0, "avg": pytest.approx((5.0 - 8.0) / 2)}
    assert c["F"]["filled"] == 1 and c["F"]["pl"] == 50.0 and c["both"] == 1 and c["paid_less"] == 0.0
    assert c["a_only"]["filled"] == 1 and c["a_only"]["pl"] == -40.0                        # what F avoided
    many = [mk("S%02d.US" % i, 1.0, "filled at the open; open", 1.0, 10.0) for i in range(20)]
    assert pb.limit_compare(many, many)["enough"] and not pb.limit_compare(many[:19], many[:19])["enough"]
    empty = pb.limit_compare([], [])
    assert empty["n"] == 0 and pb.limit_reading(empty) == "no pick has been tried by both arms yet"


def test_p11_a_pick_an_arms_cash_bought_short_is_left_out():
    """Codex P2 on #1131: nine shares against ten is a difference of exposure, not of the limit."""
    aaa = {d: bar(100, 110, 100, 110) for d in SESSIONS}
    aaa[D(2026, 11, 3)] = bar(103, 104, 99, 102)
    bars = pb.Bars(bars_rows({"SPY": spy_flat(), "AAA.US": aaa}))
    orders = pb.arm_orders([_pick("2026-11-03", "AAA.US", 10, 100.0, 101.0, 92.0)], 8.0)
    res = pb.run_arms(orders, bars, [], D(2026, 11, 2), 4175.0, 7.5, 21, 10.0)
    a, f = res["arms"]["A"]["orders"][0], res["arms"]["F"]["orders"][0]
    assert (a["shares"], f["shares"]) == (9, 10)                                            # A's cash is one share short
    c = pb.limit_compare(res["arms"]["A"]["orders"], res["arms"]["F"]["orders"])
    assert c["n"] == 0 and c["short"] == 1 and c["A"]["filled"] == c["F"]["filled"] == 0
    full = pb.run_arms(orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0)
    c = pb.limit_compare(full["arms"]["A"]["orders"], full["arms"]["F"]["orders"])
    assert c["n"] == 1 and c["short"] == 0 and c["both"] == 1
    sh = lambda sym, shares: {"plan_date": "2026-11-03", "symbol": sym, "fill": 1.0, "qty": 10, "shares": shares,  # noqa: E731
                              "result": "filled at the open; open", "pl_sar": 1.0, "cost_sar": 10.0, "exit": None}
    c = pb.limit_compare([sh("AAA.US", 10), sh("BBB.US", 9), sh("CCC.US", 10)],
                         [sh("AAA.US", 9), sh("BBB.US", 10), sh("CCC.US", 10)])              # either side short
    assert c["n"] == 1 and c["short"] == 2
    page = pb.page_rows(res, None, 4175.0, "2026-11-26 09:00", (2.0, "test"), 21, 8.0, 10.0, 1, [])
    assert any(str(r[0]).startswith("Left out: 1 pick(s) an arm's cash bought short of the plan's shares") for r in page)
    page = pb.page_rows(full, None, 100000.0, "2026-11-26 09:00", (2.0, "test"), 21, 8.0, 10.0, 1, [])
    assert not any(str(r[0]).startswith("Left out:") for r in page)


def test_p11_the_reading_needs_twenty_picks_and_is_never_a_rule():
    side = lambda pl: {"filled": 20, "closed": 0, "won": 0, "pl": pl, "avg": 0.0}  # noqa: E731
    base = {"n": 20, "both": 20, "paid_less": 0.5, "a_only": side(0.0), "short": 0, "enough": True}
    up = pb.limit_reading(dict(base, A=side(1000.0), F=side(1750.0)))
    assert up.startswith("on these 20 picks the entry-price limit ended 750 SAR above the zone-top limit")
    assert up.endswith("observe only - no order or plan reads this")
    assert "250 SAR below" in pb.limit_reading(dict(base, A=side(1000.0), F=side(750.0)))
    assert "ended level" in pb.limit_reading(dict(base, A=side(10.0), F=side(10.2)))
    assert pb.limit_reading(dict(base, n=19, enough=False, A=side(0.0), F=side(9e9))).startswith("too few orders")
    assert pb.LIMIT_MIN_ORDERS == 20


def test_p11_the_page_section_and_the_public_log(capsys):
    rc, book, query, bq = run()
    assert rc == 0
    out = capsys.readouterr().out
    assert "limits: 1 pick(s) tried by both arms; A filled 1, F filled 1" in out and "AAA" not in out
    assert "arm F: " in out
    page = book.tabs["Paper_Book"].values
    firsts = [str(r[0]) for r in page]
    at = [i for i, c in enumerate(firsts) if c.startswith("3. A AGAINST F")][0]
    assert page[at + 1][:8] == ["Limit", "Picks tried by both", "Filled", "Fill rate %", "Closed", "Won", "P/L SAR",
                                "Average P/L % a filled order"]
    assert page[at + 2][:4] == ["A - the top of the entry zone", 1, 1, "100.0"]      # 4 Nov: held already, not tried
    assert page[at + 3][:4] == ["F - the plan's entry price", 1, 1, "100.0"]
    assert firsts[at + 4] == "Filled by A only (the price did not come back to the entry): 0 order(s)"
    assert firsts[at + 5] == "Filled by both: 1 order(s); F paid 0.00 % less on average"
    assert firsts[at + 6].startswith("Reading: too few orders to read: 1 of 20 picks tried by both")
    f_rows = [r for r in page if r[0] == "F" and str(r[1]).startswith("2026")]
    assert [r[2] for r in f_rows].count("AAA.US") == 2 and f_rows[0][4] == "100.00"          # F's limit: the entry
    assert any("F places A's own orders with the limit at the plan's entry price" in c for c in firsts)


# ----------------------------------------------------------------------------- P12 (1.3.0: arm J)
HISTORY = [D(2026, 9, 28) + dt.timedelta(days=i) for i in range(33) if (D(2026, 9, 28) + dt.timedelta(days=i)).weekday() < 5]
LONG = HISTORY + SESSIONS                                                # 25 sessions before 2 Nov, then the ten


def _flat(price=100.0, days=None, a=None):
    return {d: bar(price, price + 1, price - 1, price, a) for d in (LONG if days is None else days)}


def _spy_long():
    return {d: bar(500.0, 500.0, 500.0, 500.0) for d in LONG}


def _j(table, *picks, horizon=21, capital=100000.0, commission=7.5, extra_rows=()):
    rows = bars_rows(dict(table, SPY=_spy_long())) + list(extra_rows)
    plans = [_pick(plan, sym, 10, 100.0, 101.0, stop) for plan, sym, stop in picks]
    res = pb.run_arms(pb.arm_orders(plans, 8.0), pb.Bars(rows), [], D(2026, 11, 2), capital, commission, horizon, 10.0)
    by = lambda arm: {(o["plan_date"], o["symbol"]): o for o in res["arms"][arm]["orders"]}  # noqa: E731
    return res, by("A"), by("J")


def test_p12_the_average_is_the_last_21_adjusted_closes_on_one_basis():
    assert HISTORY[0] == D(2026, 9, 28) and HISTORY[-1] == D(2026, 10, 30) and len(HISTORY) == 25
    rows = bars_rows({"AAA.US": {d: bar(1, 1, 1, 100.0 + i, 50.0 + i) for i, d in enumerate(LONG)}})
    bars = pb.Bars(rows)
    last = LONG[-1]                                                      # adjusted closes 50 .. 84 over 35 sessions
    assert bars.average("AAA.US", last, 21) == pytest.approx(sum(range(64, 85)) / 21.0)     # the adjusted, the last 21
    assert bars.average("AAA.US", LONG[20], 21) == pytest.approx(sum(range(50, 71)) / 21.0)  # nothing after the day
    assert bars.average("AAA.US", LONG[19], 21) is None                  # 20 closes: a short history is not an average
    assert bars.average("AAA.US", last, 3) == pytest.approx(83.0) and bars.average("AAA.US", last, 0) is None
    skew = pb.Bars(bars_rows({"BBB.US": {LONG[0]: bar(1, 1, 1, 1.0), LONG[1]: bar(1, 1, 1, 1.0),
                                         LONG[2]: bar(1, 1, 1, 10.0)}}))
    assert skew.average("BBB.US", LONG[2], 3) == pytest.approx(4.0)      # the mean of 1, 1, 10 - not their median
    assert bars.average("ZZZ.US", last, 21) is None
    # a weekend day reads the closes on or before it
    assert bars.average("AAA.US", D(2026, 11, 14), 21) == bars.average("AAA.US", last, 21)
    # one price basis: the closes of another basis are not in it
    two = [dict(r, basis=0 if dt.date.fromisoformat(r["date"]) < D(2026, 11, 9) else 1) for r in rows]
    b2 = pb.Bars(two)
    assert b2.average("AAA.US", last, 21, basis=1) is None               # five closes on the new basis
    assert b2.average("AAA.US", last, 5, basis=1) == pytest.approx(82.0)
    assert b2.average("AAA.US", last, 21, basis=0) == pytest.approx(sum(range(59, 80)) / 21.0)
    assert pb.AVG_SESSIONS == 21 and pb.HISTORY_DAYS == 45 and pb.EXIT_MIN_ORDERS == 20


def test_p12_j_places_as_own_orders():
    o = pb.arm_orders([_pick("2026-11-03", "AAA.US", 10, 100.0, 101.0, 92.0),
                       _pick("2026-11-03", "BBB.US", 5, 20.0, 20.2, 18.4, status="INVALIDATED"),
                       _pick("2026-11-03", "CCC.US", 5, None, 50.5, 46.0),
                       dict(_pick("2026-11-03", "DDD.US", 5, 9.0, 9.1, 8.0), kind="PIPELINE")], 8.0)
    a, j = o["A"], o["J"]
    assert j == a and all(x is not y for x, y in zip(a, j))              # the same orders, its own rows
    assert [x["limit"] for x in j] == [101.0, 20.2, 50.5]                # A's limit (the zone top), not F's entry
    assert j[1]["why"] == "not ordered: INVALIDATED" and j[2]["why"] == ""   # no entry price stops F, not J
    assert set(o) == {"A", "B", "F", "J"}
    assert pb.ARM_NAME["J"] == "J - the Daily Plan, out under its 21-session average"


def test_p12_the_first_close_under_the_average_is_sold_at_the_next_open():
    aaa = _flat()
    aaa[D(2026, 11, 3)] = bar(100, 101, 99, 100)                         # both arms fill at the open, 100
    aaa[D(2026, 11, 4)] = bar(100, 100.5, 98, 99)                        # 99 against (20 x 100 + 99) / 21: under
    aaa[D(2026, 11, 5)] = bar(98.5, 99, 97, 98)                          # the order placed after that close: 98.5
    res, a, j = _j({"AAA.US": aaa}, ("2026-11-03", "AAA.US", 92.0))
    ja, aa = j[("2026-11-03", "AAA.US")], a[("2026-11-03", "AAA.US")]
    assert (ja["fill"], ja["fill_date"], ja["shares"]) == (aa["fill"], aa["fill_date"], aa["shares"]) == \
        (100, D(2026, 11, 3), 10)
    assert (ja["exit"], ja["exit_date"], ja["held"]) == (98.5, D(2026, 11, 5), 2)
    assert ja["result"] == "filled at the open; sold at the open after a close under its 21-session average"
    assert ja["pl_sar"] == pytest.approx(10 * 98.5 * 3.75 - 7.5 - (10 * 100 * 3.75 + 7.5))
    assert res["arms"]["J"]["cash"] == pytest.approx(100000.0 + ja["pl_sar"])
    assert res["arms"]["J"]["values"][D(2026, 11, 4)] == pytest.approx(100000.0 - 7.5 - 10 * 1 * 3.75)   # still held
    assert res["arms"]["J"]["values"][SESSIONS[-1]] == pytest.approx(100000.0 + ja["pl_sar"])
    assert aa["exit"] is None and aa["result"].endswith("; open")        # A waits for its 21st session
    # not the close that gave the signal (99), and not that session's low
    assert ja["exit"] != 99 and "sell_next" in ja


def test_p12_the_fill_days_close_is_not_a_signal_and_j_has_no_horizon():
    bbb = _flat()
    bbb[D(2026, 11, 3)] = bar(100, 101, 94, 95)                          # bought at 100; the day closes under
    for d in SESSIONS[2:]:
        bbb[d] = bar(101, 102, 100, 101)                                 # then above its average to the end
    res, a, j = _j({"BBB.US": bbb}, ("2026-11-03", "BBB.US", 92.0), horizon=3)
    jb, ab = j[("2026-11-03", "BBB.US")], a[("2026-11-03", "BBB.US")]
    assert ab["exit_date"] == D(2026, 11, 6) and "the 3-session horizon" in ab["result"]
    assert jb["exit"] is None and jb["result"] == "filled at the open; open" and jb["held"] == 8
    assert "sell_next" not in jb and "no_avg" not in jb
    # a close equal to the average is not under it
    res, a, j = _j({"CCC.US": _flat()}, ("2026-11-03", "CCC.US", 92.0), horizon=3)
    assert j[("2026-11-03", "CCC.US")]["exit"] is None and "sell_next" not in j[("2026-11-03", "CCC.US")]
    # the average is of 21 closes whatever A's horizon: a dip under the last three closes only is held
    dip = _flat()
    dip[D(2026, 11, 4)], dip[D(2026, 11, 5)] = bar(104, 111, 103, 110), bar(110, 111, 109, 110)
    dip[D(2026, 11, 6)] = bar(108, 109, 104, 105)                        # under (110 + 110 + 105) / 3, over the 21
    for d in SESSIONS[5:]:
        dip[d] = bar(106, 107, 105, 106)
    res, a, j = _j({"DIP.US": dip}, ("2026-11-03", "DIP.US", 92.0), horizon=3)
    assert a[("2026-11-03", "DIP.US")]["exit_date"] == D(2026, 11, 6)
    assert j[("2026-11-03", "DIP.US")]["exit"] is None and "sell_next" not in j[("2026-11-03", "DIP.US")]
    # the day's own close is in its average: the close that leaves the window does not decide
    old = _flat()
    old[LONG[6]] = bar(200, 201, 199, 200)                               # 21 sessions before 4 Nov: out of the window
    for d in SESSIONS[2:]:
        old[d] = bar(100, 101, 100, 100.5)                               # over the average of its own 21 closes
    assert LONG[27] == D(2026, 11, 4)
    res, a, j = _j({"OLD.US": old}, ("2026-11-03", "OLD.US", 92.0))
    assert j[("2026-11-03", "OLD.US")]["exit"] is None and "sell_next" not in j[("2026-11-03", "OLD.US")]


def test_p12_the_stop_is_as():
    ddd = _flat()
    ddd[D(2026, 11, 4)] = bar(99, 99, 91, 93)                            # the low reaches the stop: out at 92
    res, a, j = _j({"DDD.US": ddd}, ("2026-11-03", "DDD.US", 92.0))
    for o in (a[("2026-11-03", "DDD.US")], j[("2026-11-03", "DDD.US")]):
        assert (o["exit"], o["exit_date"]) == (92.0, D(2026, 11, 4)) and o["result"].endswith("; stopped")
    ddd[D(2026, 11, 4)] = bar(90, 91, 89, 90)                            # a gap under the stop: out at the open
    res, a, j = _j({"DDD.US": ddd}, ("2026-11-03", "DDD.US", 92.0))
    for o in (a[("2026-11-03", "DDD.US")], j[("2026-11-03", "DDD.US")]):
        assert o["exit"] == 90 and "stopped at the open (a gap under the stop)" in o["result"]
    # a close under the average, then a gap under the stop: one sale at that open, for both arms the same price
    ddd[D(2026, 11, 4)] = bar(99, 99, 94, 95)
    ddd[D(2026, 11, 5)] = bar(90, 91, 89, 90)
    res, a, j = _j({"DDD.US": ddd}, ("2026-11-03", "DDD.US", 92.0))
    jd, ad = j[("2026-11-03", "DDD.US")], a[("2026-11-03", "DDD.US")]
    assert jd["exit"] == ad["exit"] == 90 and jd["exit_date"] == ad["exit_date"] == D(2026, 11, 5)
    assert "sold at the open after a close under" in jd["result"] and "gap under the stop" in ad["result"]
    assert jd["pl_sar"] == pytest.approx(ad["pl_sar"])


def test_p12_a_short_history_is_not_read_as_an_average():
    eee = _flat(days=HISTORY[-5:] + SESSIONS)                            # five closes before the book starts
    for i, d in enumerate(SESSIONS[2:]):
        eee[d] = bar(99 - i, 99 - i, 97 - i, 98 - i)                     # falling, above the stop
    res, a, j = _j({"EEE.US": eee}, ("2026-11-03", "EEE.US", 50.0))
    je = j[("2026-11-03", "EEE.US")]
    assert je["exit"] is None and je["no_avg"] == 8 and "sell_next" not in je
    ex = pb.exit_compare(res["arms"]["A"]["orders"], res["arms"]["J"]["orders"])
    assert ex["n"] == 1 and ex["no_avg"] == 1
    page = pb.page_rows(res, None, 100000.0, "2026-12-03 13:00", (2.0, "test"), 21, 8.0, 10.0, 1, [])
    assert any(str(r[0]) == "Fewer than 21 closes on some session for 1 of J's entries: the average was not read "
               "there (the stop still was)" for r in page)
    # with the history there, the same prices are sold
    full = _flat()
    full.update({d: eee[d] for d in SESSIONS[2:]})
    res, a, j = _j({"EEE.US": full}, ("2026-11-03", "EEE.US", 50.0))
    assert j[("2026-11-03", "EEE.US")]["exit_date"] == D(2026, 11, 5) and "no_avg" not in j[("2026-11-03", "EEE.US")]
    page = pb.page_rows(res, None, 100000.0, "2026-12-03 13:00", (2.0, "test"), 21, 8.0, 10.0, 1, [])
    assert not any(str(r[0]).startswith("Fewer than 21 closes") for r in page)


def test_p12_a_dividend_is_not_a_fall_under_the_average():
    fff = _flat(a=95.0)                                                  # before the dividend: close 100, adjusted 95
    for d in SESSIONS[2:]:
        fff[d] = bar(95, 96, 94.5, 95, 95.0)                             # after it: close 95, adjusted 95
    res, a, j = _j({"FFF.US": fff}, ("2026-11-03", "FFF.US", 80.0))
    jf = j[("2026-11-03", "FFF.US")]
    assert jf["exit"] is None and "sell_next" not in jf                  # on raw closes it would have been sold
    assert res["arms"]["J"]["values"][SESSIONS[-1]] == pytest.approx(100000.0 - 7.5 - 3750 + 10 * 95 * (100 / 95.0) * 3.75)
    # a real fall of the adjusted close is still sold
    for d in SESSIONS[2:]:
        fff[d] = bar(95, 96, 94.5, 95, 94.0)
    res, a, j = _j({"FFF.US": fff}, ("2026-11-03", "FFF.US", 80.0))
    assert j[("2026-11-03", "FFF.US")]["exit_date"] == D(2026, 11, 5)


def test_p12_the_sale_waits_for_a_bar_and_never_crosses_a_basis_change():
    ggg = _flat()
    ggg[D(2026, 11, 4)] = bar(100, 100, 98, 99)                          # under: the order is placed
    del ggg[D(2026, 11, 5)]                                              # no bar the next session
    ggg[D(2026, 11, 6)] = bar(97, 98, 96, 97)
    res, a, j = _j({"GGG.US": ggg}, ("2026-11-03", "GGG.US", 92.0))
    jg = j[("2026-11-03", "GGG.US")]
    assert (jg["exit"], jg["exit_date"], jg["held"]) == (97, D(2026, 11, 6), 2)
    # the signal on the last session: still open, and the page says what follows
    hhh = _flat()
    hhh[SESSIONS[-1]] = bar(100, 100, 98, 99)
    res, a, j = _j({"HHH.US": hhh}, ("2026-11-03", "HHH.US", 92.0))
    jh = j[("2026-11-03", "HHH.US")]
    assert jh["exit"] is None and jh["result"] == \
        "filled at the open; open (closed under its average: to be sold at the next open)"
    assert jh["pl_sar"] == pytest.approx(10 * 99 * 3.75 - (10 * 100 * 3.75 + 7.5)) and jh["mark"] == 99
    assert pb.order_counts(res["arms"]["J"]["orders"])["open"] == 1
    # a price-basis change the session after the signal: out at the last close before it, as every arm
    rows = []
    for d in LONG:
        new = d >= D(2026, 11, 5)
        price = 300.0 if new else (99.0 if d == D(2026, 11, 4) else 100.0)
        rows.append(dict(bar(price if d != D(2026, 11, 4) else 100.0, price + 1, price - 2, price), symbol="KKK.US",
                         date=d.isoformat(), basis=1 if new else 0))
    res, a, j = _j({}, ("2026-11-03", "KKK.US", 92.0), extra_rows=rows)
    jk = j[("2026-11-03", "KKK.US")]
    assert (jk["exit"], jk["exit_date"]) == (99.0, D(2026, 11, 4)) and "price-basis change" in jk["result"]
    assert "sold at the open" not in jk["result"]
    # bought on a new basis: the closes of the old one are not in its average (five closes: not read)
    rows = [dict(bar(300.0, 301, 299, 300.0) if d < HISTORY[-5] else bar(100.0, 101, 99, 100.0), symbol="NNN.US",
                 date=d.isoformat(), basis=0 if d < HISTORY[-5] else 1) for d in LONG]
    res, a, j = _j({}, ("2026-11-03", "NNN.US", 92.0), extra_rows=rows)
    jn = j[("2026-11-03", "NNN.US")]
    assert jn["fill"] == 100.0 and jn["exit"] is None and jn["no_avg"] == 8 and "sell_next" not in jn


def test_p12_j_still_holds_a_name_the_plan_picks_again():
    bbb = _flat()
    for d in SESSIONS[2:]:
        bbb[d] = bar(101, 102, 100, 101)                                 # above its average: J keeps it
    res, a, j = _j({"BBB.US": bbb}, ("2026-11-03", "BBB.US", 92.0), ("2026-11-09", "BBB.US", 92.0), horizon=3)
    assert a[("2026-11-03", "BBB.US")]["exit_date"] == D(2026, 11, 6)    # A is out at its horizon
    assert a[("2026-11-09", "BBB.US")]["fill"] == 101 and a[("2026-11-09", "BBB.US")]["fill_date"] == D(2026, 11, 9)
    assert j[("2026-11-09", "BBB.US")]["result"] == "not bought: already held in this arm"
    ex = pb.exit_compare(res["arms"]["A"]["orders"], res["arms"]["J"]["orders"])
    assert (ex["n"], ex["a_only"], ex["j_only"], ex["unequal"]) == (1, 1, 0, 0)
    assert ex["A"]["closed"] == 1 and ex["J"]["closed"] == 0 and ex["A"]["held"] == 3 and ex["J"]["held"] is None
    assert ex["A"]["pl"] == pytest.approx(10 * 1 * 3.75 - 15.0)         # 100 to 101, two commissions
    assert ex["J"]["pl"] == pytest.approx(10 * 1 * 3.75 - 7.5)          # marked at the last close, one commission
    page = pb.page_rows(res, None, 100000.0, "2026-12-03 13:00", (2.0, "test"), 3, 8.0, 10.0, 2, [])
    tr = [i for i, r in enumerate(page) if str(r[0]).startswith("5. THE CLOSED TRADES OF EACH BUYING ARM")][0]
    won = 10 * 1 * 3.75 - 15.0                                           # A's first trade: 100 to 101
    # its second, bought and sold at 101, lost the two commissions: 15 SAR
    assert page[tr + 2][:11] == ["A", 2, 1, 1, pb.fmt(won, 0, True), "-15", "1.50", pb.fmt(won - 15.0, 0, True),
                                 "100", "-15", "3.0"]
    assert page[tr + 6][:3] == ["J", 0, ""]                              # J's is still open: not a trade yet
    at = [i for i, r in enumerate(page) if str(r[0]).startswith("3. A AGAINST J")][0]      # no B or E window here
    assert page[at + 2][:5] == ["A - the close of the 3rd session", 1, 1, 0, 1] and page[at + 2][7] == "3.0"
    assert page[at + 3][:5] == ["J - the open after a close under the 21-session average", 1, 0, 1, 0]
    assert str(page[at + 4][0]).startswith("Bought by A only: 1 entr(ies)")


def test_p12_only_entries_both_arms_bought_at_the_same_shares_are_counted():
    mk = lambda sym, fill, shares=10, pl=None, cost=None, exit_=None, held=None, day="2026-11-03", **kw: dict({  # noqa: E731
        "plan_date": day, "symbol": sym, "fill": fill, "shares": shares if fill is not None else 0, "pl_sar": pl,
        "cost_sar": cost, "exit": exit_, "held": held, "result": ""}, **kw)
    a = [mk("AAA.US", 10.0, pl=50.0, cost=1000.0, exit_=10.5, held=21),
         mk("BBB.US", 5.0, pl=-40.0, cost=500.0, exit_=4.6, held=4),
         mk("CCC.US", 7.0, shares=9, pl=1.0, cost=700.0),                 # A's cash bought nine
         mk("DDD.US", None),
         mk("EEE.US", 8.0, pl=2.0, cost=800.0),
         mk("FFF.US", 4.0, pl=36.0, cost=400.0, exit_=4.4, held=5),
         mk("AAA.US", 11.0, pl=3.0, cost=1100.0, day="2026-11-20")]       # a later pick of a name J still holds
    j = [mk("AAA.US", 10.0, pl=90.0, cost=1000.0),                        # still open, marked
         mk("BBB.US", 5.0, pl=-10.0, cost=500.0, exit_=4.9, held=2, no_avg=3),
         mk("CCC.US", 7.0, shares=10, pl=1.0, cost=700.0),
         mk("DDD.US", 6.0, pl=5.0, cost=600.0),                           # J alone bought it
         mk("EEE.US", None),
         mk("FFF.US", 4.0, pl=4.0, cost=400.0),
         mk("AAA.US", None, day="2026-11-20")]
    c = pb.exit_compare(a, j)
    # Codex P2 on #1150: CCC was bought by both, at nine and ten shares - left out as unequal, not "A only"
    assert (c["n"], c["a_only"], c["j_only"], c["unequal"]) == (3, 2, 1, 1) and c["no_avg"] == 1 and not c["enough"]
    assert c["A"] == {"closed": 3, "won": 2, "pl": 46.0, "avg": pytest.approx((5.0 - 8.0 + 9.0) / 3), "held": 10}
    assert c["J"] == {"closed": 1, "won": 0, "pl": 84.0, "avg": pytest.approx((9.0 - 2.0 + 1.0) / 3), "held": 2}
    assert pb.exit_reading(c).startswith("too few orders to read: 3 of 20 entries bought by both")
    empty = pb.exit_compare([], [])
    assert empty["n"] == 0 and pb.exit_reading(empty) == "no entry has been bought by both arms yet"
    assert (empty["a_only"], empty["j_only"], empty["unequal"]) == (0, 0, 0)
    nine = pb.exit_compare([mk("AAA.US", 1.0, shares=9, pl=1.0, cost=9.0)], [mk("AAA.US", 1.0, pl=1.0, cost=10.0)])
    assert (nine["n"], nine["a_only"], nine["j_only"], nine["unequal"]) == (0, 0, 0, 1)   # the reviewer's example
    assert empty["A"] == {"closed": 0, "won": 0, "pl": 0, "avg": None, "held": None}
    many = [mk("S%02d.US" % i, 1.0, pl=1.0, cost=10.0) for i in range(20)]
    assert pb.exit_compare(many, many)["enough"] and not pb.exit_compare(many[:19], many[:19])["enough"]
    assert not pb.exit_compare(many, many[:19])["enough"]                # twenty bought by A, nineteen by both
    side = lambda pl: {"closed": 20, "won": 0, "pl": pl, "avg": 0.0, "held": 5.0}  # noqa: E731
    base = {"n": 20, "a_only": 0, "j_only": 0, "unequal": 0, "no_avg": 0, "enough": True}
    up = pb.exit_reading(dict(base, A=side(1000.0), J=side(1750.0)))
    assert up == ("on these 20 entries the exit under the average ended 750 SAR above the horizon exit; observe only "
                  "- no order or plan reads this")
    assert "250 SAR below the horizon exit" in pb.exit_reading(dict(base, A=side(1000.0), J=side(750.0)))
    assert "ended level" in pb.exit_reading(dict(base, A=side(10.0), J=side(10.2)))
    assert pb.exit_reading(dict(base, n=19, enough=False, A=side(0.0), J=side(9e9))).startswith("too few orders")


def test_p12_the_closed_trades_in_money():
    mk = lambda pl, held=5, exit_=1.0, fill=1.0: {"fill": fill, "exit": exit_, "pl_sar": pl, "held": held}  # noqa: E731
    orders = [mk(900.0, 20), mk(300.0, 10), mk(200.0, 6), mk(100.0, 4), mk(-150.0, 3), mk(-250.0, 2), mk(0.0, 1),
              mk(5000.0, exit_=None),                                    # open: not a trade yet
              mk(None, fill=None, exit_=None)]                           # never filled
    t = pb.trade_stats(orders)
    assert (t["closed"], t["won"], t["lost"]) == (7, 4, 2)               # a flat trade neither won nor lost
    assert t["avg_gain"] == pytest.approx(375.0) and t["avg_loss"] == pytest.approx(-200.0)
    assert t["payoff"] == pytest.approx(1.875) and t["pl"] == pytest.approx(1100.0)
    assert t["top3_share"] == pytest.approx(1400.0 / 1500.0 * 100.0)     # the three largest gains of all gains
    assert t["without_top3"] == pytest.approx(1100.0 - 1400.0) and t["held"] == pytest.approx(46 / 7.0)
    none = pb.trade_stats([mk(5000.0, exit_=None)])
    assert none == {"closed": 0, "won": 0, "lost": 0, "avg_gain": None, "avg_loss": None, "payoff": None, "pl": 0,
                    "top3_share": None, "without_top3": 0, "held": None}
    lost = pb.trade_stats([mk(-10.0), mk(-30.0)])
    assert lost["avg_gain"] is None and lost["payoff"] is None and lost["top3_share"] is None
    assert lost["without_top3"] == -40.0 and lost["avg_loss"] == -20.0
    won = pb.trade_stats([mk(10.0), mk(30.0)])
    assert won["payoff"] is None and won["top3_share"] == 100.0 and won["without_top3"] == 0.0


class LongQuery(Query):
    """The whole run with 25 sessions of history: AAA closes under its average on 4 Nov."""

    def __call__(self, session, project, location, sql):
        if ".market_series_daily`" in sql:
            return bars_rows({"SPY": _spy_long()})
        if ".v_bars_clean`" in sql:
            aaa = _flat()
            aaa[D(2026, 11, 3)] = bar(100, 101, 99, 100)
            aaa[D(2026, 11, 4)] = bar(100, 100.5, 98, 99)
            aaa[D(2026, 11, 5)] = bar(98.5, 99, 97, 98)
            t = {"AAA.US": aaa, "HHH.US": _flat(50.0)}
            return [r for r in bars_rows(t) if "'%s'" % r["symbol"] in sql]
        return super().__call__(session, project, location, sql)


def test_p12_the_page_and_the_public_log(capsys):
    rc, book, query, bq = run(query=LongQuery())
    assert rc == 0
    out = capsys.readouterr().out
    assert "exits: 1 entr(ies) bought by both arms; A closed 0, J closed 1" in out and "arm J: " in out
    for word in ("AAA", "BBB", "CCC", "HHH"):
        assert word not in out, word
    page = book.tabs["Paper_Book"].values
    assert all(len(r) == pb.WIDTH for r in page)
    firsts = [str(r[0]) for r in page]
    at = [i for i, c in enumerate(firsts) if c.startswith("4. A AGAINST J - THE SAME ENTRIES UNDER TWO EXITS")][0]
    assert page[at + 1][:8] == ["Exit", "Entries bought by both", "Closed", "Still open", "Won", "P/L SAR",
                                "Average P/L % an entry", "Average sessions held (closed)"]
    assert page[at + 2][:5] == ["A - the close of the 21st session", 1, 0, 1, 0] and page[at + 2][7] == ""
    j_pl = 10 * 98.5 * 3.75 - 7.46 - (10 * 100 * 3.75 + 7.46)           # the default commission: 1.99 USD an order
    assert page[at + 3][:8] == ["J - the open after a close under the 21-session average", 1, 1, 0, 0,
                                pb.fmt(j_pl, 0, True), pb.fmt(j_pl / (3750 + 7.46) * 100.0, 2, True), "2.0"]
    # the ledger's 4 Nov pick of the same name meets its session while both arms hold it: bought by neither
    assert firsts[at + 4] == ("Bought by A only: 0 entr(ies) (J still held the name, or had no cash for it). "
                              "Bought by J only: 0.")
    assert not any(c.startswith("Left out: ") and "different shares" in c for c in firsts)
    assert firsts[at + 5].startswith("Reading: too few orders to read: 1 of 20 entries bought by both")
    assert not any(c.startswith("Fewer than 21 closes") for c in firsts)
    j_rows = [r for r in page if r[0] == "J" and str(r[1]).startswith("2026")]
    first = [r for r in j_rows if r[1] == "2026-11-03" and r[2] == "AAA.US"][0]
    assert first[4] == "101.00" and first[7] == "100.00" and first[8] == "2026-11-05" and first[9] == "98.50"
    assert first[10] == "filled at the open; sold at the open after a close under its 21-session average"
    tr = [i for i, c in enumerate(firsts) if c.startswith("6. THE CLOSED TRADES OF EACH BUYING ARM, IN MONEY")][0]
    assert page[tr + 1][:11] == ["Arm", "Closed", "Won", "Lost", "Average gain SAR", "Average loss SAR", "Gain / loss",
                                 "P/L SAR", "The 3 largest gains, % of all gains", "P/L without them SAR",
                                 "Average sessions held"]
    assert [page[tr + 2 + i][0] for i in range(5)] == ["A", "B", "E", "F", "J"]
    assert page[tr + 2][:3] == ["A", 0, ""]                              # nothing closed in A yet
    assert page[tr + 6][:11] == ["J", 1, 0, 1, "", pb.fmt(j_pl, 0, True), "", pb.fmt(j_pl, 0, True), "",
                                 pb.fmt(j_pl, 0, True), "2.0"]
    vals = [i for i, c in enumerate(firsts) if c.startswith("7. THE VALUE OF EACH ARM")][0]
    assert page[vals + 1][:8] == ["Session", "A", "B", "C", "D", "E", "F", "J"]
    assert any("J keeps A's stop and has no horizon." in c and "sold at the next session's open" in c for c in firsts)
    # the short history of the plain fake: the page says the average was not read
    rc, book, query, bq = run()
    assert any(str(r[0]).startswith("Fewer than 21 closes on some session for 1 of J's entries")
               for r in book.tabs["Paper_Book"].values)
    capsys.readouterr()


def test_p12_an_entry_the_two_arms_bought_at_different_shares_is_left_out_not_called_as_alone():
    """Codex P2 on #1150. J is out of its first name at the 5 Nov open and has the cash for ten shares of the next
    pick that morning; A still holds the first name and has the cash for three."""
    aaa = _flat()
    aaa[D(2026, 11, 3)] = bar(100, 101, 99, 100)
    aaa[D(2026, 11, 4)] = bar(100, 100.5, 98, 99)                        # under its average: J sells at the next open
    aaa[D(2026, 11, 5)] = bar(98.5, 99, 97, 98)
    for d in SESSIONS[4:]:
        aaa[d] = bar(98, 99, 97, 98)
    res, a, j = _j({"AAA.US": aaa, "YYY.US": _flat(50.0)}, ("2026-11-03", "AAA.US", 92.0),
                   ("2026-11-05", "YYY.US", 40.0), capital=5000.0)
    assert (a[("2026-11-05", "YYY.US")]["shares"], j[("2026-11-05", "YYY.US")]["shares"]) == (3, 10)
    assert a[("2026-11-05", "YYY.US")]["fill"] == j[("2026-11-05", "YYY.US")]["fill"] == 50
    ex = pb.exit_compare(res["arms"]["A"]["orders"], res["arms"]["J"]["orders"])
    assert (ex["n"], ex["a_only"], ex["j_only"], ex["unequal"]) == (1, 0, 0, 1)
    page = pb.page_rows(res, None, 5000.0, "2026-12-03 13:00", (2.0, "test"), 21, 8.0, 10.0, 2, [])
    firsts = [str(r[0]) for r in page]
    assert ("Bought by A only: 0 entr(ies) (J still held the name, or had no cash for it). Bought by J only: 0."
            in firsts)
    assert ("Left out: 1 entr(ies) both arms bought at different shares (their cash differed) - unequal shares are "
            "not compared") in firsts


# ----------------------------------------------------------------------------- P13 (1.3.1: the lots' window)
def _run_with_lots(*lots, query=None):
    cost = COST + [list(l) for l in lots]
    query = query or Query()
    bq = BQ()
    book = Book({"_Daily_Plan": Sheet(LEDGER), "_Portfolio_CostBasis": Sheet(cost)})
    rc = pb.run_once(False, book=book, session=object(), now=NOW, query=query, ensure=bq.ensure, load=bq.load)
    return rc, book, query


def test_p13_a_lot_sold_before_the_book_starts_is_not_a_name_without_prices(capsys):
    """The first run of 1.3.0 on main: the 45-day bars window also chose the lots, so a lot sold weeks before the
    first plan was asked for and read as 'a name without bars'. The first plan here is 3 Nov: the bars are read from
    19 Sep, the lots from 24 Oct."""
    assert pb.LOTS_DAYS == 10 and pb.HISTORY_DAYS == 45
    # sold on 10 Oct: inside the bars' window, before the lots' - never read, never counted
    rc, book, query = _run_with_lots(["GONE", "Gone", "USD", "Sold", "2026-08-01", 30, 5, "", "2026-10-10"])
    out = capsys.readouterr().out
    # the fake archive has no bars for two ordered names (BBB, CCC): four names asked, as without the sold lot
    assert rc == 0 and "prices: 10 session(s) of SPY; 2 of 4 name(s) without bars" in out
    assert not any("'GONE.US'" in q for q in query.sql)
    assert "date >= DATE '2026-09-19'" in [q for q in query.sql if ".v_bars_clean`" in q][0]   # the bars: still 45
    note = lambda b: [str(r[0]) for r in b.tabs["Paper_Book"].values if "have no price bars" in str(r[0])]  # noqa: E731
    assert note(book) == ["Note: 2 name(s) of an order or a holding have no price bars: an order of one reads 'no "
                          "price bar'"]
    # sold on 28 Oct: inside the lots' window, as before 1.3.0 - read, and said when it has no bars
    rc, book, query = _run_with_lots(["LATE", "Late", "USD", "Sold", "2026-08-01", 30, 5, "", "2026-10-28"])
    out = capsys.readouterr().out
    assert rc == 0 and "prices: 10 session(s) of SPY; 3 of 5 name(s) without bars" in out
    assert any("'LATE.US'" in q for q in query.sql)
    assert note(book) == ["Note: 3 name(s) of an order or a holding have no price bars: an order of one reads 'no "
                          "price bar'"]
    # the edge: sold on the window's first day is out, the day after is in
    rc, book, query = _run_with_lots(["EDGE", "Edge", "USD", "Sold", "2026-08-01", 30, 5, "", "2026-10-24"],
                                     ["NEXT", "Next", "USD", "Sold", "2026-08-01", 30, 5, "", "2026-10-25"])
    assert not any("'EDGE.US'" in q for q in query.sql) and any("'NEXT.US'" in q for q in query.sql)
    # a lot still held is read whenever it was bought, and no arm's value moves with any of this
    rc, base, _ = _run_with_lots()
    rc, more, _ = _run_with_lots(["GONE", "Gone", "USD", "Sold", "2026-08-01", 30, 5, "", "2026-10-10"])
    head = [r[0] for r in base.tabs["Paper_Book"].values].index("Arm")
    rows = lambda b: [r[:14] for r in b.tabs["Paper_Book"].values[head:head + 8]]  # noqa: E731
    assert rows(base) == rows(more)
    capsys.readouterr()
