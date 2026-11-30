"""tests/test_paper_book.py - scripts/paper_book.py 1.2.0 (six arms on the same money; research only).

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
    assert "'AAA.US'" in bars_sql and "'HHH.US'" in bars_sql and "date >= DATE '2026-10-24'" in bars_sql
    page = book.tabs["Paper_Book"].values
    assert page[0][0].startswith("PAPER BOOK - six ways") and "paper_book 1.2.0 | RESEARCH ONLY" in page[1][0]
    assert "capital 80,000 SAR per arm" in page[2][0] and "the close of the 21st session" in page[2][0]
    firsts = [r[0] for r in page]
    assert any(str(c).startswith("1. THE WHOLE BOOK") for c in firsts)
    assert any(str(c).startswith("2. ALL FOUR ARMS TOGETHER") for c in firsts)              # B starts 3 Nov here
    head = firsts.index("Arm")
    assert [page[head + i][0] for i in range(1, 7)] == [pb.ARM_NAME[a] for a in pb.ARMS]
    assert page[head + 5][14] == "no rebound list frozen for these days yet"                # no E list yet
    assert not any(str(c).startswith("3. ALL FIVE ARMS") for c in firsts)
    assert any(str(c).startswith("3. A AGAINST F - THE SAME PICKS UNDER TWO LIMITS") for c in firsts)
    assert any(str(c) == "4. THE ORDERS OF A, B, E AND F (the whole book)" for c in firsts)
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
    assert src.isascii() and pb.__version__ == "1.2.0" and "v1.1.0 (2026-11-29) - ARM E" in src
    assert "v1.2.0 (2026-11-30) - ARM F" in src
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
    assert pb.ARMS == ("A", "B", "C", "D", "E", "F") and pb.BUYING == ("A", "B", "E", "F")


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
    assert any(str(c) == "5. THE ORDERS OF A, B, E AND F (the whole book)" for c in firsts)
    assert any(str(c).startswith("6. THE VALUE OF EACH ARM") for c in firsts)
    e = [r for r in page if r[0] == "E" and r[2] == "EEE.US"][0]
    assert e[1] == "2026-11-05" and e[3] == 20 and e[6] == "2026-11-05" and e[7] == "40.00"   # filled at the open
    w2 = [i for i, c in enumerate(firsts) if str(c).startswith("2. ALL FOUR ARMS TOGETHER")][0]
    assert [page[w2 + 1 + i][0] for i in range(1, 5)] == [pb.ARM_NAME[a] for a in ("A", "B", "C", "D")]
    assert page[w2 + 6][0] != pb.ARM_NAME["E"]                                              # four arms here
    w3 = [i for i, c in enumerate(firsts) if str(c).startswith("3. ALL FIVE ARMS TOGETHER")][0]
    assert page[w3][0].endswith("from the close of 2026-11-04")                             # the session before 5 Nov
    assert [page[w3 + 1 + i][0] for i in range(1, 6)] == [pb.ARM_NAME[a] for a in ("A", "B", "C", "D", "E")]
    assert page[w3 + 7][0] != pb.ARM_NAME["F"]                                              # five arms here, not six
    vals = firsts.index([c for c in firsts if str(c).startswith("6. THE VALUE")][0])
    assert page[vals + 1][:7] == ["Session", "A", "B", "C", "D", "E", "F"]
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
