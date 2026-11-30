"""tests/test_ipo_watch.py - scripts/ipo_watch.py 1.0.0 (every new listing from filing to seasoning; observe only).

Invented deals only (ALFA ... ZULU): no holding of the account appears here.

What is tested:
  I1  one deal from one feed row: the market, the symbol, the size, the offer in its range, a blank-check name,
      zeros as "not known yet", a repeated deal read once
  I2  the stages and the session count, for the US week and the Saudi week
  I3  the reading of each stage, the size floor, the lock-up guard, and the change against the previous snapshot
  I4  the page: its three tables, the counts line, other markets and left-out deals not shown
  I5  a whole run with fakes: the freeze (once a day), the previous snapshot, the page, the public log (counts
      only), the rebuild, the dry run, the switch and the failures
  I6  the source, the version, the workflow, the pin and the CI lane
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
import yaml

from scripts import ipo_watch as iw
from tests.test_news_board import Book, Sheet

NOW = dt.datetime(2026, 11, 30, 4, 25, tzinfo=dt.timezone.utc)          # Monday 07:25 Riyadh
TODAY = dt.date(2026, 11, 30)


def raw(code, name=None, exch="NASDAQ", start="2026-12-10", deal="Expected", lo=18, hi=20, offer=0, shares=10_000_000,
        ccy="USD", filed="2026-10-01", amended=None):
    return {"code": code, "name": name or (code.split(".")[0].title() + " Holdings Inc"), "exchange": exch,
            "currency": ccy, "start_date": start, "filing_date": filed, "amended_date": amended, "price_from": lo,
            "price_to": hi, "offer_price": offer, "shares": shares, "deal_type": deal}


FEED = [
    raw("ALFA.US", deal="Filed", start=None, lo=0, hi=0, shares=0),                     # filed, no date
    raw("BRAVO.US", start="2026-12-10"),                                                # expected in 10 days
    raw("CHARLI.US", start="2026-12-02", deal="Priced", offer=21),                      # priced above the range
    raw("DELTA.US", start="2026-11-30", deal="Priced", offer=19),                       # first day
    raw("ECHO.US", start="2026-11-16", deal="Priced", offer=18),                        # session 11 of 30
    raw("FOXT.US", start="2026-09-01", deal="Priced", offer=20),                        # seasoned
    raw("GOLF.US", start="2026-06-08", deal="Priced", offer=20),                        # seasoned; lock-up ends 5 Dec
    raw("HOTL.US", name="Hotel Acquisition Corp II", start="2026-12-08", lo=10, hi=10),  # blank-check
    raw("INDI.US", start="2026-12-09", lo=4, hi=5, shares=2_000_000),                   # 9 million: under the floor
    raw("JULI.US", start="2026-11-20", deal="Expected"),                                # the date passed, no price
    raw("7777.SR", name="Kilo Trading Co", exch="Saudi Exchange", ccy="SAR", start="2026-12-07", lo=30, hi=34,
        shares=20_000_000),                                                             # 640 M SAR = 171 M USD
    raw("LIMA.HK", exch="HKEX", ccy="HKD", start="2026-12-05"),                         # another market
    raw("BRAVO.US", start="2026-12-08", deal="Amended"),                                # the same deal, an older line
]


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in list(__import__("os").environ):
        if k.startswith("TFB_IPO_"):
            monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "proj-1")
    monkeypatch.setenv("GITHUB_RUN_ID", "99")
    monkeypatch.setattr(iw, "_SLEEP", lambda s: None)


def by(rows):
    return {d["deal_key"]: d for d in rows}


def assessed(prev=None, feed=FEED, today=TODAY):
    return by(iw.assess(iw.deals_of(feed), today, iw.knobs(), prev))


# ----------------------------------------------------------------------------- I1
def test_i1_one_deal_from_one_feed_row():
    d = iw.normalize(raw("CHARLI.US", start="2026-12-02", deal="priced", offer=21))
    assert (d["deal_key"], d["symbol"], d["market"], d["deal_type"]) == ("CHARLI.US", "CHARLI.US", "US", "Priced")
    assert d["start"] == dt.date(2026, 12, 2) and d["filed"] == dt.date(2026, 10, 1) and d["amended"] is None
    assert d["deal_m"] == 210.0 and d["deal_usd_m"] == 210.0 and d["vs_range"] == "above the range" and d["kind"] == "company"
    bare = iw.normalize(raw("MIKE", exch="NYSE"))                                       # a bare code on a US venue
    assert bare["symbol"] == "MIKE.US" and bare["market"] == "US" and bare["deal_m"] == 190.0   # the range's middle
    unknown = iw.normalize(raw("ALFA.US", lo=0, hi=0, shares=0))
    assert unknown["price_low"] is None and unknown["shares"] is None and unknown["deal_m"] is None
    assert unknown["vs_range"] == ""                                                    # 0 is "not known yet"
    nameless = iw.normalize({"name": "November Robotics, Inc.", "exchange": "NYSE", "deal_type": "Filed"})
    assert nameless["deal_key"] == "name:november-robotics-inc" and nameless["symbol"] == ""
    assert iw.normalize({"exchange": "NYSE"}) is None
    sa = iw.normalize(raw("7777.SR", exch="Saudi Exchange", ccy="SAR"))
    assert sa["market"] == "SA" and sa["symbol"] == "7777.SR"
    bare_sa = iw.normalize(raw("8888", exch="Saudi Exchange (Tadawul)", ccy=""))       # a bare code on the Saudi venue
    assert bare_sa["market"] == "SA" and bare_sa["symbol"] == "8888.SR" and bare_sa["ccy"] == "SAR"
    assert bare_sa["deal_m"] == 190.0 and bare_sa["deal_usd_m"] == pytest.approx(50.67)  # 190 M SAR at the peg
    assert iw.normalize(raw("MIKE", exch="NYSE", ccy=""))["ccy"] == "USD"               # an empty currency: the market's
    hk = iw.normalize(raw("LIMA.HK", exch="HKEX", ccy="HKD"))
    assert hk["deal_m"] == 190.0 and hk["deal_usd_m"] is None                           # not compared in USD
    assert iw.normalize(raw("LIMA.HK", exch="HKEX"))["market"] == "other"
    assert iw.normalize(raw("OSCA", exch="Euronext"))["market"] == "other"


def test_i1_the_offer_in_its_range_and_a_blank_check_name():
    assert [iw.vs_range(o, 18.0, 20.0) for o in (21.0, 20.0, 19.0, 18.0, 17.0)] == [
        "above the range", "top of the range", "inside the range", "bottom of the range", "below the range"]
    assert iw.vs_range(None, 18.0, 20.0) == "" and iw.vs_range(19.0, None, 20.0) == "" and iw.vs_range(10.0, 10.0, 10.0) == "inside the range"
    for name in ("Hotel Acquisition Corp II", "Papa SPAC Ltd", "Quebec Blank Check Co", "Romeo Merger Corp"):
        assert iw.normalize(raw("X.US", name=name))["kind"] == "blank-check", name
    for name in ("Sierra Acquisitions Software Inc", "Tango Holdings Inc"):
        assert iw.normalize(raw("X.US", name=name))["kind"] == "company", name


def test_i1_a_repeated_deal_is_read_once_and_a_priced_line_wins():
    rows = by(iw.deals_of(FEED))
    assert len(rows) == 12 and rows["BRAVO.US"]["start"] == dt.date(2026, 12, 10)       # the later date
    two = iw.deals_of([raw("UNIF.US", start="2026-12-12"), raw("UNIF.US", start="2026-12-03", deal="Priced", offer=19)])
    assert len(two) == 1 and two[0]["deal_type"] == "Priced" and two[0]["start"] == dt.date(2026, 12, 3)
    assert iw.deals_of([None, "x", {}]) == []


# ----------------------------------------------------------------------------- I2
def test_i2_the_stages():
    r = assessed()
    assert (r["ALFA.US"]["stage"], r["ALFA.US"]["stage_detail"]) == ("FILED", "filed, no first-trade date yet")
    assert (r["BRAVO.US"]["stage"], r["BRAVO.US"]["stage_detail"]) == ("EXPECTED", "expected; first trade 2026-12-10 (in 10 days)")
    assert (r["CHARLI.US"]["stage"], r["CHARLI.US"]["stage_detail"]) == ("PRICED", "priced; first trade 2026-12-02 (in 2 days)")
    assert (r["DELTA.US"]["stage"], r["DELTA.US"]["sessions"]) == ("FIRST DAY", 1)
    assert (r["ECHO.US"]["stage"], r["ECHO.US"]["stage_detail"], r["ECHO.US"]["sessions"]) == ("SEASONING", "session 11 of 30", 11)
    assert r["FOXT.US"]["stage"] == "SEASONED" and r["FOXT.US"]["sessions"] == 65
    assert (r["JULI.US"]["stage"], r["JULI.US"]["stage_detail"]) == ("DATE PASSED", "expected 2026-11-20; the date passed without a price")
    today = iw.stage_of({"start": TODAY, "deal_type": "Expected", "offer_price": None, "market": "US"}, TODAY, 30)
    assert today == ("EXPECTED", "expected; first trade expected today, not priced yet", None)
    one = iw.stage_of({"start": dt.date(2026, 12, 1), "deal_type": "Filed", "market": "US"}, TODAY, 30)
    assert one == ("FILED", "filed; first trade 2026-12-01 (in 1 day)", None)
    offered = iw.stage_of({"start": dt.date(2026, 11, 27), "deal_type": "Expected", "offer_price": 19.0, "market": "US"}, TODAY, 30)
    assert offered[0] == "SEASONING" and offered[2] == 2                               # an offer price: it trades
    edge = {"start": dt.date(2026, 10, 20), "deal_type": "Priced", "market": "US"}      # 30 sessions on 30 Nov
    assert iw.stage_of(edge, TODAY, 30)[:1] == ("SEASONING",) and iw.stage_of(edge, dt.date(2026, 12, 1), 30)[0] == "SEASONED"


def test_i2_sessions_follow_each_market_s_week():
    fri, sun = dt.date(2026, 11, 27), dt.date(2026, 11, 29)
    assert iw.sessions_from(fri, TODAY, "US") == 2 and iw.sessions_from(fri, TODAY, "SA") == 2    # Fri+Mon | Sun+Mon
    assert iw.sessions_from(sun, sun, "US") == 0 and iw.sessions_from(sun, sun, "SA") == 1
    assert iw.sessions_from(dt.date(2026, 11, 23), dt.date(2026, 11, 29), "US") == 5
    assert iw.sessions_from(dt.date(2026, 11, 23), dt.date(2026, 11, 29), "SA") == 5
    assert iw.sessions_from(TODAY, fri, "US") == 0 and iw.sessions_from(fri, TODAY, "XX") == 2    # unknown: the US week


# ----------------------------------------------------------------------------- I3
def test_i3_the_reading_of_each_stage():
    r = assessed()
    watch = "WATCH: no buy before the first trade, none on the first day"
    assert r["ALFA.US"]["reading"] == watch + " (deal size not known yet)"
    assert r["BRAVO.US"]["reading"] == watch and r["CHARLI.US"]["reading"] == watch
    assert r["DELTA.US"]["reading"] == "NO BUY: first 30 sessions (29 to go)"
    assert r["ECHO.US"]["reading"] == "NO BUY: first 30 sessions (19 to go)"
    assert r["FOXT.US"]["reading"] == "SEASONED: the universe lane decides"
    assert r["FOXT.US"]["lockup"] == dt.date(2027, 2, 28) and r["BRAVO.US"]["lockup"] is None
    assert r["GOLF.US"]["lockup"] == dt.date(2026, 12, 5) and r["GOLF.US"]["reading"] == "NO NEW BUY: the lock-up ends about 2026-12-05"
    assert r["HOTL.US"]["reading"] == "LEFT OUT: a blank-check company"
    assert r["INDI.US"]["deal_usd_m"] == 9.0 and r["INDI.US"]["reading"] == "LEFT OUT: the deal is under 100 million USD"
    assert r["JULI.US"]["reading"] == "CHECK: postponed or withdrawn?"
    assert r["7777.SR"]["reading"] == watch and r["7777.SR"]["stage"] == "EXPECTED"
    assert r["7777.SR"]["deal_m"] == 640.0 and r["7777.SR"]["deal_usd_m"] == pytest.approx(170.67)
    small_sar = assessed(feed=[raw("6666.SR", exch="Saudi Exchange", ccy="SAR", lo=30, hi=34)])["6666.SR"]   # Codex P2
    assert small_sar["deal_m"] == 320.0 and small_sar["deal_usd_m"] == pytest.approx(85.33)                # 320 M SAR
    assert small_sar["reading"] == "LEFT OUT: the deal is under 100 million USD"
    other = assessed(feed=[raw("LIMA.HK", exch="HKEX", ccy="HKD", shares=1_000_000)])["LIMA.HK"]
    assert other["reading"] == watch + " (deal size not known yet)"                     # no USD size: not held to it


def test_i3_the_lock_up_guard_and_the_size_floor_follow_their_knobs(monkeypatch):
    golf = [raw("GOLF.US", start="2026-06-08", deal="Priced", offer=20)]
    for start, want in (("2026-06-17", "NO NEW BUY: the lock-up ends about 2026-12-14"),          # 10 sessions ahead
                        ("2026-06-18", "SEASONED: the universe lane decides"),                     # 11 sessions ahead
                        ("2026-06-02", "SEASONED: the universe lane decides")):                    # ended yesterday
        assert assessed(feed=[raw("GOLF.US", start=start, deal="Priced", offer=20)])["GOLF.US"]["reading"] == want
    monkeypatch.setenv("TFB_IPO_LOCKUP_GUARD", "0")
    assert assessed(feed=golf)["GOLF.US"]["reading"] == "SEASONED: the universe lane decides"
    monkeypatch.setenv("TFB_IPO_MIN_DEAL_M", "250")
    assert assessed(feed=golf)["GOLF.US"]["reading"] == "LEFT OUT: the deal is under 250 million USD"
    monkeypatch.setenv("TFB_IPO_MIN_DEAL_M", "0")
    monkeypatch.setenv("TFB_IPO_SEASON_SESSIONS", "10")
    assert assessed(feed=[raw("ECHO.US", start="2026-11-16", deal="Priced", offer=18)])["ECHO.US"]["stage"] == "SEASONED"


def test_i3_new_and_moved_against_the_previous_snapshot():
    first = assessed(prev=None)
    assert {d["change"] for d in first.values()} == {""}                               # a first snapshot marks nothing
    prev = {"BRAVO.US": "EXPECTED", "CHARLI.US": "EXPECTED", "DELTA.US": "PRICED", "ECHO.US": "SEASONING"}
    r = assessed(prev=prev)
    assert (r["BRAVO.US"]["change"], r["CHARLI.US"]["change"], r["DELTA.US"]["change"], r["ECHO.US"]["change"]) == (
        "", "was EXPECTED", "was PRICED", "")
    assert r["ALFA.US"]["change"] == "NEW" and r["FOXT.US"]["change"] == "NEW"
    assert {d["change"] for d in assessed(prev={}).values()} == {"NEW"}                 # an empty previous snapshot
    c = iw.counts_of(list(r.values()))
    assert c == {"read": 12, "us": 10, "sa": 1, "other": 1, "upcoming": 5, "listed": 2, "seasoned": 2, "blank": 1,
                 "small": 1, "new": 5, "changed": 2}


# ----------------------------------------------------------------------------- I4
def test_i4_the_page():
    rows = list(assessed(prev={"BRAVO.US": "EXPECTED", "CHARLI.US": "EXPECTED"}).values())
    page = iw.page_rows(rows, iw.knobs(), "2026-11-30 07:25", "2026-11-29")
    assert all(len(r) == iw.WIDTH for r in page)
    assert page[0][0].startswith("IPO WATCH") and "Snapshot 2026-11-30 07:25 Riyadh | ipo_watch 1.0.0 | OBSERVE ONLY" in page[1][0]
    assert page[2][0] == ("Feed: 12 deal(s) read - US 10, Saudi 1, other markets 1 (not shown) | not trading yet 5 | "
                          "first 30 sessions 2 | seasoned 2 | left out 2 (blank-check 1, under 100 million USD 1)")
    assert page[3][0] == "Since the snapshot of 2026-11-29: 7 new, 1 moved to another stage"
    title = lambda word: [i for i, r in enumerate(page) if str(r[0]).startswith(word)][0]   # noqa: E731
    up, new, old = title("NOT TRADING YET (5)"), title("JUST LISTED (2)"), title("SEASONED (2)")
    assert page[up + 1][:6] == ["#", "Symbol", "Name", "Exchange", "Stage", "First trade"]
    block = page[up + 2:new - 1]
    assert [r[1] for r in block] == ["JULI.US", "CHARLI.US", "7777.SR", "BRAVO.US", "ALFA.US"]     # by date; no date last
    charli = block[1]
    assert charli[4:10] == ["PRICED", "2026-12-02", "18.00 - 20.00", "21.00", "10.0", "210"] and charli[11] == "was EXPECTED"
    assert block[2][3] == "Saudi Exchange (Saudi)" and block[2][9] == "171" and block[4][5] == "" and block[4][9] == ""
    assert page[up + 1][9] == "Deal (M USD)" and page[new + 1][8] == "Deal (M USD)"
    listed = page[new + 2:old - 1]
    assert [r[1] for r in listed] == ["DELTA.US", "ECHO.US"]                             # the newest first
    assert listed[1][4] == "SEASONING (session 11 of 30)" and listed[1][7] == "bottom of the range"
    assert listed[1][9] == "2027-05-15" and listed[1][10] == "NO BUY: first 30 sessions (19 to go)"
    seasoned = page[old + 2:old + 4]
    assert [r[1] for r in seasoned] == ["FOXT.US", "GOLF.US"] and seasoned[1][10].startswith("NO NEW BUY: the lock-up ends")
    flat = " ".join(str(c) for r in page for c in r)
    for hidden in ("HOTL", "INDI.US", "LIMA"):                                           # left out or another market
        assert hidden not in flat, hidden
    assert "20.5 points" in flat and "Saudi offerings" in flat and "frozen once in BigQuery ipo_watch_log" in flat


def test_i4_an_empty_feed_the_first_snapshot_and_the_row_limit(monkeypatch):
    page = iw.page_rows([], iw.knobs(), "2026-11-30 07:25", "", ["a note"], first=True)
    flat = [str(r[0]) + "|" + str(r[1]) for r in page]
    assert page[3][0] == "First snapshot: nothing is marked new yet" and page[4][0] == "NOTE: a note"
    assert "|none in the feed's window" in flat and flat.count("|none") == 2
    assert iw.page_rows([], iw.knobs(), "s", "")[3][0] == "Since the previous snapshot: 0 new, 0 moved to another stage"
    monkeypatch.setenv("TFB_IPO_ROWS", "5")
    many = [raw("S%02d.US" % i, start="2026-08-%02d" % (i + 1), deal="Priced", offer=20) for i in range(8)]
    page = iw.page_rows(iw.assess(iw.deals_of(many), TODAY, iw.knobs()), iw.knobs(), "s", "")
    assert [r[1] for r in page if r[1] == "3 more not shown"] == ["3 more not shown"]


# ----------------------------------------------------------------------------- I5
class Query:
    def __init__(self, frozen=0, missing=False, refuse="", prev=None, day=None):
        self.sql, self.frozen, self.missing, self.refuse = [], frozen, missing, refuse
        self.prev, self.day = prev or [], day or []

    def __call__(self, session, project, location, sql):
        self.sql.append(sql)
        assert "`proj-1.tfb_archive.ipo_watch_log`" in sql
        if self.missing:
            raise RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table ipo_watch_log")
        if self.refuse and self.refuse in sql:
            raise RuntimeError("BigQuery refused the query (HTTP 403): no")
        if sql.startswith("SELECT COUNT(*)"):
            return [{"n": str(self.frozen)}]
        if sql.startswith("SELECT * "):
            return [{k: (None if v is None else str(v)) for k, v in r.items()} for r in self.day]
        return [dict(r) for r in self.prev]


class BQ:
    def __init__(self, fail=False):
        self.ensured, self.loads, self.fail = [], [], fail

    def ensure(self, session, project, dataset, table, spec=None):
        assert spec is iw.SPEC and table == "ipo_watch_log"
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


def run(query=None, bq=None, dry=False, now=NOW, feed=FEED, book=None, fetch=None):
    query, bq, book = query or Query(), bq or BQ(), book or Book({})
    calls = []

    def default(start, end):
        calls.append((start, end))
        return list(feed)

    rc = iw.run_once(dry, book=book, session=object(), now=now, query=query, ensure=bq.ensure, load=bq.load,
                     fetch=fetch or default)
    return rc, book, query, bq, calls


def test_i5_a_whole_run_freezes_and_writes(capsys):
    prev = [{"seen_date": "2026-11-29", "deal_key": "BRAVO.US", "stage": "EXPECTED"},
            {"seen_date": "2026-11-29", "deal_key": "CHARLI.US", "stage": "EXPECTED"}]
    rc, book, query, bq, calls = run(query=Query(prev=prev))
    assert rc == 0 and calls == [(dt.date(2026, 5, 14), dt.date(2027, 1, 14))]          # 200 days back, 45 ahead
    out = capsys.readouterr().out
    for word in ("ALFA", "BRAVO", "CHARLI", "DELTA", "Holdings", "210"):                # the public log: counts only
        assert word not in out, word
    assert ("feed: 13 row(s) read, 12 deal(s) - US 10, Saudi 1, other 1 | not trading yet 5 | first sessions 2 | "
            "seasoned 2 | left out 2 | new 7 | stage changed 1") in out
    assert "froze 12 row(s) into ipo_watch_log$20261130" in out and "wrote the IPO_Watch page" in out
    assert [s.split(" FROM")[0] for s in query.sql] == ["SELECT COUNT(*) AS n",
                                                        "SELECT CAST(seen_date AS STRING) AS seen_date, deal_key, stage"]
    assert "WHERE seen_date = DATE '2026-11-30'" in query.sql[0] and "seen_date < DATE '2026-11-30'" in query.sql[1]
    table, day, rows = bq.loads[0]
    assert table == "ipo_watch_log" and day == "2026-11-30" and len(rows) == 12 and bq.ensured == ["ipo_watch_log"]
    got = {r["deal_key"]: r for r in rows}
    assert got["CHARLI.US"]["stage"] == "PRICED" and got["CHARLI.US"]["change"] == "was EXPECTED"
    assert got["CHARLI.US"]["start_date"] == "2026-12-02" and got["CHARLI.US"]["deal_m"] == 210.0
    assert got["BRAVO.US"]["change"] is None and got["ALFA.US"]["change"] == "NEW" and got["ALFA.US"]["start_date"] is None
    assert got["LIMA.HK"]["market"] == "other" and got["HOTL.US"]["kind"] == "blank-check"   # frozen, though not shown
    assert {r["seen_date"] for r in rows} == {"2026-11-30"} and {r["run_id"] for r in rows} == {"99"}
    page = book.tabs["IPO_Watch"].values
    assert "Snapshot 2026-11-30 07:25 Riyadh" in page[1][0] and page[3][0].startswith("Since the snapshot of 2026-11-29: 7 new, 1 moved")


def test_i5_the_first_snapshot_and_an_empty_feed(capsys):
    rc, book, query, bq, _ = run(query=Query(missing=True))                             # the table does not exist yet
    assert rc == 0 and len(bq.loads[0][2]) == 12 and {r["change"] for r in bq.loads[0][2]} == {None}
    assert book.tabs["IPO_Watch"].values[3][0] == "First snapshot: nothing is marked new yet"
    rc, book, query, bq, _ = run(feed=[])
    marker = bq.loads[0][2]
    assert rc == 0 and len(marker) == 1 and marker[0]["deal_key"] == iw.MARKER           # an empty day is frozen too
    rc, book, query, bq, _ = run(query=Query(prev=[{"seen_date": "2026-11-29", "deal_key": iw.MARKER, "stage": "FILED"}]))
    assert {r["change"] for r in bq.loads[0][2]} == {"NEW"}                              # after an empty day: all new
    capsys.readouterr()


def test_i5_once_a_day_the_rebuild_the_dry_run_and_the_switch(monkeypatch, capsys):
    done = Book({"IPO_Watch": Sheet([["IPO WATCH"], ["Snapshot 2026-11-30 07:25 Riyadh | ipo_watch 1.0.0"]])})
    rc, book, query, bq, calls = run(query=Query(frozen=12), book=done)
    assert rc == 0 and calls == [] and bq.loads == [] and done.tabs["IPO_Watch"].updates == 0
    assert "already frozen (12 row(s)) and on the page; nothing changes" in capsys.readouterr().out
    first = run()                                                                        # a day's frozen rows ...
    stale = Book({"IPO_Watch": Sheet([["IPO WATCH"], ["Snapshot 2026-11-29 07:25 Riyadh"]])})
    rc, book, query, bq, calls = run(query=Query(frozen=12, day=first[3].loads[0][2]), book=stale)
    assert rc == 0 and calls == [] and bq.loads == []                                    # ... rebuild the page: no feed
    page = stale.tabs["IPO_Watch"].values
    assert page[4][0].startswith("NOTE: rebuilt from today's frozen snapshot") and page[3][0].startswith("Since the previous snapshot")
    flat = " ".join(str(c) for r in page for c in r)
    assert "CHARLI.US" in flat and "SEASONING (session 11 of 30)" in flat and "2027-05-15" in flat
    capsys.readouterr()
    rc, book, query, bq, calls = run(dry=True)
    assert rc == 0 and len(calls) == 1 and bq.loads == [] and "IPO_Watch" not in book.tabs
    assert "dry run:" in capsys.readouterr().out
    monkeypatch.setenv("TFB_IPO_WATCH", "off")
    rc, book, query, bq, calls = run()
    assert rc == 0 and calls == [] and query.sql == [] and "IPO_Watch" not in book.tabs
    assert "TFB_IPO_WATCH is off" in capsys.readouterr().out


def test_i5_failures(monkeypatch, capsys):
    def boom(start, end):
        raise RuntimeError("EODHD calendar failed: HTTPError")

    rc, book, query, bq, _ = run(fetch=boom)
    assert rc == 2 and bq.loads == [] and "IPO_Watch" not in book.tabs                   # the previous page stays
    assert "the IPO calendar was not read (RuntimeError); nothing written" in capsys.readouterr().out
    rc, book, query, bq, _ = run(query=Query(refuse="COUNT"))
    assert rc == 2 and bq.loads == []
    rc, book, query, bq, _ = run(query=Query(refuse="MAX(seen_date)"))
    assert rc == 2 and bq.loads == [] and "IPO_Watch" not in book.tabs
    rc, book, query, bq, _ = run(bq=BQ(fail=True))                                      # not frozen: the page says so
    assert rc == 1 and any(str(r[0]).startswith("NOTE: this snapshot was not frozen") for r in book.tabs["IPO_Watch"].values)
    monkeypatch.setenv("TFB_BQ_PROJECT", "bad project")
    assert run()[0] == 2
    capsys.readouterr()


def test_i5_frozen_rows_round_trip():
    rows = list(assessed(prev={"BRAVO.US": "FILED"}).values())
    base = {"seen_date": "2026-11-30", "captured_at": "2026-11-30T04:25:00Z", "run_id": "99"}
    as_text = [{k: (None if v is None else str(v)) for k, v in iw.frozen_row(d, base).items()} for d in rows]
    back = by(iw.from_frozen(as_text + [{"deal_key": iw.MARKER}]))
    assert set(back) == set(by(rows))
    for key, d in by(rows).items():
        for f in ("symbol", "name", "market", "stage", "stage_detail", "start", "offer_price", "deal_m", "deal_usd_m", "vs_range",
                  "kind", "sessions", "lockup", "reading", "change"):
            assert back[key][f] == d[f], (key, f)
    assert iw.page_rows(list(back.values()), iw.knobs(), "s", "x") == iw.page_rows(rows, iw.knobs(), "s", "x")


# ----------------------------------------------------------------------------- I6
def test_i6_source_workflow_pin_and_lane():
    src = Path(iw.__file__).read_text(encoding="utf-8")
    assert src.isascii() and iw.__version__ == "1.0.0" and "v1.0.0 (2026-11-30)" in src
    names = [f["name"] for f in iw.SCHEMA]
    assert len(names) == len(set(names)) and names[0] == "seen_date" and iw.SPEC[1] == "seen_date"
    assert {"deal_key", "stage", "reading", "change", "lockup_date", "market", "kind", "deal_m", "deal_usd_m"} <= set(names)
    k = iw.knobs()
    assert (k["back"], k["ahead"], k["season"], k["min_deal_m"], k["lockup_days"], k["lockup_guard"], k["rows"]) == (
        200, 45, 30, 100.0, 180, 10, 40)
    root = Path(__file__).resolve().parents[1]
    wf = yaml.safe_load((root / ".github/workflows/ipo_watch.yml").read_text(encoding="utf-8"))
    on = wf[True] if True in wf else wf["on"]
    plan = yaml.safe_load((root / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    assert on["workflow_run"]["workflows"] == [plan["name"]] and on["workflow_run"]["branches"] == ["main"]
    assert "schedule" not in on and set(on["workflow_dispatch"]["inputs"]) == {"dry_run"}
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["watch"]
    assert job["concurrency"] == {"group": "tfb-ipo-watch", "cancel-in-progress": False}
    step = [s for s in job["steps"] if "ipo_watch.py" in str(s.get("run", ""))][0]
    env = step["env"]
    assert env["TFB_IPO_WATCH"] == "${{ vars.TFB_IPO_WATCH || 'on' }}" and env["EODHD_API_KEY"] == "${{ secrets.EODHD_API_KEY }}"
    for name, default in (("BACK_DAYS", "200"), ("AHEAD_DAYS", "45"), ("SEASON_SESSIONS", "30"), ("MIN_DEAL_M", "100"),
                          ("LOCKUP_DAYS", "180"), ("LOCKUP_GUARD", "10"), ("ROWS", "40")):
        assert env["TFB_IPO_" + name] == "${{ vars.TFB_IPO_%s || '%s' }}" % (name, default)
    assert not [key for key in env if key.startswith("TFB_REBOUND_")]
    manifest = (root / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("ipo_watch", "%s", "ipo watch")' % iw.__version__ in manifest
    ci = (root / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_rebound_watch.py \\\n            tests/test_ipo_watch.py \\" in ci
    assert "VERSION 1.1.112 (2026-11-30) -- THE IPO WATCH" in ci or "(1.1.112, 2026-11-30: THE IPO WATCH)" in ci
