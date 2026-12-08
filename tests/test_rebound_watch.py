"""tests/test_rebound_watch.py - scripts/rebound_watch.py 1.0.0 (the fallen US names analysts still like; observe only).

Invented names only (AAA.US ... ZZZ.US): no holding of the account appears here.

What is tested:
  R1  the screen: each step of the funnel, the order by upside, a repeated row read once
  R2  the earnings check: checked and unchecked, a report inside the window, the workbook's calendar as the fallback
  R3  the list: the sector limit, the list's length, arm E's top names (one share at least), the paper order's numbers
  R4  the page read: one header read, one batch read of the named columns, another layout reads nothing
  R5  a whole run with fakes: the freeze (once a day), the page, the public log (counts only), the weekend, the
      switches and the failures
  R6  the source, the version, the workflow, the pin and the CI lane
"""
from __future__ import annotations

import datetime as dt
import re
from pathlib import Path

import pytest
import yaml

from scripts import rebound_watch as rw
from tests.test_news_board import Book, Sheet

NOW = dt.datetime(2026, 11, 30, 4, 20, tzinfo=dt.timezone.utc)          # Monday 07:20 Riyadh, before the US open
SYNC = "2026-11-30T03:26:10.764865+00:00"
HEAD = ["Symbol", "Name", "Asset Class", "Exchange", "Currency", "Country", "Sector", "Current Price", "52W High",
        "Market Cap", "Upside/Downside %", "Target Price", "Recommendation", "Block Reason", "Last Updated (UTC)",
        "Warnings"]


def row(sym, price=70.0, high=100.0, mcap=5e9, up=0.40, sector="Industrials", exch="NYSE/NASDAQ", ccy="USD",
        asset="Equity", block="Engine recommends REDUCE", synced=SYNC, reco="REDUCE"):
    return {"Symbol": sym, "Name": sym.split(".")[0] + " Inc.", "Asset Class": asset, "Exchange": exch,
            "Currency": ccy, "Sector": sector, "Current Price": price, "52W High": high, "Market Cap": mcap,
            "Upside/Downside %": up, "Target Price": round(price * (1 + up), 4) if isinstance(up, float) else "",
            "Recommendation": reco, "Block Reason": block, "Last Updated (UTC)": synced}


ROWS = [
    row("AAA.US", up=0.60, sector="Technology"),
    row("BBB.US", up=0.55, sector="Technology"),
    row("CCC.US", up=0.50, sector="Technology"),                      # a third Technology name: the sector limit
    row("DDD.US", up=0.45, sector="Energy"),
    row("EEE.US", price=79.0, up=0.30, sector="Healthcare"),
    row("XEU.PA", exch="Euronext Paris", ccy="EUR"),                  # not a US equity
    row("FND.US", asset="ETF"),                                       # not an equity
    row("IDU.US", block="Identity unverified - re-fetch required"),   # the price is not sound
    row("STL.US", synced="2026-11-27T03:00:00+00:00"),                # synced more than 36 hours ago
    row("SML.US", mcap=1.5e9),                                        # under 2 B USD
    row("HGH.US", price=85.0),                                        # only 15 % under the high
    row("KNF.US", price=40.0),                                        # 60 % under the high: a falling knife
    row("NUP.US", up=""),                                             # no analyst target
    row("LOW.US", up=0.20),                                           # upside under 25 %
    row("AAA.US", up=0.99),                                           # a repeated row: read once
]


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in list(__import__("os").environ):
        if k.startswith("TFB_REBOUND_"):
            monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "proj-1")
    monkeypatch.setenv("GITHUB_RUN_ID", "99")
    monkeypatch.setattr(rw, "_SLEEP", lambda s: None)


# ----------------------------------------------------------------------------- R1
def test_r1_the_screen_and_its_funnel():
    cands, funnel = rw.screen(ROWS, rw.knobs(), NOW)
    assert [c["symbol"] for c in cands] == ["AAA.US", "BBB.US", "CCC.US", "DDD.US", "EEE.US"]
    assert funnel == [("rows read", 15), ("US equities", 12), ("price data sound", 10), ("market cap >= 2 B USD", 9),
                      ("20-50 % under the 52-week high", 7), ("analyst upside >= 25 %", 5)]
    a = cands[0]
    assert a["fall_pct"] == -30.0 and a["upside_pct"] == 60.0 and a["mcap_b"] == 5.0 and a["engine"] == "REDUCE"
    assert a["target"] == pytest.approx(112.0) and a["sector"] == "Technology"
    # the edges are inside: exactly 20 % and exactly 50 % under the high, exactly 25 % upside
    edge = [row("E20.US", price=80.0, up=0.25), row("E50.US", price=50.0, up=0.25)]
    assert [c["symbol"] for c in rw.screen(edge, rw.knobs(), NOW)[0]] == ["E20.US", "E50.US"]


# ----------------------------------------------------------------------------- R2
def test_r2_the_earnings_check():
    day = NOW.date()
    cands, _ = rw.screen(ROWS, rw.knobs(), NOW)
    asked = []

    def fetch(syms):
        asked.append(list(syms))
        return {"AAA.US": "2026-12-03", "BBB.US": "2027-02-10"}            # 2 of 5 answered: checked
    status, answered = rw.earnings(cands, day, fetch, {"CCC.US": {"earn_days": 2.0}})
    assert asked == [["AAA.US", "BBB.US", "CCC.US", "DDD.US", "EEE.US"]] and (status, answered) == ("checked", 2)
    by = {c["symbol"]: c for c in cands}
    assert by["AAA.US"]["earn_days"] == 3 and by["AAA.US"]["earn_date"] == "2026-12-03"
    assert by["CCC.US"]["earn_days"] == 2 and by["CCC.US"]["earn_date"] == "2026-12-02"    # the workbook's calendar
    assert by["DDD.US"]["earn_days"] is None and by["DDD.US"]["earn_date"] == ""
    assert {c["earn_status"] for c in cands} == {"checked"}
    # under a quarter answered, or the calendar failing: unchecked
    cands, _ = rw.screen(ROWS, rw.knobs(), NOW)
    assert rw.earnings(cands, day, lambda s: {"AAA.US": "2027-01-30"}, {})[0] == "unchecked"

    def boom(syms):
        raise OSError("network")
    cands, _ = rw.screen(ROWS, rw.knobs(), NOW)
    assert rw.earnings(cands, day, boom, {"AAA.US": {"earn_days": 1.0}}) == ("unchecked", 0)
    assert cands[0]["earn_days"] == 1


def test_r2b_a_name_that_reported_lately_is_answered():
    """1.1.0 [EARN-LAST]: the calendar lists a report only once it is announced, so a name that reported last week
    has no next date. Its last report, 60 days old or less, says the next one is weeks away."""
    day = NOW.date()
    asked = []

    def last(syms):
        asked.append(list(syms))
        return {"bbb.us": (day - dt.timedelta(days=6)).isoformat(),          # 6 days ago: clear
                "CCC.US": (day - dt.timedelta(days=61)).isoformat(),         # 61 days ago: the next may be near
                "DDD.US": (day + dt.timedelta(days=3)).isoformat(),          # a date ahead is not a last report
                "EEE.US": "not a date"}
    cands, _ = rw.screen(ROWS, rw.knobs(), NOW)
    status, answered = rw.earnings(cands, day, lambda s: {"AAA.US": "2027-02-10"}, {}, last, 60)
    assert asked == [["BBB.US", "CCC.US", "DDD.US", "EEE.US"]]               # only the names with no next date
    assert (status, answered) == ("checked", 2)                              # AAA (next) and BBB (last): 2 of 5
    by = {c["symbol"]: c for c in cands}
    assert by["BBB.US"]["earn_date"] == "reported %s" % (day - dt.timedelta(days=6)).isoformat()
    assert by["BBB.US"]["earn_days"] is None                                 # never left out for it
    assert by["AAA.US"]["earn_date"] == "2027-02-10" and by["CCC.US"]["earn_date"] == "" and by["DDD.US"]["earn_date"] == ""
    left = rw.build_list(cands, rw.knobs())
    assert by["BBB.US"]["list_rank"] and not any(w.startswith("earnings") for w in left)   # on the list, not left out
    # 0 days, or no reader, is 1.0.0; a reader that fails changes nothing else
    for args in ((last, 0), (None, 60)):
        cands, _ = rw.screen(ROWS, rw.knobs(), NOW)
        assert rw.earnings(cands, day, lambda s: {"AAA.US": "2027-02-10"}, {}, *args) == ("unchecked", 1)
        assert all(not c["earn_date"].startswith("reported") for c in cands)

    def boom(syms):
        raise OSError("network")
    cands, _ = rw.screen(ROWS, rw.knobs(), NOW)
    assert rw.earnings(cands, day, lambda s: {"AAA.US": "2027-02-10"}, {}, boom, 60) == ("unchecked", 1)
    assert rw.knobs()["earn_clear_d"] == 60


# ----------------------------------------------------------------------------- R3
def test_r3_the_list_and_arm_e():
    k = dict(rw.knobs(), list_n=3)
    cands, _ = rw.screen(ROWS + [row("PRC.US", price=2500.0, high=3500.0, up=0.58, sector="Utilities")], k, NOW)
    rw.earnings(cands, NOW.date(), lambda s: {"AAA.US": "2026-12-04"}, {})     # AAA reports in 4 days
    left = rw.build_list(cands, k)
    by = {c["symbol"]: c for c in cands}
    assert by["AAA.US"]["left_out"] == "earnings in 4 day(s)" and by["AAA.US"]["list_rank"] is None
    assert [c["symbol"] for c in sorted([c for c in cands if c["list_rank"]], key=lambda c: c["list_rank"])] == \
        ["PRC.US", "BBB.US", "CCC.US"]
    assert by["DDD.US"]["left_out"] == "past the list's 3 names" and by["EEE.US"]["left_out"].startswith("past")
    assert left == {"earnings": 1, "past the list's 3 names": 2}
    # one share of PRC costs more than the ticket: listed, but arm E takes the next names
    assert by["PRC.US"]["qty"] == 0 and not by["PRC.US"]["arm_e"]
    assert by["BBB.US"]["arm_e"] and by["CCC.US"]["arm_e"]
    b = by["BBB.US"]
    assert b["qty"] == int(8000 // (70.0 * 3.75)) == 30 and b["zone_high"] == 70.7 and b["stop"] == 64.4
    assert [c["upside_rank"] for c in cands] == list(range(1, len(cands) + 1))
    # the sector limit: two a sector
    cands, _ = rw.screen(ROWS, rw.knobs(), NOW)
    rw.earnings(cands, NOW.date(), lambda s: {}, {})
    rw.build_list(cands, rw.knobs())
    by = {c["symbol"]: c for c in cands}
    assert by["CCC.US"]["left_out"] == "sector limit (2 a sector)"
    assert [c["symbol"] for c in cands if c["arm_e"]] == ["AAA.US", "BBB.US", "DDD.US"]


# ----------------------------------------------------------------------------- R4
class GridSheet(Sheet):
    """A worksheet with a header row and batch_get over whole columns ("C3:C")."""

    def __init__(self, rows):
        super().__init__(rows)
        self.batches, self.options = [], []

    def get(self, rng):
        self.ranges.append(rng)
        return [list(r) for r in self.values[:8]]

    def batch_get(self, ranges, value_render_option=None, date_time_render_option=None):
        self.batches.append(list(ranges))
        self.options.append((value_render_option, date_time_render_option))
        out = []
        for rng in ranges:
            m = re.match(r"^([A-Z]+)(\d+):([A-Z]+)$", rng)
            col = 0
            for ch in m.group(1):
                col = col * 26 + ord(ch) - 64
            vals = [[r[col - 1]] if col - 1 < len(r) and r[col - 1] != "" else [] for r in self.values[int(m.group(2)) - 1:]]
            while vals and not vals[-1]:
                vals.pop()
            out.append(vals)
        return out


def grid(rows, title=True):
    head = [["Global_Markets - title row"]] if title else []
    return head + [HEAD] + [[r.get(h, "") for h in HEAD] for r in rows]


def test_r4_the_page_read():
    ws = GridSheet(grid(ROWS))
    got = rw.read_page(Book({"Global_Markets": ws}))
    assert ws.ranges == ["A1:EZ8"] and len(ws.batches) == 1 and len(ws.batches[0]) == len(rw.COLUMNS)
    assert ws.batches[0][0] == "A3:A"                                       # the data starts under the header row
    assert ws.options == [("UNFORMATTED_VALUE", "FORMATTED_STRING")]       # Codex P1 on #1120: the stored numbers
    assert len(got) == len(ROWS) and got[0]["Symbol"] == "AAA.US" and got[0]["Market Cap"] == 5e9
    assert "Warnings" not in got[0] and got[5]["Exchange"] == "Euronext Paris"
    assert rw.read_page(Book({"Global_Markets": GridSheet([["Symbol", "Other"]])})) == []
    # a formatted percent still reads as the fraction the screen expects
    assert rw.frac("60.00%") == pytest.approx(0.6) and rw.frac(0.6) == 0.6 and rw.frac("") is None
    assert [c["symbol"] for c in rw.screen([row("PCT.US", up="40.00%")], rw.knobs(), NOW)[0]] == ["PCT.US"]


# ----------------------------------------------------------------------------- R5
CAL = [["Symbol", "Next Earnings Date", "Days To Earnings", "Next Ex-Div Date", "Days To ExDiv"],
       ["DDD.US", "2026-12-02", 3, "", ""]]


class Query:
    def __init__(self, frozen=0, missing=False, refuse=False, day=None):
        self.sql, self.frozen, self.missing, self.refuse, self.day = [], frozen, missing, refuse, day or []

    def __call__(self, session, project, location, sql):
        self.sql.append(sql)
        assert ".rebound_watch_log`" in sql
        if self.refuse:
            raise RuntimeError("BigQuery refused the query (HTTP 403): no")
        if self.missing:
            raise RuntimeError("BigQuery refused the query (HTTP 404): Not found: Table rebound_watch_log")
        if sql.startswith("SELECT * "):
            # BigQuery answers every value as text, booleans as 'true' / 'false'
            return [{k: (None if v is None else str(v).lower() if isinstance(v, bool) else str(v))
                     for k, v in r.items()} for r in self.day]
        return [{"n": str(self.frozen)}]


class BQ:
    def __init__(self, fail=False):
        self.ensured, self.loads, self.fail = [], [], fail

    def ensure(self, session, project, dataset, table, spec=None):
        assert spec is rw.SPEC and table == "rebound_watch_log"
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


def run(query=None, bq=None, dry=False, now=NOW, rows=ROWS, fetch=None, tabs=None, book=None):
    query, bq = query or Query(), bq or BQ()
    book = book or Book(tabs if tabs is not None else {"Global_Markets": GridSheet(grid(rows)),
                                                       "Calendar_Events": Sheet(CAL)})
    rc = rw.run_once(dry, book=book, session=object(), now=now, query=query, ensure=bq.ensure, load=bq.load,
                     fetch_earnings=fetch or (lambda syms: {"EEE.US": "2027-02-01", "AAA.US": "2027-01-28"}))
    return rc, book, query, bq


def test_r5_a_whole_run_freezes_and_writes(capsys):
    rc, book, query, bq = run()
    assert rc == 0
    out = capsys.readouterr().out
    for word in ("AAA", "BBB", "CCC", "DDD", "EEE"):                          # the public log: counts only
        assert word not in out, word
    assert "funnel: rows read 15 | US equities 12 | price data sound 10" in out
    assert "earnings check checked (2 of 5 answered); listed 3 name(s) in 2 sector(s); arm E buys 3" in out
    assert query.sql == ["SELECT COUNT(*) AS n FROM `proj-1.tfb_archive.rebound_watch_log` WHERE plan_date = "
                         "DATE '2026-11-30'"]
    table, day, rows = bq.loads[0]
    assert table == "rebound_watch_log" and day == "2026-11-30" and len(rows) == 5
    assert {r["funnel"] for r in rows} == {rw.funnel_text(rw.screen(ROWS, rw.knobs(), NOW)[1])}
    assert {r["earn_status"] for r in rows} == {"checked"} and {r["earn_answered"] for r in rows} == {2}
    by = {r["symbol"]: r for r in rows}
    assert by["AAA.US"]["arm_e"] is True and by["AAA.US"]["list_rank"] == 1 and by["AAA.US"]["left_out"] is None
    assert by["DDD.US"]["left_out"] == "earnings in 2 day(s)" and by["DDD.US"]["arm_e"] is False   # Calendar_Events
    assert by["CCC.US"]["left_out"] == "sector limit (2 a sector)" and by["EEE.US"]["arm_e"] is True
    assert {r["cut_at"] for r in rows} == {"2026-11-30 07:20"} and {r["run_id"] for r in rows} == {"99"}
    assert {r["captured_at"] for r in rows} == {"2026-11-30T04:20:00Z"} and {r["ccy"] for r in rows} == {"USD"}
    page = book.tabs["Rebound_Watch"].values
    assert page[0][0].startswith("REBOUND WATCH - US names 20-50 % under their 52-week high")
    assert "Cut 2026-11-30 07:20 Riyadh (for the US session of 2026-11-30) | rebound_watch %s | Arm E of" \
        % rw.__version__ in page[1][0]
    assert "on the list 3" in page[2][0] and page[3][0].startswith("Earnings check: checked")
    head = [r[0] for r in page].index("List")
    listed = page[head + 1:head + 4]
    assert [r[1] for r in listed] == ["AAA.US", "BBB.US", "EEE.US"] and page[head + 4][0] == ""
    a = listed[0]
    assert a[0] == 1 and a[6] == "-30.0" and a[8] == "60.0" and a[10] == "REDUCE" and a[12] == "paper buy"
    assert a[13] == 30 and a[14] == "70.70" and a[15] == "64.40"
    assert any("Left out for earnings within 7 day(s)" in str(r[0]) and "DDD.US (2026-12-02)" in str(r[0])
               for r in page)
    assert all(len(r) == rw.WIDTH for r in page)
    assert any("From 7 Dec 2026 the Daily Plan reads it" in str(r[0]) for r in page)      # 1.0.1
    assert "the Daily Plan may take one of the first names at half the usual size" in page[1][0]


def test_r5_once_a_day_the_weekend_and_the_switches(monkeypatch, capsys):
    rc, book, query, bq = run(query=Query(missing=True))                  # no table yet: the first freeze
    assert rc == 0 and len(bq.loads) == 1
    frozen = bq.loads[0][2]
    first = [list(r) for r in book.tabs["Rebound_Watch"].values]
    # a later run the same day: frozen and on the page - nothing is read or changed
    rc, book2, query, bq = run(query=Query(frozen=5, day=frozen), book=book)
    assert rc == 0 and bq.loads == [] and book.tabs["Rebound_Watch"].values == first
    assert not any(q.startswith("SELECT * ") for q in query.sql)
    assert book.tabs["Global_Markets"].batches == [book.tabs["Global_Markets"].batches[0]]   # the source read once
    # Codex P2 on #1120: frozen but the page never written - rebuilt from the frozen rows, nothing redrawn
    rc, book3, query, bq = run(query=Query(frozen=5, day=frozen), rows=[])
    assert rc == 0 and bq.loads == [] and book3.tabs["Global_Markets"].batches == []
    again = book3.tabs["Rebound_Watch"].values
    note = [r for r in again if str(r[0]).startswith("Note: rebuilt from the list frozen at 2026-11-30 07:20")]
    filled = [r for r in first if any(r)]                                  # the sheet pads with blank rows
    assert len(note) == 1 and [r for r in again if r not in note and any(r)] == filled
    sat = dt.datetime(2026, 12, 5, 4, 20, tzinfo=dt.timezone.utc)
    rc, book, query, bq = run(now=sat)
    assert rc == 0 and query.sql == [] and "Rebound_Watch" not in book.tabs
    late = dt.datetime(2026, 11, 30, 15, 0, tzinfo=dt.timezone.utc)       # after the 14:30 UTC open
    rc, book, query, bq = run(now=late)
    assert rc == 0 and "after that day's US open" in book.tabs["Rebound_Watch"].values[1][0]
    monkeypatch.setenv("TFB_REBOUND_WATCH", "off")
    rc, book, query, bq = run()
    assert rc == 0 and query.sql == [] and "Rebound_Watch" not in book.tabs
    monkeypatch.delenv("TFB_REBOUND_WATCH")
    rc, book, query, bq = run(dry=True, query=Query(frozen=5))           # a dry run computes even when frozen
    assert rc == 0 and bq.loads == [] and "Rebound_Watch" not in book.tabs
    out = capsys.readouterr().out
    assert "dry run: 5 candidate(s)" in out and "AAA" not in out


def test_r5_failures(capsys):
    rc, book, query, bq = run(bq=BQ(fail=True))                          # the freeze fails: the page says so
    assert rc == 1 and any("was not frozen in BigQuery" in str(r[0]) for r in book.tabs["Rebound_Watch"].values)
    rc, book, query, bq = run(query=Query(refuse=True))                  # the count refused: nothing at all
    assert rc == 2 and "Rebound_Watch" not in book.tabs and bq.loads == []
    rc, book, query, bq = run(tabs={"Calendar_Events": Sheet(CAL)})       # no source page
    assert rc == 2 and "Rebound_Watch" not in book.tabs
    rc, book, query, bq = run(tabs={"Global_Markets": GridSheet([["Other"]]), "Calendar_Events": Sheet(CAL)})
    assert rc == 2 and "Rebound_Watch" not in book.tabs
    rc, book, query, bq = run(rows=[row("SML.US", mcap=1e9)])            # nothing passes: the page says so
    assert rc == 0 and any("No name passed every check today." == r[0] for r in book.tabs["Rebound_Watch"].values)
    marker = bq.loads[0][2]                                               # Codex P2 on #1120: the empty day is cut too
    assert len(marker) == 1 and marker[0]["symbol"] == rw.MARKER and marker[0]["arm_e"] is False
    assert rw.from_frozen([{k: str(v) for k, v in marker[0].items()}])[0] == []          # no candidate comes back
    capsys.readouterr()


# ----------------------------------------------------------------------------- R6
def test_r6_source_workflow_pin_and_lane():
    src = Path(rw.__file__).read_text(encoding="utf-8")
    assert src.isascii() and rw.__version__.startswith("1.") and "v1.0.0 (2026-11-29)" in src and "v1.1.0 (2026-12-07)" in src
    names = [f["name"] for f in rw.SCHEMA]
    assert len(names) == len(set(names)) and names[0] == "plan_date" and rw.SPEC[1] == "plan_date"
    assert {"arm_e", "qty", "zone_high", "stop", "list_rank", "cut_at", "symbol", "ccy"} <= set(names)
    root = Path(__file__).resolve().parents[1]
    wf = yaml.safe_load((root / ".github/workflows/rebound_watch.yml").read_text(encoding="utf-8"))
    on = wf[True] if True in wf else wf["on"]
    plan = yaml.safe_load((root / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    assert on["workflow_run"]["workflows"] == [plan["name"]] and on["workflow_run"]["branches"] == ["main"]
    assert "schedule" not in on and set(on["workflow_dispatch"]["inputs"]) == {"dry_run"}
    assert wf["permissions"] == {"contents": "read"}
    job = wf["jobs"]["watch"]
    assert job["concurrency"] == {"group": "tfb-rebound-watch", "cancel-in-progress": False}
    env = [s for s in job["steps"] if s.get("name", "").startswith("\U0001F501")][0]["env"]
    assert env["TFB_REBOUND_WATCH"] == "${{ vars.TFB_REBOUND_WATCH || 'on' }}"
    assert env["EODHD_API_KEY"] == "${{ secrets.EODHD_API_KEY }}" and env["TFB_CALENDAR_ENABLED"] == "1"
    for name, default in (("MIN_MCAP_B", "2"), ("FALL_MIN", "20"), ("FALL_MAX", "50"), ("MIN_UPSIDE", "25"),
                          ("EARN_DAYS", "7"), ("EARN_CLEAR_D", "60"), ("PER_SECTOR", "2"), ("LIST", "20"), ("BUY", "3"),
                          ("TICKET_SAR", "8000"), ("STOP_PCT", "8"), ("MAX_AGE_H", "36")):
        assert env["TFB_REBOUND_" + name] == "${{ vars.TFB_REBOUND_%s || '%s' }}" % (name, default)
    manifest = (root / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("rebound_watch", "%s", "rebound watch")' % rw.__version__ in manifest
    ci = (root / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_paper_book.py \\\n            tests/test_rebound_watch.py \\" in ci
    assert "VERSION 1.1.111 (2026-11-29) -- THE REBOUND WATCH" in ci or \
        "(1.1.111, 2026-11-29: THE REBOUND WATCH)" in ci
