"""research_history 1.0.2 - the long price record that rules are tested on.

Every symbol here is invented (ZQ...). No real share appears, and nothing is ranked.

R1   the config: plain fund codes, none twice, two 'from' dates, sane limits
R2   the names list: the type decides, the exchange sets the tier; a delisted name is marked; a code on both lists is one row
R3   the names list: an answer that is too short or too long is refused; a list that is not a list is refused
R4   bars: a real date on or after 'from' and a close above zero; a date given twice keeps its last row
R5   bars: an answer that is not a list cannot be read
R6   the provider: 404 is "no data", a refused request is retried then "failed", the key never comes back
R7   the provider: the delisted list is asked for by its flag; a code is quoted; a 429 waits longer
R8   run(): the list is written first, then bars, then the rows that make them count; appends only
R9   run(): the next run reads only what is left; "no data" is done; a failed name is read again
R10  run(): bars whose fetch never got its row do not count, and the name is read again
R11  run(): chunks - bars then their fetch rows, chunk after chunk
R12  run(): the minutes stop a run; what was read is kept
R13  run(): the provider's day - a smaller step is tried, and "no" reads nothing
R14  run(): requests that keep failing stop the run with an error, after keeping what was read
R15  run(): an answer that cannot be read fails its own name only
R16  run(): without --write a handful is read and nothing is created or loaded
R17  run(): a track alone; --limit
R18  the archive: pages; a count that does not come back is an error, never a zero
R19  the log names no symbol; a stop says where and names no symbol or key
R20  main(): the switch, a missing key, --limit
R21  the pin, the workflow and the append-only source
R22  tier 2: a name moved off the main exchanges is on the list, and read only when read_tiers says so
R23  the budget counts requests, not names: a name that needs three requests uses three
R24  "no data" is an empty answer; rows of which none can be kept are an answer that cannot be read
"""
import datetime as dt
import io
import json
import re
import sys
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import archive_symbol_deep as asd  # noqa: E402
import research_history as rh  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 17, 1, 23, 0, tzinfo=UTC)


def cfg(**capture):
    c, _sha = rh.load_config()
    c = json.loads(json.dumps(c))
    c["funds"]["symbols"] = {"one": ["ZQF1", "ZQF2"]}
    c["stocks"].update(min_listed=0, min_delisted=0)
    c["stocks"]["from"] = "2005-01-01"
    c["stocks"]["read_tiers"] = [1]
    c["capture"].update(capture)
    return c


def entry(code, typ="Common Stock", exch="NYSE", **more):
    e = {"Code": code, "Name": "Zq " + code, "Country": "USA", "Exchange": exch, "Currency": "USD", "Type": typ,
         "Isin": None}
    e.update(more)
    return e


def mk_bars(n=5, first="2020-01-02", close=10.0):
    out, d = [], dt.date.fromisoformat(first)
    while len(out) < n:
        if d.weekday() < 5:
            out.append({"date": d.isoformat(), "open": close, "high": close + 1, "low": close - 1, "close": close,
                        "adjusted_close": close / 2, "volume": 1000})
        d += dt.timedelta(days=1)
    return out


LISTED = [entry("ZQA"), entry("ZQB", exch="NASDAQ"), entry("ZQC", exch="NYSE MKT"), entry("ZQF1", typ="ETF", exch="NYSE ARCA"),
          entry("ZQP", typ="Preferred Stock"), entry("ZQO", exch="PINK"), entry("ZQE", typ="ETF", exch="NYSE ARCA")]
DELISTED = [entry("ZQX"), entry("ZQY", exch="NASDAQ"), entry("ZQA"), entry("ZQZ", exch="OTCQB"), entry("ZQW", typ="FUND")]
STOCKS = ["ZQA", "ZQB", "ZQC", "ZQX", "ZQY"]           # tier 1: listed first, then delisted
TIER2 = ["ZQO", "ZQZ"]                                 # the same type on another venue
ALL = ["ZQF1", "ZQF2"] + STOCKS


class FakeSource:
    def __init__(self, bars=None, listed=LISTED, delisted=DELISTED):
        self.bars_of = {c: mk_bars() for c in ALL}
        self.bars_of.update(bars or {})
        self.lists, self.calls, self.tries_of = {False: listed, True: delisted}, [], {}

    def listing(self, delisted):
        self.calls.append(("list", delisted))
        v = self.lists[delisted]
        return {"status": v, "text": "", "http": 500, "tries": 3} if isinstance(v, str) else \
            {"status": "ok", "text": json.dumps(v), "http": 200, "tries": 1}

    def bars(self, code, start):
        self.calls.append(("bars", code, start))
        v = self.bars_of.get(code, "no_data")
        if v in ("no_data", "failed"):
            return {"status": v, "text": "", "http": 404 if v == "no_data" else 500, "tries": 1 if v == "no_data" else 3}
        return {"status": "ok", "text": v if isinstance(v, str) else json.dumps(v), "http": 200,
                "tries": self.tries_of.get(code, 1)}

    def read(self):
        return [c[1] for c in self.calls if c[0] == "bars"]


class Clock:
    def __init__(self, step=1.0):
        self.t, self.step = 0.0, step

    def __call__(self):
        self.t += self.step
        return self.t


class Store:
    """The four tables, the loader and the reader of the archive."""

    def __init__(self):
        self.tables, self.loads, self.hook, self.queries, self.silent = {}, [], None, [], False

    def table_exists(self, session, project, dataset, table):
        return table in self.tables

    def ensure_table(self, session, project, dataset, table, spec=None):
        assert spec is rh.TABLES[table]
        self.tables.setdefault(table, [])
        return True

    def load(self, session, project, dataset, location, table, day, rows, run_id, schema=None,
             disposition="WRITE_TRUNCATE", **_kw):
        assert disposition == "WRITE_APPEND" and day is None and schema is rh.TABLES[table][0] and rows
        fields = {f["name"]: f for f in schema}
        for r in rows:
            assert set(r) <= set(fields), sorted(set(r) - set(fields))
            assert all(r.get(n) is not None for n, f in fields.items() if f["mode"] == "REQUIRED"), table
        if self.hook:
            self.hook(table)
        self.tables[table].extend(json.loads(json.dumps(rows)))
        self.loads.append(table)
        return len(rows)

    def _unreadable(self):
        out = {}
        for r in self.tables.get(rh.TABLE_FETCHES, []):
            if r["status"] == "unreadable":
                out.setdefault((r["track"], r["symbol"]), []).append(r.get("answer_sha256"))
        return out

    def run_query(self, session, project, location, sql):
        self.queries.append(sql)
        if self.silent:
            return []
        page = re.search(r" LIMIT (\d+) OFFSET (\d+)$", sql)
        cut = (lambda rows: rows[int(page.group(2)):int(page.group(2)) + int(page.group(1))]) if page else (lambda rows: rows)
        syms = [r for r in self.tables.get(rh.TABLE_SYMBOLS, []) if r["track"] == "stock"]
        done = sorted({(r["track"], r["symbol"]) for r in self.tables.get(rh.TABLE_FETCHES, [])
                       if r["status"] in ("ok", "no_data")})
        settled = sorted(k for k, v in self._unreadable().items() if len(v) >= rh.SETTLE_UNREADABLE
                         and len(set(v)) == 1 and None not in v and k not in set(done))
        if "status = 'unreadable'" in sql:                                     # v1.0.2: the settled names
            assert "GROUP BY track, symbol HAVING COUNT(*) >= 2" in sql and rh.TABLE_FETCHES in sql
            if sql.startswith("SELECT COUNT(*) AS n FROM"):
                return [{"n": str(len([k for k in settled]))}]
            return cut([{"track": tr, "symbol": sy} for tr, sy in settled])
        if sql.startswith("SELECT COUNT(*) AS n FROM (SELECT DISTINCT track, symbol"):
            assert "status IN ('ok', 'no_data')" in sql and rh.TABLE_FETCHES in sql
            return [{"n": str(len(done))}]
        if "GROUP BY list_id" in sql:
            ids = sorted({(r["captured_at"], r["list_id"]) for r in syms})
            return [{"list_id": ids[-1][1]}] if ids else []
        if rh.TABLE_SYMBOLS in sql and "list_id = '" in sql:
            lid = re.search(r"list_id = '([^']+)'", sql).group(1)
            tiers = {int(t) for t in re.search(r"tier IN \(([\d, ]+)\)", sql).group(1).split(",")}
            rows = sorted((r for r in syms if r["list_id"] == lid and r["tier"] in tiers),
                          key=lambda r: (r["tier"], r["delisted"], r["symbol"]))
            if sql.startswith("SELECT COUNT(*) AS n FROM"):
                return [{"n": str(len(rows))}]
            assert sql.startswith("SELECT symbol, code, delisted, tier FROM")
            return cut([{"symbol": r["symbol"], "code": r["code"], "delisted": "true" if r["delisted"] else "false",
                         "tier": str(r["tier"])} for r in rows])
        if sql.startswith("SELECT COUNT(*) AS n FROM") and rh.TABLE_SYMBOLS in sql:
            return [{"n": str(len(syms))}]
        if sql.startswith("SELECT DISTINCT track, symbol"):
            return cut([{"track": t, "symbol": s} for t, s in done])
        raise AssertionError(sql)


@pytest.fixture()
def store(monkeypatch):
    st = Store()
    for name in ("table_exists", "ensure_table", "load", "run_query"):
        monkeypatch.setattr(asd, name, getattr(st, name))

    def go(source=None, c=None, **kw):
        st.source = source if source is not None else FakeSource()
        kw.setdefault("clock", Clock())
        return rh.run(None, st.source, cfg=c or cfg(), cfg_sha="ab" * 32, project="p", dataset="d", location="US",
                      now_fn=lambda: NOW, run_id="77", commit="c0ffee", **kw)

    st.go = go
    return st


def fetches(st, status=None):
    return [r for r in st.tables.get(rh.TABLE_FETCHES, []) if status is None or r["status"] == status]


# --------------------------------------------------------------------------- R1
def test_r1_the_config():
    c, digest = rh.load_config()
    assert c["version"] == "1.1.0" and re.fullmatch(r"[0-9a-f]{64}", digest)
    codes = rh.fund_codes(c)
    assert 40 <= len(codes) <= 80 and len(set(codes)) == len(codes)
    assert {"SPY", "XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY", "TLT", "GLD", "BIL"} <= set(codes)
    assert c["funds"]["from"] == "1993-01-01" < c["stocks"]["from"] == "2000-01-01"
    assert rh.day_of(c["funds"]["from"]) and rh.day_of(c["stocks"]["from"])
    assert c["stocks"]["types"] == ["Common Stock"] and "NYSE" in c["stocks"]["exchanges"] and "NASDAQ" in c["stocks"]["exchanges"]
    assert not {"PINK", "OTC", "OTCQB", "OTCQX", "NYSE ARCA", "BATS"} & set(c["stocks"]["exchanges"])
    cap = c["capture"]
    assert cap["attempts"] == 3 and 0 < cap["budget_share"] <= rh.MAX_SHARE and cap["max_minutes"] <= 300
    assert cap["budget_steps"] == sorted(cap["budget_steps"], reverse=True) and cap["look_limit"] <= 50
    assert c["stocks"]["min_listed"] >= 3000 and c["stocks"]["min_delisted"] >= 1000


def test_r1_a_fund_list_with_a_repeat_or_a_strange_code_is_refused():
    for bad in (["ZQF1", "ZQF1"], ["zqf1"], ["ZQ F"], [7], ["ZQF1/../x"]):
        c = cfg()
        c["funds"]["symbols"] = {"one": bad}
        with pytest.raises(ValueError):
            rh.fund_codes(c)


# --------------------------------------------------------------------------- R2
def test_r2_the_type_decides_the_exchange_sets_the_tier_and_a_code_on_both_lists_is_one_row():
    rows, counts = rh.select_names(LISTED, DELISTED, cfg())
    assert [r["code"] for r in rows] == ALL + TIER2                           # funds, tier 1 (listed, delisted), tier 2
    by = {r["code"]: r for r in rows}
    assert [by[c]["track"] for c in ALL] == ["fund", "fund"] + ["stock"] * 5
    assert [by[c]["tier"] for c in ALL + TIER2] == [1] * 7 + [2, 2]
    assert not by["ZQO"]["delisted"] and by["ZQZ"]["delisted"] and by["ZQZ"]["exchange"] == "OTCQB"
    assert [by[c]["delisted"] for c in STOCKS] == [False, False, False, True, True]
    assert by["ZQA"]["in_both"] and not by["ZQB"]["in_both"] and not by["ZQX"]["in_both"]
    assert by["ZQA"]["symbol"] == "ZQA.US" and by["ZQC"]["exchange"] == "NYSE MKT" and by["ZQA"]["sec_type"] == "Common Stock"
    assert by["ZQF1"]["exchange"] == "NYSE ARCA" and by["ZQF2"]["exchange"] is None      # a fund off the list is still read
    assert counts["stock_listed"] == 3 and counts["stock_delisted"] == 2 and counts["in_both"] == 1 and counts["tier2"] == 2
    assert counts["funds"] == 2 and counts["funds_not_listed"] == 1
    assert counts["by_exchange"] == {"NYSE": 1, "NASDAQ": 1, "NYSE MKT": 1, "NYSE (delisted)": 1, "NASDAQ (delisted)": 1}
    assert counts["elsewhere"] == {"PINK": 1, "OTCQB (delisted)": 1}          # tier 2, by label only
    assert not {"ZQP", "ZQE", "ZQW"} & set(by)                                 # another type is never listed


def test_r2_entries_that_cannot_be_read_are_counted_and_skipped():
    listed = LISTED + ["NA", None, {"Name": "no code"}, {"Code": 7}, {"Code": "ZQ BAD"}, {"Code": ""},
                       entry(" ZQD "), entry("ZQd_old"), entry("ZQA", exch="NASDAQ")]
    rows, counts = rh.select_names(listed, DELISTED, cfg())
    by = {r["code"]: r for r in rows}
    assert counts["unreadable"] == 6 and "ZQD" in by and "ZQd_old" in by and by["ZQd_old"]["symbol"] == "ZQd_old.US"
    assert by["ZQA"]["exchange"] == "NYSE"                                     # the first row of a code is the row
    odd = rh.select_names([entry("ZQA", exch="A label that is far too long to print")], [], cfg())[1]
    assert odd["elsewhere"] == {"other": 1}
    assert rh.select_names([entry("ZQA", exch=None)], [], cfg())[1]["elsewhere"] == {"none": 1}


# --------------------------------------------------------------------------- R3
def test_r3_a_list_too_short_or_too_long_or_not_a_list_is_refused():
    assert rh.select_names(LISTED, DELISTED, cfg())[1]["refused"] is None
    c = cfg()
    c["stocks"]["min_listed"] = 4
    assert rh.select_names(LISTED, DELISTED, c)[1]["refused"] == \
        "the listed names answer is too short: 3 chosen, at least 4 expected"
    c = cfg()
    c["stocks"]["min_delisted"] = 3
    assert rh.select_names(LISTED, DELISTED, c)[1]["refused"] == \
        "the delisted names answer is too short: 2 chosen, at least 3 expected"
    c = cfg()
    c["stocks"]["max_names"] = 4
    assert rh.select_names(LISTED, DELISTED, c)[1]["refused"] == "the names list is too long: 5 chosen"
    for bad in ("NA", None, {"error": "x"}, 7):
        with pytest.raises(ValueError):
            rh.select_names(bad, DELISTED, cfg())
        with pytest.raises(ValueError):
            rh.select_names(LISTED, bad, cfg())


def test_r3_a_refused_list_writes_nothing_and_says_what_the_lists_held(store, capsys):
    c = cfg()
    c["stocks"]["min_delisted"] = 3
    assert store.go(c=c, write=True) == 1
    assert store.loads == [] and store.source.read() == [] and store.tables[rh.TABLE_SYMBOLS] == []
    err = capsys.readouterr().err
    assert "the names list is refused, nothing was written: the delisted names answer is too short: 2 chosen" in err
    assert 'tier 1 by exchange: {"NASDAQ": 1, "NASDAQ (delisted)": 1, "NYSE": 1, "NYSE (delisted)": 1, "NYSE MKT": 1}' in err
    assert 'tier 2 by venue (listed, not read unless read_tiers says so): {"OTCQB (delisted)": 1, "PINK": 1}' in err
    assert 'types on the two lists: {"Common Stock": 8, "ETF": 2, "FUND": 1, "Preferred Stock": 1}' in err
    assert store.go(FakeSource(listed="failed"), write=True) == 1               # a list that did not answer
    assert "the names list did not answer (listed: failed, delisted: ok); nothing was read" in capsys.readouterr().err
    assert store.loads == []


# --------------------------------------------------------------------------- R4
def test_r4_a_bar_needs_a_date_and_a_close_above_zero():
    raw = mk_bars(3) + [
        {"date": "2020-01-07", "open": 1, "high": 1, "low": 1, "close": 0, "adjusted_close": 1, "volume": 1},     # no close
        {"date": "2020-01-08", "close": None}, {"date": "2020-02-30", "close": 5}, {"date": "20200109", "close": 5},
        {"date": None, "close": 5}, "NA", None, 7, {"close": 5},
        {"date": "2019-12-31", "close": 5},                                                                       # before 'from'
        {"date": "2020-01-09", "open": 0, "high": -1, "low": "x", "close": "5.5", "adjusted_close": 0, "volume": -3},
        {"date": "2020-01-10", "open": True, "close": 6, "adjusted_close": float("nan"), "volume": None},
    ]
    bars, bad = rh.parse_bars(json.dumps(raw).replace("NaN", "null"), "2020-01-01")
    assert [b["date"] for b in bars] == ["2020-01-02", "2020-01-03", "2020-01-06", "2020-01-09", "2020-01-10"] and bad == 10
    assert bars[0] == {"date": "2020-01-02", "open": 10.0, "high": 11.0, "low": 9.0, "close": 10.0, "adj_close": 5.0,
                       "volume": 1000.0}
    assert bars[3] == {"date": "2020-01-09", "open": None, "high": None, "low": None, "close": 5.5, "adj_close": None,
                       "volume": None}
    assert bars[4]["open"] is None and bars[4]["close"] == 6.0 and bars[4]["volume"] is None
    assert rh.parse_bars("[]", "2020-01-01") == ([], 0)
    assert rh.parse_bars(json.dumps(mk_bars(3)), "2020-01-03")[0][0]["date"] == "2020-01-03"     # 'from' itself is kept


def test_r4_a_date_given_twice_keeps_its_last_row_and_the_bars_come_back_in_order():
    raw = [{"date": "2020-01-06", "close": 3}, {"date": "2020-01-02", "close": 1}, {"date": "2020-01-06", "close": 4},
           {"date": "2020-01-03", "close": 2}]
    bars, bad = rh.parse_bars(json.dumps(raw), "2020-01-01")
    assert [(b["date"], b["close"]) for b in bars] == [("2020-01-02", 1.0), ("2020-01-03", 2.0), ("2020-01-06", 4.0)]
    assert bad == 1


# --------------------------------------------------------------------------- R5
def test_r5_an_answer_that_is_not_a_list_cannot_be_read():
    for text in ('"NA"', "{}", '{"error": "x"}', "7", "null"):
        with pytest.raises(ValueError):
            rh.parse_bars(text, "2020-01-01")
    with pytest.raises(ValueError):
        rh.parse_bars("not json", "2020-01-01")


# --------------------------------------------------------------------------- R6 / R7
class Resp:
    def __init__(self, body):
        self.body = body

    def read(self):
        return self.body.encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def opener_of(plan, seen):
    def opener(req, timeout):
        seen.append((req.full_url, timeout))
        step = plan.pop(0)
        if isinstance(step, int):
            raise urllib.error.HTTPError(req.full_url, step, "refused", {}, io.BytesIO(b""))
        if isinstance(step, Exception):
            raise step
        return Resp(step)
    return opener


def test_r6_404_is_no_data_a_refusal_is_retried_and_the_key_never_comes_back():
    seen, naps = [], []
    src = rh.LiveSource("SECRETKEY", cfg(), opener=opener_of([404], seen), sleep=naps.append)
    a = src.bars("ZQA", "2005-01-01")
    assert (a["status"], a["http"], a["tries"], a["text"]) == ("no_data", 404, 1, "") and naps == []
    src = rh.LiveSource("SECRETKEY", cfg(), opener=opener_of([500, TimeoutError("SECRETKEY"), 503], seen), sleep=naps.append)
    b = src.bars("ZQA", "2005-01-01")
    assert (b["status"], b["http"], b["tries"]) == ("failed", 503, 3) and naps == [1.5, 3.0]
    src = rh.LiveSource("SECRETKEY", cfg(), opener=opener_of([500, "<html>busy</html>", "[]"], seen), sleep=lambda s: None)
    c = src.bars("ZQA", "2005-01-01")
    assert (c["status"], c["http"], c["tries"], c["text"]) == ("ok", 200, 3, "[]")       # a body that is not JSON is retried
    for ans in (a, b, c):
        assert "SECRETKEY" not in json.dumps(ans) and set(ans) == {"status", "text", "http", "tries"}
    assert all("api_token=SECRETKEY" in u for u, _t in seen)


def test_r7_the_delisted_flag_the_quoted_code_and_the_longer_wait():
    seen, naps = [], []
    src = rh.LiveSource("K", cfg(), opener=opener_of(["[]", "[]", "[]", 429, 429, "[]"], seen), sleep=naps.append)
    assert src.listing(False)["status"] == "ok" and src.listing(True)["status"] == "ok"
    assert "/exchange-symbol-list/US?" in seen[0][0] and "delisted" not in seen[0][0] and seen[0][1] == 180
    assert "/exchange-symbol-list/US?" in seen[1][0] and "delisted=1" in seen[1][0]
    assert src.bars("ZQ-B_old", "2005-01-01")["status"] == "ok"
    assert "/eod/ZQ-B_old.US?" in seen[2][0] and "from=2005-01-01" in seen[2][0] and "period=d" in seen[2][0] and "fmt=json" in seen[2][0]
    assert src.bars("ZQA", "2005-01-01")["tries"] == 3 and naps == [20.0, 40.0]          # told to slow down: wait longer
    assert seen[0][0].startswith(asd.EODHD_API + "/")


# --------------------------------------------------------------------------- R8
def test_r8_the_list_then_bars_then_the_rows_that_make_them_count(store, capsys):
    assert store.go(write=True) == 0
    assert store.loads == [rh.TABLE_SYMBOLS, rh.TABLE_FUND_BARS, rh.TABLE_STOCK_BARS, rh.TABLE_FETCHES]
    assert store.source.calls[:2] == [("list", False), ("list", True)]
    assert store.source.read() == ALL                                          # funds first, listed, then delisted
    assert [c[2] for c in store.source.calls if c[0] == "bars"] == ["1993-01-01"] * 2 + ["2005-01-01"] * 5
    syms = store.tables[rh.TABLE_SYMBOLS]
    assert [s["code"] for s in syms] == ALL + TIER2 and len({s["list_id"] for s in syms}) == 1
    assert [s["tier"] for s in syms] == [1] * 7 + [2, 2]                       # tier 2 is on the list and was not read
    assert rh._LIST_ID.fullmatch(syms[0]["list_id"]) and syms[0]["captured_at"] == "2026-12-17T01:23:00Z"
    assert all(s["script_version"] == rh.__version__ and s["run_id"] == "77" for s in syms)
    log = fetches(store)
    assert [f["symbol"] for f in log] == [c + ".US" for c in ALL] and all(f["status"] == "ok" and f["bars"] == 5 for f in log)
    assert [f["track"] for f in log] == ["fund"] * 2 + ["stock"] * 5 and [f["delisted"] for f in log][-2:] == [True, True]
    assert log[0]["first_date"] == "2020-01-02" and log[0]["last_date"] == "2020-01-08" and log[0]["from_date"] == "1993-01-01"
    assert log[0]["list_id"] is None and log[2]["list_id"] == syms[0]["list_id"] and log[2]["from_date"] == "2005-01-01"
    assert log[0]["answer_sha256"] == rh.sha(json.dumps(mk_bars()).encode()) and log[0]["answer_bytes"] == len(json.dumps(mk_bars()))
    assert log[0]["config_sha256"] == "ab" * 32 and log[0]["code_commit"] == "c0ffee" and log[0]["run_id"] == "77"
    assert len({f["fetch_id"] for f in log}) == 7 and all(re.fullmatch(r"[0-9a-f]{12}", f["fetch_id"]) for f in log)
    for table, track in ((rh.TABLE_FUND_BARS, "fund"), (rh.TABLE_STOCK_BARS, "stock")):
        ids = {f["symbol"]: f["fetch_id"] for f in log if f["track"] == track}
        bars = store.tables[table]
        assert len(bars) == 5 * len(ids) and all(b["fetch_id"] == ids[b["symbol"]] for b in bars)
    assert store.tables[rh.TABLE_STOCK_BARS][0] == {"date": "2020-01-02", "open": 10.0, "high": 11.0, "low": 9.0,
                                                    "close": 10.0, "adj_close": 5.0, "volume": 1000.0,
                                                    "symbol": "ZQA.US", "fetch_id": log[2]["fetch_id"]}
    err = capsys.readouterr().err
    assert "read 7 names in 7 requests: 7 ok, 0 no data, 0 failed, 0 unreadable; 35 bars (0 rows dropped)" in err
    assert "35 bars loaded; 0 names left" in err and "tier 1: 3 listed and 2 delisted stocks; tier 2: 2; 1 codes on both lists" in err


# --------------------------------------------------------------------------- R9
def test_r9_the_next_run_reads_only_what_is_left(store, capsys):
    first = FakeSource({"ZQB": "failed", "ZQX": "no_data", "ZQF2": []})
    assert store.go(first, write=True) == 0
    assert [(f["symbol"], f["status"]) for f in fetches(store)] == [
        ("ZQF1.US", "ok"), ("ZQF2.US", "no_data"), ("ZQA.US", "ok"), ("ZQB.US", "failed"), ("ZQC.US", "ok"),
        ("ZQX.US", "no_data"), ("ZQY.US", "ok")]
    assert "6 names done" not in capsys.readouterr().err
    n_syms, n_loads = len(store.tables[rh.TABLE_SYMBOLS]), len(store.loads)
    second = FakeSource()
    assert store.go(second, write=True) == 0
    assert second.calls == [("bars", "ZQB", "2005-01-01")]                     # no second list, only the failed name
    assert len(store.tables[rh.TABLE_SYMBOLS]) == n_syms
    assert store.loads[n_loads:] == [rh.TABLE_STOCK_BARS, rh.TABLE_FETCHES]
    assert "names list " in capsys.readouterr().err
    third = FakeSource()
    assert store.go(third, write=True) == 0 and third.calls == []
    assert "nothing left to read: 7 names done" in capsys.readouterr().err
    assert len(fetches(store)) == 8 and len(fetches(store, "ok")) == 5 and len(fetches(store, "no_data")) == 2


# --------------------------------------------------------------------------- R10
def test_r10_bars_whose_fetch_never_got_its_row_do_not_count(store):
    def die(table):
        if table == rh.TABLE_FETCHES:
            raise RuntimeError("load research_fetches: HTTP 503")
    store.hook = die
    with pytest.raises(RuntimeError):
        store.go(write=True)
    orphans = {b["fetch_id"] for b in store.tables[rh.TABLE_STOCK_BARS]}
    assert len(orphans) == 5 and fetches(store) == []
    store.hook = None
    again = FakeSource()
    assert store.go(again, write=True) == 0 and again.read() == ALL            # every name is read again
    counted = {f["fetch_id"] for f in fetches(store, "ok")}
    assert not counted & orphans and len(counted) == 7
    kept = [b for b in store.tables[rh.TABLE_STOCK_BARS] if b["fetch_id"] in counted]
    assert len(kept) == 25 and len(store.tables[rh.TABLE_STOCK_BARS]) == 50


# --------------------------------------------------------------------------- R11
def test_r11_chunk_after_chunk_bars_then_their_fetch_rows(store):
    assert store.go(c=cfg(chunk_rows=10), write=True) == 0
    assert store.loads == [rh.TABLE_SYMBOLS,
                           rh.TABLE_FUND_BARS, rh.TABLE_FETCHES,               # ZQF1, ZQF2: 10 rows
                           rh.TABLE_STOCK_BARS, rh.TABLE_FETCHES,              # ZQA, ZQB
                           rh.TABLE_STOCK_BARS, rh.TABLE_FETCHES,              # ZQC, ZQX
                           rh.TABLE_STOCK_BARS, rh.TABLE_FETCHES]              # ZQY
    assert len(fetches(store)) == 7 and len(store.tables[rh.TABLE_STOCK_BARS]) == 25


# --------------------------------------------------------------------------- R12
def test_r12_the_minutes_stop_a_run_and_what_was_read_is_kept(store, capsys, monkeypatch):
    assert store.go(c=cfg(max_minutes=3), clock=Clock(step=60.0), write=True) == 0
    assert store.source.read() == ["ZQF1", "ZQF2"]                             # 1 and 2 minutes in; the third check stops
    assert len(fetches(store, "ok")) == 2 and len(store.tables[rh.TABLE_FUND_BARS]) == 10
    err = capsys.readouterr().err
    assert "stopped at 3 minutes; the next run carries on" in err and "5 names left" in err
    monkeypatch.setenv("TFB_RESEARCH_MAX_MINUTES", "2")
    assert store.go(c=cfg(max_minutes=3), clock=Clock(step=60.0), write=True) == 0
    assert store.source.read() == ["ZQA"]                                      # the Variable overrides the file


# --------------------------------------------------------------------------- R13
def test_r13_the_providers_day(store, capsys, monkeypatch):
    asked = []

    def budget(planned, share, today):
        asked.append((planned, share, today))
        return planned <= 4, f"EODHD 1 + {planned} planned"

    assert store.go(c=cfg(budget_steps=[8000, 4, 2]), write=True, budget=budget) == 0
    assert asked == [(7, 0.6, "2026-12-17"), (4, 0.6, "2026-12-17")] and store.source.read() == ALL[:4]
    assert "provider budget: EODHD 1 + 4 planned" in capsys.readouterr().err
    asked.clear()
    no = FakeSource()
    assert store.go(no, c=cfg(budget_steps=[2, 1]), write=True, budget=lambda *a: (asked.append(a[0]) or False, "full")) == 0
    assert asked == [3, 2, 1] and no.read() == [] and "provider budget: nothing read today (full)" in capsys.readouterr().err
    monkeypatch.setenv("TFB_RESEARCH_EODHD_SHARE", "0.95")
    asked.clear()
    store.go(c=cfg(), write=True, budget=lambda p, s, t: (asked.append(s) or True, "ok"))
    assert asked == [rh.MAX_SHARE]                                             # a Variable cannot lift the share past the cap
    monkeypatch.setenv("TFB_RESEARCH_EODHD_SHARE", "junk")
    assert rh._share(cfg()) == 0.0


# --------------------------------------------------------------------------- R14
def test_r14_requests_that_keep_failing_stop_the_run_with_an_error(store, capsys):
    bad = FakeSource({c: "failed" for c in ALL[1:]})
    assert store.go(bad, c=cfg(stop_after_failed=3, stop_failed_share=0.5), write=True) == 1
    assert bad.read() == ALL[:4]                                               # 3 of 4 failed: more than half
    assert [(f["symbol"], f["status"]) for f in fetches(store)] == [("ZQF1.US", "ok")] + [(c + ".US", "failed") for c in ALL[1:4]]
    assert len(store.tables[rh.TABLE_FUND_BARS]) == 5
    assert "stopped: too many requests failed" in capsys.readouterr().err
    few = FakeSource({"ZQC": "failed", "ZQX": "failed", "ZQY": "failed"})
    assert store.go(few, c=cfg(stop_after_failed=3, stop_failed_share=0.5), write=True) == 0
    assert len(few.read()) == 6                                                # never more than half when checked
    early = FakeSource({"ZQC": "failed", "ZQX": "failed", "ZQY": "failed"})
    assert store.go(early, c=cfg(stop_after_failed=2, stop_failed_share=0.5), write=True) == 1
    assert early.read() == ["ZQC", "ZQX"]                                      # 2 of 2: the third is not asked for


# --------------------------------------------------------------------------- R15
def test_r15_an_answer_that_cannot_be_read_fails_its_own_name_only(store, capsys):
    odd = FakeSource({"ZQA": '"NA"', "ZQB": '{"error": "x"}'})
    assert store.go(odd, write=True) == 0
    st = {f["symbol"]: f for f in fetches(store)}
    assert st["ZQA.US"]["status"] == st["ZQB.US"]["status"] == "unreadable" and st["ZQA.US"]["bars"] == 0
    assert st["ZQA.US"]["answer_sha256"] == rh.sha(b'"NA"') and st["ZQC.US"]["status"] == "ok"
    assert "5 ok, 0 no data, 0 failed, 2 unreadable" in capsys.readouterr().err
    again = FakeSource()
    assert store.go(again, write=True) == 0 and again.read() == ["ZQA", "ZQB"]  # not done: read again


# --------------------------------------------------------------------------- R16
def test_r16_without_write_a_handful_is_read_and_nothing_is_loaded(store, capsys):
    assert store.go(c=cfg(look_limit=3)) == 0
    assert store.tables == {} and store.loads == [] and store.queries == []
    assert store.source.read() == ALL[:3]
    err = capsys.readouterr().err
    assert "nothing loaded (no --write)" in err and "7 names left" in err
    assert store.go(c=cfg(look_limit=3), limit=5) == 0 and len(store.source.read()) == 5


# --------------------------------------------------------------------------- R17
def test_r17_a_track_alone_and_a_limit(store):
    assert store.go(write=True, track="funds") == 0 and store.source.read() == ["ZQF1", "ZQF2"]
    assert store.go(write=True, track="stocks", limit=2) == 0 and store.source.read() == ["ZQA", "ZQB"]
    assert store.go(write=True, track="funds") == 0 and store.source.read() == []
    assert store.go(write=True) == 0 and store.source.read() == ["ZQC", "ZQX", "ZQY"]


# --------------------------------------------------------------------------- R18
def test_r18_pages_and_a_count_that_does_not_come_back(store, monkeypatch):
    monkeypatch.setattr(rh, "PAGE", 2)
    assert store.go(write=True) == 0
    store.queries.clear()
    nxt = FakeSource()
    assert store.go(nxt, write=True) == 0 and nxt.calls == []
    offsets = [int(q.rsplit(" ", 1)[1]) for q in store.queries if " OFFSET " in q]
    assert offsets == [0, 2, 4, 0, 2, 4, 6]                                     # 5 stocks, then 7 finished names
    assert all(q.endswith(f" LIMIT 2 OFFSET {o}") for q, o in zip([q for q in store.queries if " OFFSET " in q], offsets))
    store.silent = True                                                        # a query that did not finish
    quiet = FakeSource()
    with pytest.raises(RuntimeError, match="did not answer a count"):
        store.go(quiet, write=True)
    assert quiet.calls == []                                                   # never read as "nothing is done"
    for bad in ("p.d", "p`x", ""):
        with pytest.raises(ValueError):
            rh.done_symbols(None, bad, "d", "US")


def test_r18_a_stored_list_with_a_strange_id_or_a_changing_size_is_refused(store, monkeypatch):
    assert store.go(write=True) == 0
    real = store.run_query
    monkeypatch.setattr(asd, "run_query", lambda s, p, l, sql: [{"list_id": "x' OR '1'='1"}]
                        if "GROUP BY list_id" in sql else real(s, p, l, sql))
    with pytest.raises(RuntimeError, match="an id this script did not write"):
        store.go(write=True)
    monkeypatch.setattr(asd, "run_query", lambda s, p, l, sql: [{"n": "6"}]
                        if sql.startswith("SELECT COUNT(*) AS n FROM") and "tier IN (1)" in sql else real(s, p, l, sql))
    with pytest.raises(RuntimeError, match="read 5 rows where 6 were counted"):
        store.go(write=True)
    monkeypatch.setattr(asd, "run_query", lambda s, p, l, sql: [] if "GROUP BY list_id" in sql else real(s, p, l, sql))
    with pytest.raises(RuntimeError, match="did not answer for the stored names list"):
        store.go(write=True)


# --------------------------------------------------------------------------- R19
def test_r19_the_log_names_no_symbol(store, capsys):
    store.go(FakeSource({"ZQB": "failed", "ZQX": "no_data", "ZQC": '"NA"'}), write=True)
    store.go(write=True)
    store.go(c=cfg(max_minutes=1), clock=Clock(step=60.0), write=True, track="stocks")
    err = capsys.readouterr().err
    assert err.count("[research_history v1.0.2]") >= 8
    for code in ALL + TIER2 + ["ZQP", "ZQE", "ZQW"]:
        assert code not in err


def test_r19_a_stop_says_where_and_names_no_symbol_or_key(monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_HISTORY", "on")
    monkeypatch.setenv("EODHD_API_KEY", "SECRETKEY")

    def boom(*a, **k):
        raise RuntimeError("could not load ZQA.US with SECRETKEY at https://x/eod/ZQB_old.US")
    monkeypatch.setattr(rh, "run", boom)
    assert rh.main(["--write"], session=object(), source=FakeSource()) == 1
    err = capsys.readouterr().err
    assert "stopped: RuntimeError: could not load <symbol> with *** at https://x/eod/<symbol>" in err
    assert "ZQA" not in err and "ZQB" not in err and "SECRETKEY" not in err and "at test_research_history.py:" in err


# --------------------------------------------------------------------------- R20
def test_r20_the_switch_a_missing_key_and_the_limit(monkeypatch, capsys):
    monkeypatch.delenv("EODHD_API_KEY", raising=False)
    for off in ("off", "0", "false", "no", "OFF"):
        monkeypatch.setenv("TFB_RESEARCH_HISTORY", off)
        assert rh.main(["--write"]) == 0
    assert capsys.readouterr().err.count("TFB_RESEARCH_HISTORY is off: nothing was read") == 5
    monkeypatch.setenv("TFB_RESEARCH_HISTORY", "on")
    assert rh.main(["--write"]) == 2 and "EODHD_API_KEY is missing" in capsys.readouterr().err
    assert rh.main(["--limit", "-1"]) == 2
    monkeypatch.delenv("TFB_RESEARCH_HISTORY", raising=False)
    assert rh.enabled()                                                        # armed unless the Variable says off
    seen = {}
    monkeypatch.setattr(rh, "run", lambda session, source, **kw: seen.update(kw, source=source) or 0)
    src = FakeSource()
    assert rh.main(["--write", "--limit", "9", "--track", "funds"], session=object(), source=src) == 0
    assert (seen["write"], seen["limit"], seen["track"], seen["budget"], seen["source"]) == (True, 9, "funds", None, src)
    assert seen["project"] == "project-2e3530e6-2311-4aa3-b36" and seen["dataset"] == "tfb_archive"
    assert seen["cfg_sha"] == rh.load_config()[1]


# --------------------------------------------------------------------------- R21
def test_r21_pin_workflow_and_append_only_source():
    assert rh.__version__ == "1.0.2"
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_history", "1.0.2",' in pins
    src = (ROOT / "scripts" / "research_history.py").read_text(encoding="utf-8")
    for word in ("WRITE_TRUNCATE", "DELETE FROM", "DROP TABLE", "TRUNCATE TABLE", "CREATE OR REPLACE", "MERGE INTO",
                 "UPDATE `"):
        assert word not in src
    assert src.count('disposition="WRITE_APPEND"') == 1 and src.count("asd.load(") == 1
    for word in ("rank", "percentile", "return_", "momentum", "sharpe", "drawdown"):   # data only
        assert word not in src.lower().replace("ranks a name", "").replace("ranked", "")
    wf = (ROOT / ".github" / "workflows" / "research_history.yml").read_text(encoding="utf-8")
    crons = re.findall(r'cron: "([^"]+)"', wf)
    assert crons == ["23 1,7,13,19 17-31 12 *"]
    # a cron line has no year, so these dates come round every December: the first step closes the schedule
    # outside 2026, and every later step runs only while it is open
    import yaml
    steps = yaml.safe_load(wf)["jobs"]["collect"]["steps"]
    assert steps[0]["id"] == "window" and "if" not in steps[0]
    assert '"${EVENT_NAME}" == "schedule" && "$(date -u +%Y)" != "2026"' in steps[0]["run"]
    assert 'echo "open=false" >> "$GITHUB_OUTPUT"' in steps[0]["run"] and 'echo "open=true" >> "$GITHUB_OUTPUT"' in steps[0]["run"]
    assert len(steps) == 5 and all(s["if"] == "steps.window.outputs.open == 'true'" for s in steps[1:])
    assert "scripts/research_history.py" in steps[-1]["run"]
    assert "scripts/research_history.py" in wf and "ARGS=(--track all --write)" in wf
    assert "contents: read" in wf and "actions: write" not in wf and "contents: write" not in wf
    assert "cancel-in-progress: false" in wf and "TFB_RESEARCH_HISTORY: ${{ vars.TFB_RESEARCH_HISTORY || 'on' }}" in wf
    minutes = int(re.search(r"timeout-minutes: (\d+)", wf).group(1))
    assert rh.load_config()[0]["capture"]["max_minutes"] + 30 <= minutes <= 360  # the script stops before the runner does
    for schema, part, cluster, _desc in rh.TABLES.values():
        names = [f["name"] for f in schema]
        assert len(names) == len(set(names)) and set(cluster) <= set(names) and part is None
    assert rh.TABLES[rh.TABLE_STOCK_BARS][0] is rh.TABLES[rh.TABLE_FUND_BARS][0]
    # the loader refuses a table whose columns differ, so the columns are pinned: change them only with new tables
    cols = {t: [f["name"] + ":" + f["type"] + ":" + f["mode"] for f in spec[0]] for t, spec in rh.TABLES.items()}
    digest = rh.sha(json.dumps(cols, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    assert digest == "95862e657a17377c96bf3a12500816ab9c128aebbdbac02da220e4b9297dcbda"
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_research_history.py" in ci


# --------------------------------------------------------------------------- R22
def test_r22_tier_2_is_listed_and_read_only_when_the_config_says_so(store, capsys):
    assert store.go(write=True) == 0 and store.source.read() == ALL            # tier 1 only
    c = cfg()
    c["stocks"]["read_tiers"] = [2, 1]
    nxt = FakeSource({"ZQO": mk_bars(2), "ZQZ": mk_bars(3)})
    assert store.go(nxt, c=c, write=True) == 0
    assert nxt.calls == [("bars", "ZQO", "2005-01-01"), ("bars", "ZQZ", "2005-01-01")]   # no new list; the rest is done
    assert len(store.tables[rh.TABLE_SYMBOLS]) == 9
    assert [(f["symbol"], f["delisted"], f["bars"]) for f in fetches(store)[-2:]] == [("ZQO.US", False, 2), ("ZQZ.US", True, 3)]
    assert "7 stocks of tier 1 and 2 (stored)" in capsys.readouterr().err
    only2 = cfg()
    only2["stocks"]["read_tiers"] = [2]
    assert rh.read_tiers(only2) == [2] and rh.read_tiers(c) == [1, 2] and rh.read_tiers(cfg()) == [1]
    for bad in ([0], [3], [1, 9], ["x"]):
        b = cfg()
        b["stocks"]["read_tiers"] = bad
        with pytest.raises(ValueError):
            rh.read_tiers(b)
    assert rh.load_config()[0]["stocks"]["read_tiers"] == [1, 2]                # the registry needs both tiers


def test_r22_without_write_tier_2_is_still_not_read(store):
    assert store.go(c=cfg(look_limit=50)) == 0 and store.source.read() == ALL


# --------------------------------------------------------------------------- R23
def test_r23_the_budget_counts_requests_not_names(store, capsys):
    """Codex P2 on #1257: a name can take three requests; the day's allowance is in requests."""
    slow = FakeSource()
    slow.tries_of = {"ZQF1": 3, "ZQF2": 2}                                      # answered on the third and second try
    assert store.go(slow, c=cfg(budget_steps=[4]), write=True, budget=lambda p, s, t: (p <= 4, f"{p} planned")) == 0
    assert slow.read() == ["ZQF1", "ZQF2"]                                     # 3 + 2 requests: the 4 allowed are used
    err = capsys.readouterr().err
    assert "read 2 names in 5 requests: 2 ok" in err
    assert "stopped at the 4 requests the provider's day allowed; the next run carries on" in err and "5 names left" in err
    bad = FakeSource({c: "failed" for c in STOCKS})                             # each failed name used three requests
    assert store.go(bad, c=cfg(budget_steps=[4]), write=True, budget=lambda p, s, t: (p <= 4, f"{p} planned")) == 0
    assert bad.read() == ["ZQA", "ZQB"] and "read 2 names in 6 requests" in capsys.readouterr().err
    free = FakeSource()
    assert store.go(free, write=True) == 0 and free.read() == STOCKS            # no budget to keep: nothing stops it


# --------------------------------------------------------------------------- R24
def test_r24_no_data_is_an_empty_answer(store, capsys):
    """Codex P2 on #1257: an answer whose rows are all unusable must not mark the name as done."""
    junk = [{"date": "2020-01-02", "close": 0}, {"date": "x", "close": 5}, {"date": "2020-01-03", "close": "n/a"}]
    odd = FakeSource({"ZQA": junk, "ZQB": [], "ZQC": mk_bars(2) + junk})
    assert store.go(odd, write=True) == 0
    st = {f["symbol"]: f for f in fetches(store)}
    assert (st["ZQA.US"]["status"], st["ZQA.US"]["bars"], st["ZQA.US"]["bad_rows"]) == ("unreadable", 0, 3)
    assert (st["ZQB.US"]["status"], st["ZQB.US"]["bars"], st["ZQB.US"]["bad_rows"]) == ("no_data", 0, 0)
    assert (st["ZQC.US"]["status"], st["ZQC.US"]["bars"], st["ZQC.US"]["bad_rows"]) == ("ok", 2, 3)
    assert "5 ok, 1 no data, 0 failed, 1 unreadable" in capsys.readouterr().err
    again = FakeSource()
    assert store.go(again, write=True) == 0 and again.read() == ["ZQA"]         # read again; the empty one is done


def test_r24_answers_with_no_usable_row_count_towards_the_failure_stop(store, capsys):
    junk = [{"date": "2020-01-02", "close": 0}]
    allbad = FakeSource({c: junk for c in ALL})
    assert store.go(allbad, c=cfg(stop_after_failed=2, stop_failed_share=0.5), write=True) == 1
    assert allbad.read() == ALL[:2] and [f["status"] for f in fetches(store)] == ["unreadable", "unreadable"]
    assert "stopped: too many requests failed" in capsys.readouterr().err


def test_r25_the_volume_is_described_as_the_provider_gives_it():
    vol = [f for f in rh.SCHEMA_BARS if f["name"] == "volume"][0]
    assert vol == {"name": "volume", "type": "FLOAT", "mode": "NULLABLE",
                   "description": "Provider-reported volume; split-adjustment basis verified separately."}
    assert [f["description"] for f in rh.SCHEMA_BARS if f["name"] == "close"] == ["as traded"]


# --------------------------------------------------------------------------- R22 (1.0.2)
def test_r22_the_same_unusable_answer_twice_settles_a_name(store, capsys):
    odd = lambda: FakeSource({"ZQA": '"NA"', "ZQB": '{"error": "x"}'})   # noqa: E731
    assert store.go(odd(), write=True) == 0                                    # once each: read again
    second = odd()
    assert store.go(second, write=True) == 0 and second.read() == ["ZQA", "ZQB"]
    capsys.readouterr()
    third = odd()
    assert store.go(third, write=True) == 0 and third.read() == []             # twice, the same bytes: settled
    err = capsys.readouterr().err
    assert "2 names settled as unreadable (the same unusable answer at least 2 times): not read again" in err
    assert "nothing left to read" in err and "ZQA" not in err and "ZQB" not in err
    assert rh.settled_unreadable(None, "p", "d", "US") == {("stock", "ZQA.US"), ("stock", "ZQB.US")}


def test_r22_an_answer_that_changes_is_read_again(store):
    assert store.go(FakeSource({"ZQA": '"NA"'}), write=True) == 0
    assert store.go(FakeSource({"ZQA": '"N/A"'}), write=True) == 0           # unreadable twice, different bytes
    again = FakeSource({"ZQA": '"NA"'})
    assert store.go(again, write=True) == 0 and again.read() == ["ZQA"]       # not settled: read again
