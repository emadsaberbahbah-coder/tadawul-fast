"""exit_plan 1.11.0 [SJ-SECTOR]: a US share's fall is also read against its sector fund (TFB_EXIT_SJ_SECTOR observe).

The 1.7.0 stop judgment reads a fall against the S&P 500 fund only, so a regional bank that fell with the regional banks
while SPY held read ON ITS OWN. Now the note adds the share's industry or sector fund over the same sessions and one
[observe] sentence; the cause, the verdict, the ledger's Judgment code and every action are those of 1.10.0.
Invented symbols only (KD1.US ...); no network (the Yahoo opener and the closes are scripted).
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import exit_plan as ep  # noqa: E402
from tests import test_exit_plan as base  # noqa: E402
from tests.test_exit_plan_offers import K, fall, res, series  # noqa: E402

NOW, days, mk, Sheet, Book = base.NOW, base.days, base.mk, base.Sheet, base.Book
SPY = "its market (S&P 500 fund (SPY))"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith("TFB_EXIT_") or name == "TFB_CORPORATE_OFFERS_FILE":
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")           # 1.16.0: this suite's bars end weeks before its clock; the rule has its own suite
    monkeypatch.setenv("TFB_EXIT_LOG_DETAIL", "on")
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)


# ----------------------------------------------------------------------------- S1 the fund
def test_s1_the_fund_industry_first_then_sector():
    f = ep.sector_fund
    assert f("KD1.US", "Financial Services", "Banks - Regional") == ("KRE", "Banks - Regional")
    assert f("KD1.US", "Financial Services", "Banks\u2014Regional") == ("KRE", "Banks\u2014Regional")   # Yahoo's em dash
    assert f("KD1.US", "Financial Services", " banks \u2013  REGIONAL ") == ("KRE", "banks \u2013  REGIONAL")   # trimmed
    assert f("kd1.us", "Financial Services", "Asset Management") == ("XLF", "Financial Services")   # no industry fund
    assert f("KD1.US", "Healthcare", "Biotechnology") == ("XBI", "Biotechnology")
    assert f("KD1.US", "Energy", "Oil &  Gas   E&P") == ("XOP", "Oil &  Gas   E&P")              # inner spaces folded
    assert f("KD1.US", "Healthcare", "Drug Manufacturers - Specialty & Generic") == ("XPH", "Drug Manufacturers - Specialty & Generic")
    assert f("KD1.US", "Real Estate", "REIT - Mortgage") == ("REM", "REIT - Mortgage")
    assert f("KD1.US", "Real Estate", "REIT - Specialty") == ("XLRE", "Real Estate")
    assert f("KD1.US", "Energy", "Oil & Gas Midstream") == ("XLE", "Energy")
    assert f("KD1.US", "Industrials", "Marine Shipping") == ("XLI", "Industrials")
    assert f("KD1.US", "Communication Services", "Electronic Gaming & Multimedia") == ("XLC", "Communication Services")
    assert f("KD1.US", "Consumer Cyclical", "") == ("XLY", "Consumer Cyclical")
    assert f("KD1.US", "Consumer Defensive", None) == ("XLP", "Consumer Defensive")
    assert f("KD1.US", "", "") is None and f("KD1.US", "Other", "Shell Companies") is None
    assert f("1010.SR", "Financial Services", "Banks - Regional") is None                 # no Saudi fund
    assert f("KD1", "Financial Services", "Banks - Regional") is None
    assert f("KRE.US", "Financial Services", "Banks - Regional") == ("XLF", "Financial Services")   # not itself
    assert f("XLF.US", "Financial Services", "") is None
    assert len(set(ep.SJ_SECTOR_FUNDS.values())) == 11


# ----------------------------------------------------------------------------- S2 the reading
def test_s2_the_reading_beside_the_market():
    k = K()
    bars = mk(fall(10.0))
    flat = series(0.5)                                                   # SPY -0.5%: the 1.10.0 reading is ON ITS OWN
    plain = ep.stop_judgment(bars, flat, res(), k, SPY)
    j = ep.stop_judgment(bars, flat, res(), k, SPY, sector=("KRE", "Banks - Regional", series(6.0)))
    for key in ("cause", "verdict", "stock_pct", "market_pct", "code", "show"):
        assert j[key] == plain[key], key
    assert j["code"] == "alone:stands:-10.0:-0.5"
    assert (j["sector_fund"], j["sector_cause"], j["sector_verdict"]) == ("KRE", "with_market", "wait")
    assert j["sector_pct"] == pytest.approx(-6.0)
    assert j["text"] == (
        "stop judgment (a note under test): over 15 sessions the stock -10.0% and its market (S&P 500 fund (SPY)) "
        "-0.5%: it fell ON ITS OWN while its market held - the rule under test keeps the stop. [observe] against "
        "its sector fund (KRE, Banks - Regional, -6.0%) it fell WITH ITS SECTOR (4.0 points worse than it) - read "
        "against the sector, the rule under test would wait. Nothing changes: the stop of record and the stop at the "
        "broker stand")
    assert plain["text"] == j["text"].replace(
        " [observe] against its sector fund (KRE, Banks - Regional, -6.0%) it fell WITH ITS SECTOR (4.0 points worse "
        "than it) - read against the sector, the rule under test would wait.", "")
    worse = ep.stop_judgment(mk(fall(14.0)), flat, res(), k, SPY, sector=("KRE", "Banks - Regional", series(6.0)))
    assert worse["sector_verdict"] == "stands" and "(8.0 points worse than it) - read against the sector, the rule " \
        "under test keeps the stop" in worse["text"]
    better = ep.stop_judgment(mk(fall(8.5)), flat, res(), k, SPY, sector=("XLF", "Financial Services", series(11.5)))
    assert better["sector_verdict"] == "wait" and "(3.0 points better than it)" in better["text"]
    alone = ep.stop_judgment(bars, flat, res(), k, SPY, sector=("XLF", "Financial Services", series(0.5)))
    assert alone["sector_cause"] == "alone" and "it fell ON ITS OWN while its sector held" in alone["text"]
    mixed = ep.stop_judgment(bars, flat, res(), k, SPY, sector=("XLF", "Financial Services", series(3.0)))
    assert mixed["sector_cause"] == "mixed" and mixed["sector_verdict"] == "stands" and "partly with its sector" in mixed["text"]
    hard = ep.stop_judgment(bars, flat, res(pl_pct=-15.0), k, SPY, sector=("KRE", "Banks - Regional", series(6.0)))
    assert hard["verdict"] == "hard_limit" and hard["sector_verdict"] == "hard_limit"
    assert "the loss from the entry is past the hard limit whatever the sector did" in hard["text"]
    # the edges are inclusive, as the market's are (exact binary fractions: -25% and -12.5%)
    edge = [(d, 100.0) for d in days(40)]
    deep = mk(fall(40.0))
    at25 = ep.stop_judgment(deep, flat, res(), K(sj_market=25.0), SPY, sector=("XLF", "x", edge[:-1] + [(edge[-1][0], 75.0)]))
    at12 = ep.stop_judgment(deep, flat, res(), K(sj_market=25.0, sj_alone=12.5), SPY, sector=("XLF", "x", edge[:-1] + [(edge[-1][0], 87.5)]))
    assert (at25["sector_pct"], at25["sector_cause"], at12["sector_pct"], at12["sector_cause"]) == (-25.0, "with_market", -12.5, "alone")
    # the limits are the market's knobs
    assert ep.stop_judgment(bars, flat, res(), K(sj_market=7.0), SPY, sector=("KRE", "x", series(6.0)))["sector_cause"] == "mixed"
    assert ep.stop_judgment(bars, flat, res(), K(sj_margin=3.0), SPY, sector=("KRE", "x", series(6.0)))["sector_verdict"] == "stands"


def test_s3_nothing_added_without_a_fall_or_a_close():
    k = K()
    bars = mk(fall(10.0))
    calm = ep.stop_judgment(mk(fall(4.0)), series(6.0), res(stop_gap_pct=1.0), k, SPY, sector=("KRE", "x", series(9.0)))
    assert calm["cause"] == "no_fall" and "sector_fund" not in calm and "sector" not in calm["text"]
    plain = ep.stop_judgment(bars, series(0.5), res(), k, SPY)
    stale = [(d, c) for d, c in series(6.0) if d <= bars[-6][0]]
    late = [(d, c) for d, c in series(6.0) if d > bars[-10][0]]
    for closes in ([], None, stale, late, [(d, 0.0) for d, _ in series(6.0)]):
        got = ep.stop_judgment(bars, series(0.5), res(), k, SPY, sector=("KRE", "x", closes))
        assert got == plain, closes
    assert ep.stop_judgment(bars, [], res(), k, SPY, sector=("KRE", "x", series(6.0))) is None   # no market: none


# ----------------------------------------------------------------------------- S4 the run
def book(sector_cols=True):
    lots = [["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"],
            ["KD1.US", "Bank One", "USD", "Active", days(30)[29].isoformat(), "100", "10"],
            ["KD2.US", "Bank Two", "USD", "Active", days(30)[29].isoformat(), "100", "10"],
            ["KD3.US", "Steady Co", "USD", "Active", days(30)[29].isoformat(), "100", "10"]]
    head = ["Symbol", "Name", "Asset Class", "Current Price", "Forecast Price (1M)", "Forecast Reliability Score"]
    rows = [["KD1.US", "Bank One", "Equity", 90, "", ""], ["KD2.US", "Bank Two", "Equity", 90, "", ""],
            ["KD3.US", "Steady Co", "Equity", 99, "", ""]]
    extra = [["Financial Services", "Banks - Regional"], ["Financial Services", "Banks\u2014Regional"], ["Technology", "Software - Application"]]
    port = [head + (["Sector", "Industry"] if sector_cols else [])] + [r + (e if sector_cols else []) for r, e in zip(rows, extra)]
    return Book({"_Portfolio_CostBasis": Sheet(lots), "My_Portfolio": Sheet(port), "_Daily_Plan": Sheet(base.PLAN)})


CALM = {"us": {"label": "calm", "day": dt.date(2026, 11, 10), "text": "the US market calm as of 2026-11-10"}}
FALL9 = [100.0] * 30 + [100.0 * (1 - 0.09 * (i + 1) / 15) for i in range(15)]
FLAT = [100.0] * 45


def closes(path):
    return [(d, c) for d, c in zip(days(45), path)]


def _ledger_row(b, sym):
    return [r for r in ep.parse_ledger(b.tabs["_Exit_Plan"].values) if r["Symbol"] == sym][-1]


def _page(b):
    return "\n".join(" | ".join(str(c) for c in r) for r in b.tabs["Exit_Plan"].values)


@pytest.fixture
def series_set(monkeypatch):
    monkeypatch.setitem(base.SERIES, "KD1", FALL9)
    monkeypatch.setitem(base.SERIES, "KD2", FALL9)
    monkeypatch.setitem(base.SERIES, "KD3", FALL9)


def test_s4_run_adds_the_sector_and_changes_nothing_else(monkeypatch, series_set):
    mkt = {"us": closes(FLAT), "fund:KRE": closes([100.0] * 30 + [100.0 * (1 - 0.07 * (i + 1) / 15) for i in range(15)]),
           "fund:IGV": closes(FLAT)}
    b = book()
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener, market=CALM, market_closes=mkt) == 0
    text = _page(b)
    assert ("[observe] against its sector fund (KRE, Banks - Regional, -7.0%) it fell WITH ITS SECTOR (2.0 points "
            "worse than it) - read against the sector, the rule under test would wait") in text
    assert "[observe] against its sector fund (KRE, Banks\u2014Regional, -7.0%)" in text          # the label as written
    assert "[observe] against its sector fund (IGV, Software - Application, +0.0%) it fell ON ITS OWN while its sector held" in text
    assert "A US share's fall is also read against its sector fund, a reading beside the market's." in text
    on = {s: _ledger_row(b, s) for s in ("KD1.US", "KD2.US", "KD3.US")}
    assert on["KD1.US"]["Judgment"] == "alone:stands:-9.0:+0.0"
    monkeypatch.setenv("TFB_EXIT_SJ_SECTOR", "off")
    b2 = book()
    assert ep.run(False, False, book=b2, now=NOW, opener=base.opener, market=CALM, market_closes=mkt) == 0
    t2 = _page(b2)
    assert "sector" not in t2.lower()
    for s, r in on.items():
        r2 = _ledger_row(b2, s)
        for col in ("Action", "Stop", "Target", "Entry", "Last", "TP1 Reached", "Market", "Judgment"):
            assert r2[col] == r[col], (s, col)
    # the same page, line for line, but the sector sentence and the rule line
    strip = [ln.split(" [observe] against its sector fund")[0] for ln in text.split("\n")]
    assert len(strip) == len(t2.split("\n"))


def test_s5_no_columns_no_fall_or_no_closes_add_nothing(monkeypatch, series_set):
    mkt = {"us": closes(FLAT), "fund:KRE": closes(FLAT)}
    b = book(sector_cols=False)                                       # a page without Sector / Industry
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener, market=CALM, market_closes=mkt) == 0
    assert "[observe] against its sector fund" not in _page(b)
    assert ep.read_info([[["Symbol", "Sector"], ["KD1.US", "Energy"]]])["KD1.US"]["industry"] == ""
    b2 = book()
    monkeypatch.setattr(ep, "read_fund_closes", lambda *a: (_ for _ in ()).throw(AssertionError("a fund read")))
    assert ep.run(False, False, book=b2, now=NOW, opener=base.opener, market=CALM, market_closes={"us": closes(FLAT)}) == 0
    assert "[observe] against its sector fund" not in _page(b2)       # the caller gave no fund closes: none read
    monkeypatch.setitem(base.SERIES, "KD1", FLAT)
    monkeypatch.setitem(base.SERIES, "KD2", FLAT)
    monkeypatch.setitem(base.SERIES, "KD3", FLAT)
    b3 = book()
    assert ep.run(False, False, book=b3, now=NOW, opener=base.opener, market=CALM, market_closes=mkt) == 0
    assert "against its sector fund (" not in _page(b3)               # no fall: no sector reading


def test_s6_the_live_run_reads_each_fund_once_and_only_for_a_fall(monkeypatch, capsys, series_set):
    calls = []
    monkeypatch.setattr(ep, "read_market", lambda now, opener: CALM)
    monkeypatch.setattr(ep, "read_market_closes", lambda mid, now, opener: calls.append(mid) or closes(FLAT))
    monkeypatch.setattr(ep, "read_fund_closes", lambda fund, now, opener: calls.append(fund) or closes(FALL9))
    b = book()
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener) == 0
    assert calls == ["us", "KRE", "IGV"]                              # KD1 and KD2 share KRE: read once
    assert "[observe] against its sector fund (KRE, Banks - Regional, -9.0%) it fell WITH ITS SECTOR" in _page(b)
    monkeypatch.setitem(base.SERIES, "KD3", FLAT)                     # a holding that did not fall: its fund unread
    calls.clear()
    assert ep.run(False, False, book=book(), now=NOW, opener=base.opener) == 0
    assert calls == ["us", "KRE"]
    monkeypatch.setenv("TFB_EXIT_SJ_SECTOR", "off")
    calls.clear()
    assert ep.run(False, False, book=book(), now=NOW, opener=base.opener) == 0
    assert calls == ["us"]
    monkeypatch.setenv("TFB_EXIT_STOP_JUDGMENT", "off")
    calls.clear()
    assert ep.run(False, False, book=book(), now=NOW, opener=base.opener) == 0
    assert calls == []


def test_s7_a_fund_not_read_adds_nothing_and_the_log_names_none(monkeypatch, capsys, series_set):
    from core import market_condition as mc

    def series_of(ysym, now_ts, opener, sleep, notes=None):
        if ysym == "SPY":
            return closes(FLAT)
        raise OSError("network")
    monkeypatch.setattr(mc, "series", series_of)
    monkeypatch.setattr(ep, "read_market", lambda now, opener: CALM)
    monkeypatch.setenv("TFB_EXIT_LOG_DETAIL", "off")
    capsys.readouterr()
    b = book()
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener) == 0
    out = capsys.readouterr().out
    assert "a sector fund's closes not read (OSError): no sector reading for it this run" in out
    for word in ("KRE", "IGV", "KD1", "KD2", "KD3", "Bank", "Regional"):
        assert word not in out, word
    assert "[observe] against its sector fund" not in _page(b)
    assert _ledger_row(b, "KD1.US")["Judgment"] == "alone:stands:-9.0:+0.0"


# ----------------------------------------------------------------------------- S8 knobs, info, workflow, pins
def test_s8_knobs_info_workflow_pins(monkeypatch):
    assert ep.__version__ in ("1.11.0", "1.12.0", "1.13.0", "1.13.1", "1.13.2", "1.14.0", "1.14.1", "1.14.2", "1.15.0", "1.16.0", "1.17.0") and "1.11.0 (6 Dec 2026): A US SHARE'S FALL" in (ep.__doc__ or "")
    assert ep.knobs()["sj_sector"] == "observe"
    for word, want in (("off", "off"), ("0", "off"), ("No", "off"), ("observe", "observe"), ("on", "observe"), ("x", "observe")):
        monkeypatch.setenv("TFB_EXIT_SJ_SECTOR", word)
        assert ep.knobs()["sj_sector"] == want, word
    assert ep.INFO_COLS[-2:] == ("Sector", "Industry")
    info = ep.read_info([[["Symbol", "Name", "Sector", "Industry"], ["KD1.US", "Bank One", "Financial Services", "Banks - Regional"]]])
    assert (info["KD1.US"]["sector"], info["KD1.US"]["industry"]) == ("Financial Services", "Banks - Regional")
    assert ep.stop_judgment_rule(K(sj_sector="off")).endswith("changes no action.")
    raw = (ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.11.0 (2026-12-06)" in raw or "# (1.11.0, 2026-12-06)" in raw
    step = [s for s in yaml.safe_load(raw)["jobs"]["exit_plan"]["steps"] if "exit_plan.py" in str(s.get("run", ""))][0]
    assert step["env"]["TFB_EXIT_SJ_SECTOR"] == "${{ vars.TFB_EXIT_SJ_SECTOR || 'observe' }}"
    assert '("exit_plan", "%s", "exit plan")' % ep.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_exit_plan_v1110_sj_sector.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
