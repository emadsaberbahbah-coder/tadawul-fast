"""tests/test_universe_maintenance_v120.py -- scripts/universe_maintenance.py v1.2.0 + its workflow 1.2.0.

Owner, 8 Dec 2026: add the other markets traded in dollars; the system adds the best missing names and
removes poor ones on its own. Offline, in-memory fakes only (the v1.0.0 / v1.1.0 suite's fakes are reused).
Every symbol below is invented.

Cases
  W1  parse_num reads the shapes a sheet shows and never guesses
  W2  weak_flag: blank-check name, price under the floor, small market value; a non-US row, a blank cell
      or a healthy row never flags
  W3  the watch: a weak row is counted like any quality row; a day it reads well clears it
  W4  plan_park: a weak row is parked only when the quality lane is enforce, worst first, never held,
      inside the same cap and row floor
  W5  plan_add USD line: a company held only abroad gets its dollar line (enforce) or a report line
      (observe, no fundamentals call); a company with a US line is still refused; one line only
  W6  run(): the page's price and value columns feed the lane end to end; observe parks nothing;
      the park lane off switches the weak lane off; the report counts weak names
  W7  knobs and the workflow mapping (owner approval: enforce / 1 when the Variable is empty)
  W8  review on PR #1208: a weak name is its own kind of evidence - its count restarts when a stale-bar
      row turns weak and when a weak row turns stale; an observe-only weak name that left the active US
      list is never written to _Retired_Symbols
"""
from __future__ import annotations

import datetime as dt
import importlib.util
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("universe_maintenance", ROOT / "scripts" / "universe_maintenance.py")
um = importlib.util.module_from_spec(SPEC)
sys.modules["universe_maintenance"] = um
SPEC.loader.exec_module(um)
_TS = importlib.util.spec_from_file_location("_um_v110_suite", ROOT / "tests" / "test_universe_maintenance.py")
base = importlib.util.module_from_spec(_TS)
_TS.loader.exec_module(base)

FakeWS, FakeSheet, FakeEod = base.FakeWS, base.FakeSheet, base.FakeEod
FRESH = "2026-12-08T01:00:00+00:00"
TUE = dt.datetime(2026, 12, 8, 6, 0, tzinfo=dt.timezone.utc)
HDR = ["Symbol", "Name", "Exchange", "Last Updated (UTC)", "Warnings", "Block Reason", "Current Price", "Market Cap"]
WEAK_ROWS = [  # symbol, name, price, market cap
    ("WSPAC.US", "Wexample Acquisition Corp", "10.05", "210M"),
    ("WPENNY.US", "Wpenny Therapeutics Inc", "0.42", "88,000,000"),
    ("WMICRO.US", "Wmicro Holdings Inc", "3.10", "$21.5M"),
    ("WHELD.US", "Wheld Industries Inc", "0.80", "30M"),        # held: never parked
    ("WFINE.US", "Wfine Corp", "45.00", "3.2B"),                 # healthy
    ("WBLANK.US", "Wblank Corp", "", ""),                        # blank cells never flag
    ("WLON.L", "Wlondon plc", "0.40", "12M"),                    # not a dollar row: never flags
]


def _gmw(n_plain=6600, weak=WEAK_ROWS):
    rows = [HDR] + [[f"P{i:04d}.US", f"Plain Company {i}", "NYSE", FRESH, "", "", "50", "5B"] for i in range(n_plain)]
    rows += [[s, nm, "NYSE", FRESH, "", "", px, cap] for s, nm, px, cap in weak]
    return FakeWS("Global_Markets", rows, rows=len(rows) + 5)


def _bookw(gm=None):
    return base._book(gm=gm or _gmw(), portfolio=("Symbol", "WHELD.US", "QQQX.US"))


def _eodw():
    us = base._us_list({s[:-3]: {"Type": "Common Stock", "Exchange": "NYSE", "Isin": "US0000000777"}
                        for s, *_ in WEAK_ROWS if s.endswith(".US")})
    return FakeEod(us, [], {})


def _cfgw(**over):
    c = base._cfg(ipo="off", park="enforce", park_days=20, usd_line="off", quality="enforce",
                  penny_usd=1.0, micro_cap_m=50)
    c.update(over)
    return c


# ---- W1 ---------------------------------------------------------------------
@pytest.mark.parametrize("cell,want", [
    (1234.5, 1234.5), ("$1,234.50", 1234.5), ("3.2B", 3.2e9), ("350M", 3.5e8), ("12.3K", 12300.0),
    ("USD 1.5T", 1.5e12), ("0.42", 0.42), ("(5)", 5.0), ("", None), ("-", None), ("N/A", None), (None, None),
    ("abc", None), (True, None), (float("nan"), None),
])
def test_w1_parse_num(cell, want):
    assert um.parse_num(cell) == want


# ---- W2 ---------------------------------------------------------------------
def test_w2_weak_flag_reasons():
    f = lambda s, n, px, cap: um.weak_flag({"symbol": s, "name": n, "price": px, "mcap": cap}, 1.0, 50)  # noqa: E731
    assert f("A.US", "Wexample Acquisition Corp", "10.05", "210M") == (True, "weak: blank-check (SPAC) name")
    assert f("A.US", "Some Tech SPAC Partners II Co", "10", "1B")[0]
    assert f("A.US", "Merger Corp III", "10", "1B")[0] and f("A.US", "Blank Check Holdings", "10", "1B")[0]
    assert f("A.US", "Wpenny Inc", "0.42", "88,000,000") == (True, "weak: price 0.42 under 1.00")
    assert f("A.US", "Wmicro Inc", "3.10", "$21.5M") == (True, "weak: market value USD 22M under 50M")
    ok, why = f("A.US", "Both Inc", "0.17", "2.1M")
    assert ok and why == "weak: price 0.17 under 1.00; market value USD 2M under 50M"
    for s, n, px, cap in (("A.US", "Fine Corp", "45", "3.2B"), ("A.US", "Blank Corp", "", ""),
                          ("A.L", "London plc", "0.40", "12M"), ("A.US", "Zero Corp", "0", "0"),
                          ("A.US", "Brookfield Business Corp", "30", "5B"), ("A.US", "Spacelabs Inc", "30", "5B")):
        assert f(s, n, px, cap) == (False, ""), (s, n)
    assert um.is_weak_reason(um.QUALITY + "weak: x") and not um.is_weak_reason(um.QUALITY + "stale price bar (3 sessions)")
    assert [um.weak_order(um.QUALITY + r) for r in ("weak: blank-check (SPAC) name", "weak: price 0.4 under 1.00",
                                                    "weak: market value USD 2M under 50M", "stale price bar (9 sessions)")] == [1, 2, 3, 0]


# ---- W3 ---------------------------------------------------------------------
def test_w3_watch_counts_a_weak_row_and_a_good_day_clears_it():
    weak_of = lambda r: um.weak_flag(r, 1.0, 50)  # noqa: E731
    row = {"symbol": "WPENNY.US", "name": "Wpenny Inc", "warnings": "", "last_utc": "2026-12-08", "block": "",
           "price": "0.42", "mcap": "88M"}
    d = dt.date(2026, 12, 8)
    w, red = um.update_watch({}, [row], d, 2, weak_of)
    assert red == 0 and w["WPENNY.US"]["days"] == 1 and um.is_weak_reason(w["WPENNY.US"]["reason"])
    w2, _ = um.update_watch(w, [row], d + dt.timedelta(days=1), 2, weak_of)
    assert w2["WPENNY.US"]["days"] == 2
    w3, _ = um.update_watch(w2, [dict(row, price="1.05")], d + dt.timedelta(days=2), 2, weak_of)
    assert "WPENNY.US" not in w3                                     # back over the floor: the count restarts
    w4, _ = um.update_watch({}, [row], d, 2)                         # lane off: never watched
    assert w4 == {}


# ---- W4 ---------------------------------------------------------------------
def _wq(days, reason):
    return {"days": days, "reason": um.QUALITY + reason, "name": ""}


def test_w4_park_needs_the_quality_lane_and_takes_the_worst_first():
    watch = {"WMICRO.US": _wq(20, "weak: market value USD 21M under 50M"),
             "WPENNY.US": _wq(20, "weak: price 0.42 under 1.00"),
             "WSPAC.US": _wq(20, "weak: blank-check (SPAC) name"),
             "WHELD.US": _wq(25, "weak: price 0.80 under 1.00"),
             "WYOUNG.US": _wq(19, "weak: price 0.50 under 1.00"),
             "SLIVE.US": _wq(30, "stale price bar (30 sessions)")}
    active = {"WMICRO", "WPENNY", "WSPAC", "WHELD", "WYOUNG", "SLIVE"}
    park, kept = um.plan_park(watch, [], 6600, ["WHELD.US"], [], active, 20, 6512, 25, weak_lane="enforce")
    assert [p["symbol"] for p in park] == ["SLIVE.US", "WSPAC.US", "WPENNY.US", "WMICRO.US"]
    assert park[1]["why"] == "parked: weak: blank-check (SPAC) name for 20 trading days"
    assert [k["symbol"] for k in kept] == ["WHELD.US"] and "held" in kept[0]["why"]
    park, kept = um.plan_park(watch, [], 6600, ["WHELD.US"], [], active, 20, 6512, 25, weak_lane="observe")
    assert [p["symbol"] for p in park] == ["SLIVE.US"]                # the v1.1.0 lane still parks its own rows
    assert {k["symbol"] for k in kept} == {"WHELD.US", "WSPAC.US", "WPENNY.US", "WMICRO.US"}
    assert all("would park" in k["why"] for k in kept if k["symbol"] != "WHELD.US")
    park, kept = um.plan_park(watch, [], 6514, [], [], active, 20, 6512, 25, weak_lane="enforce")
    assert len(park) == 2 and any("cap reached" in k["why"] for k in kept)   # the row floor binds
    park, _ = um.plan_park(watch, [], 6600, [], [], active, 20, 6512, 2, weak_lane="enforce")
    assert len(park) == 2                                             # and the per-run cap


# ---- W5 ---------------------------------------------------------------------
LIST = {"ABRD": {"Type": "Common Stock", "Exchange": "NYSE", "Isin": "US0000000501"},
        "ABRB": {"Type": "Common Stock", "Exchange": "NYSE", "Isin": "US0000000502"},
        "HOME": {"Type": "Common Stock", "Exchange": "NASDAQ", "Isin": "US0000000503"},
        "FRGN": {"Type": "Common Stock", "Exchange": "NYSE", "Isin": "US0000000504"}}
CANDS = [{"Code": "ABRD", "Name": "Abroad Group Plc", "MarketCap": 9e10},
         {"Code": "ABRB", "Name": "Abroad Group PLC ADR", "MarketCap": 8e10},       # same company, second line
         {"Code": "HOME", "Name": "Homeline Inc", "MarketCap": 7e10},              # has a US line already
         {"Code": "FRGN", "Name": "Foreign Only Co", "MarketCap": 6e10}]            # foreign, not on the page
PAGE = ["ABRD.L", "HOMEL.L", "HOMEL", "P0001.US"]
NAMES = ["Abroad Group plc", "Homeline Inc", "Homeline Inc", "Plain Company 1"]


class _Fund:
    def __init__(self):
        self.calls = []

    def __call__(self, code):
        self.calls.append(code)
        return {"General": {"CountryISO": "GB" if code.startswith("AB") or code == "FRGN" else "US", "Name": code}}


def test_w5_usd_line_lane():
    f = _Fund()
    add, skipped, _ = um.plan_add(CANDS, PAGE, NAMES, [], LIST, [], f, 25, usd_line="enforce")
    assert [a["symbol"] for a in add] == ["ABRD.US"]
    assert add[0]["why"] == "USD line of a company on Global_Markets only abroad (ABRD.L); US #1 by market cap"
    why = {s["symbol"]: s["why"] for s in skipped}
    assert "same company" in why["ABRB.US"]                           # one dollar line per company
    assert "same company" in why["HOME.US"]                           # a US line is on the page already
    assert "foreign issuer (GB)" in why["FRGN.US"]                    # add_foreign still governs the rest
    f = _Fund()
    add, skipped, _ = um.plan_add(CANDS, PAGE, NAMES, [], LIST, [], f, 25, usd_line="observe")
    why = {s["symbol"]: s["why"] for s in skipped}
    assert add == [] and why["ABRD.US"] == "USD line of a company listed only abroad (ABRD.L) - lane observe, not added"
    assert "ABRD" not in f.calls                                      # reported without a fundamentals call
    add, skipped, _ = um.plan_add(CANDS, PAGE, NAMES, [], LIST, [], _Fund(), 25)          # off = v1.1.0
    assert add == [] and "same company" in {s["symbol"]: s["why"] for s in skipped}["ABRD.US"]
    add, _, _ = um.plan_add(CANDS, PAGE, NAMES, [], LIST, [], _Fund(), 25, add_foreign=True, usd_line="enforce")
    assert [a["symbol"] for a in add] == ["ABRD.US", "FRGN.US"]
    add, skipped, _ = um.plan_add(CANDS, PAGE, NAMES, ["ABRD.US"], LIST, [], _Fund(), 25, usd_line="enforce")
    assert "_Retired_Symbols" in {s["symbol"]: s["why"] for s in skipped}["ABRD.US"]
    assert [a["symbol"] for a in add] == ["ABRB.US"]                  # a retired line is never re-added; another US line may be
    # Israeli policy still wins over the dollar line
    add, skipped, _ = um.plan_add([{"Code": "ABRD", "Name": "Abroad Group Plc"}], PAGE, NAMES, [],
                                  {"ABRD": {"Type": "Common Stock", "Exchange": "NYSE", "Isin": "IL0000000501"}},
                                  [], _Fund(), 25, usd_line="enforce")
    assert add == [] and skipped[0]["why"].startswith("policy: ISIN IL")


# ---- W6 ---------------------------------------------------------------------
def _seed(sh, days):
    sh.tabs["_Universe_Watch"] = FakeWS("_Universe_Watch", [list(um.WATCH_HEADER)] + [
        [s, "2026-11-09", "2026-12-07", days, um.QUALITY + "weak: seeded", nm] for s, nm, *_ in WEAK_ROWS], rows=100)


def test_w6_run_end_to_end():
    sh = _bookw()
    out = base._run(sh, _eodw(), _cfgw(mode="enforce"), TUE)
    assert out["lanes"] == {"ipo": "off", "park": "enforce", "usd_line": "off", "quality": "enforce"}
    watched = {r[0]: r for r in sh.tabs["_Universe_Watch"].get_all_values()[1:] if r[0]}
    assert set(watched) == {"WSPAC.US", "WPENNY.US", "WMICRO.US", "WHELD.US"} and out["weak_today"] == 4
    assert out["parked"] == []                                        # one day of evidence: nothing yet
    # 19 earlier days + today = 20: parked, worst first, the held name kept
    sh = _bookw()
    _seed(sh, 19)
    out = base._run(sh, _eodw(), _cfgw(mode="enforce"), TUE)
    assert [p["symbol"] for p in out["parked"]] == ["WSPAC.US", "WPENNY.US", "WMICRO.US"]
    listed = {r[0]: r[2] for r in sh.tabs["_Retired_Symbols"].get_all_values()[1:] if r and r[0]}
    assert listed["WPENNY.US"].startswith(f"universe_maintenance v{um.SCRIPT_VERSION}: parked: weak: price 0.42 under 1.00")
    assert "WHELD.US" not in listed and any(k["symbol"] == "WHELD.US" for k in out["kept_quality"])
    report = "\n".join(",".join(map(str, r)) for r in sh.tabs["_Universe_Report"].get_all_values())
    assert "of them weak names" in report
    # observe lane: reported, never listed
    sh = _bookw()
    _seed(sh, 19)
    out = base._run(sh, _eodw(), _cfgw(mode="enforce", quality="observe"), TUE)
    assert out["parked"] == [] and all("would park" in k["why"] for k in out["kept_quality"] if k["symbol"] != "WHELD.US")
    assert not [r for r in sh.tabs["_Retired_Symbols"].get_all_values()[1:] if r and r[0].startswith("W")]
    # the park lane off switches the weak lane off (v1.0.0 watch)
    sh = _bookw()
    out = base._run(sh, _eodw(), _cfgw(mode="enforce", park="off"), TUE)
    assert out["lanes"]["quality"] == "off" and out["weak_today"] == 0
    # a page without the two columns runs and flags only names
    sh = base._book(gm=base._gmq(), portfolio=("Symbol", "QQQX.US"))
    out = base._run(sh, base._eod11(), _cfgw(), TUE)
    assert out["weak_today"] == 0


# ---- W7 ---------------------------------------------------------------------
def test_w7_knobs(monkeypatch):
    for k in ("TFB_UNIVERSE_USD_LINE", "TFB_UNIVERSE_QUALITY", "TFB_UNIVERSE_PENNY_USD", "TFB_UNIVERSE_MICRO_CAP_M"):
        monkeypatch.delenv(k, raising=False)
    s = um.settings()
    assert (s["usd_line"], s["quality"], s["penny_usd"], s["micro_cap_m"]) == ("observe", "observe", 1.0, 50)
    monkeypatch.setenv("TFB_UNIVERSE_USD_LINE", "ENFORCE")
    monkeypatch.setenv("TFB_UNIVERSE_QUALITY", "yes")
    monkeypatch.setenv("TFB_UNIVERSE_PENNY_USD", "99")
    monkeypatch.setenv("TFB_UNIVERSE_MICRO_CAP_M", "1")
    s = um.settings()
    assert (s["usd_line"], s["quality"], s["penny_usd"], s["micro_cap_m"]) == ("enforce", "observe", 5.0, 5)
    monkeypatch.setenv("TFB_UNIVERSE_PENNY_USD", "nan")
    assert um.settings()["penny_usd"] == 1.0


def test_w7_workflow_maps_the_owner_defaults():
    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "universe_maintenance.yml").read_text(encoding="utf-8"))
    job = wf["jobs"]["universe-maintenance"]
    env = next(s for s in job["steps"] if "universe_maintenance.py" in s.get("run", "") and "--json-out" in s.get("run", ""))["env"]
    assert env["TFB_UNIVERSE_USD_LINE"] == "${{ vars.TFB_UNIVERSE_USD_LINE || 'enforce' }}"
    assert env["TFB_UNIVERSE_QUALITY"] == "${{ vars.TFB_UNIVERSE_QUALITY || 'enforce' }}"
    assert env["TFB_UNIVERSE_IPO"] == "${{ vars.TFB_UNIVERSE_IPO || 'enforce' }}"
    assert env["TFB_UNIVERSE_ADD_FOREIGN"] == "${{ vars.TFB_UNIVERSE_ADD_FOREIGN || '1' }}"
    assert env["TFB_UNIVERSE_PENNY_USD"] == "${{ vars.TFB_UNIVERSE_PENNY_USD }}"
    assert env["TFB_UNIVERSE_MICRO_CAP_M"] == "${{ vars.TFB_UNIVERSE_MICRO_CAP_M }}"
    assert job["env"]["VAR_MODE"] == "${{ vars.TFB_UNIVERSE_MAINT || 'off' }}"        # the main switch is unchanged
    assert "# VERSION 1.2.0 (2026-12-08) -- OTHER MARKETS IN DOLLARS, AND WEAK NAMES OUT" in \
        (ROOT / ".github" / "workflows" / "universe_maintenance.yml").read_text(encoding="utf-8")
    assert um.SCRIPT_VERSION == "1.2.0" and um.selftest() == []


# ---- W8 (review on PR #1208) ------------------------------------------------
def test_w8_weak_is_its_own_kind_of_evidence():
    weak_of = lambda r: um.weak_flag(r, 1.0, 50)  # noqa: E731
    d = dt.date(2026, 12, 8)
    stale = {"WX.US": {"first": "2026-10-20", "last": "2026-12-07", "days": 30,
                       "reason": um.QUALITY + "stale price bar (30 sessions)", "name": "Wx Inc"}}
    row = {"symbol": "WX.US", "name": "Wx Inc", "warnings": "", "last_utc": "2026-12-08", "block": "",
           "price": "0.40", "mcap": "80M"}
    w, _ = um.update_watch(stale, [row], d, 2, weak_of)
    assert w["WX.US"]["days"] == 1 and um.is_weak_reason(w["WX.US"]["reason"])           # not 31
    weak = {"WX.US": dict(w["WX.US"], days=12, last="2026-12-07")}
    w2, _ = um.update_watch(weak, [dict(row, block="Stale price bar (provider data 3 session(s) old)", price="2")],
                            d, 2, weak_of)
    assert w2["WX.US"]["days"] == 3 and not um.is_weak_reason(w2["WX.US"]["reason"])    # the stale bar's own count
    assert [um.evidence_kind(r) for r in ("identity_quarantined", um.QUALITY + "identity unverified",
                                          um.QUALITY + "weak: price 0.4 under 1.00")] == ["red", "quality", "weak"]


def test_w8_observe_weak_name_off_the_us_list_is_never_retired():
    sh = _bookw()
    _seed(sh, 19)
    eod = _eodw()
    eod._us.pop("WPENNY", None)                                       # WPENNY left the active US list
    out = base._run(sh, eod, _cfgw(mode="enforce", quality="observe"), TUE)
    listed = [r[0] for r in sh.tabs["_Retired_Symbols"].get_all_values()[1:] if r and r[0]]
    assert "WPENNY.US" not in listed and "WPENNY.US" not in [r["symbol"] for r in out["retired"]]
    assert any(k["symbol"] == "WPENNY.US" and "would park" in k["why"] for k in out["kept_quality"])
    sh = _bookw()
    _seed(sh, 19)
    eod = _eodw()
    eod._us.pop("WPENNY", None)
    out = base._run(sh, eod, _cfgw(mode="enforce"), TUE)              # lane enforce: a delisting retires it
    assert "WPENNY.US" in [r["symbol"] for r in out["retired"]]
