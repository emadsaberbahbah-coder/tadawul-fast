"""tests/test_ob_cash_floor_pct.py — opportunity_builder v1.22.0 [CASH-FLOOR-PCT].

Runs the REAL core.analysis.opportunity_builder end-to-end (no stand-ins).

T1  env readers: pct unset/blank/invalid/out-of-range => None (gate off);
    mode default observe, "enforce" only when spelled.
T2  unset == byte-identical payload vs an explicit blank; no alert, no meta.
T3  observe: selection, sizing, funding, KPIs identical to off; ONE
    countable "cash_floor" alert with the floor, pre/post deployable and the
    would-lose-funding seat count; meta.cash_floor carries the numbers.
T4  enforce: floor = pct x (holdings + cash); deployable KPI = cash - floor;
    sum(suggested) <= post-floor deployable; funds_from never names the
    reserve; the tail reads the existing unfunded/floor semantics.
T5  stricter-of: an absolute TFB_OPP_CASH_FLOOR_SAR above the pct floor
    wins and is disclosed.
T6  NAV basis: portfolio_value_sar absent => holdings value_sar sum; no
    holdings at all => NAV = cash (disclosed nav_sar).
T7  idempotence.
T8  wiring: one reserve site, one finalize site, one alert, one meta key.

Evidence run (dual-tree replay on the real 2026-09-20 export with the live
cash 24,763.73 and holdings 68,957 => floor 9,372 = the PF page's
cash_floor, x3 identical digest) is on the commit sheet.
"""
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import importlib
import json
import os
from pathlib import Path
import sys
import time
import types

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from decision_evidence_fixtures import observed_price_fields

ob = importlib.import_module("core.analysis.opportunity_builder")

from decision_evidence_fixtures import (build_with_observed_inputs, held_clock, held_layers, hold_clock,
                                        observed_portfolio, one_instant, refresh_observed)

FX = {"USD": 3.7576, "SAR": 1.0}
CRIT = ob.make_criteria({"period_months": 3, "required_roi_pct": 12,
                         "required_ann_roi_pct": 10, "min_reliability": 70,
                         "min_dq": 80, "min_rr": 2, "max_per_sector": 2,
                         "max_per_market": 10, "max_selected": 4,
                         "include_portfolio_holdings": False})
ENVS = ("TFB_OPP_CASH_FLOOR_PCT", "TFB_OPP_CASH_FLOOR_MODE",
        "TFB_OPP_CASH_FLOOR_SAR", "TFB_T10_PRICE_XCHECK")


def _row(symbol, price, target, sector="Energy", rel=76.5, dq=100.0):
    evidence = observed_price_fields()
    return {**evidence, "Symbol": symbol, "Name": symbol + " Inc.", "Sector": sector,
            "Market": "NYSE/NASDAQ", "Currency": "USD",
            "Current Price": price, "Target Price": target,
            "Expected ROI 12M": round((target / price - 1.0) * 100.0, 2),
            "Forecast Reliability Score": rel, "Data Quality Score": dq,
            "Risk Bucket": "Low", "Investability Status": "INVESTABLE",
            "Final Action": "INVEST", "Recommendation": "BUY",
            "Volatility 30D": 2.0, "Forecast Source": "provider_target",
            "Last Updated (UTC)": evidence["last_updated_utc"]}


ROWS = [_row("CRC.US", 54.07, 72.72, "Energy"),
        _row("KRP.US", 14.62, 19.20, "Energy"),
        _row("MRP.US", 28.87, 37.15, "Real Estate"),
        _row("PINE.US", 17.73, 22.60, "Real Estate"),
        _row("GBCI.US", 44.67, 56.80, "Financials"),
        _row("RDN.US", 35.01, 43.80, "Financials")]

PF = {"cash_available_sar": 30000.0, "portfolio_value_sar": 60000.0}
PF = observed_portfolio(PF, FX)
IMPORT_EVIDENCE = [ROWS, PF]          # given the time of each test (conftest, refresh_observed)


def _env(pct=None, mode=None, abs_sar=None):
    for k in ENVS:
        os.environ.pop(k, None)
    if pct is not None:
        os.environ["TFB_OPP_CASH_FLOOR_PCT"] = str(pct)
    if mode is not None:
        os.environ["TFB_OPP_CASH_FLOOR_MODE"] = mode
    if abs_sar is not None:
        os.environ["TFB_OPP_CASH_FLOOR_SAR"] = str(abs_sar)


def _build(pct=None, mode=None, abs_sar=None, pf=None):
    _env(pct, mode, abs_sar)
    try:
        p = build_with_observed_inputs(ob,
            [copy.deepcopy(r) for r in ROWS], criteria=dict(CRIT),
            portfolio=dict(pf if pf is not None else PF), fx_rates=dict(FX))
    finally:
        _env(None)
    p = json.loads(json.dumps(p, default=str, sort_keys=True))
    (p.get("meta") or {}).pop("generated_at_utc", None)
    return p


def _digest(p):
    return hashlib.sha256(json.dumps(p, sort_keys=True).encode()).hexdigest()


def _alert(p):
    a = [x for x in p["alerts"] if x["type"] == "cash_floor"]
    return a[0] if a else None


# ---- T1 env readers ------------------------------------------------------------
def test_t1_env():
    _env(None)
    assert ob._env_cash_floor_pct() is None
    for bad in ("", "  ", "abc", "0", "100", "-5", "150"):
        os.environ["TFB_OPP_CASH_FLOOR_PCT"] = bad
        assert ob._env_cash_floor_pct() is None, bad
    os.environ["TFB_OPP_CASH_FLOOR_PCT"] = "10"
    assert ob._env_cash_floor_pct() == 10.0
    os.environ["TFB_OPP_CASH_FLOOR_PCT"] = "12.5%"
    assert ob._env_cash_floor_pct() == 12.5
    os.environ.pop("TFB_OPP_CASH_FLOOR_MODE", None)
    assert ob._env_cash_floor_mode() == "observe"
    os.environ["TFB_OPP_CASH_FLOOR_MODE"] = "ENFORCE"
    assert ob._env_cash_floor_mode() == "enforce"
    os.environ["TFB_OPP_CASH_FLOOR_MODE"] = "yes"
    assert ob._env_cash_floor_mode() == "observe"
    _env(None)


# ---- T2 off identity -------------------------------------------------------------
def test_t2_off_identity():
    a, b = _build(), _build(pct="")
    assert a == b
    assert _alert(a) is None
    assert "cash_floor" not in (a.get("meta") or {})
    assert a["kpis"]["deployable_sar"] == 30000
    assert len(a["selected"]) >= 2


# ---- T3 observe -----------------------------------------------------------------
def test_t3_observe():
    off, obs = _build(), _build(pct="10")
    assert [t["symbol"] for t in off["selected"]] == [t["symbol"] for t in obs["selected"]]
    assert [t["suggested_sar"] for t in off["selected"]] == [t["suggested_sar"] for t in obs["selected"]]
    assert [t["detail"]["funds_from"] for t in off["selected"]] == [t["detail"]["funds_from"] for t in obs["selected"]]
    assert off["kpis"] == obs["kpis"]
    assert off["near_miss"] == obs["near_miss"]
    al = _alert(obs)
    assert al is not None
    m = obs["meta"]["cash_floor"]
    assert m["mode"] == "observe" and m["pct"] == 10.0
    assert m["nav_sar"] == 90000 and m["floor_sar"] == 9000.0
    assert m["deployable_pre_sar"] == 30000 and m["deployable_post_sar"] == 21000
    # would-lose-funding math, recomputed here from the off tickets
    cum, seats, short = 0.0, 0, 0.0
    for t in off["selected"]:
        s = float(t["suggested_sar"]); cum += s
        if s > 0 and cum > 21000.5:
            seats += 1; short += min(s, cum - 21000)
    assert m["would_unfund_seats"] == seats and m["would_unfund_sar"] == round(short, 0)
    assert al["count"] == seats
    assert "Cash floor 10% of NAV 90,000 SAR = 9,000 SAR (observe)" in al["required_action"]
    assert "30,000 SAR -> 21,000 SAR" in al["required_action"]
    assert al["required_action"].endswith("No ticket changed.")


# ---- T4 enforce -------------------------------------------------------------------
def test_t4_enforce():
    off, enf = _build(), _build(pct="10", mode="enforce")
    assert enf["kpis"]["deployable_sar"] == 21000
    assert enf["kpis"]["deployable_current_sar"] == 30000    # raw split untouched
    tot = sum(float(t["suggested_sar"]) for t in enf["selected"])
    assert tot <= 21000.5
    assert tot <= sum(float(t["suggested_sar"]) for t in off["selected"])
    assert enf["kpis"]["capital_unallocated_sar"] == round(21000 - tot, 0)
    for t in enf["selected"]:
        ff = t["detail"]["funds_from"]
        if ff.startswith("Cash "):
            amt = float(ff.split("Cash ")[1].split(" SAR")[0].replace(",", ""))
            assert amt <= 21000.5
    m = enf["meta"]["cash_floor"]
    assert m["mode"] == "enforce" and m["floor_sar"] == 9000.0
    al = _alert(enf)
    assert al["count"] == 1 and "ENFORCED: deployable 21,000 SAR" in al["required_action"]
    # every selected symbol under enforce was also selectable under off
    assert set(t["symbol"] for t in enf["selected"]) <= set(
        [t["symbol"] for t in off["selected"]] +
        [r["symbol"] for r in off["candidates_rows"] if r["verdict"] == "INVEST"])


# ---- T5 stricter-of --------------------------------------------------------------
def test_t5_stricter_of():
    enf = _build(pct="10", mode="enforce", abs_sar=12000)
    m = enf["meta"]["cash_floor"]
    assert m["abs_floor_sar"] == 12000.0 and m["pct_floor_sar"] == 9000.0
    assert m["floor_sar"] == 12000.0
    assert enf["kpis"]["deployable_sar"] == 18000
    assert "is the stricter" in _alert(enf)["required_action"]
    lo = _build(pct="10", mode="enforce", abs_sar=5000)
    assert lo["meta"]["cash_floor"]["floor_sar"] == 9000.0
    assert lo["kpis"]["deployable_sar"] == 21000


# ---- T6 NAV basis ----------------------------------------------------------------
def test_t6_nav_basis():
    pf = {"cash_available_sar": 30000.0,
          "holdings": [{"symbol": "YUM", "sector": "Consumer", "market": "NYSE/NASDAQ", "value_sar": 12444},
                       {"symbol": "SBAC", "sector": "Real Estate", "market": "NYSE/NASDAQ", "value_sar": 14093}]}
    obs = _build(pct="10", pf=pf)
    m = obs["meta"]["cash_floor"]
    assert m["nav_sar"] == 56537 and m["floor_sar"] == round(56537 * 0.10, 2)
    bare = _build(pct="10", pf={"cash_available_sar": 30000.0})
    mb = bare["meta"]["cash_floor"]
    assert mb["nav_sar"] == 30000 and mb["floor_sar"] == 3000.0
    assert "NAV 30,000 SAR" in _alert(bare)["required_action"]


# ---- T7 idempotence ----------------------------------------------------------------
def test_t7_idempotent():
    assert _digest(_build(pct="10")) == _digest(_build(pct="10"))
    assert _digest(_build(pct="10", mode="enforce")) == _digest(_build(pct="10", mode="enforce"))
    assert _digest(_build()) == _digest(_build(pct=""))


def test_t7a_during_a_test_the_builders_clock_stands_still():
    """tests/conftest.py holds it for every test, which is what T2 and T7 above rest on."""
    first = ob.datetime.now(timezone.utc)
    time.sleep(0.005)
    assert ob.datetime.now(timezone.utc) == first and first.tzinfo is not None
    assert held_layers(ob.datetime) == 1                                       # held once, on the clock that ran
    assert abs((datetime.now(timezone.utc) - first).total_seconds()) < 60       # before, at this test's own start


def test_t7b_two_builds_agree_only_at_one_instant(monkeypatch):
    """4 Dec 2026: T7 failed on one of two runs of one commit. The rows above are stamped when this file is
    imported and the builder writes each quote's age at the time of the build, so two builds disagree whenever a
    rounding step of that age falls between them. Here this test installs a clock of its own (which replaces the
    held one) and moves it between two builds on purpose."""
    running, ahead = ob.datetime, {"seconds": 0}

    class Set(running):
        @classmethod
        def now(cls, tz=None):
            return running.now(tz) + timedelta(seconds=ahead["seconds"])

    monkeypatch.setattr(ob, "datetime", Set)
    age = lambda p: [g["freshness_detail"]["age_min"] for c in p["candidates_rows"] for g in c["gates"]   # noqa: E731
                     if "freshness_detail" in g]
    first = _build(pct="10")
    ahead["seconds"] = 40
    second = _build(pct="10")
    assert age(first) and age(first) != age(second) and first != second      # 4 Dec's failure, made certain
    ahead["seconds"] = 0
    with one_instant(ob):
        third = _build(pct="10")
        ahead["seconds"] = 40                                                # the clock underneath moves again
        fourth = _build(pct="10")
        assert ob.datetime.now(timezone.utc) == ob.datetime.now(timezone.utc)
    assert third == fourth and age(third) == age(fourth)
    assert ob.datetime is Set                                                # the block put this test's clock back


def test_t7c_the_clock_is_held_for_every_module_given_and_put_back(monkeypatch):
    running = ob.datetime
    noon = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

    class Noon(running):                                                     # a clock this test installs itself
        @classmethod
        def now(cls, tz=None):
            return noon

    class One(running):                                                      # the clock of a second builder copy
        @classmethod
        def now(cls, tz=None):
            return noon + timedelta(hours=1)

    assert held_clock(Noon).now(timezone.utc) == noon                        # by default: the reading of that clock
    assert held_layers(Noon) == 1 and held_layers(datetime) == 0             # Noon is made on this test's hold
    assert held_layers(held_clock(held_clock(Noon))) == 3
    assert held_clock(Noon, noon - timedelta(hours=5)).now(timezone.utc) == noon - timedelta(hours=5)
    monkeypatch.setattr(ob, "datetime", Noon)
    other = types.SimpleNamespace(datetime=One)
    with one_instant(ob, other):
        assert ob.datetime is not Noon and other.datetime is not One
        assert ob.datetime.now(timezone.utc) == noon                         # read from the first module's own clock
        assert other.datetime.now(timezone.utc) == noon                      # and the same instant for every module
        riyadh = ob.datetime.now(timezone(timedelta(hours=3)))
        assert riyadh == noon and riyadh.utcoffset() == timedelta(hours=3)
        assert ob.datetime.now() == noon.astimezone().replace(tzinfo=None)   # the naive reading is the same instant
        assert ob.datetime.fromisoformat("2026-12-04T10:00:00+00:00") == noon - timedelta(hours=2)   # the rest works
    assert ob.datetime is Noon and other.datetime is One
    with pytest.raises(RuntimeError):
        with one_instant(ob, other):
            raise RuntimeError("a failing test body")
    assert ob.datetime is Noon and other.datetime is One                     # put back after an error too
    release = hold_clock(ob)
    assert ob.datetime is not Noon
    release()
    release()                                                                # letting go twice is harmless
    assert ob.datetime is Noon


def test_t7d_after_a_test_that_installed_its_own_clock_the_real_one_is_back():
    """T7b and T7c above install a clock of their own with monkeypatch. If the hold were released before that
    undo ran, the undo would put the held clock back for good: this test would find it under its own hold, and
    every later test would read a clock that stopped at T7c."""
    assert held_layers(ob.datetime) == 1                                       # this test's own hold, nothing under it
    assert abs((datetime.now(timezone.utc) - ob.datetime.now(timezone.utc)).total_seconds()) < 60


def _aged(**more):
    """A row whose every time is 20 minutes old, as a module's rows are when a long run reaches it late."""
    old = (datetime.now(timezone.utc) - timedelta(minutes=20)).isoformat()
    row = {**_row("ZQA.US", 50.0, 65.0), "last_updated_utc": old, "acquisition_acquired_at": old,
           "acquisition_quote_asof": old, "Last Updated (UTC)": old}
    return {**row, **more}


def test_t7e_a_late_test_does_not_see_the_age_of_its_module():
    """What a module names in IMPORT_EVIDENCE is given the time of the test, and only its times change."""
    late = types.ModuleType("zq_late")
    late.ROWS = [_aged(), _aged(data_provider="history", acquisition_provider="history")]
    late.PF = observed_portfolio({"cash_available_sar": 7.0, "portfolio_value_sar": 9.0}, FX)
    evidence = late.PF["reconciliation_evidence"]
    evidence["captured_at"] = evidence["fx_rates"][0]["asof"] = late.ROWS[0]["last_updated_utc"]
    late.IMPORT_EVIDENCE = [late.ROWS, late.PF]
    before = copy.deepcopy(late.ROWS)
    assert refresh_observed(late) == {"rows": 2, "portfolios": 1}
    now = late.ROWS[0]["acquisition_quote_asof"]
    assert (datetime.now(timezone.utc) - datetime.fromisoformat(now)).total_seconds() < 60
    times = {"last_updated_utc", "acquisition_acquired_at", "acquisition_quote_asof", "Last Updated (UTC)"}
    for was, row in zip(before, late.ROWS):
        assert {k for k in row if row[k] != was[k]} == times and {row[k] for k in times} == {now}
    assert late.ROWS[1]["data_provider"] == late.ROWS[1]["acquisition_provider"] == "history"     # never made "yahoo"
    account = evidence["accounts"][0]
    assert {evidence["captured_at"], account["positions_asof"], account["cash_asof"],
            evidence["fx_rates"][0]["asof"]} == {now}
    assert account["cash"][0]["settled_cash"] == 7.0


def test_t7f_what_a_module_does_not_name_stays_as_old_as_it_was(monkeypatch):
    """A row a test made stale on purpose, all of its times equally old, is still refused by the builder after the
    refresh; the same row named in IMPORT_EVIDENCE is accepted."""
    monkeypatch.setitem(sys.modules, "exchange_calendars", None)              # as the lean lane: no venue calendar
    late = types.ModuleType("zq_late")
    late.ROWS, late.STALE = [_aged()], [_aged()]
    late.OTHER = {"reconciliation_evidence": {"source_ref": "zq://another-source", "captured_at": "2026-01-02"}}
    late.IMPORT_EVIDENCE = [late.ROWS]
    before = copy.deepcopy((late.STALE, late.OTHER))
    assert refresh_observed(late) == {"rows": 1, "portfolios": 0}
    assert (late.STALE, late.OTHER) == before
    assert refresh_observed(types.ModuleType("zq_names_nothing")) == {"rows": 0, "portfolios": 0}

    def funded(rows):
        out = build_with_observed_inputs(ob, copy.deepcopy(rows), criteria=dict(CRIT),
                                         portfolio={"cash_available_sar": 30000.0}, fx_rates=dict(FX))
        return [t["symbol"] for t in out["selected"] if float(t["suggested_sar"] or 0) > 0]
    assert funded(late.ROWS) == ["ZQA.US"]
    assert funded(late.STALE) == []


# ---- T8 wiring --------------------------------------------------------------------
def test_t8_wiring():
    import inspect
    src = inspect.getsource(ob)
    assert src.count("_cf = _cash_floor_pct_ctx(pf, deployable, _floor)") == 1
    assert src.count("remaining = max(0.0, remaining - _res)") == 1
    assert src.count("_cash_floor_finalize(_cf, picked)") == 1
    assert src.count('"type": "cash_floor"') == 1
    assert src.count('meta["cash_floor"] = dict(_LAST_CASH_FLOOR)') == 1
    assert src.index("_cf = _cash_floor_pct_ctx(") < src.index("if _floor > 0:  # v1.16.0")
    assert tuple(map(int, ob.OPPORTUNITY_BUILDER_VERSION.split("."))) >= (1, 22, 0)


if __name__ == "__main__":
    import traceback
    fails = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print("PASS", name)
            except Exception:
                fails += 1
                print("FAIL", name)
                traceback.print_exc()
    print("RESULT", "FAIL %d" % fails if fails else "ALL PASS")
    sys.exit(1 if fails else 0)
