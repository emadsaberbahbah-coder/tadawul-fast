"""scripts/theme_exposure.py 1.0.0 - the theme map behind the Markets Board's section 5c: every US-listed name of eight
IBKR investment themes on AI and the data-centre build-out (data/theme_ai_data_centres.json, read 5 Dec 2026), the
groups of a TFB symbol, and how much of the holdings, today's buys and the ready list sits in them. Pure functions on
the real file and on broken copies of it; every holding below is invented."""
from __future__ import annotations

import copy
import datetime as dt
import json
from pathlib import Path

import pytest

from scripts import theme_exposure as te

ROOT = Path(__file__).resolve().parents[1]
RAW = json.loads(te.THEME_FILE.read_text(encoding="utf-8"))
SCREENER = {"Artificial Intelligence": ("27", 59), "AI Chips": ("16", 34), "AI Infrastructure": ("20", 50),
            "Accelerated Computing": ("5", 38), "AI Inference": ("483", 50), "Data Centers": ("127", 54),
            "Data Center Power": ("486", 53), "Data Center Cooling": ("616", 32)}


def _write(tmp_path, raw):
    p = tmp_path / "map.json"
    p.write_text(json.dumps(raw), encoding="utf-8")
    return p


# ----------------------------------------------------------------------------- T1 the file as read on 5 Dec 2026
def test_t1_the_real_map_loads_with_the_screeners_counts():
    tm = te.load()
    assert te.THEME_FILE == ROOT / "data" / "theme_ai_data_centres.json"
    assert tm.as_of == dt.date(2026, 12, 5) and "IBKR" in tm.source and "STK.US.MAJOR" in tm.source
    assert {t["name"]: (t["screener_value"], t["matched"], len(t["symbols"])) for t in RAW["themes"]} == {
        n: (v, m, m) for n, (v, m) in SCREENER.items()}
    assert tm.themes == {"ai": ("Artificial Intelligence", "AI Chips", "AI Infrastructure", "Accelerated Computing",
                                "AI Inference"),
                         "build_out": ("Data Centers", "Data Center Power", "Data Center Cooling")}
    assert tm.labels == {"ai": "AI", "build_out": "Data-centre build-out"}
    assert (len(tm.members["ai"]), len(tm.members["build_out"]), te.names_in(tm, "either")) == (100, 114, 175)
    assert len(tm.members["ai"] & tm.members["build_out"]) == 39
    assert {"NVDA", "MSFT", "GOOGL", "AVGO"} <= tm.members["ai"] & tm.members["build_out"]
    assert {"EQIX", "DLR", "VRT", "CEG", "VST", "ETN"} <= tm.members["build_out"]
    assert "EQIX" not in tm.members["ai"] and "AAPL" in tm.members["ai"] and "AAPL" not in tm.members["build_out"]
    for t in RAW["themes"]:
        assert t["symbols"] == sorted(t["symbols"]), t["name"]                     # reviewable diffs
    assert te.THEME_FILE.read_text(encoding="utf-8").isascii()
    assert tm.aliases == {"GOOG": "GOOGL"}


# ----------------------------------------------------------------------------- T2 a broken file is refused
@pytest.mark.parametrize("breaks, needle", [
    (lambda r: r.update(schema="tfb.theme-map/v2"), "schema"),
    (lambda r: r.update(as_of="5 Dec 2026"), "as_of is not a date"),
    (lambda r: r["themes"][0]["symbols"].pop(), "against 59 matched"),
    (lambda r: r["themes"][1]["symbols"].append(r["themes"][1]["symbols"][0]), "distinct"),
    (lambda r: r["themes"][2]["symbols"].__setitem__(0, "msft"), "not a ticker"),
    (lambda r: r["themes"][2]["symbols"].__setitem__(0, "BRK.B"), "not a ticker"),
    (lambda r: r["themes"].append(copy.deepcopy(r["themes"][0])), "listed twice"),
    (lambda r: r["groups"]["ai"]["themes"].append("Robotics"), "not in the file"),
    (lambda r: r["groups"]["build_out"]["themes"].remove("Data Center Cooling"), "in no group"),
    (lambda r: r.update(groups={"build_out": r["groups"]["build_out"], "ai": r["groups"]["ai"]}), "in that order"),
    (lambda r: r["groups"]["ai"].update(themes=[]), "no theme"),
])
def test_t2_a_broken_map_is_refused(tmp_path, breaks, needle):
    raw = copy.deepcopy(RAW)
    breaks(raw)
    with pytest.raises(ValueError, match=needle):
        te.load(_write(tmp_path, raw))
    assert te.load(_write(tmp_path, RAW)).as_of == dt.date(2026, 12, 5)      # the copy itself is good


# ----------------------------------------------------------------------------- T3 a TFB symbol's groups
def test_t3_tickers_and_groups():
    tm = te.load()
    cases = {"NVDA.US": ("NVDA", ("ai", "build_out")), "nvda.us": ("NVDA", ("ai", "build_out")),
             "EQIX": ("EQIX", ("build_out",)), "BELF-B.US": ("BELFB", ("build_out",)),
             "GOOG.US": ("GOOG", ("ai", "build_out")),                           # the alias: class C reads as class A
             "AAPL.US": ("AAPL", ("ai",)), "PG.US": ("PG", ()), "Q.US": ("Q", ("ai", "build_out")),
             "NVDA.L": (None, ()), "2222.SR": (None, ()), "SAP.DE": (None, ()), "": (None, ()), None: (None, ()),
             " vrt.us ": ("VRT", ("ai", "build_out")), "A.B.US": (None, ())}
    for sym, (tick, groups) in cases.items():
        assert te.ticker(sym) == tick, sym
        assert te.groups_of(sym, tm) == groups, sym


def test_t4_values_in_sar():
    assert te.value_sar(1000, "USD") == 3750.0 and te.value_sar("2,000", "usd") is None    # the archive's floats only
    assert te.value_sar("1000", " usd ") == 3750.0 and te.value_sar(3750, "SAR") == 3750.0
    for v, c in ((5, "GBP"), (5, None), (None, "USD"), ("x", "USD"), (-1, "USD"), (float("nan"), "USD")):
        assert te.value_sar(v, c) is None, (v, c)
    assert te.value_sar(0, "USD") == 0.0


# ----------------------------------------------------------------------------- T5 the exposure
def test_t5_exposure_counts_values_and_shares():
    tm = te.load()
    holdings = [("NVDA.US", 1000, "USD"), ("PG.US", 2000, "USD"), ("2222.SR", 3750, "SAR"), ("BP.L", 5, "GBP"),
                ("nvda.us", 9999, "USD"), ("EQIX.US", "400", "USD")]
    ex = te.exposure(tm, holdings, ["VRT.US", "ABC.US", "", "vrt.us"],
                     [("EQIX.US", True), ("KO.US", False), ("AAPL.US", True), ("KO.US", True)])
    assert ex["holdings_n"] == 5 and ex["valued_n"] == 4 and ex["unvalued"] == ["BP.L"]     # one row per holding
    assert ex["total_value"] == pytest.approx(3750 + 7500 + 3750 + 1500)
    assert ex["ai"]["held"] == ["NVDA.US"] and ex["build_out"]["held"] == ["NVDA.US", "EQIX.US"]
    assert ex["ai"]["share_pct"] == pytest.approx(3750 / 16500 * 100)
    assert ex["build_out"]["share_pct"] == ex["either"]["share_pct"] == pytest.approx(5250 / 16500 * 100)
    assert ex["buys_n"] == 2 and ex["either"]["buys"] == ["VRT.US"] and ex["ai"]["buys"] == ["VRT.US"]
    assert ex["ready_n"] == 3 and ex["ready_top_n"] == 2                       # KO's second row is a duplicate
    assert ex["ai"]["ready_top"] == ["AAPL.US"] and ex["build_out"]["ready_top"] == ["EQIX.US"]
    assert ex["either"]["ready_all"] == ["EQIX.US", "AAPL.US"] and ex["ai"]["ready_all"] == ["AAPL.US"]
    line = te.summary(ex)
    assert line == ("AI AND DATA CENTRES: holdings 2 of 5 (AI 1, build-out 2) | today's buys 1 of 2 | READY 2 of 2 | "
                    "every qualified name 2 of 3")
    for sym in ("NVDA", "EQIX", "VRT", "AAPL", "PG", "2222", "3750", "16500"):
        assert sym not in line, sym                                             # counts only: the run log is public


def test_t6_nothing_valued_and_nothing_held():
    tm = te.load()
    ex = te.exposure(tm, [("BP.L", 5, "GBP")], [], [])
    assert ex["total_value"] == 0 and ex["either"]["share_pct"] is None and ex["unvalued"] == ["BP.L"]
    ex = te.exposure(tm, [], [], [])
    assert ex["holdings_n"] == ex["buys_n"] == ex["ready_n"] == 0 and ex["ai"]["share_pct"] is None


def test_t7_the_limit_is_read_never_applied_and_the_map_ages():
    from core.risk_limits import DEFAULT_LIMITS
    assert te.theme_limit_pct() == DEFAULT_LIMITS["max_theme_weight_pct"] == 30.0
    tm = te.load()
    assert not te.stale(tm, tm.as_of + dt.timedelta(days=te.STALE_DAYS))
    assert te.stale(tm, tm.as_of + dt.timedelta(days=te.STALE_DAYS + 1)) and te.STALE_DAYS == 120
    src = Path(te.__file__).read_text(encoding="utf-8")
    assert src.isascii() and te.__version__ == "1.0.0" and "VERSION 1.0.0 (2026-12-05)" in src
    for bad in ("requests", "urllib", "os.environ", "gspread", "open("):
        assert bad not in src, bad                                              # one file read, nothing else
    assert ('("theme_exposure", "%s", "theme exposure")' % te.__version__
            in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8"))
