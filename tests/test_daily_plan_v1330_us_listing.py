"""daily_plan 1.33.0 [US-LISTING]: a name priced in US dollars is bought only as a US listing (the outside review of
8 Dec, CG-11). Invented names only, except the fixtures the older suites already use.

U1  not_us_listing: a USD symbol without '.US' is named; '.US', another currency, and off are ''
U2  decide(): a USD row on a foreign venue, a coin and a future wait with the reason; '.US' names are picked as before
U3  the knob, the workflow, the version and the pin
"""
from __future__ import annotations

from scripts import daily_plan as dp
from tests.test_daily_plan import CONF2, K, ROOT, _env, board, lots, qrow  # noqa: F401  (_env: autouse)


def test_u1_not_us_listing():
    on = {"us_listing": "on"}
    assert dp.not_us_listing("NBB.BH", "USD", on) == "priced in USD but not a US listing (NBB.BH)"
    assert dp.not_us_listing("IMX-USD", "usd", on) == "priced in USD but not a US listing (IMX-USD)"
    assert dp.not_us_listing("gc=f", "USD", on) == "priced in USD but not a US listing (gc=f)"
    assert dp.not_us_listing("AAA.US", "USD", on) == ""
    assert dp.not_us_listing("aaa.us", "USD", on) == ""
    assert dp.not_us_listing("BBOX.L", "GBX", on) == ""                       # another currency: not this rule
    assert dp.not_us_listing("2222.SR", "SAR", on) == ""
    assert dp.not_us_listing("NBB.BH", "USD", {"us_listing": "off"}) == ""
    assert dp.not_us_listing("NBB.BH", "USD", {}) == ""


def test_u2_decide_leaves_the_non_us_dollar_names_out():
    qual = [qrow(1, "FGN.VN", "Technology", 34.0, CONF2), qrow(2, "COIN-USD", "Financials", 33.0, CONF2),
            qrow(3, "TEN.US", "Energy", 32.0, CONF2)]
    src = [["Symbol", "Name", "Currency", "Sector", "Current Price", "Warnings"],
           ["FGN.VN", "Foreign", "USD", "Technology", "10.00", ""],
           ["COIN-USD", "A coin", "USD", "Financials", "2.00", ""],
           ["TEN.US", "Tsakos", "USD", "Energy", "25.00", ""]]
    k_on = K(ccy=["USD"], us_listing="on")
    got = dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([src]), {}, lots(), 33125.0, 2, k_on)
    assert [c["symbol"] for c in got["picks"]] == ["TEN.US"]
    waiting = {c["symbol"]: c["waiting"] for c in got["pipeline"]}
    assert waiting["FGN.VN"] == "priced in USD but not a US listing (FGN.VN)"
    assert waiting["COIN-USD"] == "priced in USD but not a US listing (COIN-USD)"
    off = dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([src]), {}, lots(), 33125.0, 2, K(ccy=["USD"]))
    assert "FGN.VN" in [c["symbol"] for c in off["picks"]]                    # 1.32.0: the currency alone


def test_u3_knob_workflow_version_pin(monkeypatch):
    import yaml
    assert dp.knobs()["us_listing"] == "off"
    monkeypatch.setenv("TFB_PLAN_US_LISTING", " ON ")
    assert dp.knobs()["us_listing"] == "on"
    monkeypatch.setenv("TFB_PLAN_US_LISTING", "observe")
    assert dp.knobs()["us_listing"] == "off"
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    env = [s for s in yaml.safe_load(raw)["jobs"]["daily_plan"]["steps"] if "daily_plan.py" in str(s.get("run", ""))][0]["env"]
    assert env["TFB_PLAN_US_LISTING"] == "${{ vars.TFB_PLAN_US_LISTING || 'on' }}"
    assert "# VERSION 1.30.0 (2026-12-08)" in raw
    assert dp.__version__ in ("1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.33.0 (2026-12-08): A NAME PRICED IN DOLLARS" in (dp.__doc__ or "")
    assert ('("daily_plan", "%s", "daily plan")' % dp.__version__
            in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8"))
    assert "tests/test_daily_plan_v1330_us_listing.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
