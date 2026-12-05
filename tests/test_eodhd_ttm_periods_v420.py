"""tests/test_eodhd_ttm_periods_v420.py - eodhd_provider 4.20.0 [TTM-PERIODS].

Twelve-month figures from the EODHD statements are summed over whole periods - four consecutive
quarters or two consecutive half-years, read from the period dates - instead of the first four
rows. Growth pairs a period with the same period a year earlier by date. Found by the deep audit
of 5 Dec 2026: on the archive, EODHD revenue_ttm was about 2x Yahoo's for half-year reporters
(median 1.95 on .L/.HK/.AX/.PA listings, about 1.9 on US-listed ADRs) and about 0.75x when a
quarter was missing.

  T1  pure helpers: cadence, whole-period sums and their reasons, the fiscal-year fallback, growth by date
  T2  the provider patch: quarters, half-years, an empty newest quarter, a gap inside the year
  T3  margins, free cash flow and the EPS proxy over the same periods
  T4  the switch: TFB_EODHD_TTM_STRICT=0 restores the 4.19.0 sums; the cache key segment
  T5  version and pin
"""
from __future__ import annotations

import asyncio
import datetime as _dt
from pathlib import Path

import pytest

from core.providers import eodhd_provider as ep

_REPO = Path(__file__).resolve().parents[1]
SYMBOL = "SYNTH.US"
TODAY = _dt.datetime.now(_dt.timezone.utc).date()


def day(n_days_ago: int) -> str:
    return (TODAY - _dt.timedelta(days=n_days_ago)).isoformat()


def rows(step_days: int, values, first_age: int = 40, **extra):
    """Statement rows keyed by period end, newest first; values None = the field is absent."""
    out = {}
    for i, v in enumerate(values):
        d = day(first_age + i * step_days)
        r = {"date": d}
        if v is not None:
            r["totalRevenue"] = v
        for k, vals in extra.items():
            if vals[i] is not None:
                r[k] = vals[i]
        out[d] = r
    return out


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("TFB_EODHD_UNIT_AWARE", "1")
    monkeypatch.setenv("TFB_MARGIN_PUBLISH", "off")
    monkeypatch.delenv("TFB_EODHD_TTM_STRICT", raising=False)
    monkeypatch.delenv("TFB_EODHD_ANALYST_TARGET", raising=False)


def fetch(monkeypatch, financials, highlights=None, shares=None):
    monkeypatch.setattr(ep.httpx, "AsyncClient", lambda **kwargs: object())
    client = ep.EODHDClient()

    async def request_json(path, params):
        return {"General": {"Code": "SYNTH", "Exchange": "US", "CurrencyCode": "USD"},
                "Highlights": highlights or {}, "SharesStats": shares or {},
                "Financials": financials}, None

    monkeypatch.setattr(client, "_request_json", request_json)
    patch, err = asyncio.run(client.fetch_fundamentals(SYMBOL))
    assert err is None
    return patch, client


def ttm_tags(patch):
    return [w for w in (patch.get("warnings") or []) if str(w).startswith(("eodhd_ttm:", "eodhd_fcf:"))] \
        if isinstance(patch.get("warnings"), list) else \
        [w for w in str(patch.get("warnings") or "").split(";") if w.strip().startswith(("eodhd_ttm:", "eodhd_fcf:"))]


def listified(node):
    return ep._listify_rows(node)


# ----------------------------------------------------------------------------- T1 pure helpers
def test_t1_cadence_from_period_dates():
    assert ep._statement_cadence(listified(rows(91, [1, 1, 1, 1, 1]))) == 4
    assert ep._statement_cadence(listified(rows(182, [1, 1, 1, 1]))) == 2
    assert ep._statement_cadence(listified(rows(365, [1, 1, 1]))) == 0          # annual rows are not periods
    assert ep._statement_cadence(listified(rows(91, [1]))) == 0                 # one row shows no cadence
    assert ep._statement_cadence([{"date": "not a date"}, {"x": 1}]) == 0


def test_t1_whole_period_sums_and_reasons():
    keys = ("totalRevenue",)
    v, end, basis = ep._ttm_from_periods(listified(rows(91, [10, 20, 30, 40, 50])), *keys)
    assert (v, basis, end.isoformat()) == (100.0, "4q", day(40))                # the latest four quarters
    v, _, basis = ep._ttm_from_periods(listified(rows(182, [10, 20, 30, 40])), *keys)
    assert (v, basis) == (30.0, "2h")                                           # two half-years, not four
    v, end, basis = ep._ttm_from_periods(listified(rows(91, [None, 10, 20, 30, 40])), *keys)
    assert (v, basis, end.isoformat()) == (100.0, "4q", day(131))               # an empty newest quarter is skipped
    assert ep._ttm_from_periods(listified(rows(91, [10, None, 30, 40, 50])), *keys)[2] == "gap"
    assert ep._ttm_from_periods(listified(rows(91, [10, 20, 30])), *keys)[2] == "short"
    assert ep._ttm_from_periods(listified(rows(91, [None, None, None])), *keys)[2] == "empty"
    assert ep._ttm_from_periods([], *keys)[2] == "cadence"
    irregular = listified(rows(91, [10, 20, 30, 40]))                            # a 200-day hole in a quarterly run
    irregular[2]["date"] = day(40 + 91 + 200)
    irregular[3]["date"] = day(40 + 91 + 291)
    assert ep._ttm_from_periods(irregular, *keys)[0] is None


def test_t1_fiscal_year_fallback_only_when_recent():
    q = listified(rows(91, [10, None, 30, 40]))                                  # gap -> no quarterly TTM
    y_recent = listified(rows(365, [400, 350], first_age=100))
    y_old = listified(rows(365, [400, 350], first_age=500))
    assert ep._ttm_value(q, y_recent, TODAY, "totalRevenue")[::2] == (400.0, "fy")
    v, end, basis = ep._ttm_value(q, y_old, TODAY, "totalRevenue")
    assert (v, end, basis) == (None, None, "none:gap")


def test_t1_growth_pairs_periods_by_date():
    keys = ("totalRevenue",)
    q = listified(rows(91, [120, 110, 105, 102, 100, 90]))
    assert ep._yoy_change(q, [], *keys) == pytest.approx(120 / 100 - 1)          # four quarters back, by date
    h = listified(rows(182, [130, 125, 100, 95]))
    assert ep._yoy_change(h, [], *keys) == pytest.approx(130 / 100 - 1)          # two half-years back, not four
    q_empty = listified(rows(91, [None, 110, 105, 102, 100, 90]))
    assert ep._yoy_change(q_empty, [], *keys) == pytest.approx(110 / 90 - 1)     # the same quarter a year earlier
    short = listified(rows(91, [120, 110, 105]))
    years = listified(rows(365, [400, 320], first_age=100))
    assert ep._yoy_change(short, years, *keys) == pytest.approx(400 / 320 - 1)   # falls back to the fiscal years
    loss = listified(rows(91, [10, 9, 8, 7, -5]))
    assert ep._yoy_change(loss, [], *keys) is None                               # growth over a loss has no meaning
    assert ep._yoy_change([], [], *keys) is None


def test_t1_a_missing_quarter_is_not_read_as_half_years():
    # Codex review of #1186: quarters with gaps (gaps 182, 91, 183, 91 days) are a quarterly
    # statement; the median gap must not make them half-years and sum two quarters as a year.
    ages = [40, 222, 313, 496, 587]
    q = [{"date": day(a), "totalRevenue": 100.0} for a in ages]
    assert ep._statement_cadence(q) == 4
    assert ep._ttm_from_periods(q, "totalRevenue")[2] == "gap"
    years = listified(rows(365, [400.0, 380.0], first_age=40))
    assert ep._ttm_value(q, years, TODAY, "totalRevenue")[::2] == (400.0, "fy")


def test_t1_a_figure_over_exactly_another_figures_periods():
    q = listified(rows(91, [10, 20, 30, 40, 50], grossProfit=[1, 2, 3, 4, 5]))
    y = listified(rows(365, [100, 90], first_age=100, grossProfit=[30, 20]))
    end_q = _dt.date.fromisoformat(day(40))
    assert ep._ttm_value_at(q, y, end_q, "4q", "grossProfit") == 10.0
    end_2 = _dt.date.fromisoformat(day(131))                                    # the window one quarter older
    assert ep._ttm_value_at(q, y, end_2, "4q", "grossProfit") == 14.0
    assert ep._ttm_value_at(q, y, _dt.date.fromisoformat(day(100)), "fy", "grossProfit") == 30.0
    assert ep._ttm_value_at(q, y, _dt.date.fromisoformat(day(465)), "fy", "grossProfit") == 20.0   # that year, not the newest
    assert ep._ttm_value_at(q, y, _dt.date.fromisoformat(day(101)), "fy", "grossProfit") is None
    assert ep._ttm_value_at(q, y, _dt.date.fromisoformat(day(41)), "4q", "grossProfit") is None   # no such period
    assert ep._ttm_value_at(q, y, end_q, "none:gap", "grossProfit") is None
    assert ep._ttm_value_at(q, y, None, "4q", "grossProfit") is None


# ----------------------------------------------------------------------------- T2 the provider patch
@pytest.mark.parametrize("case", ["quarters", "half_years", "empty_newest", "gap_with_year", "gap_without_year"])
def test_t2_revenue_ttm_and_growth(monkeypatch, case):
    if case == "quarters":
        fin = {"Income_Statement": {"quarterly": rows(91, [30, 25, 25, 20, 24])}}
        want_rev, want_growth, want_tags = 100.0, 30 / 24 - 1, []
    elif case == "half_years":                                 # a half-year reporter: 2 rows = 12 months
        fin = {"Income_Statement": {"quarterly": rows(182, [60, 50, 40, 45])}}
        want_rev, want_growth, want_tags = 110.0, 60 / 40 - 1, ["eodhd_ttm:2h"]
    elif case == "empty_newest":                               # the newest quarter is a placeholder
        fin = {"Income_Statement": {"quarterly": rows(91, [None, 25, 25, 20, 30, 20])}}
        want_rev, want_growth, want_tags = 100.0, 25 / 20 - 1, []
    elif case == "gap_with_year":                              # a quarter missing inside the year
        fin = {"Income_Statement": {"quarterly": rows(91, [30, None, 25, 20, 24]),
                                    "yearly": rows(365, [95, 80], first_age=100)}}
        want_rev, want_growth, want_tags = 95.0, 30 / 24 - 1, ["eodhd_ttm:fy"]
    else:
        fin = {"Income_Statement": {"quarterly": rows(91, [30, None, 25, 20, 24])}}
        want_rev, want_growth, want_tags = None, 30 / 24 - 1, ["eodhd_ttm:none:gap"]
    patch, _ = fetch(monkeypatch, fin)
    assert patch.get("revenue_ttm") == (pytest.approx(want_rev) if want_rev is not None else None)
    assert patch["revenue_growth_yoy"] == pytest.approx(want_growth)
    assert sorted(t for t in ttm_tags(patch) if t.startswith("eodhd_ttm:")) == want_tags


# ----------------------------------------------------------------------------- T3 same periods everywhere
def test_t3_margins_use_the_revenue_periods(monkeypatch):
    fin = {"Income_Statement": {"quarterly": rows(182, [60, 50, 40, 45], grossProfit=[30, 20, 10, 10],
                                                  operatingIncome=[12, 10, 8, 9], netIncome=[6, 5, 4, 4])}}
    patch, _ = fetch(monkeypatch, fin)
    assert patch["gross_margin"] == pytest.approx(50 / 110)
    assert patch["operating_margin"] == pytest.approx(22 / 110)
    assert patch["profit_margin"] == pytest.approx(11 / 110)
    receipt = patch["_margin_unit_basis"]["gross_margin"]
    assert receipt["source_field"] == "Financials.Income_Statement.quarterly:grossProfit_ttm/revenue_ttm"


def test_t3_a_numerator_over_other_periods_gives_no_computed_margin(monkeypatch):
    # gross profit is missing in the newest quarter, so its four quarters end a quarter earlier than revenue's
    fin = {"Income_Statement": {"quarterly": rows(91, [30, 25, 25, 20, 24], grossProfit=[None, 10, 10, 10, 10],
                                                  netIncome=[None, 2, 2, 2, 2])}}
    patch, _ = fetch(monkeypatch, fin)
    assert patch["revenue_ttm"] == pytest.approx(100.0)
    assert patch.get("gross_margin") is None
    assert patch.get("profit_margin") is None                                  # net income ends a quarter earlier too
    patch, _ = fetch(monkeypatch, fin, highlights={"GrossMargin": 0.42})       # the supplier figure still stands
    assert patch.get("gross_margin") is not None
    assert patch["_margin_unit_basis"]["gross_margin"]["source_field"] == "Highlights.GrossMargin"


def test_t3_fiscal_year_revenue_takes_its_numerators_from_the_same_year(monkeypatch):
    # Codex review of #1186: quarterly revenue has a gap (fiscal-year fallback) while gross profit,
    # operating income and net income are complete by quarter; the margins come from the same fiscal year.
    fin = {"Income_Statement": {
        "quarterly": rows(91, [30, None, 25, 20, 24], grossProfit=[9, 9, 9, 9, 9], operatingIncome=[4, 4, 4, 4, 4],
                          netIncome=[2, 2, 2, 2, 2]),
        "yearly": rows(365, [100, 80], first_age=100, grossProfit=[40, 30], operatingIncome=[15, 10],
                       netIncome=[8, 6])}}
    patch, _ = fetch(monkeypatch, fin)
    assert patch["revenue_ttm"] == pytest.approx(100.0)
    assert patch["gross_margin"] == pytest.approx(0.40)
    assert patch["operating_margin"] == pytest.approx(0.15)
    assert patch["profit_margin"] == pytest.approx(0.08)


def test_t3_annual_margins_name_the_yearly_statement(monkeypatch):
    fin = {"Income_Statement": {"quarterly": rows(91, [30, None, 25, 20, 24]),
                                "yearly": rows(365, [100, 80], first_age=100, grossProfit=[40, 30])}}
    patch, _ = fetch(monkeypatch, fin)
    assert patch["gross_margin"] == pytest.approx(0.40)
    assert patch["_margin_unit_basis"]["gross_margin"]["source_field"].startswith("Financials.Income_Statement.yearly:")


def test_t3_free_cash_flow_needs_capex_over_the_same_periods(monkeypatch):
    base = {"Income_Statement": {"quarterly": rows(91, [30, 25, 25, 20])}}
    cash = rows(91, [None] * 4, totalCashFromOperatingActivities=[10, 10, 10, 10],
                capitalExpenditures=[-3, -3, -3, -3])
    patch, _ = fetch(monkeypatch, dict(base, Cash_Flow={"quarterly": cash}))
    assert patch["free_cash_flow_ttm"] == pytest.approx(40 - 12)
    later_capex = rows(91, [None] * 5, totalCashFromOperatingActivities=[10, 10, 10, 10, None],
                       capitalExpenditures=[None, -3, -3, -3, -3])          # capex over other quarters than CFO
    patch, _ = fetch(monkeypatch, dict(base, Cash_Flow={"quarterly": later_capex}))
    assert patch.get("free_cash_flow_ttm") is None
    no_capex = rows(91, [None] * 4, totalCashFromOperatingActivities=[10, 10, 10, 10])
    patch, _ = fetch(monkeypatch, dict(base, Cash_Flow={"quarterly": no_capex}))
    assert patch.get("free_cash_flow_ttm") is None                             # was operating cash flow (40)
    assert "eodhd_fcf:no_capex" in ttm_tags(patch)


def test_t3_eps_proxy_and_roe_follow_the_twelve_months(monkeypatch):
    fin = {"Income_Statement": {"quarterly": rows(182, [60, 50, 40, 45], netIncome=[6, 5, 4, 4])},
           "Balance_Sheet": {"quarterly": {day(40): {"date": day(40), "totalStockholderEquity": 110.0}}}}
    patch, _ = fetch(monkeypatch, fin, shares={"SharesOutstanding": 11.0})
    # net income over the two half-years = 11, not 19 over four rows
    assert patch["eps_net_income_current_shares"] == pytest.approx(11 / 11.0)
    assert patch["roe"] == pytest.approx(11 / 110.0)


# ----------------------------------------------------------------------------- T4 the switch and the cache
def test_t4_switch_off_restores_the_legacy_sums(monkeypatch):
    monkeypatch.setenv("TFB_EODHD_TTM_STRICT", "0")
    fin = {"Income_Statement": {"quarterly": rows(182, [60, 50, 40, 45])}}
    patch, client = fetch(monkeypatch, fin)
    assert patch["revenue_ttm"] == pytest.approx(195.0)                          # four half-years: the old 2x
    assert patch.get("revenue_growth_yoy") is None                                # the old fifth-row rule: no fifth row
    assert not ttm_tags(patch)


def _cache_keys(client):
    store = getattr(client.fund_cache, "_data", None) or getattr(client.fund_cache, "_store", None) or {}
    return list(store.keys()) if hasattr(store, "keys") else []


@pytest.mark.parametrize("strict, segment", [("1", True), ("0", False)])
def test_t4_cache_key_segment(monkeypatch, strict, segment):
    monkeypatch.setenv("TFB_EODHD_TTM_STRICT", strict)
    seen = []
    monkeypatch.setattr(ep.httpx, "AsyncClient", lambda **kwargs: object())
    client = ep.EODHDClient()

    class Cache:
        async def get(self, key):
            seen.append(key)
            return None

        async def set(self, key, value, *a, **k):
            seen.append(key)

    async def request_json(path, params):
        return {"General": {"Code": "SYNTH", "Exchange": "US"}, "Financials": {}}, None

    monkeypatch.setattr(client, "fund_cache", Cache())
    monkeypatch.setattr(client, "_request_json", request_json)
    asyncio.run(client.fetch_fundamentals(SYMBOL))
    assert seen and all(k.startswith("f:eps_basis_v1:") and k.endswith(SYMBOL) for k in seen)
    assert all((":ttm1:" in k) is segment for k in seen)


# ----------------------------------------------------------------------------- T5 version and pin
def test_t5_version_and_pin():
    assert ep.PROVIDER_VERSION == "4.20.0"
    vd = (_REPO / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert "(\"core.providers.eodhd_provider\", \"PROVIDER_VERSION\", '4.20.0'," in vd
    assert ep._eodhd_ttm_strict_enabled() is True
