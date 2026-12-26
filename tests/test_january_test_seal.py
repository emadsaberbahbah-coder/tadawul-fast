"""january_test_seal 1.1.0 - the sealed snapshot of the January test.

Every symbol here is invented (ZQ...). No real share, book or ranking appears.

S1   the protocol file: frozen by its SHA-256, two cohorts of 20 NYSE sessions, books add up
S2   decide(): idle, dry run, seal, refused, never a second seal, cohort order
S3   numbers: zero and negative are values; the EPS record is the "+1y" one, under either key
S4   bar facts: 30-session dollar volume (a missing session is zero), momentum t-21 over t-126
S5   bar rules: bad price, spike and revert, an unadjusted split; a move that persists is kept
S6   the security contract: every rule, by its label
S7   the inputs: every rule, by its label; a zero estimate is covered
S8   one share class per issuer
S9   percentiles: (average rank - 0.5) / n, ties share
S10  sectors: the six with most covered names, alphabetical on a tie, fixed for the second cohort
S11  two per sector; ties go to the larger cap, then to ticker order
S12  a complete capture: counts, 12 and 12, the funnel adds up
S13  more than 1% failed names: not complete, nothing ranked; "no data" is not a failure
S14  a seal needs the cohort's price date and an end before the deadline
S15  run(): the seal is written last, appends only, and is never replaced
S16  run(): one dry run a day; a limited one does not count
S17  run(): the second cohort ranks inside the first seal's sectors
S18  the manifest: one byte form, one digest, no symbol in it
S19  the log names no symbol
S20  a seal that appears while a capture runs wins
S21  the live source: 404 is "no data", a refused request is retried then "failed", the key never comes back
S22  split events of a chart answer
S23  main(): the switch, --limit, a seal without --write
S24  the pin, the workflow and the append-only source
S25  v1.0.1: a section answered with a text is absent; the latest record of the period, never a stale one
S26  v1.0.1: an answer that cannot be read fails its own name only; a stop says where, and names no symbol
S27  v1.0.2: the issuer's country is the headquarters address; a foreign primary listing; an unverified zero
S28  v1.1.0: the calendar is NYSE's, to the last completed session, or nothing is read
S29  v1.1.0: an outage, a slow answer or a short read is never "no seal"
S30  v1.1.0: an attempt that failed while reading is proven incomplete: retried, and disclosed
S31  v1.1.0: the failure limit counts the names read, not the list
S32-S37 v1.1.0 (ChatGPT's Q-C2 rule and recheck): an interrupted attempt that cannot be proven incomplete makes the
     cohort inconclusive; inputs are stored and locked before ranking and a crash after the lock is finished from
     those inputs only; a lock that does not match is never sealed; a seal that cannot be read stops the run; an
     error answer is a failure
S38-S41 v1.1.0 (ChatGPT's second recheck): a failure after every name answered is inconclusive, one name short is
     retried; a resume only under the lock's own protocol and code; stored names must be the locked ranking; inner
     answer shapes; a seal only as its digest and identity say (S36)
S42-S43 v1.1.0 (third recheck): every column of a stored name is checked; an answer counts when it arrives
S44-S46 v1.1.0 (third recheck): raw answers re-hashed before a resume; nested errors; one protocol and code for both cohorts
S47-S51 v1.1.0 (fourth recheck): every write made once under a job-id chain; errors inside lists
S52  v1.1.1: a list on which most names lack a field that the rules read is a half-silent provider, not a capture;
     a list with too few names inside the band is a list with holes
"""
import datetime as dt
import inspect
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
import capture_safety as cs  # noqa: E402
import january_test_seal as jt  # noqa: E402

UTC = dt.timezone.utc
PRICE_DATE = "2026-12-31"
HOLIDAYS = {"2027-01-01", "2027-01-18", "2027-02-15"}
# the frozen protocol and the code that selects under it, by their bytes (see the two S1 tests)
PROTOCOL_SHA = "dce14b17f03f80628968af14f32b009562c1938d018097caf3c104f8ca9608b7"
CODE_SHA = "b06aa4708f5daa44aafcdffefec9460e50c8daa8e4aa514c74a39c1ae30448d2"


def proto(**over):
    p, _sha = jt.load_protocol()
    p = json.loads(json.dumps(p))
    p["universe"]["min_list_names"] = p["universe"]["min_band_names"] = 0       # 36 invented names, not 7,500
    p.update(over)
    return p


def sessions(n=300, last=PRICE_DATE):
    """NYSE's sessions (1.1.0: the calendar listing must hold exactly these)."""
    return cs.nyse_sessions(last, n)


SESS = sessions()


def mk_bars(far=40.0, near=50.0, vol=400000.0, sess=SESS, skip=()):
    """Flat at `far` until 21 sessions before the end, then flat at `near`."""
    cut = len(sess) - 1 - 21
    return [{"date": d, "open": c, "close": c, "adj_close": c, "volume": vol}
            for i, d in enumerate(sess) for c in [far if i < cut else near] if d not in skip]


def mk_fund(sector="Technology", industry="Software", cap=5e9, target=60.0, now=2.1, ago=2.0, analysts=5,
            issuer="0000000001", split=None, **general):
    g = {"Type": "Common Stock", "CountryISO": "US", "AddressData": {"Country": "United States"},
         "HomeCategory": "Domestic", "CurrencyCode": "USD", "Exchange": "NASDAQ",
         "PrimaryTicker": None, "CIK": issuer, "IsDelisted": False, "Sector": sector, "Industry": industry,
         "UpdatedAt": "2026-12-30"}
    g.update(general)
    trend = {"2027-12-31": {"date": "2027-12-31", "period": "+1y", "epsTrendCurrent": None if now is None else str(now),
                            "epsTrend90daysAgo": None if ago is None else str(ago),
                            "earningsEstimateNumberOfAnalysts": None if analysts is None else f"{analysts:.4f}"},
             "2027-03-31": {"date": "2027-03-31", "period": "+1q", "epsTrendCurrent": "9.9", "epsTrend90daysAgo": "9.9",
                            "earningsEstimateNumberOfAnalysts": "9.0000"}}
    return {"General": g, "Highlights": {"MarketCapitalization": cap}, "AnalystRatings": {"TargetPrice": target},
            "SplitsDividends": {"LastSplitDate": split}, "Earnings": {"Trend": trend}}


class Clock:
    def __init__(self, start, step=1.0):
        self.t, self.step = start, step

    def __call__(self):
        self.t += dt.timedelta(seconds=self.step)
        return self.t


class FakeSource:
    def __init__(self, bars, funds, cal=None, cutoff=None):
        self.b, self.f, self.cal, self.calls = bars, funds, cal if cal is not None else mk_bars(), []
        self.cutoff = cutoff                                   # a run before the last bar sees the bars to its own day

    def _cut(self, bars):
        return [b for b in bars if self.cutoff is None or b["date"] <= self.cutoff]

    def _ans(self, status, obj):
        return {"status": status, "text": json.dumps(obj) if status == "ok" else "", "http": 200, "tries": 1,
                "endpoint": "fake", "params": "{}", "started_at": "2026-12-31T22:00:00Z",
                "finished_at": "2026-12-31T22:00:01Z"}

    def bars(self, symbol):
        self.calls.append(("bars", symbol))
        if symbol == "SPY":
            return self._ans("ok", {"bars": self._cut(self.cal), "splits": []})
        v = self.b.get(symbol, "no_data")
        if isinstance(v, str):
            return self._ans(v, None)
        v = dict(v) if isinstance(v, dict) else {"bars": v, "splits": []}
        return self._ans("ok", dict(v, bars=self._cut(v["bars"])))

    def fundamentals(self, symbol):
        self.calls.append(("fundamentals", symbol))
        v = self.f.get(symbol, "no_data")
        return self._ans(v, None) if isinstance(v, str) else self._ans("ok", v)

    def parse_bars(self, text, now_ts):
        d = json.loads(text)
        return d["bars"], [tuple(x) for x in d.get("splits", [])]


SECTORS = (("Technology", 5), ("Healthcare", 5), ("Industrials", 4), ("Financial Services", 4),
           ("Consumer Cyclical", 4), ("Energy", 3), ("Basic Materials", 3), ("Real Estate", 6), ("Utilities", 2))
SIX = ["Healthcare", "Technology", "Consumer Cyclical", "Financial Services", "Industrials", "Basic Materials"]


def world():
    """36 invented names in nine sectors, every one inside the contract."""
    names, bars, funds, n = [], {}, {}, 0
    for si, (sector, count) in enumerate(SECTORS):
        for k in range(count):
            n += 1
            sym = f"ZQ{si}{k:02d}.US"
            names.append({"symbol": sym, "list_market_cap": 5e9 + n * 1e7, "list_price": 50.0})
            bars[sym] = mk_bars(far=40.0, near=40.0 + n * 0.25)
            funds[sym] = mk_fund(sector=sector, cap=5e9 + n * 1e7, target=60.0 + n, now=2.0 + n * 0.01,
                                 issuer=f"{n:010d}")
    return names, bars, funds


def run_capture(names, bars, funds, p=None, mode="dry_run", cohort=None, fixed=None, clock=None, limit=0, cal=None):
    src = FakeSource(bars, funds, cal)
    res = jt.capture(src, names, proto=p or proto(), mode=mode, cohort=cohort, fixed_sectors=fixed,
                     now_fn=clock or Clock(dt.datetime(2026, 12, 31, 22, 0, tzinfo=UTC)),
                     sleep=lambda s: None, limit=limit)
    return res, src


def row(res, sym):
    return next(r for r in res["rows"] if r["symbol"] == sym)


# --------------------------------------------------------------------------- S1
def test_s1_the_protocol_is_frozen_with_two_cohorts_of_twenty_sessions():
    p, digest = jt.load_protocol()
    assert p["status"] == "frozen" and p["version"] == "1.0.0"
    assert digest == PROTOCOL_SHA                                       # a registered file: never edited, not even its spaces
    assert digest == jt.sha(jt.PROTOCOL_PATH.read_bytes())
    assert [c["id"] for c in p["cohorts"]] == [1, 2]
    for c in p["cohorts"]:
        assert c["window_start"] == c["price_date"] + "T21:00:00Z"
        assert c["deadline"] == c["entry"] + "T12:30:00Z"
        d, n = dt.date.fromisoformat(c["entry"]), 0
        while d <= dt.date.fromisoformat(c["exit"]):
            n += d.weekday() < 5 and d.isoformat() not in HOLIDAYS
            d += dt.timedelta(days=1)
        assert n == 20
        assert c["price_date"] < c["entry"] < c["exit"] < c["reconcile_by"]
    b = p["books"]
    assert b["names"] == p["ranking"]["sectors"] * p["ranking"]["per_sector"] == 12
    assert abs(b["names"] * b["weight"] + b["cash"] - 1.0) < 1e-12
    assert p["result"]["pass_mean_excess_pp"] == 0.50 and b["cost_per_side"] == 0.003
    assert p["universe"]["excluded_sectors"] == ["Real Estate"]
    assert "Asset Management" in p["universe"]["excluded_industries"]


def test_s1_the_protocol_names_no_share():
    text = jt.PROTOCOL_PATH.read_text(encoding="utf-8")
    assert not re.search(r"\b[A-Z]{1,5}\.US\b", text)


# --------------------------------------------------------------------------- S2
def test_s1_the_selection_code_is_pinned_until_the_second_cohort_is_sealed():
    """The second cohort is refused under other bytes of the script than the first seal's (S46): a change of
    scripts/january_test_seal.py between 1 January and 2 February 2027 would lose it. Change this pin only before the
    first seal, or after the second."""
    assert jt.SCRIPT_SHA == CODE_SHA


def test_s1_the_dry_run_days_have_a_start_and_come_before_the_first_window():
    p, _ = jt.load_protocol()
    wf = (ROOT / ".github" / "workflows" / "january_test_seal.yml").read_text(encoding="utf-8")
    started = set()
    for minute, hours, days, month, dow in (c.split() for c in re.findall(r'cron: "([^"]+)"', wf)):
        assert minute.isdigit() and dow == "*"
        for part in days.split(","):
            lo, _, hi = part.partition("-")
            started |= {(int(month), d) for d in range(int(lo), int(hi or lo) + 1)}
    for day in p["dry_run_dates"]:
        d = dt.date.fromisoformat(day)
        assert (d.month, d.day) in started and day + "T23:59:59Z" < p["cohorts"][0]["window_start"]


def test_s2_decide():
    p = proto(status="draft")
    frozen = proto(status="frozen")
    at = lambda s: jt.parse_ts(s)  # noqa: E731
    assert jt.decide(p, at("2026-12-15T10:00:00Z"), [], False)[0] == "idle"
    assert jt.decide(p, at("2026-12-17T03:00:00Z"), [], False)[0] == "dry_run"
    assert jt.decide(p, at("2026-12-17T03:00:00Z"), [], True)[0] == "idle"
    assert jt.decide(p, at("2026-12-15T10:00:00Z"), [], False, forced="dry-run")[0] == "dry_run"
    # the window is [window_start, deadline)
    assert jt.decide(frozen, at("2026-12-31T20:59:59Z"), [], False)[0] == "idle"
    mode, cohort, _why = jt.decide(frozen, at("2026-12-31T21:00:00Z"), [], False)
    assert mode == "seal" and cohort["id"] == 1
    assert jt.decide(frozen, at("2027-01-04T12:29:59Z"), [], False)[0] == "seal"
    assert jt.decide(frozen, at("2027-01-04T12:30:00Z"), [], False)[0] == "idle"
    # a draft never seals; a seal is never replaced; the second cohort needs the first
    assert jt.decide(p, at("2027-01-02T00:00:00Z"), [], False)[0] == "refused"
    assert jt.decide(frozen, at("2027-01-02T00:00:00Z"), [1], False)[0] == "idle"
    assert jt.decide(frozen, at("2027-02-01T22:00:00Z"), [], False)[0] == "refused"
    mode, cohort, _why = jt.decide(frozen, at("2027-02-01T22:00:00Z"), [1], False)
    assert mode == "seal" and cohort["id"] == 2
    assert jt.decide(frozen, at("2027-02-01T22:00:00Z"), [1, 2], False)[0] == "idle"


# --------------------------------------------------------------------------- S3
def test_s3_zero_and_negative_are_values_absent_is_missing():
    assert jt.num("0") == 0.0 and jt.num(0) == 0.0 and jt.num("-1.5") == -1.5 and jt.num("0.0000") == 0.0
    for missing in (None, "", "NA", "nan", "inf", True, [], "1,2"):
        assert jt.num(missing) is None


def test_s3_the_eps_record_is_the_next_fiscal_year_under_either_key():
    obj = mk_fund(now=0, ago=-0.25, analysts=3, split="2025-03-31")
    a = jt.parse_fundamentals(obj, "+1y")
    assert (a["eps_now"], a["eps_90"], a["eps_analysts"]) == (0.0, -0.25, 3.0)
    assert a["eps_period"] == "+1y" and a["fiscal_end"] == "2027-12-31" and a["last_split_date"] == "2025-03-31"
    flat = dict(obj)
    flat["Earnings::Trend"] = flat.pop("Earnings")["Trend"]
    assert jt.parse_fundamentals(flat, "+1y") == a
    assert jt.parse_fundamentals({"General": {}}, "+1y")["eps_now"] is None
    assert jt.parse_fundamentals(None, "+1y")["sec_type"] is None
    gone = mk_fund()
    del gone["Earnings"]["Trend"]["2027-12-31"]
    b = jt.parse_fundamentals(gone, "+1y")
    assert b["eps_period"] is None and b["eps_now"] is None and b["fiscal_end"] is None


# --------------------------------------------------------------------------- S4
def test_s4_dollar_volume_counts_a_missing_session_as_zero():
    full = jt.bar_facts(mk_bars(far=50.0, near=50.0, vol=200000.0), [], SESS, PRICE_DATE, proto())
    assert full["dollar_volume"] == pytest.approx(50.0 * 200000.0) and full["bars_30"] == 30
    gap = jt.bar_facts(mk_bars(far=50.0, near=50.0, vol=200000.0, skip=(SESS[-5], SESS[-6], SESS[-7])), [], SESS,
                       PRICE_DATE, proto())
    assert gap["bars_30"] == 27 and gap["dollar_volume"] == pytest.approx(50.0 * 200000.0 * 27 / 30)


def test_s4_momentum_is_t_minus_21_over_t_minus_126():
    bars = mk_bars()
    for i, b in enumerate(bars):
        b["adj_close"] = 100.0 + i
    f = jt.bar_facts(bars, [], SESS, PRICE_DATE, proto())
    t = len(SESS) - 1
    assert f["momentum"] == pytest.approx((100.0 + t - 21) / (100.0 + t - 126) - 1.0)
    assert f["history"] == 300 and f["has_price_date"] and f["close"] == 50.0
    assert jt.bar_facts(mk_bars(skip=(SESS[t - 126],)), [], SESS, PRICE_DATE, proto())["momentum"] is None
    late = jt.bar_facts(mk_bars(skip=(PRICE_DATE,)), [], SESS, PRICE_DATE, proto())
    assert not late["has_price_date"] and late["close"] is None


def test_s5_a_session_of_the_history_window_with_no_bar_is_a_price_error():
    """The reader drops a bar whose close is missing, zero or negative, so the
    name's last 252 BARS would hide it: 299 bars still pass the history count."""
    t = len(SESS) - 1
    whole = jt.bar_facts(mk_bars(), [], SESS, PRICE_DATE, proto())
    assert whole["bar_error"] is None and whole["history"] == 300
    hole = jt.bar_facts(mk_bars(skip=(SESS[t - 60],)), [], SESS, PRICE_DATE, proto())
    assert hole["history"] == 299 and hole["bar_error"] == "price"
    edge = jt.bar_facts(mk_bars(skip=(SESS[t - 251],)), [], SESS, PRICE_DATE, proto())
    assert edge["bar_error"] == "price"                                # the first session of the window
    before = jt.bar_facts(mk_bars(skip=(SESS[t - 252],)), [], SESS, PRICE_DATE, proto())
    assert before["bar_error"] is None and before["history"] == 299    # one session earlier: outside it
    r = dict(BASE, **{k: hole[k] for k in ("history", "bar_error")})
    assert jt.eligibility_fail(r, proto()) == "bar_error_price"


# --------------------------------------------------------------------------- S5
def test_s5_bar_rules():
    ok = mk_bars(far=40.0, near=40.0)
    assert jt.bar_error(ok, [], 50.0) is None
    bad = mk_bars(far=40.0, near=40.0)
    bad[100]["adj_close"] = None
    assert jt.bar_error(bad, [], 50.0) == "price"
    spike = mk_bars(far=40.0, near=40.0)
    spike[100]["adj_close"] = 80.0                       # +100%, back the next session
    assert jt.bar_error(spike, [], 50.0) == "spike"
    gap = mk_bars(far=40.0, near=40.0)
    for b in gap[100:]:
        b["adj_close"] = 70.0                            # +75% that stays: a real move
    assert jt.bar_error(gap, [], 50.0) is None
    half = mk_bars(far=40.0, near=40.0)
    for b in half[150:]:
        b["adj_close"] = 20.0                            # a 2-for-1 the series did not absorb
    assert jt.bar_error(half, [(half[150]["date"], 2.0)], 50.0) == "split"
    assert jt.bar_error(ok, [(ok[150]["date"], 2.0)], 50.0) is None   # absorbed: no jump


# --------------------------------------------------------------------------- S6
BASE = {"symbol": "ZQ900.US", "list_market_cap": 5e9, "list_price": 50.0, "bars_status": "ok",
        "fundamentals_status": "ok", "sec_type": "Common Stock", "country": "United States", "currency": "USD",
        "exchange": "NYSE", "delisted": False, "primary_ticker": "ZQ900.US", "sector": "Technology",
        "industry": "Software", "has_price_date": True, "history": 252, "bar_error": None, "close": 10.0,
        "market_cap": 1e9, "bars_30": 25, "dollar_volume": 5e6}


@pytest.mark.parametrize("change,label", [
    ({}, None),
    ({"list_market_cap": 6.9e8}, "prescreen_cap"), ({"list_market_cap": 3.1e10}, "prescreen_cap"),
    ({"list_market_cap": None}, "prescreen_cap"), ({"list_price": 6.99}, "prescreen_price"),
    ({"bars_status": "failed"}, "request_failed_bars"), ({"fundamentals_status": "failed"}, "request_failed_fundamentals"),
    ({"fundamentals_status": "no_data"}, "no_fundamentals"), ({"bars_status": "no_data"}, "no_bars"),
    ({"sec_type": "ETF"}, "security_type"), ({"sec_type": "Preferred Stock"}, "security_type"),
    ({"country": "Canada"}, "country"), ({"country": "US"}, "country"), ({"country": None}, "country"),
    ({"currency": "CAD"}, "currency"), ({"exchange": "PINK"}, "exchange"),
    ({"exchange": "nasdaq"}, None), ({"delisted": True}, "delisted"),
    ({"primary_ticker": "ZQ901.US"}, None), ({"primary_ticker": None}, None),
    ({"primary_ticker": "6855.HK"}, "not_primary_ticker"), ({"primary_ticker": "zqn.as"}, "not_primary_ticker"),
    ({"sector": None}, "sector_missing"),
    ({"industry": "Asset Management"}, "industry_excluded"), ({"industry": "Shell Companies"}, "industry_excluded"),
    ({"has_price_date": False}, "no_bar_at_price_date"), ({"history": 251}, "history"),
    ({"bar_error": "spike"}, "bar_error_spike"), ({"close": 9.99}, "price_floor"),
    ({"market_cap": 9.9e8}, "cap_band"), ({"market_cap": 2.01e10}, "cap_band"), ({"market_cap": None}, "cap_band"),
    ({"bars_30": 24}, "liquidity_bars"), ({"dollar_volume": 4999999.0}, "liquidity"),
])
def test_s6_the_security_contract(change, label):
    assert jt.eligibility_fail(dict(BASE, **change), proto()) == label


# --------------------------------------------------------------------------- S7
COVER = dict(BASE, eps_now=2.1, eps_90=2.0, fiscal_end="2027-12-31", eps_analysts=3.0, last_split_date=None,
             momentum=0.1, target=12.0)


@pytest.mark.parametrize("change,label", [
    ({}, None),
    ({"sector": "Real Estate"}, "sector_excluded"),
    ({"eps_now": None}, "eps_missing"), ({"eps_90": None}, "eps_missing"), ({"fiscal_end": None}, "eps_missing"),
    ({"eps_now": 0.0}, "eps_zero_unverified"), ({"eps_90": 0.0}, "eps_zero_unverified"),
    ({"eps_now": 0.0, "eps_90": 0.0}, "eps_zero_unverified"), ({"eps_now": -1.2, "eps_90": 0.0}, "eps_zero_unverified"),
    ({"eps_now": -0.4, "eps_90": -0.9}, None), ({"eps_now": 2.0, "eps_90": 2.0}, None),
    ({"fiscal_end": "2026-12-31"}, "eps_stale"), ({"fiscal_end": "2026-06-30"}, "eps_stale"),
    ({"fiscal_end": "2027-01-01"}, None),
    ({"eps_analysts": 2.0}, "eps_analysts"), ({"eps_analysts": None}, "eps_analysts"),
    ({"last_split_date": "2026-11-20"}, "split_recent"), ({"last_split_date": "2026-09-22"}, "split_recent"),
    ({"last_split_date": "2026-09-21"}, None),
    ({"momentum": None}, "momentum_bars"), ({"momentum": 0.0}, None),
    ({"target": None}, "target_missing"), ({"target": 0.0}, "target_missing"),
])
def test_s7_the_inputs(change, label):
    r = dict(COVER, **change)
    assert jt.coverage_fail(r, proto(), "2026-12-31") == label
    if label is None:
        assert r["revision"] == pytest.approx((r["eps_now"] - r["eps_90"]) / r["close"])
        assert r["upside"] == pytest.approx(r["target"] / r["close"] - 1.0)


# --------------------------------------------------------------------------- S8
def test_s8_one_share_class_per_issuer():
    rows = [{"symbol": "ZQ1A.US", "fail": None, "issuer_number": "77", "dollar_volume": 6e6},
            {"symbol": "ZQ1B.US", "fail": None, "issuer_number": "77", "dollar_volume": 9e6},
            {"symbol": "ZQ2A.US", "fail": None, "issuer_number": "78", "dollar_volume": 1e6},
            {"symbol": "ZQ3A.US", "fail": "history", "issuer_number": "77", "dollar_volume": 9e9},
            {"symbol": "ZQ4A.US", "fail": None, "issuer_number": None, "dollar_volume": 1.0},
            {"symbol": "ZQ4B.US", "fail": None, "issuer_number": None, "dollar_volume": 2.0}]
    jt.share_classes(rows)
    assert [r["fail"] for r in rows] == ["share_class", None, None, "history", None, None]


# --------------------------------------------------------------------------- S9
def test_s9_percentiles():
    p = jt.percentiles({"a": 1.0, "b": 2.0, "c": 2.0, "d": 5.0})
    assert p == {"a": pytest.approx(0.125), "b": pytest.approx(0.5), "c": pytest.approx(0.5), "d": pytest.approx(0.875)}
    assert jt.percentiles({"x": 3.0}) == {"x": 0.5}
    assert jt.percentiles({}) == {}


# --------------------------------------------------------------------------- S10 / S11 / S12
def test_s12_a_complete_capture():
    names, bars, funds = world()
    res, src = run_capture(names, bars, funds)
    assert res["complete"] and res["reason"] is None and res["price_date"] == PRICE_DATE
    assert res["counts"] == {"screened": 36, "candidates": 36, "failed": 0, "unreadable": 0, "eligible": 36, "covered": 30,
                             "ranked": 25, "present": dict.fromkeys(jt.READ_FIELDS, 36)}
    assert res["sectors"] == SIX                                           # S10: counts, then the alphabet
    assert res["sector_counts"]["Energy"] == res["sector_counts"]["Basic Materials"] == 3
    assert "Real Estate" not in res["sector_counts"]
    assert sum(res["funnel"].values()) == 36
    assert res["funnel"] == {"ranked": 25, "sector_excluded": 6, "sector_not_chosen": 5}
    chal = [r for r in res["rows"] if r["sel_challenger"]]
    comp = [r for r in res["rows"] if r["sel_comparator"]]
    assert len(chal) == len(comp) == 12
    for book in (chal, comp):
        assert sorted({r["sector"] for r in book}) == sorted(SIX)
        assert all(sum(1 for r in book if r["sector"] == s) == 2 for s in SIX)
    # inside a sector the later names carry the larger factors, so they lead both books
    tech = sorted((r for r in res["rows"] if r["sector"] == "Technology"), key=lambda r: r["symbol"])
    assert [r["rank_challenger"] for r in tech] == [5, 4, 3, 2, 1]
    assert [r["sel_challenger"] for r in tech] == [False, False, False, True, True]
    assert tech[-1]["score_challenger"] == pytest.approx(0.9) and tech[0]["pct_upside"] == pytest.approx(0.1)
    assert ("bars", "SPY") == src.calls[0] and len(src.calls) == 1 + 2 * 36


def test_s10_fixed_sectors_are_reused():
    names, bars, funds = world()
    fixed = ["Energy", "Utilities", "Technology", "Healthcare", "Industrials", "Basic Materials"]
    res, _src = run_capture(names, bars, funds, fixed=fixed)
    assert res["sectors"] == fixed
    assert sum(1 for r in res["rows"] if r["sel_challenger"]) == 12
    assert {r["sector"] for r in res["rows"] if r["sel_comparator"]} == set(fixed)


def test_s11_ties_go_to_the_larger_cap_then_to_ticker_order():
    p = proto()
    group = [dict(symbol=s, sector="Technology", revision=0.01, momentum=0.1, upside=0.2, market_cap=c)
             for s, c in (("ZQB.US", 5e9), ("ZQA.US", 5e9), ("ZQC.US", 7e9), ("ZQD.US", 3e9))]
    jt.rank_and_select(group, ["Technology"], p)
    by = {r["symbol"]: r for r in group}
    assert [by[s]["rank_challenger"] for s in ("ZQC.US", "ZQA.US", "ZQB.US", "ZQD.US")] == [1, 2, 3, 4]
    assert [s for s, r in by.items() if r["sel_comparator"]] == ["ZQA.US", "ZQC.US"] or \
        sorted(s for s, r in by.items() if r["sel_comparator"]) == ["ZQA.US", "ZQC.US"]
    assert all(r["score_challenger"] == 0.5 for r in group)
    one = [dict(symbol="ZQE.US", sector="Energy", revision=0.0, momentum=0.0, upside=0.0, market_cap=1e9)]
    jt.rank_and_select(one, ["Energy", "Utilities"], p)                    # a thin sector: one slot stays cash
    assert one[0]["sel_challenger"] and one[0]["rank_comparator"] == 1


# --------------------------------------------------------------------------- S13
def test_s13_too_many_failed_names_is_not_a_capture_and_nothing_is_ranked():
    names, bars, funds = world()
    bars[names[0]["symbol"]] = "failed"
    res, _src = run_capture(names, bars, funds)
    assert not res["complete"] and "1 of 36 names failed" in res["reason"]
    assert res["counts"]["failed"] == 1 and res["counts"]["ranked"] == 0
    assert not any(r["sel_challenger"] or r["sel_comparator"] or r["ranked"] for r in res["rows"])
    assert row(res, names[0]["symbol"])["fail"] == "request_failed_bars"
    assert res["funnel"]["capture_incomplete"] == res["counts"]["covered"]


def test_s13_no_data_is_an_answer_not_a_failure():
    names, bars, funds = world()
    bars[names[0]["symbol"]] = "no_data"
    funds[names[1]["symbol"]] = "no_data"
    bars[names[2]["symbol"]] = []                                      # an answer with no bar in it
    funds[names[3]["symbol"]] = {}                                     # an empty answer
    res, _src = run_capture(names, bars, funds)
    assert res["complete"] and res["counts"]["failed"] == 0
    assert [row(res, names[i]["symbol"])["fail"] for i in range(4)] == ["no_bars", "no_fundamentals", "no_bars", "no_fundamentals"]


BAR_FIELDS = ("close", "dollar_volume", "bars_30", "history", "momentum")
GENERAL = {"sec_type": "Type", "currency": "CurrencyCode", "exchange": "Exchange", "sector": "Sector", "industry": "Industry",
           "issuer_number": "CIK"}
TREND = {"eps_now": "epsTrendCurrent", "eps_90": "epsTrend90daysAgo", "eps_analysts": "earningsEstimateNumberOfAnalysts"}


def _silent(fund, field, value=None):
    """One name's fundamentals with one field left empty (or filled with a zero), as a provider that answers and says
    nothing."""
    f = json.loads(json.dumps(fund))
    if field in GENERAL:
        f["General"][GENERAL[field]] = value
    elif field == "country":
        f["General"]["AddressData"]["Country"] = value
    elif field == "market_cap":
        f["Highlights"]["MarketCapitalization"] = value
    elif field == "target":
        f["AnalystRatings"]["TargetPrice"] = value
    elif field in TREND:
        f["Earnings"]["Trend"]["2027-12-31"][TREND[field]] = value
    else:
        assert field == "fiscal_end" and value is None
        f["Earnings"] = "NA"                                           # the whole record: its day is its key
    return f


@pytest.mark.parametrize("field,value", [(f, None) for f in jt.READ_FIELDS if f not in BAR_FIELDS]
                         + [(f, "0") for f in ("market_cap", "target", "eps_now", "eps_90", "eps_analysts")])
def test_s52_a_list_on_which_most_names_lack_a_field_is_not_a_capture(field, value):
    """1.1.1: an answer without data is valid for one name (S13), not for a list. The least is 80 % of the names read:
    of 36 names 29 are enough and 28 are not. A zero counts as absent: the provider fills zeros in."""
    gone = [field] if field != "fiscal_end" else ["eps_now", "eps_90", "eps_analysts", "fiscal_end"]
    for n_without, whole in ((0, True), (7, True), (8, False), (36, False)):
        names, bars, funds = world()
        for n in names[:n_without]:
            funds[n["symbol"]] = _silent(funds[n["symbol"]], field, value)
        res, src = run_capture(names, bars, funds)
        assert res["counts"]["present"] == {f: 36 - n_without * (f in gone) for f in jt.READ_FIELDS}
        assert res["complete"] is whole and res["counts"]["failed"] == 0 and len(src.calls) == 1 + 2 * 36
        if whole:
            assert res["reason"] is None and res["counts"]["ranked"] > 0
        else:
            assert res["reason"] == ("too few of the 36 names carry "
                                     + ", ".join(f"{f} ({36 - n_without})" for f in jt.READ_FIELDS if f in gone)
                                     + "; the least is 80%")
            assert res["counts"]["ranked"] == 0 and not any(r["sel_challenger"] or r["sel_comparator"] for r in res["rows"])


def test_s52_the_least_share_itself_is_enough_and_the_names_read_are_the_measure():
    names, bars, funds = world()
    for n in names[:7]:
        funds[n["symbol"]] = _silent(funds[n["symbol"]], "target")
    res, _src = run_capture(names, bars, funds, limit=35)              # 28 of 35 = 80 %
    assert res["complete"] and res["counts"]["present"]["target"] == 28
    names += [{"symbol": f"ZR{i:03d}.US", "list_market_cap": 1e8, "list_price": 5.0} for i in range(64)]
    res, _src = run_capture(names, bars, funds, limit=35)              # names outside the band are not read, nor counted
    assert res["complete"] and res["counts"]["screened"] == 100 and res["counts"]["candidates"] == 35


def test_s52_a_price_that_is_where_it_was_is_a_value():
    names, bars, funds = world()
    for n in names[:20]:
        bars[n["symbol"]] = mk_bars(far=50.0, near=50.0)
    res, _src = run_capture(names, bars, funds)
    assert res["complete"] and res["counts"]["present"]["momentum"] == 36 and row(res, names[0]["symbol"])["momentum"] == 0.0
    assert jt.there({"momentum": 0.0}, "momentum") and not jt.there({"momentum": None}, "momentum")
    assert not any(jt.there({f: 0.0}, f) for f in ("target", "market_cap", "eps_now", "eps_90", "eps_analysts", "close"))
    assert not jt.there({"sector": ""}, "sector") and not jt.there({}, "sector") and jt.there({"sector": "Energy"}, "sector")


def test_s52_price_histories_that_most_names_lack():
    names, bars, funds = world()
    for n in names[:8]:
        bars[n["symbol"]] = [b for b in bars[n["symbol"]] if b["date"] != PRICE_DATE]     # no bar at the price date
    for n in names[8:16]:
        bars[n["symbol"]] = "no_data"
    res, _src = run_capture(names, bars, funds)
    here = res["counts"]["present"]
    assert here["close"] == 20 and here["bars_30"] == here["dollar_volume"] == here["history"] == 28
    assert not res["complete"] and res["reason"].startswith("too few of the 36 names carry close (20), dollar_volume (28), bars_30 (28), ")


def test_s52_every_field_the_rules_read_is_guarded():
    """A rule that reads a new field adds it to READ_FIELDS, or names it here as one that may be empty."""
    src = "".join(inspect.getsource(f) for f in (jt.eligibility_fail, jt.coverage_fail, jt.share_classes))
    read = set(re.findall(r"\br(?:\.get\(|\[)\"([a-z0-9_]+)\"", src))
    may_be_empty = {"primary_ticker", "last_split_date", "delisted", "bar_error"}        # empty says something of its own
    of_ours = {"symbol", "fail", "revision", "upside", "has_price_date", "bars_status", "fundamentals_status"}
    assert read - may_be_empty - of_ours == set(jt.READ_FIELDS) and len(set(jt.READ_FIELDS)) == len(jt.READ_FIELDS) == 18


def test_s52_a_silent_answer_lacks_every_field_and_a_failed_request_is_named_first():
    names, bars, funds = world()
    for n in names[:8]:
        funds[n["symbol"]] = "no_data"
    res, _src = run_capture(names, bars, funds)
    assert res["counts"]["present"] == {f: 36 if f in BAR_FIELDS else 28 for f in jt.READ_FIELDS}
    assert not res["complete"] and res["reason"].count("(28)") == 13
    bars[names[20]["symbol"]] = "failed"                               # a request that failed is the graver reason
    res, _src = run_capture(names, bars, funds)
    assert res["reason"] == "1 of 36 names failed; the limit is 1.0%"


def test_s52_a_half_silent_window_is_read_again_and_the_next_whole_capture_is_the_seal(store, capsys):
    """Before the lock: the attempt has its end on record, nothing is locked, and the window goes on."""
    kept = dict(store.funds)
    for n in store.names[:20]:
        store.funds[n["symbol"]] = _silent(kept[n["symbol"]], "target")
    assert store.go("2026-12-31T22:00:00Z", write=True) == 1
    assert modes(store) == ["reserved", "seal"] and not any(a["sealed"] for a in store.tables[jt.TABLE_ATTEMPTS])
    (a,) = ends(store)
    assert a["reason"] == "too few of the 36 names carry target (16); the least is 80%" and not a["complete"]
    assert json.loads(a["manifest"])["counts"]["present"]["target"] == 16
    assert "carry target (16)" in capsys.readouterr().err
    store.funds.update(kept)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0
    first, second = ends(store)
    assert second["sealed"] and not first["sealed"]
    assert json.loads(second["manifest"])["window"] == {"earlier_incomplete": 1, "resumed": False}


def test_s52_a_list_with_holes_asks_for_no_name(store):
    names, bars, funds = world()
    p = proto()
    p["universe"]["min_band_names"] = 36
    res, src = run_capture(names, bars, funds, p=p, limit=5)           # the list is measured, not the limited run
    assert res["complete"] and len(src.calls) == 1 + 2 * 5
    names[3]["list_market_cap"], names[4]["list_price"] = None, None   # rows without their value or price
    res, src = run_capture(names, bars, funds, p=p)
    assert res["reason"] == "only 34 names of the list are inside the prescreen band; the least is 36"
    assert not res["complete"] and src.calls == [("bars", "SPY")] and res["counts"] == {"screened": 36, "candidates": 34}
    # inside a window: on record as incomplete, nothing locked, the next run reads again
    p["status"], store.names[0]["list_price"] = "frozen", None
    assert store.go("2026-12-31T22:00:00Z", p=p, write=True) == 1
    assert modes(store) == ["reserved", "seal"] and "inside the prescreen band" in ends(store)[0]["reason"]
    store.names[0]["list_price"] = 50.0
    assert store.go("2027-01-01T02:00:00Z", p=p, write=True) == 0 and ends(store)[1]["sealed"]


def test_s52_the_frozen_floors():
    p, _ = jt.load_protocol()
    assert p["universe"]["min_band_names"] == 1500 and p["universe"]["min_list_names"] == 3000
    assert p["capture"]["min_present_share"] == 0.80 and p["capture"]["max_failed_share"] == 0.01


def test_s13_a_short_list_and_a_silent_calendar_stop_before_any_name():
    names, bars, funds = world()
    p = proto()
    p["universe"]["min_list_names"] = 37
    res, src = run_capture(names, bars, funds, p=p)
    assert not res["complete"] and res["reason"] == "the universe list is short" and src.calls == []
    res, src = run_capture(names, bars, funds, cal=mk_bars()[:100])
    assert not res["complete"] and res["reason"] == "the calendar did not answer" and len(src.calls) == 1


# --------------------------------------------------------------------------- S14
def test_s14_a_seal_needs_the_cohorts_price_date_and_an_end_before_the_deadline():
    names, bars, funds = world()
    p = proto(status="frozen")
    c1, c2 = p["cohorts"]
    res, _ = run_capture(names, bars, funds, p=p, mode="seal", cohort=c1)
    assert res["complete"]
    res, _ = run_capture(names, bars, funds, p=p, mode="seal", cohort=c2)
    assert not res["complete"] and res["reason"] == "the price date found is 2026-12-31; the cohort's is 2027-02-01"
    slow = Clock(dt.datetime(2027, 1, 4, 12, 0, tzinfo=UTC), step=60.0)    # some 39 clock readings: past 12:30
    res, _ = run_capture(names, bars, funds, p=p, mode="seal", cohort=c1, clock=slow)
    assert not res["complete"] and res["reason"] == "the capture ended after the deadline"
    crawl = Clock(dt.datetime(2026, 12, 31, 22, 0, tzinfo=UTC), step=900.0)    # more than nine hours
    res, _ = run_capture(names, bars, funds, p=p, mode="dry_run", clock=crawl)
    assert not res["complete"] and "stopped reading after 2.5 hours (the limit)" in res["reason"]   # 1.1.0
    assert res["counts"]["candidates"] == 36 and "of 36 names read" in res["reason"]


# --------------------------------------------------------------------------- the archive, in memory
class Store:
    def __init__(self, names):
        self.names, self.tables, self.loads, self.hook = names, {}, [], None
        self.jobs, self.fail = {}, {}

    def table_exists(self, session, project, dataset, table):
        return table in self.tables

    def ensure_table(self, session, project, dataset, table, spec=None):
        assert spec is jt.TABLES[table]
        self.tables.setdefault(table, [])
        return True

    # 1.1.0: BigQuery's load jobs, by id. self.fail[table] lists what happens to that table's next loads:
    # "before" (the run dies before the write), "after" (the write is made, then the run dies), "delayed" (the client
    # times out; the job is still running and completes when it is next looked at), "failed" (the job ends in error)
    def _apply(self, table, rows):
        fields = {f["name"]: f for f in jt.TABLES[table][0]}
        for r in rows:
            assert set(r) <= set(fields), sorted(set(r) - set(fields))
            assert all(r.get(n) is not None for n, f in fields.items() if f["mode"] == "REQUIRED"), table
        self.tables[table].extend(json.loads(json.dumps(rows)))
        self.loads.append(table)
        if self.hook:
            self.hook(table)

    def job_get(self, session, project, location, job_id):
        j = self.jobs.get(job_id)
        if j is None:
            return None
        if j["state"] == "RUNNING":
            self._apply(j["table"], j["rows"])
            j["state"] = "DONE"
        out = {"status": {"state": j["state"]}, "statistics": {"load": {"outputRows": len(j["rows"])}}}
        if j.get("error"):
            out["status"]["errorResult"] = {"message": "failed"}
        return out

    def load_job(self, session, project, dataset, location, table, rows, job_id, sleep, clock):
        assert re.fullmatch(r"[A-Za-z0-9_-]{1,1024}", job_id), job_id
        if job_id in self.jobs:                                       # BigQuery: 409, the existing job is awaited
            return self.job_get(session, project, location, job_id)
        todo = self.fail.get(table) or []
        how = todo.pop(0) if todo else None
        if how == "before":
            raise RuntimeError("the runner died before the write")
        if how == "delayed":
            self.jobs[job_id] = {"state": "RUNNING", "table": table, "rows": rows}
            raise RuntimeError("load: the client timed out")
        if how == "failed":
            self.jobs[job_id] = {"state": "DONE", "table": table, "rows": rows, "error": True}
            return self.job_get(session, project, location, job_id)
        self._apply(table, rows)
        self.jobs[job_id] = {"state": "DONE", "table": table, "rows": rows}
        if how == "after":
            raise RuntimeError("the runner died after the write")
        return self.job_get(session, project, location, job_id)

    def run_query(self, session, project, location, sql):
        attempts = self.tables.get(jt.TABLE_ATTEMPTS, [])
        if sql.startswith("SELECT capture_id, mode"):                  # 1.1.0: the window's earlier attempts
            cid = int(re.search(r"cohort = (\d+)", sql).group(1))
            return [dict(a) for a in sorted(attempts, key=lambda a: a["started_at"]) if a["cohort"] == cid]
        if "TO_HEX(SHA256(payload))" in sql:                         # 1.1.0: a capture's raw answers, re-hashed
            want = re.search(r"capture_id = '([^']+)'", sql).group(1)
            return [{"grp": r["grp"], "symbol": r["symbol"], "status": r["status"],
                     "payload_sha256": r["payload_sha256"],
                     "ok": "true" if (r["payload"] is None and r["payload_sha256"] is None) or (
                         r["payload"] is not None and jt.sha(r["payload"].encode("utf-8")) == r["payload_sha256"])
                     else "false"}
                    for r in self.tables.get(jt.TABLE_RAW, []) if r["capture_id"] == want and r["grp"] != "inputs"]
        if "grp = 'inputs'" in sql:                                    # 1.1.0: the locked inputs of one capture
            want = re.search(r"capture_id = '([^']+)'", sql).group(1)
            return [{"payload": r["payload"], "payload_sha256": r["payload_sha256"]}
                    for r in self.tables.get(jt.TABLE_RAW, []) if r["capture_id"] == want and r["grp"] == "inputs"]
        if jt.TABLE_NAMES in sql and "WHERE capture_id = '" in sql:     # 1.1.0: a capture's stored names
            want = re.search(r"capture_id = '([^']+)'", sql).group(1)
            return [{k: (None if r.get(k) is None else str(r.get(k)).lower() if isinstance(r.get(k), bool)
                         else str(r.get(k))) for k in jt.NAME_FIELDS}        # BigQuery answers in text
                    for r in self.tables.get(jt.TABLE_NAMES, [])
                    if r["capture_id"] == want]
        if jt.UNIVERSE_TABLE in sql:
            return [{"symbol": n["symbol"], "cap": str(n["list_market_cap"]), "px": str(n["list_price"]),
                     "snap": "2026-12-30"} for n in self.names]
        if "COUNT(*)" in sql:
            day = re.search(r"DATE '(\d{4}-\d{2}-\d{2})'", sql).group(1)
            n = sum(1 for a in attempts if a["mode"] == "dry_run" and a["complete"] and a["started_at"].startswith(day)
                    and not str(a.get("reason") or "").startswith("limited"))
            return [{"n": str(n)}]
        return [{"capture_id": a["capture_id"], "cohort": str(a["cohort"]), "manifest": a["manifest"],
                 "manifest_sha256": a.get("manifest_sha256")} for a in attempts
                if a["sealed"] and a["complete"] and a["mode"] == "seal"]


def ends(store, mode="seal"):
    """The rows of jt_capture_attempts that end a capture (1.1.0 adds 'reserved' and 'locked' rows)."""
    return [a for a in store.tables.get(jt.TABLE_ATTEMPTS, []) if a["mode"] == mode]


def modes(store):
    return [a["mode"] for a in store.tables.get(jt.TABLE_ATTEMPTS, [])]


@pytest.fixture()
def store(monkeypatch):
    names, bars, funds = world()
    st = Store(names)
    monkeypatch.setattr(asd, "ensure_table", st.ensure_table)
    monkeypatch.setattr(jt, "_job_get", st.job_get)
    monkeypatch.setattr(jt, "_load_job", st.load_job)
    for name in ("table_exists", "run_query", "load"):               # 1.1.0: never these three again
        monkeypatch.setattr(asd, name, lambda *a, **k: pytest.fail("the old archive reader was used"))
    monkeypatch.setattr(cs, "table_present", st.table_exists)
    monkeypatch.setattr(cs, "query_all", lambda s_, p_, l_, sql, **k: st.run_query(s_, p_, l_, sql))
    st.bars, st.funds, st.sources, st.cutoff = bars, funds, [], None

    def source_for(_proto):
        st.sources.append(FakeSource(st.bars, st.funds, cutoff=st.cutoff))
        return st.sources[-1]

    def go(when, p=None, **kw):
        p = p or proto(status="frozen")
        st.cutoff = min(PRICE_DATE, cs.last_completed_session(jt.parse_ts(when)))
        kw.setdefault("proto_sha", "ab" * 32)
        return jt.run(None, source_for, proto=p, project="p", dataset="d", location="US",
                      now_fn=Clock(jt.parse_ts(when)), sleep=lambda s: None, run_id="77", commit="c0ffee", **kw)

    st.go = go
    return st


# --------------------------------------------------------------------------- S15
def test_s15_the_seal_is_written_last_appended_and_never_replaced(store, capsys):
    assert store.go("2026-12-31T22:00:00Z") == 2                       # a seal needs --write
    assert store.tables == {} and store.sources == []
    assert store.go("2026-12-31T22:00:00Z", write=True) == 0
    # 1.1.0: reserved before any request, the inputs stored and locked before any ranking, the seal last
    assert store.loads == [jt.TABLE_ATTEMPTS, jt.TABLE_RAW, jt.TABLE_ATTEMPTS, jt.TABLE_NAMES, jt.TABLE_ATTEMPTS]
    res_row, lock, a = store.tables[jt.TABLE_ATTEMPTS]
    assert (res_row["mode"], lock["mode"], a["mode"]) == ("reserved", "locked", "seal")
    assert res_row["capture_id"] == lock["capture_id"] == a["capture_id"] and res_row["cohort"] == lock["cohort"] == 1
    assert not res_row["complete"] and not res_row["sealed"] and res_row["manifest"] is None
    assert lock["complete"] and not lock["sealed"] and lock["manifest_sha256"] == jt.sha(lock["manifest"].encode("utf-8"))
    inputs = [r for r in store.tables[jt.TABLE_RAW] if r["grp"] == "inputs"]
    assert len(inputs) == 1 and json.loads(lock["manifest"])["inputs_sha256"] == inputs[0]["payload_sha256"]
    assert inputs[0]["payload_sha256"] == jt.sha(inputs[0]["payload"].encode("utf-8"))
    assert not any(n["symbol"].split(".")[0] in lock["manifest"] for n in store.names)   # the lock names no share
    assert json.loads(a["manifest"])["window"] == {"earlier_incomplete": 0, "resumed": False}
    assert a["sealed"] and a["complete"] and a["mode"] == "seal" and a["cohort"] == 1 and a["price_date"] == PRICE_DATE
    assert (a["screened"], a["candidates"], a["failed"], a["eligible"], a["covered"], a["ranked"]) == (36, 36, 0, 36, 30, 25)
    assert a["protocol_sha256"] == "ab" * 32 and a["script_version"] == jt.__version__ and a["code_commit"] == "c0ffee"
    assert a["manifest_sha256"] == jt.sha(a["manifest"].encode("utf-8"))
    assert f"manifest sha256 {a['manifest_sha256']}" in capsys.readouterr().err
    assert len(store.tables[jt.TABLE_RAW]) == 1 + 2 * 36 + 1 and len(store.tables[jt.TABLE_NAMES]) == 36   # + inputs
    assert {r["capture_id"] for t in (jt.TABLE_RAW, jt.TABLE_NAMES) for r in store.tables[t]} == {a["capture_id"]}
    raw = store.tables[jt.TABLE_RAW][1]
    assert raw["payload_sha256"] == jt.sha(raw["payload"].encode("utf-8")) and raw["grp"] == "bars"
    assert sum(1 for r in store.tables[jt.TABLE_NAMES] if r["sel_challenger"]) == 12
    # the next run of the window reads nothing and writes nothing
    before = json.dumps(store.tables, sort_keys=True)
    assert store.go("2027-01-02T09:00:00Z", write=True) == 0
    assert len(store.sources) == 1 and json.dumps(store.tables, sort_keys=True) == before


def test_s15_a_draft_protocol_never_seals(store):
    assert store.go("2026-12-31T22:00:00Z", p=proto(status="draft"), write=True) == 1
    assert store.tables == {} and store.sources == []


def test_s15_an_incomplete_capture_is_recorded_and_the_next_run_tries_again(store):
    sym = store.names[0]["symbol"]
    store.bars[sym] = "failed"
    assert store.go("2026-12-31T22:00:00Z", write=True) == 1
    assert modes(store) == ["reserved", "seal"]                        # incomplete: no lock, its end recorded
    (a,) = ends(store)
    assert not a["sealed"] and not a["complete"] and "names failed" in a["reason"]
    assert not any(r["sel_challenger"] for r in store.tables[jt.TABLE_NAMES])
    store.bars[sym] = mk_bars(far=40.0, near=40.25)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0
    first, second = ends(store)
    assert second["sealed"] and second["capture_id"] != first["capture_id"]
    assert json.loads(second["manifest"])["window"] == {"earlier_incomplete": 1, "resumed": False}   # disclosed


# --------------------------------------------------------------------------- S16
def test_s16_one_dry_run_a_day_and_a_limited_one_does_not_count(store, capsys):
    p = proto()
    assert store.go("2026-12-17T03:00:00Z", p=p) == 0                   # no --write: read, nothing loaded
    assert store.tables == {} and "nothing was loaded" in capsys.readouterr().err
    assert store.go("2026-12-17T04:00:00Z", p=p, forced="dry-run", write=True, limit=5) == 0
    (lim,) = ends(store, "dry_run")                                     # 1.1.0: a dry run rehearses the seal's rows
    assert modes(store) == ["reserved", "locked", "dry_run"] and all(a["cohort"] is None for a in store.tables[jt.TABLE_ATTEMPTS])
    assert lim["mode"] == "dry_run" and not lim["sealed"] and lim["reason"] == "limited to 5 names"
    assert lim["candidates"] == 5 and lim["cohort"] is None
    assert sum(1 for r in store.tables[jt.TABLE_NAMES] if r["first_failing_rule"] == "outside_limit") == 31
    assert store.go("2026-12-17T05:00:00Z", p=p, write=True) == 0       # the limited one did not count
    full = ends(store, "dry_run")[1]
    assert full["complete"] and not full["sealed"] and full["reason"] is None and full["candidates"] == 36
    n = len(store.sources)
    assert store.go("2026-12-17T15:00:00Z", p=p, write=True) == 0       # today's is done: idle
    assert len(store.sources) == n and len(ends(store, "dry_run")) == 2
    assert store.go("2026-12-20T03:00:00Z", p=p, write=True) == 0       # not a dry-run date: idle
    assert len(store.sources) == n


# --------------------------------------------------------------------------- S17
def test_s17_the_second_cohort_ranks_inside_the_first_seals_sectors(store):
    assert store.go("2027-02-01T22:00:00Z", write=True) == 1            # no first seal: refused
    assert store.sources == []
    assert store.go("2026-12-31T22:00:00Z", write=True) == 0
    first = json.loads(ends(store)[0]["manifest"])
    assert first["sectors"] == SIX
    # by February the counts have moved: Energy now has more covered names than Basic Materials
    for n in store.names:
        if store.funds[n["symbol"]]["General"]["Sector"] == "Basic Materials":
            store.funds[n["symbol"]]["AnalystRatings"]["TargetPrice"] = None
    feb = sessions(last="2027-02-01")
    for sym in list(store.bars):
        store.bars[sym] = mk_bars(far=40.0, near=41.0, sess=feb)
    store.sources.clear()

    def source_for(_p):
        store.sources.append(FakeSource(store.bars, store.funds, cal=mk_bars(sess=feb)))
        return store.sources[-1]

    rc = jt.run(None, source_for, proto=proto(status="frozen"), proto_sha="ab" * 32, project="p", dataset="d",
                location="US", write=True, now_fn=Clock(jt.parse_ts("2027-02-01T22:00:00Z")), sleep=lambda s: None)
    assert rc == 0
    second = ends(store)[1]
    assert modes(store) == ["reserved", "locked", "seal"] * 2
    m = json.loads(second["manifest"])
    assert second["sealed"] and second["cohort"] == 2 and m["sectors"] == SIX and m["price_date"] == "2027-02-01"
    assert m["sector_counts"].get("Basic Materials") is None and m["selected"]["challenger"] == 10


# --------------------------------------------------------------------------- S18 / S19
def test_s18_the_manifest_has_one_byte_form_and_no_symbol(store, capsys):
    assert jt.canonical({"b": 1, "a": [1.5, "é"]}) == '{"a":[1.5,"é"],"b":1}'.encode("utf-8")
    assert store.go("2026-12-31T22:00:00Z", write=True) == 0
    (a,) = ends(store)
    m = json.loads(a["manifest"])
    assert jt.canonical(m).decode("utf-8") == a["manifest"]
    assert set(m["digests"]) == {"raw", "names", "rankings", "selections"}
    assert all(re.fullmatch(r"[0-9a-f]{64}", d) for d in m["digests"].values())
    assert m["selected"] == {"challenger": 12, "comparator": 12, "shared": 12}
    assert m["protocol_status"] == "frozen" and m["mode"] == "seal" and m["cohort"] == 1
    assert m["universe_snapshot"] == "2026-12-30" and m["counts"]["covered"] == 30
    log = capsys.readouterr().err
    for n in store.names:                                               # S19
        base = n["symbol"].split(".")[0]
        assert base not in a["manifest"] and base not in log
    assert "books: challenger 12, comparator 12, shared 12" in log and "sectors: Healthcare 5, Technology 5" in log


def test_s18_the_digests_follow_the_content():
    names, bars, funds = world()
    p = proto()

    def digests(b, f):
        res, _ = run_capture(names, b, f, p=p)
        rows = [jt.name_row(r, "id-1", "2026-12-31") for r in res["rows"]]
        return jt.build_manifest(res, proto=p, proto_sha="00", capture_id="id-1", mode="dry_run", cohort=None,
                                 names=rows, universe_snapshot=None, commit="")["digests"]

    one, two = digests(bars, funds), digests(bars, funds)
    assert one == two
    moved = json.loads(json.dumps(funds))
    last = names[4]["symbol"]                                           # the leader of its sector loses its target edge
    moved[last]["AnalystRatings"]["TargetPrice"] = 1.0
    three = digests(bars, moved)
    assert three["selections"] != one["selections"] and three["rankings"] != one["rankings"]
    assert three["raw"] != one["raw"] and three["names"] != one["names"]


# --------------------------------------------------------------------------- S20
OTHER = jt.canonical({"capture_id": "jt-other", "cohort": 1, "mode": "seal", "sectors": SIX}).decode("utf-8")


def test_s20_a_seal_that_appears_while_a_capture_runs_wins(store):
    def other_run_seals(table):
        if table == jt.TABLE_NAMES and not any(a["mode"] == "seal" for a in store.tables.get(jt.TABLE_ATTEMPTS, [])):
            store.tables.setdefault(jt.TABLE_ATTEMPTS, []).append(
                {"capture_id": "jt-other", "mode": "seal", "cohort": 1, "complete": True, "sealed": True,
                 "manifest": OTHER, "manifest_sha256": jt.sha(OTHER.encode("utf-8")),
                 "started_at": "2026-12-31T21:30:00Z", "reason": None})

    store.hook = other_run_seals
    assert store.go("2026-12-31T22:00:00Z", write=True) == 0
    reserved, lock, other, mine = store.tables[jt.TABLE_ATTEMPTS]
    assert (reserved["mode"], lock["mode"]) == ("reserved", "locked") and reserved["capture_id"] == mine["capture_id"]
    assert other["capture_id"] == "jt-other" and mine["complete"] and not mine["sealed"]
    assert mine["reason"] == "a seal appeared while this capture ran; this one is not the seal"


# --------------------------------------------------------------------------- S21 / S22
class Resp:
    def __init__(self, body):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return self.body.encode("utf-8")


def live(script):
    seen, naps = [], []

    def opener(req, timeout):
        seen.append(req.full_url)
        step = script[min(len(seen) - 1, len(script) - 1)]
        if isinstance(step, int):
            raise urllib.error.HTTPError(req.full_url, step, "x", {}, io.BytesIO(b""))
        if isinstance(step, Exception):
            raise step
        return Resp(step)

    src = jt.LiveSource("SECRETKEY", proto(), opener=opener, sleep=naps.append,
                        now_fn=lambda: dt.datetime(2026, 12, 31, 22, 0, tzinfo=UTC))
    return src, seen, naps


def test_s21_the_live_source():
    src, seen, naps = live(['{"General": {"Code": "ZQ001"}}'])
    a = src.fundamentals("ZQ001.US")
    assert a["status"] == "ok" and a["tries"] == 1 and a["text"] == '{"General": {"Code": "ZQ001"}}' and naps == []
    assert "fundamentals/ZQ001.US?" in seen[0] and "filter=General%2CHighlights" in seen[0]
    assert "SECRETKEY" in seen[0] and "SECRETKEY" not in json.dumps(a)
    assert json.loads(a["params"]) == {"filter": proto()["fields"]["fundamentals_filter"]}

    src, seen, naps = live([404])
    a = src.fundamentals("ZQ001.US")
    assert (a["status"], a["tries"], a["http"], a["text"]) == ("no_data", 1, 404, "") and naps == []

    src, seen, naps = live([500])
    a = src.fundamentals("ZQ001.US")
    assert (a["status"], a["tries"], a["http"]) == ("failed", 3, 500) and naps == [1.5, 3.0, 4.5]

    src, seen, naps = live([TimeoutError("SECRETKEY in a url"), "not json", '{"General": {"Type": "Common Stock"}}'])
    a = src.fundamentals("ZQ001.US")
    assert (a["status"], a["tries"]) == ("ok", 3) and "SECRETKEY" not in json.dumps(a)

    # 1.1.0 (ChatGPT): an error answer with HTTP 200 is retried and then failed, never "ok"
    src, seen, naps = live(['{"error": "quota"}', '{"ok": 1}', '{"error": "quota"}'])
    a = src.fundamentals("ZQ001.US")
    assert (a["status"], a["tries"], a["text"]) == ("failed", 3, "") and naps == [1.5, 3.0, 4.5]
    src, seen, naps = live(['{"chart": {"result": null, "error": {"code": "Too Many Requests"}}}'] * 6)
    assert src.bars("ZQ001.US")["status"] == "failed"
    with pytest.raises(ValueError, match="error answer"):
        src.parse_bars('{"chart": {"result": null, "error": {"code": "x"}}}', 0)

    src, seen, naps = live([429, '{"chart": {"result": [{"meta": {}}], "error": null}}'])
    a = src.bars("ZQ001.US")                                            # the second host answers
    assert a["status"] == "ok" and a["tries"] == 2 and naps == []
    assert seen[0].startswith("https://query1.") and seen[1].startswith("https://query2.") and "/chart/ZQ001?" in seen[0]
    assert src.parse_bars(a["text"], 0) == ([], [])
    p = json.loads(a["params"])
    assert p["interval"] == "1d" and p["period2"] - p["period1"] == 421 * 86400


def test_s22_split_events():
    ts = int(dt.datetime(2026, 6, 15, 13, 30, tzinfo=UTC).timestamp())
    payload = {"chart": {"result": [{"events": {"splits": {
        "a": {"date": ts, "numerator": 2, "denominator": 1}, "b": {"date": ts + 86400, "numerator": 1, "denominator": 10},
        "c": {"date": ts, "numerator": 1, "denominator": 1}, "d": {"date": "x"}}}}]}}
    assert jt.yahoo_splits(payload) == [("2026-06-15", 2.0), ("2026-06-16", 0.1)]
    assert jt.yahoo_splits({}) == [] and jt.yahoo_splits({"chart": {"result": None}}) == []


# --------------------------------------------------------------------------- S23
def test_s23_main(monkeypatch, capsys):
    def boom(*a, **k):
        raise AssertionError("nothing may be read")

    monkeypatch.setenv("TFB_JT_SEAL", "off")
    assert jt.main([], session=object(), source_for=boom) == 0
    assert "TFB_JT_SEAL is off" in capsys.readouterr().err
    monkeypatch.setenv("TFB_JT_SEAL", "on")
    assert jt.main(["--limit", "5"], session=object(), source_for=boom) == 2
    monkeypatch.delenv("EODHD_API_KEY", raising=False)
    assert jt.main([], session=object()) == 2
    assert "EODHD_API_KEY is missing" in capsys.readouterr().err


def test_s23_main_keeps_the_key_out_of_the_log(monkeypatch, capsys):
    monkeypatch.setenv("TFB_JT_SEAL", "on")
    monkeypatch.setenv("EODHD_API_KEY", "SECRETKEY")

    def broken(*a, **k):
        raise RuntimeError("GET https://x/?api_token=SECRETKEY failed")

    monkeypatch.setattr(cs, "table_present", broken)
    assert jt.main([], session=object(), source_for=lambda p: None) == 1
    err = capsys.readouterr().err
    assert "stopped: RuntimeError" in err and "SECRETKEY" not in err


# --------------------------------------------------------------------------- S24
def test_s24_pin_workflow_and_append_only_source():
    assert jt.__version__ == "1.1.1"
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("january_test_seal", "1.1.1",' in pins
    src = (ROOT / "scripts" / "january_test_seal.py").read_text(encoding="utf-8")
    for word in ("WRITE_TRUNCATE", "DELETE FROM", "DROP TABLE", "TRUNCATE TABLE", "CREATE OR REPLACE"):
        assert word not in src
    assert src.count('"writeDisposition": "WRITE_APPEND"') == 1 and "asd.load(" not in src   # one loader, appends only
    wf = (ROOT / ".github" / "workflows" / "january_test_seal.yml").read_text(encoding="utf-8")
    crons = re.findall(r'cron: "([^"]+)"', wf)
    assert len(crons) == len(set(crons)) >= 6
    days = {(c.split()[2], c.split()[3]) for c in crons}
    assert {("31", "12"), ("4", "1"), ("1", "2"), ("2", "2")} <= days   # both windows, to their last morning
    assert any(d == "16-19" and m == "12" for d, m in days)             # the dry-run dates
    assert "scripts/january_test_seal.py" in wf and "--write" in wf
    assert "contents: read" in wf and "actions: write" not in wf and "contents: write" not in wf
    assert "cancel-in-progress: false" in wf
    for schema, part, cluster, _desc in jt.TABLES.values():
        names = [f["name"] for f in schema]
        assert len(names) == len(set(names)) and set(cluster) <= set(names) and (part is None or part in names)
    # the loader refuses a table whose columns differ, so the columns are pinned: change them only with new tables
    cols = {t: [f["name"] + ":" + f["type"] + ":" + f["mode"] for f in spec[0]] for t, spec in jt.TABLES.items()}
    assert jt.sha(jt.canonical(cols)) == "79abd35ce281e87b8f7cb103935a7c1a8815a35e872321f04759022a57b14fad"


# --------------------------------------------------------------------------- S25
def test_s25_a_section_answered_with_a_text_is_absent():
    """What stopped the first live dry run: the provider answers a filtered
    section it does not hold with the text "NA", not with an empty object."""
    obj = mk_fund()
    for key in ("AnalystRatings", "SplitsDividends", "Highlights"):
        obj[key] = "NA"
    a = jt.parse_fundamentals(obj, "+1y")
    assert a["target"] is None and a["last_split_date"] is None and a["market_cap"] is None
    assert a["sec_type"] == "Common Stock" and a["eps_now"] == 2.1
    for trend in ("NA", None, 7, [], ["NA"], {"2027-12-31": "NA"}):
        b = jt.parse_fundamentals({"General": "NA", "Earnings::Trend": trend}, "+1y")
        assert b["eps_now"] is None and b["eps_period"] is None and b["sec_type"] is None
    assert jt.parse_fundamentals({"Earnings": "NA"}, "+1y")["fiscal_end"] is None
    assert jt.parse_fundamentals("NA", "+1y")["country"] is None


def test_s25_the_latest_record_of_the_period_is_the_record():
    """The provider keeps old records under their old period codes."""
    rec = lambda end, now: {"date": end, "period": "+1y", "epsTrendCurrent": now,  # noqa: E731
                            "epsTrend90daysAgo": "1.0", "earningsEstimateNumberOfAnalysts": "4"}
    trend = {"2024-12-31": rec("2024-12-31", "9.0"), "2027-12-31": rec("2027-12-31", "3.0"),
             "2025-12-31": rec("2025-12-31", "8.0"), "bad": rec(None, "7.0"),
             "2028-03-31": dict(rec("2028-03-31", "6.0"), period="+1q")}
    a = jt.parse_fundamentals({"Earnings::Trend": trend}, "+1y")
    assert (a["fiscal_end"], a["eps_now"]) == ("2027-12-31", 3.0)
    a = jt.parse_fundamentals({"Earnings": {"Trend": list(trend.values())}}, "+1y")
    assert (a["fiscal_end"], a["eps_now"]) == ("2027-12-31", 3.0)
    only_old = jt.parse_fundamentals({"Earnings::Trend": {"2024-12-31": rec("2024-12-31", "9.0")}}, "+1y")
    r = dict(COVER, fiscal_end=only_old["fiscal_end"], eps_now=only_old["eps_now"], eps_90=only_old["eps_90"])
    assert jt.coverage_fail(r, proto(), "2026-12-31") == "eps_stale"


def test_s25_a_name_without_ratings_goes_through_the_funnel():
    names, bars, funds = world()
    first, second = names[0]["symbol"], names[1]["symbol"]
    funds[first]["AnalystRatings"] = "NA"
    funds[second]["Earnings"] = "NA"
    res, _src = run_capture(names, bars, funds)
    assert res["complete"] and res["counts"]["failed"] == 0 and res["counts"]["unreadable"] == 0
    assert row(res, first)["fail"] == "target_missing" and row(res, second)["fail"] == "eps_missing"


# --------------------------------------------------------------------------- S26
def test_s26_an_answer_that_cannot_be_read_fails_its_own_name_only(monkeypatch):
    names, bars, funds = world()
    wide = names + [{"symbol": f"ZQ9{i:03d}.US", "list_market_cap": 5e9, "list_price": 50.0} for i in range(200)]
    for i, n in enumerate(wide[36:]):
        bars[n["symbol"]], funds[n["symbol"]] = mk_bars(), mk_fund(issuer=f"9{i:09d}")
    real_fund, real_bars = jt.parse_fundamentals, jt.bar_facts
    bad_fund, bad_bars = names[0]["symbol"], names[1]["symbol"]

    def fund(obj, period):
        if obj["General"]["CIK"] == funds[bad_fund]["General"]["CIK"]:
            raise AttributeError("'str' object has no attribute 'get'")
        return real_fund(obj, period)

    def facts(b, splits, sess, price_date, p):
        if b is bars_seen.get(bad_bars):
            raise ZeroDivisionError("float division by zero")
        return real_bars(b, splits, sess, price_date, p)

    bars_seen = {}

    class Src(FakeSource):
        def parse_bars(self, text, now_ts):
            out = super().parse_bars(text, now_ts)
            if json.loads(text)["bars"] == self.b[bad_bars]:
                bars_seen[bad_bars] = out[0]
            return out

    monkeypatch.setattr(jt, "parse_fundamentals", fund)
    monkeypatch.setattr(jt, "bar_facts", facts)
    res = jt.capture(Src(bars, funds), wide, proto=proto(), mode="dry_run", cohort=None, fixed_sectors=None,
                     now_fn=Clock(dt.datetime(2026, 12, 31, 22, 0, tzinfo=UTC)), sleep=lambda s: None)
    assert res["counts"]["failed"] == 2 and res["counts"]["unreadable"] == 2 and res["counts"]["candidates"] == 236
    assert res["complete"]                                              # 2 of 236 is under 1%
    assert row(res, bad_fund)["fail"] == "request_failed_fundamentals"
    assert row(res, bad_bars)["fail"] == "request_failed_bars"
    assert sum(1 for r in res["rows"] if r["sel_challenger"]) > 0       # the others were ranked
    notes = res["unreadable_first"]
    assert set(notes) == {"bars", "fundamentals"}
    assert re.fullmatch(r"AttributeError at test_january_test_seal\.py:\d+ fund < january_test_seal\.py:\d+ read_inputs",
                        notes["fundamentals"])
    assert notes["bars"].startswith("ZeroDivisionError at test_january_test_seal.py:")
    assert not any("ZQ" in n for n in notes.values())


def test_s26_a_calendar_that_cannot_be_read_did_not_answer():
    names, bars, funds = world()

    class Src(FakeSource):
        def parse_bars(self, text, now_ts):
            raise ValueError("no JSON")

    res = jt.capture(Src(bars, funds), names, proto=proto(), mode="dry_run", cohort=None, fixed_sectors=None,
                     now_fn=Clock(dt.datetime(2026, 12, 31, 22, 0, tzinfo=UTC)), sleep=lambda s: None)
    assert not res["complete"] and res["reason"] == "the calendar did not answer"
    assert res["unreadable_first"]["calendar"].startswith("ValueError at test_january_test_seal.py:")


def test_s26_a_stop_says_where_and_names_no_symbol(monkeypatch, capsys):
    monkeypatch.setenv("TFB_JT_SEAL", "on")
    monkeypatch.setenv("EODHD_API_KEY", "SECRETKEY")

    def broken(*a, **k):
        raise KeyError("ZQ001.US and BRK-B.US at ?api_token=SECRETKEY")

    monkeypatch.setattr(cs, "table_present", broken)
    assert jt.main([], session=object(), source_for=lambda p: None) == 1
    err = capsys.readouterr().err
    assert "stopped: KeyError" in err and "<symbol> and <symbol>" in err
    assert "ZQ001" not in err and "BRK-B" not in err and "SECRETKEY" not in err
    at = next(line for line in err.splitlines() if "] at " in line)
    assert re.search(r"at test_january_test_seal\.py:\d+ broken < january_test_seal\.py:\d+ seals < "
                     r"january_test_seal\.py:\d+ run < january_test_seal\.py:\d+ main", at)


# --------------------------------------------------------------------------- S27
def test_s27_the_issuers_country_is_the_headquarters_address():
    """The provider's country code is the country of the listing: it reads US
    for an issuer of any country that lists in the US."""
    a = jt.parse_fundamentals(mk_fund(), "+1y")
    assert a["country"] == "United States" and a["listing_country"] == "US" and a["home_category"] == "Domestic"
    abroad = mk_fund(AddressData={"Country": "Ireland"}, HomeCategory="ADR")
    b = jt.parse_fundamentals(abroad, "+1y")
    assert b["country"] == "Ireland" and b["listing_country"] == "US"
    for missing in ({"AddressData": "NA"}, {"AddressData": None}, {"AddressData": {}}):
        assert jt.parse_fundamentals(mk_fund(**missing), "+1y")["country"] is None
    names, bars, funds = world()
    first, second = names[0]["symbol"], names[1]["symbol"]
    funds[first]["General"]["AddressData"] = {"Country": "Canada"}
    funds[second]["General"]["PrimaryTicker"] = "6855.HK"
    res, _src = run_capture(names, bars, funds)
    assert row(res, first)["fail"] == "country" and row(res, second)["fail"] == "not_primary_ticker"
    extra = json.loads(jt.name_row(row(res, first), "id", "2026-12-31")["extra"])
    assert extra["listing_country"] == "US" and extra["home_category"] == "Domestic"
    assert jt.name_row(row(res, first), "id", "2026-12-31")["country"] == "Canada"


def test_s27_an_unverified_zero_has_no_revision_and_never_enters_a_book():
    """Seen live: 0.0000 ninety days ago, 1.4500 sixty days ago, 1.6825 now.
    Nothing the provider sends tells a filler from a consensus of zero, at
    either end, so any exact zero leaves both rankings; the value is kept."""
    names, bars, funds = world()
    leader = names[4]["symbol"]                                         # the last name of its sector: it leads both books
    res, _src = run_capture(names, bars, funds)
    assert row(res, leader)["sel_challenger"]
    trend = funds[leader]["Earnings"]["Trend"]["2027-12-31"]
    for ago, now in (("0.0000", "1.6825"), ("1.6825", "0.0000"), ("0.0000", "0.0000"), ("0", "-0.3")):
        trend["epsTrend90daysAgo"], trend["epsTrendCurrent"] = ago, now
        res, _src = run_capture(names, bars, funds)
        r = row(res, leader)
        assert r["fail"] == "eps_zero_unverified" and not r["covered"] and not r["ranked"]
        assert not r["sel_challenger"] and not r["sel_comparator"] and r.get("revision") is None
        kept = jt.name_row(r, "id", "2026-12-31")                       # the downloaded values are kept as they came
        assert (kept["eps_90"], kept["eps_now"]) == (float(ago), float(now))
    trend["epsTrend90daysAgo"], trend["epsTrendCurrent"] = "1.5", "1.5"  # equal estimates: a revision of zero is valid
    res, _src = run_capture(names, bars, funds)
    assert row(res, leader)["covered"] and row(res, leader)["revision"] == 0.0
    trend["epsTrend90daysAgo"], trend["epsTrendCurrent"] = "-0.9", "-0.4"
    res, _src = run_capture(names, bars, funds)
    assert row(res, leader)["covered"] and row(res, leader)["revision"] > 0


# --------------------------------------------------------------------------- S28-S31 (1.1.0, the v6 safeguards)
def test_s28_the_calendar_must_be_nyses_to_the_last_completed_session():
    names, bars, funds = world()
    # a session missing from the calendar listing
    res, src = run_capture(names, bars, funds, cal=[b for b in mk_bars() if b["date"] != "2026-12-15"])
    assert not res["complete"] and "does not match NYSE's sessions (missing 2026-12-15" in res["reason"]
    assert src.calls == [("bars", "SPY")] and res["rows"] == []           # stopped before any name
    # a bar on a full-day closure (Christmas)
    extra = sorted(mk_bars() + [{"date": "2026-12-25", "open": 50.0, "close": 50.0, "adj_close": 50.0,
                                 "volume": 1.0}], key=lambda b: b["date"])
    res, src = run_capture(names, bars, funds, cal=extra)
    assert not res["complete"] and "not NYSE sessions 2026-12-25" in res["reason"] and src.calls == [("bars", "SPY")]
    # a late provider: the last bar is not NYSE's last completed session when the capture began
    late = mk_bars(sess=sessions(last="2026-12-30"))
    res, src = run_capture(names, bars, funds, cal=late,
                           clock=Clock(dt.datetime(2027, 1, 1, 3, 0, tzinfo=UTC)))
    assert not res["complete"] and res["price_date"] == "2026-12-30" and src.calls == [("bars", "SPY")]
    assert res["reason"] == "the calendar's last session is 2026-12-30; NYSE's last completed session is 2026-12-31"
    # before the close the last completed session is the day before: a bar of today is not a completed session
    res, _ = run_capture(names, bars, funds, clock=Clock(dt.datetime(2026, 12, 31, 20, 0, tzinfo=UTC)))
    assert not res["complete"] and "NYSE's last completed session is 2026-12-30" in res["reason"]
    # outside the frozen table nothing can be checked, so nothing is read
    old = mk_bars(sess=[d.isoformat() for d in (dt.date(2025, 1, 1) + dt.timedelta(days=i) for i in range(400))
                        if d.weekday() < 5 and d.isoformat() <= "2025-09-30"])
    res, src = run_capture(names, bars, funds, cal=old, clock=Clock(dt.datetime(2025, 9, 30, 22, 0, tzinfo=UTC)))
    assert not res["complete"] and "frozen calendar does not hold" in res["reason"] and src.calls == [("bars", "SPY")]


class _HTTP:
    """A BigQuery that answers slowly, in pages, or not at all."""

    def __init__(self, table_status=200, pages=None):
        self.table_status, self.pages, self.calls = table_status, pages or [], []

    class R:
        def __init__(self, code, body):
            self.status_code, self.body, self.text = code, body, json.dumps(body)

        def json(self):
            return self.body

    def get(self, url, params=None, timeout=None):
        self.calls.append(("get", url.rsplit("/", 1)[-1], (params or {}).get("pageToken")))
        if "/tables/" in url:
            return self.R(self.table_status, {"error": {"message": "backend error"}} if self.table_status != 200 else {})
        return self.R(200, self.pages.pop(0))

    def post(self, url, timeout=None, json=None):
        self.calls.append(("post", url.rsplit("/", 1)[-1], None))
        return self.R(200, {"jobComplete": False, "jobReference": {"jobId": "J1", "location": "US"}})


def test_s29_an_outage_or_a_slow_answer_is_never_no_seal():
    schema = {"fields": [{"name": "capture_id"}, {"name": "cohort"}, {"name": "manifest"}, {"name": "manifest_sha256"}]}

    def row(c):
        m = jt.canonical({"capture_id": f"jt-{c}", "cohort": c, "mode": "seal"}).decode("utf-8")
        return {"f": [{"v": f"jt-{c}"}, {"v": str(c)}, {"v": m}, {"v": jt.sha(m.encode("utf-8"))}]}
    http = _HTTP(pages=[{"jobComplete": False},                                    # still running: wait, never "none"
                        {"jobComplete": True, "schema": schema, "totalRows": "2", "rows": [row(1)], "pageToken": "t2"},
                        {"jobComplete": True, "schema": schema, "totalRows": "2", "rows": [row(2)]}])
    assert sorted(jt.seals(http, "p", "d", "US")) == [1, 2]                          # both pages read
    assert [c for c in http.calls if c[0] == "get" and c[2] == "t2"]
    with pytest.raises(RuntimeError, match="table check"):                         # an outage stops the run
        jt.seals(_HTTP(table_status=503), "p", "d", "US")
    with pytest.raises(RuntimeError, match="read 1 of 3 rows"):                     # a short read stops it too
        jt.seals(_HTTP(pages=[{"jobComplete": True, "schema": schema, "totalRows": "3", "rows": [row(1)]}]),
                 "p", "d", "US")
    assert jt.seals(_HTTP(table_status=404), "p", "d", "US") == {}                 # only a 404 is "no table"


def test_s30_an_attempt_that_failed_while_reading_is_proven_incomplete_and_retried(store, monkeypatch):
    real = jt.read_inputs
    monkeypatch.setattr(jt, "read_inputs", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("the runner died")))
    with pytest.raises(RuntimeError):
        store.go("2026-12-31T22:00:00Z", write=True)
    assert modes(store) == ["reserved", "seal"]                        # its end is on record: incomplete
    (end,) = ends(store)
    assert not end["complete"] and end["reason"] == "aborted while reading after 0 of the answers (RuntimeError)"
    assert store.tables.get(jt.TABLE_RAW) == [] and store.tables.get(jt.TABLE_NAMES) == []
    monkeypatch.setattr(jt, "read_inputs", real)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0                         # retried and disclosed
    seal = [a for a in ends(store) if a["sealed"]]
    assert len(seal) == 1 and json.loads(seal[0]["manifest"])["window"] == {"earlier_incomplete": 1, "resumed": False}


def test_s32_an_interrupted_attempt_with_no_lock_and_no_end_makes_the_cohort_inconclusive(store, capsys):
    """Q-C2 (ChatGPT): completeness cannot be established, so no later capture may seal the cohort."""
    store.tables[jt.TABLE_ATTEMPTS] = [jt.attempt_row("jt-20261231T210500Z-0123abcd", "reserved", {"id": 1},
                                                      "2026-12-31T21:05:00Z", "2026-12-31T21:05:00Z",
                                                      reason="a capture is starting", proto=proto(), proto_sha="ab" * 32,
                                                      commit="", run_id="")]
    before = json.dumps(store.tables, sort_keys=True)
    assert store.go("2026-12-31T23:00:00Z", write=True) == 1
    assert "cohort 1 is inconclusive: 1 earlier attempt(s)" in capsys.readouterr().err
    assert store.sources == [] and json.dumps(store.tables, sort_keys=True) == before          # nothing read or written
    # an attempt that recorded it lost a complete read before its lock is the same case
    store.tables[jt.TABLE_ATTEMPTS].append(jt.attempt_row(
        "jt-20261231T210500Z-0123abcd", "seal", {"id": 1}, "2026-12-31T21:05:00Z", "2026-12-31T21:30:00Z",
        reason=jt.LOST_COMPLETE + " (RuntimeError)", proto=proto(), proto_sha="ab" * 32, commit="", run_id=""))
    assert store.go("2026-12-31T23:30:00Z", write=True) == 1 and store.sources == []


def test_s33_a_failure_between_the_read_and_the_lock_is_recorded_as_a_lost_complete_read(store, monkeypatch):
    store.fail[jt.TABLE_ATTEMPTS] = [None, "before"]                  # the reservation is written, the lock is not
    with pytest.raises(RuntimeError):
        store.go("2026-12-31T22:00:00Z", write=True)
    (end,) = ends(store)
    assert end["reason"].startswith(jt.LOST_COMPLETE) and not end["complete"] and store.tables[jt.TABLE_NAMES] == []
    n = len(store.sources)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 1 and len(store.sources) == n     # inconclusive: no new read


def test_s34_a_crash_after_the_lock_is_finished_from_the_locked_inputs_and_no_others(store, monkeypatch):
    """Q-C2: the capture whose complete inputs were locked is the one that seals, even if the provider's data
    changed since; ChatGPT's reproduction (a crash after the selection, a retry on changed data) cannot recur."""
    store.fail[jt.TABLE_NAMES] = ["before"]
    with pytest.raises(RuntimeError):
        store.go("2026-12-31T22:00:00Z", write=True)
    assert modes(store) == ["reserved", "locked"] and store.tables[jt.TABLE_NAMES] == []
    locked_id = store.tables[jt.TABLE_ATTEMPTS][1]["capture_id"]
    # the provider's data changes before the next run: one estimate moves - the seal must not see it
    target = next(n["symbol"] for n in store.names if store.funds[n["symbol"]]["General"]["Sector"] == "Technology")
    store.funds[target]["Earnings"]["Trend"]["2027-12-31"]["epsTrendCurrent"] = "9.99"
    n = len(store.sources)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0
    assert len(store.sources) == n                                      # nothing was read again
    seal = ends(store)[-1]
    assert seal["sealed"] and seal["capture_id"] == locked_id and seal["reason"] == "finished from its locked inputs by a later run"
    assert json.loads(seal["manifest"])["window"] == {"earlier_incomplete": 0, "resumed": True}
    names = store.tables[jt.TABLE_NAMES]
    assert len(names) == 36 and len({r["symbol"] for r in names}) == 36
    # the selection is the one an uninterrupted capture of the same inputs makes
    fz = json.loads(next(r["payload"] for r in store.tables[jt.TABLE_RAW] if r["grp"] == "inputs"))
    direct = jt.rank_frozen(fz, proto(status="frozen"), None)
    assert sorted(r["symbol"] for r in names if r["sel_challenger"]) == sorted(
        r["symbol"] for r in direct["rows"] if r.get("sel_challenger"))
    assert store.go("2027-01-01T04:00:00Z", write=True) == 0 and modes(store).count("seal") == 1   # sealed: idle


def test_s35_locked_inputs_that_do_not_match_their_lock_are_never_sealed(store, monkeypatch):
    store.fail[jt.TABLE_NAMES] = ["before"]
    with pytest.raises(RuntimeError):
        store.go("2026-12-31T22:00:00Z", write=True)
    inp = next(r for r in store.tables[jt.TABLE_RAW] if r["grp"] == "inputs")
    inp["payload"] = inp["payload"].replace('"complete":true', '"complete":true ', 1)
    with pytest.raises(RuntimeError, match="do not match their lock"):
        store.go("2027-01-01T02:00:00Z", write=True)
    assert ends(store) == []
    for row in store.tables[jt.TABLE_ATTEMPTS]:                         # an id that is not one of ours
        row["capture_id"] = "x' OR '1'='1"
    with pytest.raises(RuntimeError, match="unexpected shape"):
        store.go("2027-01-01T03:00:00Z", write=True)


def test_s36_a_seal_that_cannot_be_read_stops_the_run(store):
    """ChatGPT: a corrupted seal was read as no seal; now it stops every run."""
    assert store.go("2026-12-31T22:00:00Z", write=True) == 0
    seal = ends(store)[0]
    good = seal["manifest"]
    for bad in ("{not json", "", "[]", "{}"):
        seal["manifest"] = bad
        with pytest.raises(RuntimeError, match="cannot be read"):
            store.go("2027-01-01T02:00:00Z", write=True)
    # ChatGPT: a seal changed without its digest (here its sectors) is not accepted either
    m = json.loads(good)
    m["sectors"] = list(reversed(m["sectors"]))
    seal["manifest"] = jt.canonical(m).decode("utf-8")
    with pytest.raises(RuntimeError, match="does not match its digest or its identity"):
        store.go("2027-02-01T22:00:00Z", write=True)                       # cohort 2 would have used them
    m = json.loads(good)
    m["cohort"] = 2
    seal["manifest"] = jt.canonical(m).decode("utf-8")
    seal["manifest_sha256"] = jt.sha(seal["manifest"].encode("utf-8"))  # a right digest of the wrong cohort
    with pytest.raises(RuntimeError, match="does not match its digest or its identity"):
        store.go("2027-01-01T02:00:00Z", write=True)
    assert modes(store).count("seal") == 1


def test_s37_quota_answers_are_failures_not_a_complete_capture_with_nothing_ranked():
    """ChatGPT's reproduction: 36 {"error": "quota"} answers gave complete=True, no failure and no rank."""
    names, bars, funds = world()
    quota = {n["symbol"]: {"error": "quota"} for n in names}
    res, _ = run_capture(names, bars, quota)
    assert not res["complete"] and res["counts"]["failed"] == 36 and res["counts"]["ranked"] == 0
    assert "36 of 36 names failed" in res["reason"] and res["unreadable_first"]["fundamentals"].startswith("ValueError")
    assert jt.fundamentals_shape_error({}) is None and jt.fundamentals_shape_error({"General": "NA"}) is None
    assert jt.fundamentals_shape_error([1]) == "the fundamentals answer is not an object"
    assert jt.fundamentals_shape_error({"Other": 1}) == "the fundamentals answer holds none of the sections asked for"
    assert jt.chart_shape_error({"chart": {"result": [{}], "error": None}}) is None
    assert jt.chart_shape_error({"chart": {"result": []}}) == "the chart answer has no result"

def test_s31_the_failure_limit_counts_the_names_read():
    p, _ = jt.load_protocol()
    assert "of the names read (the names inside the prescreen band)" in p["capture"]["complete"]
    assert "NYSE's published sessions" in p["calendar"]["sessions"]
    names, bars, funds = world()
    names = names + [{"symbol": f"ZR{i:03d}.US", "list_market_cap": 1e8, "list_price": 5.0} for i in range(64)]
    bars[names[0]["symbol"]] = "failed"
    res, src = run_capture(names, bars, funds)
    assert res["counts"]["screened"] == 100 and res["counts"]["candidates"] == 36 and res["counts"]["failed"] == 1
    assert not res["complete"] and res["reason"] == "1 of 36 names failed; the limit is 1.0%"   # 1 of 100 would pass
    assert not any(c[1].startswith("ZR") for c in src.calls)                        # outside the band: never read


def test_s38_a_failure_after_every_name_answered_is_not_proven_incomplete(store, monkeypatch):
    """ChatGPT: an exception in the final pause, after all 73 requests answered, let a fresh capture seal."""
    real = jt.read_inputs

    def dies_in_the_last_pause(*a, **k):
        calls = {"n": 0}
        sleep = k["sleep"]

        def last_pause(s):
            calls["n"] += 1
            if calls["n"] == 36:
                raise RuntimeError("the runner died")
            return sleep(s)
        return real(*a, **dict(k, sleep=last_pause))

    monkeypatch.setattr(jt, "read_inputs", dies_in_the_last_pause)
    with pytest.raises(RuntimeError):
        store.go("2026-12-31T22:00:00Z", write=True)
    (end,) = ends(store)
    assert end["reason"].startswith(jt.LOST_COMPLETE) and "every request answered" in end["reason"]
    monkeypatch.setattr(jt, "read_inputs", real)
    n = len(store.sources)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 1 and len(store.sources) == n   # inconclusive
    # one name short of the end is positively incomplete: retried
    store.tables.clear()

    def dies_one_short(*a, **k):
        calls = {"n": 0}
        sleep = k["sleep"]

        def pause(s):
            calls["n"] += 1
            if calls["n"] == 35:
                raise RuntimeError("the runner died")
            return sleep(s)
        return real(*a, **dict(k, sleep=pause))

    monkeypatch.setattr(jt, "read_inputs", dies_one_short)
    with pytest.raises(RuntimeError):
        store.go("2026-12-31T22:00:00Z", write=True)
    assert ends(store)[0]["reason"] == "aborted while reading after 71 of 73 answers (RuntimeError)"
    monkeypatch.setattr(jt, "read_inputs", real)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0 and ends(store)[-1]["sealed"]


def _crash_after_lock(store, monkeypatch, loaded=0):
    """The run dies after its lock: before its names are written (loaded=0) or after all of them (a load is
    all or nothing since 1.1.0)."""
    store.fail[jt.TABLE_NAMES] = ["after" if loaded else "before"]
    with pytest.raises(RuntimeError):
        store.go("2026-12-31T22:00:00Z", write=True)


def test_s39_a_locked_capture_is_finished_only_under_its_own_protocol_and_code(store, monkeypatch):
    """ChatGPT: a resume under changed selection rules sealed 8 stored challengers while the manifest said 6."""
    _crash_after_lock(store, monkeypatch, loaded=36)
    changed = proto(status="frozen")
    changed["ranking"]["per_sector"] = 1
    with pytest.raises(RuntimeError, match="another protocol file"):
        store.go("2027-01-01T02:00:00Z", p=changed, proto_sha="cd" * 32, write=True)
    real_sha = jt.SCRIPT_SHA
    monkeypatch.setattr(jt, "SCRIPT_SHA", "ef" * 32)
    with pytest.raises(RuntimeError, match="another version of this code"):
        store.go("2027-01-01T02:00:00Z", write=True)
    monkeypatch.setattr(jt, "SCRIPT_SHA", real_sha)
    lock = store.tables[jt.TABLE_ATTEMPTS][1]
    lock["manifest"] = lock["manifest"].replace('"price_date"', '"price_date" ', 1)
    with pytest.raises(RuntimeError, match="its own digest"):
        store.go("2027-01-01T02:00:00Z", write=True)
    assert ends(store) == []


def test_s40_names_already_stored_must_be_the_ranking_of_the_locked_inputs(store, monkeypatch):
    _crash_after_lock(store, monkeypatch, loaded=36)
    picked = next(r for r in store.tables[jt.TABLE_NAMES] if r["sel_challenger"])
    picked["sel_challenger"] = False                                 # a stored row that is not what the inputs rank
    with pytest.raises(RuntimeError, match="not exactly the ranking of its inputs"):
        store.go("2027-01-01T02:00:00Z", write=True)
    assert ends(store) == []
    picked["sel_challenger"] = True                                  # restored: the finish loads nothing twice
    assert store.go("2027-01-01T03:00:00Z", write=True) == 0
    assert len(store.tables[jt.TABLE_NAMES]) == 36 and ends(store)[0]["sealed"]


def test_s41_inner_shapes():
    """ChatGPT: an empty close list against populated timestamps and {"General": {"error": "quota"}} passed."""
    ok = {"chart": {"error": None, "result": [{"timestamp": [1, 2], "indicators": {"quote": [
        {"open": [1, 2], "high": [1, 2], "low": [1, 2], "close": [1, 2], "volume": [1, 2]}]}}]}}
    assert jt.chart_shape_error(ok) is None
    assert jt.chart_shape_error({"chart": {"result": [{"meta": {}}]}}) is None              # no session: no bars
    bad = json.loads(json.dumps(ok))
    bad["chart"]["result"][0]["indicators"]["quote"][0]["close"] = []
    assert jt.chart_shape_error(bad) == "the chart answer's close list does not match its timestamps"
    assert jt.chart_shape_error({"chart": {"result": [{"timestamp": [1]}]}}) == "the chart answer has timestamps and no prices"
    assert jt.fundamentals_shape_error({"General": {"error": "quota"}}) == \
        "the fundamentals answer's General section is an error answer"
    assert jt.fundamentals_shape_error({"General": {"Sector": "x"}}) == \
        "the fundamentals answer's General section names no security"
    assert jt.fundamentals_shape_error({"General": {"Type": "Common Stock"}, "Highlights": "quota exceeded"}) == \
        "the fundamentals answer's Highlights section is a text that is not NA"
    assert jt.fundamentals_shape_error({"General": {"Type": "Common Stock"}, "AnalystRatings": "NA"}) is None
    assert jt.bars_shape_error([{"date": "2026-12-31", "close": 0}]) == "a bar whose close is not a positive number"
    assert jt.bars_shape_error([{"date": "2026-12-31", "close": 5.0, "open": float("nan")}]) == \
        "a bar whose open is not a positive number"
    assert jt.bars_shape_error([{"close": 5.0}]) == "a bar without a day"
    # in a capture: one malformed answer among 36 is one failure, never zero
    names, bars, funds = world()
    funds[names[3]["symbol"]] = {"General": {"error": "quota"}}
    bars[names[4]["symbol"]] = [dict(b, close=-1.0) if i == 5 else b for i, b in enumerate(bars[names[4]["symbol"]])]
    res, _ = run_capture(names, bars, funds)
    assert res["counts"]["failed"] == 2 and not res["complete"]


def test_s42_a_stored_name_changed_in_any_column_stops_the_resume(store, monkeypatch):
    """ChatGPT: a changed stored score survived recovery when only the marks were compared."""
    _crash_after_lock(store, monkeypatch, loaded=36)
    row = next(r for r in store.tables[jt.TABLE_NAMES] if r["sel_challenger"])
    row["score_challenger"] = row["score_challenger"] * 1.01
    with pytest.raises(RuntimeError, match="not exactly the ranking of its inputs"):
        store.go("2027-01-01T02:00:00Z", write=True)
    row["score_challenger"] = row["score_challenger"] / 1.01
    assert jt.same_name_row({k: (str(v).lower() if isinstance(v, bool) else v) for k, v in row.items()}, row)
    assert store.go("2027-01-01T03:00:00Z", write=True) == 0 and ends(store)[0]["sealed"]


def test_s43_a_failure_after_the_last_answer_arrived_is_not_incomplete(store, monkeypatch):
    """ChatGPT: an interruption while hashing the last answer allowed a replacement capture."""
    last = store.names[-1]["symbol"]
    real = FakeSource.fundamentals

    def unreadable_last(self, symbol):
        ans = real(self, symbol)
        return dict(ans, text=12345) if symbol == last else ans      # processing it fails after it arrived

    monkeypatch.setattr(FakeSource, "fundamentals", unreadable_last)
    with pytest.raises(AttributeError):
        store.go("2026-12-31T22:00:00Z", write=True)
    (end,) = ends(store)
    assert end["reason"].startswith(jt.LOST_COMPLETE) and "every request answered" in end["reason"]
    monkeypatch.setattr(FakeSource, "fundamentals", real)
    n = len(store.sources)
    assert store.go("2027-01-01T02:00:00Z", write=True) == 1 and len(store.sources) == n   # inconclusive


def test_s44_the_raw_answers_must_match_the_lock_before_a_resume_seals(store, monkeypatch):
    """ChatGPT: removing a raw answer after an interruption still permitted a seal."""
    _crash_after_lock(store, monkeypatch, loaded=0)
    raw = store.tables[jt.TABLE_RAW]
    gone = raw.pop(5)
    with pytest.raises(RuntimeError, match="raw answers stored for the capture do not match their lock"):
        store.go("2027-01-01T02:00:00Z", write=True)
    raw.insert(5, gone)
    edited = next(r for r in raw if r["grp"] == "fundamentals" and r["payload"])
    keep = edited["payload"]
    edited["payload"] = keep.replace('"Sector"', '"Sector" ', 1)        # its digest no longer matches
    with pytest.raises(RuntimeError, match="do not match their lock"):
        store.go("2027-01-01T02:30:00Z", write=True)
    edited["payload"] = keep
    assert store.go("2027-01-01T03:00:00Z", write=True) == 0 and ends(store)[0]["sealed"]


def test_s45_nested_errors_and_prices_without_times_are_failures():
    """ChatGPT: prices without timestamps and Earnings.Trend = {"error": "quota"} made complete captures."""
    assert jt.chart_shape_error({"chart": {"result": [{"indicators": {"quote": [{"close": [1.0]}]}}]}}) == \
        "the chart answer has prices and no timestamps"
    assert jt.chart_shape_error({"chart": {"result": [{"indicators": {"quote": [{"close": []}]}}]}}) is None
    nested = {"General": {"Type": "Common Stock"}, "Earnings": {"Trend": {"error": "quota"}}}
    assert jt.fundamentals_shape_error(nested).startswith("the fundamentals answer's Earnings section holds an error")
    flat = {"General": {"Type": "Common Stock"}, "Earnings::Trend": {"error": "quota"}}
    assert jt.fundamentals_shape_error(flat) == "the fundamentals answer's Earnings::Trend section is an error answer"
    assert jt.fundamentals_shape_error({"General": {"Type": "x"}, "Earnings::Trend": {"a": 1}}) == \
        "the fundamentals answer's EPS trend holds a record that is not an object"
    assert jt.fundamentals_shape_error({"General": {"Type": "x"}, "Earnings::Trend": "NA"}) is None
    names, bars, funds = world()
    for n in names[:2]:
        f = json.loads(json.dumps(funds[n["symbol"]]))
        f["Earnings"]["Trend"] = {"error": "quota"}
        funds[n["symbol"]] = f
    res, _ = run_capture(names, bars, funds)
    assert res["counts"]["failed"] == 2 and not res["complete"]


def test_s46_the_second_cohort_runs_only_under_the_first_seals_protocol_and_code(store, monkeypatch):
    """ChatGPT: cohort two sealed six names under a changed protocol; a changed script hash also passed."""
    assert store.go("2026-12-31T22:00:00Z", write=True) == 0
    m = json.loads(ends(store)[0]["manifest"])
    assert m["script_sha256"] == jt.SCRIPT_SHA and m["protocol_sha256"] == "ab" * 32
    n = len(store.sources)
    assert store.go("2027-02-01T22:00:00Z", write=True, proto_sha="cd" * 32) == 1 and len(store.sources) == n
    monkeypatch.setattr(jt, "SCRIPT_SHA", "ef" * 32)
    assert store.go("2027-02-01T22:30:00Z", write=True) == 1 and len(store.sources) == n
    assert modes(store).count("seal") == 1


def test_s47_a_timed_out_write_that_completes_later_is_never_written_twice(store):
    """ChatGPT: a timed-out append completed during recovery: 72 rows for 36 names, 24 challenger marks."""
    store.fail[jt.TABLE_NAMES] = ["delayed"]                         # the client gives up; the job goes on
    with pytest.raises(RuntimeError, match="timed out"):
        store.go("2026-12-31T22:00:00Z", write=True)
    assert store.tables[jt.TABLE_NAMES] == []                          # not landed yet
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0          # the resume waits for it, writes nothing twice
    names = store.tables[jt.TABLE_NAMES]
    assert len(names) == 36 and len({r["symbol"] for r in names}) == 36
    assert sum(1 for r in names if r["sel_challenger"]) == 12 and modes(store).count("seal") == 1
    assert json.loads(ends(store)[0]["manifest"])["selected"]["challenger"] == 12


def test_s48_a_timed_out_seal_row_that_completes_later_is_the_only_seal(store):
    store.fail[jt.TABLE_ATTEMPTS] = [None, None, "delayed"]          # reservation, lock, then the seal row times out
    with pytest.raises(RuntimeError, match="timed out"):
        store.go("2026-12-31T22:00:00Z", write=True)
    assert modes(store) == ["reserved", "locked"]
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0          # resumes; the delayed seal row lands; no second
    assert modes(store).count("seal") == 1 and ends(store)[0]["sealed"] and len(store.tables[jt.TABLE_NAMES]) == 36
    assert store.go("2027-01-01T04:00:00Z", write=True) == 0 and modes(store).count("seal") == 1


def test_s49_a_failed_load_is_retried_under_the_next_id_of_its_chain(store):
    store.fail[jt.TABLE_NAMES] = ["failed"]
    with pytest.raises(RuntimeError, match="load jt_capture_names: failed"):
        store.go("2026-12-31T22:00:00Z", write=True)
    assert store.tables[jt.TABLE_NAMES] == []
    assert store.go("2027-01-01T02:00:00Z", write=True) == 0
    cid = ends(store)[0]["capture_id"]
    assert sorted(j for j in store.jobs if "_names" in j) == [f"{cid}_names", f"{cid}_names_r1"]
    assert len(store.tables[jt.TABLE_NAMES]) == 36


def test_s50_errors_inside_lists_are_errors():
    """ChatGPT: Earnings.Trend = [{"error": "quota"}] and the flat equivalent passed."""
    g = {"General": {"Type": "Common Stock"}}
    assert jt.fundamentals_shape_error(dict(g, Earnings={"Trend": [{"error": "quota"}]})).startswith(
        "the fundamentals answer's Earnings section holds an error answer")
    assert jt.fundamentals_shape_error(dict(g, **{"Earnings::Trend": [{"error": "quota"}]})).startswith(
        "the fundamentals answer's Earnings::Trend section holds an error answer")
    assert jt.fundamentals_shape_error(dict(g, **{"Earnings::Trend": [{"period": "+1y", "date": "2027-12-31"}]})) is None
    names, bars, funds = world()
    f = json.loads(json.dumps(funds[names[0]["symbol"]]))
    f["Earnings"]["Trend"] = [{"error": "quota"}]
    funds[names[0]["symbol"]] = f
    res, _ = run_capture(names, bars, funds)
    assert res["counts"]["failed"] == 1 and not res["complete"]


class _JobsHTTP:
    """BigQuery's job endpoints as load_once meets them: 404 for an unknown id, 409 for a reused one."""

    def __init__(self, existing=None, put_code=200, fail_on_job=False):
        self.jobs = dict(existing or {})
        self.put_code, self.fail_on_job, self.uploads, self.pending = put_code, fail_on_job, [], None

    class R:
        def __init__(self, code, body=None, headers=None):
            self.status_code, self.body, self.headers, self.text = code, body or {}, headers or {}, json.dumps(body or {})

        def json(self):
            return self.body

    def get(self, url, params=None, timeout=None):
        jid = url.rsplit("/", 1)[-1]
        if jid not in self.jobs:
            return self.R(404, {"error": {"message": "Not found"}})
        return self.R(200, self.jobs[jid])

    def post(self, url, json=None, timeout=None, headers=None):
        jid = json["jobReference"]["jobId"]
        if jid in self.jobs:
            return self.R(409, {"error": {"message": "Already Exists"}})
        self.pending = jid
        return self.R(200, {}, {"Location": "https://upload/" + jid})

    def put(self, url, data=None, timeout=None, headers=None):
        self.uploads.append((self.pending, data))
        state = {"state": "DONE", **({"errorResult": {"message": "bad row"}} if self.fail_on_job else {})}
        self.jobs[self.pending] = {"status": state, "statistics": {"load": {"outputRows": "3"}}}
        return self.R(self.put_code, self.jobs[self.pending])


def test_s51_load_once_against_the_job_endpoints():
    rows = [{"capture_id": "jt-1", "mode": "reserved"}]
    http = _JobsHTTP()
    assert jt.load_once(http, "p", "d", "US", jt.TABLE_ATTEMPTS, rows, "jt-1_reserved", sleep=lambda s: None) == 3
    assert [u[0] for u in http.uploads] == ["jt-1_reserved"]
    assert jt.load_once(http, "p", "d", "US", jt.TABLE_ATTEMPTS, rows, "jt-1_reserved", sleep=lambda s: None) == 0
    assert len(http.uploads) == 1                                      # made once: the second call writes nothing
    running = {"jt-2_names": {"status": {"state": "RUNNING"}}}
    http = _JobsHTTP(existing=running)
    ticks = iter(range(10 ** 6))

    def later(_s):                                                     # the earlier job finishes while it is awaited
        http.jobs["jt-2_names"] = {"status": {"state": "DONE"}}
    assert jt.load_once(http, "p", "d", "US", jt.TABLE_NAMES, rows, "jt-2_names", sleep=later,
                        clock=lambda: next(ticks)) == 0 and http.uploads == []
    stuck = _JobsHTTP(existing={"jt-3_end": {"status": {"state": "RUNNING"}}})
    clock = iter([0.0, 0.0, jt.JOB_WAIT_S + 1, jt.JOB_WAIT_S + 2])
    with pytest.raises(RuntimeError, match="still running"):
        jt.load_once(stuck, "p", "d", "US", jt.TABLE_ATTEMPTS, rows, "jt-3_end", sleep=lambda s: None,
                     clock=lambda: next(clock))
    failed = _JobsHTTP(existing={"jt-4_names": {"status": {"state": "DONE", "errorResult": {"message": "x"}}}})
    assert jt.load_once(failed, "p", "d", "US", jt.TABLE_NAMES, rows, "jt-4_names", sleep=lambda s: None) == 3
    assert [u[0] for u in failed.uploads] == ["jt-4_names_r1"]       # the next id of the chain
    bad = _JobsHTTP(fail_on_job=True)
    with pytest.raises(RuntimeError, match="bad row"):
        jt.load_once(bad, "p", "d", "US", jt.TABLE_NAMES, rows, "jt-5_names", sleep=lambda s: None)
    gone = _JobsHTTP()
    gone.get = lambda url, params=None, timeout=None: _JobsHTTP.R(503, {"error": {"message": "backend"}})
    with pytest.raises(RuntimeError, match="job check"):
        jt.load_once(gone, "p", "d", "US", jt.TABLE_NAMES, rows, "jt-6_names", sleep=lambda s: None)
