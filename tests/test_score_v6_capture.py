"""score_v6_capture 1.0.0 - the capture of the score v6 shadow protocol.

Every symbol here is invented (ZV...). No real share, score or book appears.

K1  decide(): a dry run a day before the first window, a seal inside a window, never a second seal, idle after
K2  the window: from 16:15 New York on the formation day to 07:30 New York on the trade day, in winter and summer
K3  price fields: a carried last price, 253 sessions for T1 and 252 for T2, the traded close, the 63-session median
K4  provider fields: the protocol's names, numbers sent as text, the +1y record
K5  v5 for a name: the pinned version, a score, and production's price within 0.5% of the formation close
K6  a complete capture: everything read, then scored; v5 valid inside the window; the three checks pass
K7  a capture with too many failed names is not complete and nothing is scored; a short list stops at once
K8  a seal needs the formation day; v5 is invalid for a snapshot before the close, after the deadline or of another version
K9  run(): the capture row is written last, appended; a seal happens once; a second run is idle; the log names no symbol
K10 the manifest carries counts and digests, never a symbol
K11 the workflow and the CI list
K15 query_all(): waits for the job, follows every page, refuses a short read, an error or a page without a job
K16 v5 needs a row of production's full run: a quote-only refresh (preserved) keeps an old score and is refused;
    no seal qualifies until production's scoring run is bound to the formation (protocol v1.0.3)
K17 the frozen NYSE calendar: its closures, the last completed session, and a span outside the table
K18 the reservation: an interruption between reservation and lock leaves the window inconclusive, never replaced
K19 an outage of BigQuery's table check stops the run; it is never read as "no lock"
K20 sealing is not armed: inside an open window only the daily dry run is taken, nothing is reserved or locked
K21 1.0.9: the real table helper creates the three tables from their four-part specs and accepts them again
"""
import datetime as dt
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import archive_symbol_deep as asd  # noqa: E402
import score_v6_capture as cap  # noqa: E402
import january_test_seal as jt  # noqa: E402
import score_v6_shadow as v6  # noqa: E402

UTC = dt.timezone.utc
PROTO = v6.load_protocol()
REAL_TABLE_PRESENT = cap.table_present                                  # before any fixture stands in for it
SMALL = json.loads(json.dumps(PROTO))                                   # the same rules with a floor a test world can reach
SMALL["coverage"]["min_issuers"], SMALL["coverage"]["warning_issuers"] = 50, 60
FORMATION = "2026-12-31"


def sessions(n=300, last=FORMATION):
    return cap.nyse_sessions(last, n)                   # NYSE's sessions from the frozen table (K17 checks the table)


SESS = sessions()


def mk_bars(base=50.0, slope=0.0, vol=400000.0, sess=SESS, skip=(), last_volume=None):
    out = []
    for i, d in enumerate(sess):
        if d in skip:
            continue
        c = base + slope * i
        out.append({"date": d, "open": c, "close": c, "adj_close": c, "volume": vol})
    if last_volume is not None and out:
        out[-1]["volume"] = last_volume
    return out


def mk_fund(k, sector, industry, cap_=5e9, roa=0.05, opm=0.15, revenue=1e9, eps=2.0, book=20.0, now=2.2, ago=2.0, **general):
    g = {"Type": "Common Stock", "CountryISO": "US", "AddressData": {"Country": "United States"}, "CurrencyCode": "USD",
         "Exchange": "NYSE", "PrimaryTicker": None, "CIK": "%010d" % (k + 1), "IsDelisted": False,
         "Sector": sector, "Industry": industry, "UpdatedAt": "2026-12-30"}
    g.update(general)
    trend = {"2027-12-31": {"date": "2027-12-31", "period": "+1y", "epsTrendCurrent": str(now), "epsTrend90daysAgo": str(ago),
                            "earningsEstimateNumberOfAnalysts": "6.0000"}}
    return {"General": g, "Highlights": {"MarketCapitalization": cap_, "ReturnOnAssetsTTM": str(roa), "ReturnOnEquityTTM": 0.12,
                                         "OperatingMarginTTM": opm, "RevenueTTM": revenue, "DilutedEpsTTM": eps, "BookValue": book},
            "AnalystRatings": {"TargetPrice": 70.0}, "SplitsDividends": {"LastSplitDate": None}, "Earnings": {"Trend": trend}}


class Clock:
    def __init__(self, start, step=0.5):
        self.t, self.step = start, step

    def __call__(self):
        self.t += dt.timedelta(seconds=self.step)
        return self.t


class FakeSource:
    def __init__(self, bars, funds, cal=None, cal2=None):
        self.b, self.f, self.cal, self.calls = bars, funds, cal if cal is not None else mk_bars(), []
        self.cal2 = cal2

    def _ans(self, status, obj):
        return {"status": status, "text": json.dumps(obj) if status == "ok" else "", "http": 200, "tries": 1,
                "endpoint": "fake", "params": "{}", "started_at": "2027-01-01T04:20:00Z", "finished_at": "2027-01-01T04:20:01Z"}

    def bars(self, symbol):
        self.calls.append(("bars", symbol))
        if symbol in (cap.CALENDAR_SYMBOL, cap.CALENDAR_CHECK):
            return self._ans("ok", {"bars": self.cal2 if symbol == cap.CALENDAR_CHECK and self.cal2 is not None else self.cal})
        v = self.b.get(symbol, "no_data")
        return self._ans(v, None) if isinstance(v, str) else self._ans("ok", {"bars": v})

    def fundamentals(self, symbol):
        self.calls.append(("fundamentals", symbol))
        v = self.f.get(symbol, "no_data")
        return self._ans(v, None) if isinstance(v, str) else self._ans("ok", v)

    def parse_bars(self, text, now_ts):
        return json.loads(text)["bars"], []


ROW_TIME = dt.datetime(2027, 1, 1, 3, 10, tzinfo=dt.timezone.utc).timestamp()   # refreshed after the close of 31 Dec


FULL_RUN = "acquisition_status:success; acquisition_provider:eodhd"
QUOTE_ONLY = ("acquisition_status:preserved; acquisition_provider:eodhd; acquisition_quote_asof:2027-01-01T03:00:00+00:00; "
              "intraday_quote_model:preserved")


def world(n_read=60, n_small=2940, version="5.12.0", price=None, updated=ROW_TIME, warnings=FULL_RUN):
    """n_read invented names inside the band in two sectors of one industry each, and n_small below it."""
    listed, bars, funds = [], {}, {}
    for k in range(n_read):
        sym = "ZV%04d.US" % k
        sector, industry = (("Technology", "Software - Application") if k % 2 else ("Industrials", "Railroads"))
        close = 50.0 + 0.01 * k
        row = {"symbol": sym, "market_cap": 5e9 + 1e7 * k, "current_price": close if price is None else price,
               "overall_score": 50.0 + (k * 7) % 40, "scoring_schema_version": version,
               "scoring_reco_source": "scoring.py v" + version, "warnings": warnings,
               "last_updated_utc": updated, "snapshot_age_days": 0}
        listed.append({"symbol": sym, "row": row, "row_json": json.dumps(row)})
        bars[sym] = mk_bars(base=40.0 + k * 0.1, slope=0.01 * (k % 5))
        bars[sym][-1].update(close=close)
        funds[sym] = mk_fund(k, sector, industry, roa=0.01 * (k % 9), opm=0.02 * (k % 11), eps=1.0 + 0.1 * (k % 7),
                             book=10.0 + k % 13, now=2.0 + 0.01 * k)
    for k in range(n_small):
        sym = "ZW%04d.US" % k
        row = {"symbol": sym, "market_cap": 5e8, "current_price": 20.0, "overall_score": 60.0, "scoring_schema_version": version}
        listed.append({"symbol": sym, "row": row, "row_json": json.dumps(row)})
    return listed, bars, funds


SNAP_OK = "2027-01-01 03:12:56.044+00"          # after the close of 31 Dec, before 07:30 New York on 4 Jan
START = dt.datetime(2027, 1, 1, 4, 17, tzinfo=UTC)
W1 = PROTO["calendar"]["windows"][0]


def run_capture(listed, bars, funds, mode="seal", window=W1, snap=SNAP_OK, start=START, cal=None, limit=0, cal2=None):
    src = FakeSource(bars, funds, cal, cal2)
    res = cap.capture(src, listed, proto=PROTO, mode=mode, window=window if mode == "seal" else None, snapshot_at=snap,
                      now_fn=Clock(start), sleep=lambda s: None, limit=limit)
    return res, src


def test_k1_decide(monkeypatch):
    monkeypatch.setattr(cap, "SEALING_ARMED", True)                   # the decision once armed (K20: not armed)
    at = lambda s: dt.datetime.fromisoformat(s).replace(tzinfo=UTC)  # noqa: E731
    assert cap.decide(PROTO, at("2026-12-20T04:17:00"), [], False)[0] == "dry_run"
    assert cap.decide(PROTO, at("2026-12-20T04:17:00"), [], True)[0] == "idle"
    mode, w, _ = cap.decide(PROTO, at("2027-01-01T04:17:00"), [], True)
    assert mode == "seal" and w["window"] == 1
    assert cap.decide(PROTO, at("2027-01-01T04:17:00"), [1], False)[0] == "idle"          # never a second seal
    assert cap.decide(PROTO, at("2027-01-04T12:31:00"), [], False)[0] == "idle"           # after 07:30 New York
    assert cap.decide(PROTO, at("2027-01-04T12:29:00"), [], False)[0] == "seal"
    mode, w, _ = cap.decide(PROTO, at("2027-02-02T04:17:00"), [1], False)
    assert mode == "seal" and w["window"] == 2
    assert cap.decide(PROTO, at("2027-01-20T04:17:00"), [1], False)[0] == "idle"          # between windows
    assert cap.decide(PROTO, at("2027-01-20T04:17:00"), [1], False, forced="dry-run")[0] == "dry_run"


def test_k2_window_bounds_winter_and_summer():
    o1, c1 = cap.window_bounds(W1)
    assert (o1.isoformat(), c1.isoformat()) == ("2026-12-31T21:15:00+00:00", "2027-01-04T12:30:00+00:00")
    w7 = PROTO["calendar"]["windows"][6]
    o7, c7 = cap.window_bounds(w7)
    assert (w7["formation_close"], w7["trade_close"]) == ("2027-06-25", "2027-06-28")
    assert (o7.isoformat(), c7.isoformat()) == ("2027-06-25T20:15:00+00:00", "2027-06-28T11:30:00+00:00")


def test_k3_price_fields():
    bars = mk_bars(base=10.0, slope=0.1)
    f = cap.price_facts(bars, SESS, FORMATION)
    idx = len(SESS) - 1
    assert f["close"] == f["px_d"] == pytest.approx(10.0 + 0.1 * idx)
    assert f["px_d21"] == pytest.approx(10.0 + 0.1 * (idx - 21)) and f["px_d252"] == pytest.approx(10.0 + 0.1 * (idx - 252))
    assert f["px_high_252"] == pytest.approx(f["px_d"]) and f["dollar_volume_63"] == pytest.approx(statistics_median(bars[-63:]))
    gap = mk_bars(base=10.0, slope=0.1, skip={SESS[idx - 21]})                               # a session with no bar carries the last price
    assert cap.price_facts(gap, SESS, FORMATION)["px_d21"] == pytest.approx(10.0 + 0.1 * (idx - 22))
    young = mk_bars(base=10.0, sess=SESS[-252:])                                              # 252 dates: T2 yes, T1 no
    f = cap.price_facts(young, SESS, FORMATION)
    assert f["px_d252"] is None and f["px_high_252"] == pytest.approx(10.0)
    younger = mk_bars(base=10.0, sess=SESS[-251:])
    assert cap.price_facts(younger, SESS, FORMATION)["px_high_252"] is None
    assert cap.price_facts(mk_bars(skip={FORMATION}), SESS, FORMATION)["close"] is None       # no bar on the formation day
    assert cap.price_facts(mk_bars(last_volume=0), SESS, FORMATION)["close"] is None          # a bar without volume is not traded
    thin = mk_bars(skip=set(SESS[-41:-1]))                                                    # 40 of 63 sessions without a bar count as zero
    assert cap.price_facts(thin, SESS, FORMATION)["dollar_volume_63"] == 0.0
    assert cap.price_facts(bars, SESS, "2026-12-26")["close"] is None                         # not a session


def test_k3b_a_filler_bar_never_becomes_a_price():
    """ChatGPT, 17 Dec (protocol 1.0.2, registry 1.0.3): a zero-volume price of 999 at d-21 among valid prices of
    100 returned 999 for px_d21 and px_high_252; both must be 100. A bar counts only with volume above zero."""
    idx = len(SESS) - 1
    bars = mk_bars(base=100.0)
    filler = [dict(b, close=999.0, adj_close=999.0, open=999.0, volume=0.0) if b["date"] == SESS[idx - 21] else b
              for b in bars]
    f = cap.price_facts(filler, SESS, FORMATION)
    assert f["px_d21"] == 100.0 and f["px_high_252"] == 100.0 and f["px_d"] == 100.0 and f["close"] == 100.0
    missing = [dict(b, close=999.0, adj_close=999.0, volume=None) if b["date"] == SESS[idx - 21] else b for b in bars]
    assert cap.price_facts(missing, SESS, FORMATION)["px_d21"] == 100.0             # no volume: not an observation
    ranged = [dict(b, close=999.0, adj_close=999.0, open=900.0, volume=0) if b["date"] == SESS[idx - 21] else b
              for b in bars]
    assert cap.price_facts(ranged, SESS, FORMATION)["px_high_252"] == 100.0         # a range does not make it one
    today = cap.price_facts(mk_bars(base=100.0, last_volume=0), SESS, FORMATION)
    assert today["close"] is None and today["px_d"] is None                         # no valid observation on d
    early = [dict(b, volume=0.0) if b["date"] <= SESS[idx - 252] else b for b in bars]
    assert cap.price_facts(early, SESS, FORMATION)["px_d252"] is None               # the first valid one is too late
    flat = [dict(b, close=100.0 + i, adj_close=100.0 + i, volume=1000.0 if i % 2 else 0.0)
            for i, b in enumerate(bars)]
    f = cap.price_facts(flat, SESS, FORMATION)
    assert f["dollar_volume_63"] == statistics_median_valid(flat[-63:])
    assert cap.valid_observation({"close": 1.0, "volume": 1.0})
    for b in ({"close": 0, "volume": 1}, {"close": 1, "volume": 0}, {"close": 1, "volume": None}, {"close": 1}):
        assert not cap.valid_observation(b)


# --------------------------------------------------------------------------- K3c: raw answers (ChatGPT, 17 Dec)
NY_OFF = -18000                                                     # New York in winter, as the chart's meta gives it


def _ts(day):
    """09:30 New York of a day, as the chart's timestamps give it."""
    d = dt.datetime.fromisoformat(day + "T14:30:00+00:00")
    return int(d.timestamp())


def raw_chart(bars, *, ts=None, adj=None, off=NY_OFF):
    """A Yahoo v8 chart answer holding these bars, the way the provider writes it."""
    days = [b["date"] for b in bars]
    q = {k: [b.get(k if k != "adjclose" else "adj_close") for b in bars] for k in ("open", "high", "low", "close", "volume")}
    return json.dumps({"chart": {"error": None, "result": [{
        "meta": {"gmtoffset": off, "currency": "USD"},
        "timestamp": ts if ts is not None else [_ts(d) for d in days],
        "indicators": {"quote": [q], "adjclose": [{"adjclose": adj if adj is not None else [b.get("adj_close") for b in bars]}]}}]}})


def real_parse(text, now_ts):
    return jt.LiveSource.parse_bars(None, text, now_ts)


def through_parser(text):
    bars = cap.bars_shape(text, real_parse, NOW_TS)
    return None if bars is None else cap.price_facts(bars, SESS, FORMATION)


NOW_TS = int(dt.datetime(2027, 1, 1, 9, 17, tzinfo=dt.timezone.utc).timestamp())


def test_k3c_raw_answers_through_the_real_parser():
    """ChatGPT reproduced each of these through the raw-chart path among valid prices of 100: a boolean volume,
    a Sunday 999 before a Monday without a trade, and 261 adjusted closes for 260 timestamps all became a 999."""
    idx = len(SESS) - 1
    bars = mk_bars(base=100.0)
    clean = through_parser(raw_chart(bars))
    assert clean["px_d21"] == 100.0 and clean["px_high_252"] == 100.0 and clean["close"] == 100.0

    # a boolean volume at d-21 with a price of 999
    text = raw_chart([dict(b, close=999.0, adj_close=999.0, volume=True) if b["date"] == SESS[idx - 21] else b for b in bars])
    assert through_parser(text) is None
    assert "not a number" in cap.raw_chart_error(json.loads(text))
    # a string or non-finite value anywhere is the same
    for bad in ("100", float("inf"), False):
        t = json.loads(raw_chart(bars))
        t["chart"]["result"][0]["indicators"]["quote"][0]["close"][5] = bad
        assert "close list holds a value that is not a number" in cap.raw_chart_error(json.loads(json.dumps(t)))
    # a Sunday 999 followed by a Monday without a trade
    monday = next(d for d in SESS[idx - 40: idx] if dt.date.fromisoformat(d).weekday() == 0)
    sunday = (dt.date.fromisoformat(monday) - dt.timedelta(days=1)).isoformat()
    week = []
    for b in bars:
        if b["date"] == monday:
            week.append(dict(date=sunday, open=999.0, high=999.0, low=999.0, close=999.0, adj_close=999.0, volume=500.0))
            week.append(dict(b, volume=0.0))
        else:
            week.append(b)
    f = through_parser(raw_chart(week))
    assert f is not None and f["px_high_252"] == 100.0 and f["px_d21"] == 100.0       # a weekend bar is never a price
    # 261 adjusted closes for 260 timestamps: the shifted list put a 999 on a session
    shifted = [b["adj_close"] for b in bars]
    shifted.insert(idx - 21, 999.0)
    text = raw_chart(bars, adj=shifted)
    assert through_parser(text) is None and "adjclose list does not match" in cap.raw_chart_error(json.loads(text))
    # one trading date given twice (two timestamps of one New York day)
    ts = [_ts(b["date"]) for b in bars]
    ts[idx - 21] = ts[idx - 22] + 3600
    text = raw_chart(bars, ts=ts)
    assert through_parser(text) is None and "one trading date twice" in cap.raw_chart_error(json.loads(text))
    # a timestamp that is not a whole number, a missing adjusted-close list, a boolean offset
    t = json.loads(raw_chart(bars))
    t["chart"]["result"][0]["timestamp"][3] = 1.5
    assert "not whole numbers" in cap.raw_chart_error(t)
    t = json.loads(raw_chart(bars))
    del t["chart"]["result"][0]["indicators"]["adjclose"]
    assert "lacks its quote or adjusted-close" in cap.raw_chart_error(t)
    t = json.loads(raw_chart(bars))
    t["chart"]["result"][0]["meta"]["gmtoffset"] = True
    assert "offset is not a whole number" in cap.raw_chart_error(t)
    # the calendar's answer goes through the same check
    assert cap.bars_shape(raw_chart(bars, adj=shifted), real_parse, NOW_TS) is None


def test_k3d_the_raw_check_is_part_of_accepting_an_answer():
    """ChatGPT, 17 Dec: the raw check ran after the retry loop had accepted the answer, so a malformed first
    answer was archived as ok and the name failed although a clean second answer was there. The v6 source now
    asks again; January's source is unchanged."""
    bars = mk_bars(base=100.0)
    idx = len(SESS) - 1
    bad = raw_chart([dict(b, volume=True) if b["date"] == SESS[idx - 21] else b for b in bars])
    good = raw_chart(bars)
    when = lambda: dt.datetime(2027, 1, 1, 9, 17, tzinfo=dt.timezone.utc)  # noqa: E731

    class Answer:                                                        # what urllib's opener gives back
        def __init__(self, text):
            self.text = text

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return self.text.encode("utf-8")

    def opener_of(answers):
        seen = []

        def opener(req, timeout):
            seen.append(req.full_url)
            return Answer(answers[min(len(seen), len(answers)) - 1])
        return opener, seen
    op, seen = opener_of([bad, good])
    ans = cap.V6Source("k", cap.SOURCE_SETTINGS, opener=op, sleep=lambda s: None, now_fn=when).bars("ZV0001.US")
    assert ans["status"] == "ok" and ans["text"] == good and ans["tries"] == 2
    assert cap.bars_shape(ans["text"], real_parse, NOW_TS) is not None
    op, seen = opener_of([bad])
    ans = cap.V6Source("k", cap.SOURCE_SETTINGS, opener=op, sleep=lambda s: None, now_fn=when).bars("ZV0001.US")
    assert ans["status"] == "failed" and ans["text"] == "" and len(seen) == ans["tries"] > 1   # every answer malformed
    op, seen = opener_of([bad, good])                                       # January's source: as it was
    ans = jt.LiveSource("k", cap.SOURCE_SETTINGS, opener=op, sleep=lambda s: None, now_fn=when).bars("ZV0001.US")
    assert ans["status"] == "ok" and ans["text"] == bad and ans["tries"] == 1
    assert "V6Source(token, p, now_fn=now_fn)" in (ROOT / "scripts" / "score_v6_capture.py").read_text(encoding="utf-8")
    # 1.0.8 (ChatGPT, 17 Dec): an answer with no timestamps, or whose closes are all null, is asked again; a
    # non-object metadata with no timestamps is refused instead of aborting the capture
    empty = json.dumps({"chart": {"error": None, "result": [{"meta": {"gmtoffset": NY_OFF}, "timestamp": [],
                                                             "indicators": {"quote": [{}], "adjclose": [{"adjclose": []}]}}]}})
    nulls = raw_chart([dict(b, close=None) for b in bars])
    abort = json.dumps({"chart": {"result": [{"timestamp": [], "meta": [1]}]}})
    for first in (empty, nulls, abort):
        op, seen = opener_of([first, good])
        ans = cap.V6Source("k", cap.SOURCE_SETTINGS, opener=op, sleep=lambda s: None, now_fn=when).bars("ZV0001.US")
        assert ans["status"] == "ok" and ans["text"] == good and ans["tries"] == 2           # recovered
        op, seen = opener_of([first])
        ans = cap.V6Source("k", cap.SOURCE_SETTINGS, opener=op, sleep=lambda s: None, now_fn=when).bars("ZV0001.US")
        assert ans["status"] == "failed" and len(seen) == ans["tries"] == 6                  # exhausted: 3 rounds x 2 hosts
        assert cap.bars_shape(first, real_parse, NOW_TS) is None                             # and never an abort
    assert not cap.v6_accepts("not json", NOW_TS) and cap.v6_accepts(good, NOW_TS)
    assert "metadata is not an object" in cap.raw_chart_error(json.loads(abort))         # even with no timestamps
    real = cap.ams.parse_chart
    for err in (AttributeError, TypeError, KeyError, IndexError):
        def broken(payload, now_ts=None, err=err):
            raise err("the parser failed")
        cap.ams.parse_chart = broken
        try:
            assert cap.v6_accepts(good, NOW_TS) is False                                   # refused, never raised
        finally:
            cap.ams.parse_chart = real
    # metadata present but not an object is malformed, before the parser reads it
    for meta in ([1, 2], None, "x"):
        t = json.loads(good)
        t["chart"]["result"][0]["meta"] = meta
        assert "metadata is not an object" in cap.v6_chart_error(t)
    t = json.loads(good)
    del t["chart"]["result"][0]["meta"]
    assert cap.raw_chart_error(t) is None                                 # absent: the offset is zero


def test_k3c_the_seeding_observation_must_be_a_session():
    """1.0.6: a carried price is seeded only by a verified session; a holiday or weekend bar never seeds one."""
    idx = len(SESS) - 1
    bars = mk_bars(base=100.0)
    holiday = "2026-11-26"                                          # Thanksgiving: NYSE closed
    assert not cap.verified_session(holiday) and cap.verified_session(SESS[idx])
    assert not cap.verified_session("2025-06-30") and not cap.verified_session("2028-01-03")   # outside the frozen table
    assert not cap.verified_session(None) and not cap.verified_session("2026-1-5")
    seed = [dict(date=holiday, open=999.0, high=999.0, low=999.0, close=999.0, adj_close=999.0, volume=10.0)]
    after = [dict(b, volume=0.0) if holiday < b["date"] <= SESS[idx - 21] else b for b in bars]
    f = cap.price_facts(sorted(seed + after, key=lambda b: b["date"]), SESS, FORMATION)
    assert f["px_d21"] == 100.0 and f["px_high_252"] == 100.0


def statistics_median_valid(bars):
    import statistics
    return statistics.median(b["close"] * b["volume"] if b["volume"] > 0 else 0.0 for b in bars)


def statistics_median(bars):
    import statistics
    return statistics.median(b["close"] * b["volume"] for b in bars)


def test_k4_provider_fields():
    f = cap.fundamental_facts(mk_fund(3, "Technology", "Semiconductors", roa=0.07, opm=-0.1, eps=-1.5, book=12.0), PROTO)
    assert (f["roa"], f["roe"], f["operating_margin"], f["revenue_ttm"], f["eps_ttm"], f["book_value_ps"]) == (0.07, 0.12, -0.1, 1e9, -1.5, 12.0)
    assert (f["eps_now"], f["eps_90"], f["eps_analysts"], f["fiscal_end"]) == (2.2, 2.0, 6.0, "2027-12-31")
    assert (f["issuer_number"], f["country"], f["sec_type"], f["target"]) == ("0000000004", "United States", "Common Stock", 70.0)
    assert cap.number("1.5") == 1.5 and cap.number("NA") is None and cap.number(True) is None and cap.number(float("nan")) is None
    assert cap.fundamental_facts({"Highlights": "NA"}, PROTO)["roa"] is None


def test_k5_v5_for_a_name():
    row = {"scoring_schema_version": "5.12.0", "scoring_reco_source": "scoring.py v5.12.0", "overall_score": 61.5,
           "current_price": 50.2, "warnings": FULL_RUN}
    assert cap.v5_check(row, 50.0) == (61.5, None)
    assert cap.v5_check(dict(row, scoring_reco_source="scoring.py v5.11.4"), 50.0) == (None, "v5_version")
    assert cap.v5_check(dict(row, current_price=50.3), 50.0) == (None, "v5_price_vintage")             # 0.6% away
    assert cap.v5_check(dict(row, scoring_schema_version="5.13.0"), 50.0) == (None, "v5_version")
    assert cap.v5_check(dict(row, overall_score=None), 50.0) == (None, "v5_no_score")
    assert cap.v5_check(None, 50.0) == (None, "v5_not_listed") and cap.v5_check(row, None) == (None, "v5_price_vintage")


def test_k6_a_complete_capture_scores_after_reading():
    listed, bars, funds = world()
    res, src = run_capture(listed, bars, funds)
    assert res["complete"] and res["v5_valid"] and res["price_date"] == FORMATION, res["reason"]
    assert res["counts"]["candidates"] == 60 and res["counts"]["failed"] == 0
    assert sum(1 for c in src.calls if c[0] == "fundamentals") == 60                          # the small names are not read
    cap.score_formation(res, PROTO, "v6-test")
    result = res["result"]
    assert result["counts"]["scored"] == 60 and result["counts"]["pool"] == 60 and result["coverage_ok"] is False
    assert res["checks"]["same_capture"] == [] and res["checks"]["target_independence"] == [] and res["checks"]["removal"] == []
    assert res["checks"]["removal_sample"] == 12 and res["checks"]["removal_all_light"] == []
    assert len(result["books"]["v6"]["names"]) == len(result["books"]["v5"]["names"]) == 6   # three an industry, two industries
    grp = {r["grp"] for r in res["raw"]}
    assert grp == {"calendar", "bars", "fundamentals", "production_row"}
    assert all(r["payload_sha256"] for r in res["raw"] if r["status"] == "ok")


def test_k7_failed_names_and_a_short_list():
    listed, bars, funds = world()
    for n in listed[:31]:                                                                       # 31 of the 3,000 names read fail
        bars[n["symbol"]] = "failed"
    res, _ = run_capture(listed, bars, funds)
    assert not res["complete"] and res["reason"].startswith("31 of 3000 names failed")
    l2, b2, f2 = world()
    f2[l2[1]["symbol"]] = "no_data"                                                             # "no data" is an answer, not a failure
    f2[l2[2]["symbol"]] = "failed"                                                              # one failure counts once
    b2[l2[3]["symbol"]] = {"bars": "not a list"}                                                # an unreadable answer fails its own name
    res, src = run_capture(l2, b2, f2)
    assert res["complete"] and res["counts"]["failed"] == 2
    assert ("fundamentals", l2[3]["symbol"]) not in src.calls                                   # no close was read, so no fundamentals
    short, b2, f2 = world(n_read=10, n_small=100)
    res, src = run_capture(short, b2, f2)
    assert not res["complete"] and "fewer than 3000" in res["reason"] and src.calls == []


def test_k8_the_formation_day_and_the_vintage_of_v5():
    listed, bars, funds = world()
    res, _ = run_capture(listed, bars, funds, cal=mk_bars(sess=sessions(last="2026-12-30")))
    assert not res["complete"] and res["reason"].startswith("the SPY calendar does not match NYSE's sessions (missing 2026-12-31")
    later = mk_bars(sess=sessions(last="2027-01-04"))                         # a seal of window 1 run after 4 Jan's close
    res, _ = run_capture(listed, bars, funds, cal=later, cal2=later, start=dt.datetime(2027, 1, 5, 4, 17, tzinfo=UTC))
    assert not res["complete"] and "not the window's formation day 2026-12-31" in res["reason"]
    for snap, why in (("2026-12-31 20:00:00+00", "not taken after the formation close"),
                      ("2027-01-04 13:00:00+00", "after 07:30 New York")):
        res, _ = run_capture(listed, bars, funds, snap=snap)
        assert res["complete"] and not res["v5_valid"] and why in res["v5_reason"]
        assert {r["_v5_reason"] for r in res["records"]} == {"v5_formation_invalid"}
    l2, b2, f2 = world(version="5.13.0")
    res, _ = run_capture(l2, b2, f2)
    assert not res["v5_valid"] and "not the pinned 5.12.0" in res["v5_reason"]
    l4, b4, f4 = world(updated=dt.datetime(2026, 12, 31, 20, 13, tzinfo=dt.timezone.utc).timestamp())   # refreshed before the close
    res, _ = run_capture(l4, b4, f4)
    assert res["v5_valid"] and {r["_v5_reason"] for r in res["records"]} == {"v5_row_vintage"}
    l3, b3, f3 = world(price=60.0)                                                              # production's price is another day's
    res, _ = run_capture(l3, b3, f3)
    assert res["v5_valid"] and {r["_v5_reason"] for r in res["records"]} == {"v5_price_vintage"}
    cap.score_formation(res, PROTO, "v6-test")
    assert res["result"]["counts"]["pool"] == 0                                                 # scored, but none matched


class Store:
    def __init__(self, listed, snap):
        self.listed, self.snap, self.tables, self.loads = listed, snap, {}, []

    def table_exists(self, session, project, dataset, table):
        if getattr(self, "outage", False):
            raise RuntimeError("table check: HTTP 503")
        return table in self.tables

    def ensure_table(self, session, project, dataset, table, spec=None):
        assert spec is cap.TABLES[table]
        self.tables.setdefault(table, [])
        return True

    def load(self, session, project, dataset, location, table, day, rows, run_id, schema=None, disposition="WRITE_TRUNCATE", **_kw):
        assert disposition == "WRITE_APPEND" and day is None and schema is cap.TABLES[table][0]
        fields = {f["name"]: f for f in schema}
        for r in rows:
            assert set(r) <= set(fields), sorted(set(r) - set(fields))
            assert all(r.get(n) is not None for n, f in fields.items() if f["mode"] == "REQUIRED"), (table, [n for n, f in fields.items() if f["mode"] == "REQUIRED" and r.get(n) is None])
        self.tables[table].extend(json.loads(json.dumps(rows)))
        self.loads.append(table)
        return len(rows)

    def run_query(self, session, project, location, sql):
        attempts = self.tables.get(cap.TABLE_ATTEMPTS, [])
        if cap.UNIVERSE_TABLE in sql:
            return [{"symbol": n["symbol"], "snap_at": self.snap, "row_json": n["row_json"]} for n in self.listed]
        if "COUNT(*)" in sql:
            day = re.search(r"DATE '(\d{4}-\d{2}-\d{2})'", sql).group(1)
            return [{"n": str(sum(1 for a in attempts if a["mode"] == "dry_run" and a["complete"] and a["started_at"].startswith(day)
                                  and not str(a.get("reason") or "").startswith("limited")))}]
        assert "mode IN ('reserved', 'seal')" in sql
        return [{"window_no": str(a["window_no"]), "mode": a["mode"], "capture_id": a["capture_id"], "manifest": a["manifest"]}
                for a in attempts if a["mode"] in ("reserved", "seal")]


@pytest.fixture()
def store(monkeypatch):
    listed, bars, funds = world()
    st = Store(listed, SNAP_OK)
    for name in ("ensure_table", "load"):
        monkeypatch.setattr(asd, name, getattr(st, name))
    monkeypatch.setattr(asd, "table_exists", lambda *a, **k: pytest.fail("the collector checks tables through table_present"))
    monkeypatch.setattr(cap, "table_present", st.table_exists)
    monkeypatch.setattr(asd, "run_query", lambda *a, **k: pytest.fail("the collector reads through query_all only"))
    monkeypatch.setattr(cap, "query_all", st.run_query)
    st.bound = True                                       # production's run bound (the v1.0.3 binding, stood in for)
    monkeypatch.setattr(cap, "SEALING_ARMED", True)       # the seal path, as it will run once armed (K20: not armed)
    real_binding = cap.run_binding
    monkeypatch.setattr(cap, "run_binding", lambda *a, **k: (True, "") if st.bound else real_binding(*a, **k))

    def go(when, proto=SMALL, **kw):
        return cap.run(None, lambda _s: FakeSource(bars, funds), proto=proto, project="p", dataset="d", location="US",
                       now_fn=Clock(dt.datetime.fromisoformat(when).replace(tzinfo=UTC)), sleep=lambda s: None,
                       run_id="77", commit="c0ffee", **kw)

    st.go = go
    return st


def test_k9_run_writes_last_seals_once_and_logs_no_symbol(store, capsys):
    assert store.go("2027-01-01T04:17:00") == 2                                                 # a seal needs --write
    assert store.loads == []
    assert store.go("2027-01-01T04:17:00", write=True) == 0
    # the reservation before any input, then the inputs and the lock before scoring
    assert store.loads == [cap.TABLE_ATTEMPTS, cap.TABLE_RAW, cap.TABLE_ATTEMPTS, cap.TABLE_NAMES, cap.TABLE_ATTEMPTS]
    reserved, lock, result = store.tables[cap.TABLE_ATTEMPTS]
    assert reserved["mode"] == "reserved" and not reserved["sealed"] and reserved["capture_id"] == lock["capture_id"]
    assert reserved["reason"] == "reserved before the inputs are written; the lock follows"
    assert lock["mode"] == "seal" and lock["sealed"] and not lock["qualified"] and lock["reason"].startswith("locked before scoring")
    assert result["mode"] == "seal_result" and result["qualified"] and not result["sealed"] and result["pooled"] == 60
    assert result["capture_id"] == lock["capture_id"] and result["window_no"] == lock["window_no"] == 1
    assert len(store.tables[cap.TABLE_NAMES]) == 3000
    n = next(r for r in store.tables[cap.TABLE_NAMES] if r["symbol"] == "ZV0000.US")
    assert n["status"] == "scored" and n["pooled"] and n["record"] and n["detail"] and json.loads(n["record"])["id"] == "ZV0000.US"
    assert next(r for r in store.tables[cap.TABLE_NAMES] if r["symbol"] == "ZW0000.US")["prescreen"] == "no_traded_close"
    assert store.go("2027-01-01T05:17:00", write=True) == 0 and store.loads.count(cap.TABLE_ATTEMPTS) == 3   # idle: locked
    out = capsys.readouterr().out
    assert not re.search(r"Z[VW]\d{4}", out) and "LOCKED as the window's capture before scoring" in out
    assert "the window's capture is qualified" in out and "matched pool 60" in out and "RESERVED the window" in out


def test_k9_a_dry_run_is_never_a_seal_and_runs_once_a_day(store):
    assert store.go("2026-12-31T04:17:00", write=True) == 0                                     # before the first window opens
    a = store.tables[cap.TABLE_ATTEMPTS]
    assert len(a) == 1 and a[0]["mode"] == "dry_run" and not a[0]["sealed"] and a[0]["window_no"] is None
    assert store.go("2026-12-31T09:17:00", write=True) == 0 and len(store.tables[cap.TABLE_ATTEMPTS]) == 1   # one a day
    assert store.go("2027-01-01T04:17:00", write=True) == 0 and store.tables[cap.TABLE_ATTEMPTS][-1]["qualified"]
    assert [a["mode"] for a in store.tables[cap.TABLE_ATTEMPTS]] == ["dry_run", "reserved", "seal", "seal_result"]


def test_k10_the_manifest_names_no_symbol():
    listed, bars, funds = world()
    res, _ = run_capture(listed, bars, funds)
    cap.score_formation(res, PROTO, "v6-test")
    m = cap.build_manifest(res, proto=PROTO, capture_id="v6-test", mode="seal", window=W1, snapshot_at=SNAP_OK, commit="c0ffee")
    text = json.dumps(m)
    assert not re.search(r"Z[VW]\d{4}", text)
    assert m["v5"]["valid"] and m["v5"]["pinned_version"] == "5.12.0" and m["v5"]["by_reason"] == {"valid": 60}
    assert m["v5"]["run_bound"] is False and m["v5"]["row_rule"]["acquisition_status"] == "success"
    assert m["protocol"]["sha256"] == v6.PROTOCOL_SHA256 and m["scorer"]["counts"]["pool"] == 60
    assert all(c["passed"] for k, c in m["checks"].items() if isinstance(c, dict))
    assert set(m["books"]) == {"v6", "v5"} and len(m["books"]["v6"]["names_sha256"]) == 64


def test_k11_workflow_and_ci():
    wf = (ROOT / ".github" / "workflows" / "score_v6_capture.yml").read_text(encoding="utf-8")
    assert "python scripts/score_v6_capture.py" in wf and "TFB_V6_CAPTURE" in wf and "EODHD_API_KEY: ${{ secrets.EODHD_API_KEY }}" in wf
    assert re.search(r'cron: "17 4,10 \* \* \*"', wf) and "persist-credentials: false" in wf and "contents: read" in wf
    assert not re.search(r"\b[A-Z]{1,5}\.US\b", wf)
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_score_v6_capture.py \\") == 1
    assert cap.__version__ == "1.0.9" and "VERSION 1.0.9 (2026-12-18)" in (ROOT / "scripts" / "score_v6_capture.py").read_text(encoding="utf-8")
    import capture_safety as cs                                       # 1.0.4: one copy of the calendar, reader and table check
    assert cap.NYSE_CLOSURES is cs.NYSE_CLOSURES and cap.nyse_sessions is cs.nyse_sessions
    assert REAL_TABLE_PRESENT is cs.table_present and cap.last_completed_session is cs.last_completed_session


def test_k9_the_first_complete_capture_is_locked_even_when_it_does_not_qualify(store, capsys):
    store.snap = "2026-12-31 20:00:00+00"                                                      # taken before the formation close
    assert store.go("2027-01-01T04:17:00", write=True) == 0
    _, lock, result = store.tables[cap.TABLE_ATTEMPTS]
    assert lock["sealed"] and not result["qualified"] and not result["v5_valid"] and result["pooled"] == 0
    assert result["reason"].startswith("locked, NOT qualified: v5 is not valid")
    store.snap = SNAP_OK                                                                       # no second capture can cure it
    assert store.go("2027-01-01T10:17:00", write=True) == 0
    assert len(store.tables[cap.TABLE_ATTEMPTS]) == 3
    out = capsys.readouterr().out
    assert "v5 NOT valid" in out and "window 1 is sealed" in out


def test_k9_a_pool_under_the_floor_does_not_qualify(store):
    assert store.go("2027-01-01T04:17:00", proto=PROTO, write=True) == 0                         # 60 matched names, floor 1,000
    result = store.tables[cap.TABLE_ATTEMPTS][-1]
    assert result["pooled"] == 60 and result["coverage_ok"] is False and not result["qualified"]
    assert result["reason"] == "locked, NOT qualified: the matched pool is under the floor of 1,000 issuers"


def test_k12_fundamentals_only_from_5_usd_and_nyse_sessions():
    listed, bars, funds = world()
    low = listed[5]["symbol"]
    bars[low][-1].update(close=4.5)
    res, src = run_capture(listed, bars, funds)
    assert res["complete"] and ("fundamentals", low) not in src.calls and listed[5]["prescreen"] == "close_below_5"
    assert res["counts"]["candidates"] == 59
    holed = [b for b in mk_bars() if not ("2026-06-01" <= b["date"] <= "2026-06-12")]
    res, _ = run_capture(listed, bars, funds, cal=holed)
    assert not res["complete"] and res["reason"] == ("the SPY calendar does not match NYSE's sessions "
                                                     "(missing 2026-06-01, 2026-06-02, 2026-06-03; not NYSE sessions none)")
    extra = mk_bars() + [{"date": "2026-11-26", "open": 50.0, "close": 50.0, "adj_close": 50.0, "volume": 1.0}]   # Thanksgiving
    res, _ = run_capture(listed, bars, funds, cal=sorted(extra, key=lambda b: b["date"]))
    assert not res["complete"] and "not NYSE sessions 2026-11-26" in res["reason"]


def test_k13_the_light_removal_check_catches_a_filled_gap(monkeypatch):
    listed, bars, funds = world()
    res, _ = run_capture(listed, bars, funds)
    real = v6.raw_inputs

    def filled(r, proto, capture_day):
        vals, why = real(r, proto, capture_day)
        if "Q1" in why:
            vals["Q1"] = 0.05
            why.pop("Q1")
        return vals, why

    monkeypatch.setattr(v6, "raw_inputs", filled)
    cap.score_formation(res, PROTO, "v6-test")
    assert len(res["checks"]["removal_all_light"]) == 60 and res["checks"]["removal_all_light"][0] == "a scored name keeps Q1 without roa"


def test_k14_both_calendars_must_hold_nyse_sessions_and_an_error_answer_is_a_failure():
    listed, bars, funds = world()
    no_wednesday = [b for b in mk_bars() if b["date"] != "2026-11-18"]
    res, _ = run_capture(listed, bars, funds, cal2=no_wednesday)
    assert not res["complete"] and res["reason"].startswith("the QQQ calendar does not match NYSE's sessions (missing 2026-11-18")
    res, _ = run_capture(listed, bars, funds, cal=no_wednesday, cal2=no_wednesday)             # ChatGPT's case: both miss it
    assert not res["complete"] and res["reason"].startswith("the SPY calendar does not match NYSE's sessions (missing 2026-11-18")
    bars[listed[4]["symbol"]] = []                                                              # an error read as no bars
    res, _ = run_capture(listed, bars, funds)
    assert res["counts"]["failed"] == 1 and listed[4]["record"]["request_failed"]


class Resp:
    def __init__(self, body, status=200):
        self.body, self.status_code = body, status

    def json(self):
        return self.body


class BQ:
    """A BigQuery query API in miniature: the first answer, then each poll or page in turn."""
    def __init__(self, first, rest):
        self.first, self.rest, self.calls = first, list(rest), []

    def post(self, url, timeout=None, json=None):
        self.calls.append(("post", url, json))
        return self.first

    def get(self, url, params=None, timeout=None):
        self.calls.append(("get", url, dict(params or {})))
        return self.rest.pop(0)


SCHEMA = {"fields": [{"name": "symbol"}, {"name": "n"}]}


def page(rows, total, token=None, complete=True, job="j1"):
    b = {"jobComplete": complete, "jobReference": {"jobId": job, "location": "US"}, "totalRows": str(total)}
    if complete:
        b.update(schema=SCHEMA, rows=[{"f": [{"v": s}, {"v": str(i)}]} for i, s in rows])
    if token:
        b["pageToken"] = token
    return Resp(b)


def test_k15_query_all_reads_every_page_or_refuses():
    first = page([], 5, complete=False)
    bq = BQ(first, [page([(0, "ZV0000.US"), (1, "ZV0001.US")], 5, token="t2"),
                    page([(2, "ZV0002.US"), (3, "ZV0003.US")], 5, token="t3"),
                    page([(4, "ZV0004.US")], 5)])
    rows = cap.query_all(bq, "p", "US", "SELECT 1")
    assert [r["symbol"] for r in rows] == ["ZV%04d.US" % i for i in range(5)] and rows[4]["n"] == "4"
    gets = [c for c in bq.calls if c[0] == "get"]
    assert [g[2].get("pageToken") for g in gets] == [None, "t2", "t3"] and all(g[1].endswith("/queries/j1") for g in gets)
    assert bq.calls[0][2]["maxResults"] == 5000
    with pytest.raises(RuntimeError, match="read 2 of 3 rows"):                                # a short read is refused
        cap.query_all(BQ(page([(0, "ZV0000.US"), (1, "ZV0001.US")], 3), []), "p", "US", "SELECT 1")
    with pytest.raises(RuntimeError, match="carries no job"):
        cap.query_all(BQ(page([(0, "ZV0000.US")], 2, token="t2", job=None), []), "p", "US", "SELECT 1")
    with pytest.raises(RuntimeError, match="not complete after 2 waits"):
        cap.query_all(BQ(page([], 1, complete=False), [page([], 1, complete=False)] * 3), "p", "US", "SELECT 1", max_waits=2)
    with pytest.raises(RuntimeError, match="boom"):
        cap.query_all(BQ(Resp({"errors": [{"message": "boom"}]}), []), "p", "US", "SELECT 1")
    with pytest.raises(RuntimeError, match="HTTP 403"):
        cap.query_all(BQ(Resp({}, status=403), []), "p", "US", "SELECT 1")
    assert cap.query_all(BQ(page([], 0), []), "p", "US", "SELECT 1") == []


def test_k16_v5_needs_a_full_run_and_a_bound_scoring_run(store, capsys):
    row = {"scoring_schema_version": "5.12.0", "scoring_reco_source": "scoring.py v5.12.0", "overall_score": 61.5,
           "current_price": 50.2, "warnings": FULL_RUN}
    assert cap.v5_check(dict(row, warnings=QUOTE_ONLY), 50.0) == (None, "v5_preserved")
    assert cap.v5_check(dict(row, warnings="acquisition_status:preserved"), 50.0) == (None, "v5_preserved")
    assert cap.v5_check(dict(row, warnings=FULL_RUN + "; intraday_quote_currency:USD"), 50.0) == (None, "v5_preserved")
    assert cap.v5_check(dict(row, warnings=None), 50.0) == (None, "v5_not_full_run")
    assert cap.v5_check(dict(row, warnings="acquisition_status:unavailable"), 50.0) == (None, "v5_not_full_run")
    assert cap.v5_check(dict(row, warnings="acquisition_status:success; acquisition_status:partial"), 50.0) == (None, "v5_not_full_run")
    assert cap.v5_check(dict(row, warnings="acquisition_status:partial; acquisition_status:success"), 50.0) == (None, "v5_not_full_run")
    assert cap.v5_check(dict(row, warnings=" Acquisition_Status:SUCCESS "), 50.0) == (61.5, None)
    # Codex's case: a quote refresh after the close moves the price and the row's time, the score is older
    listed, bars, funds = world(warnings=QUOTE_ONLY)
    res, _ = run_capture(listed, bars, funds)
    assert res["v5_valid"] and {r["_v5_reason"] for r in res["records"]} == {"v5_preserved"}
    cap.score_formation(res, PROTO, "v6-test")
    assert res["result"]["counts"]["pool"] == 0
    # the real binding: not built, so a complete seal is locked and NOT qualified
    store.bound = False
    assert store.go("2027-01-01T04:17:00", proto=SMALL, write=True) == 0
    _, lock, result = store.tables[cap.TABLE_ATTEMPTS]
    assert lock["sealed"] and lock["v5_run_bound"] is False and result["v5_valid"] and result["pooled"] == 60
    assert not result["qualified"] and result["v5_run_bound"] is False
    assert result["reason"] == "locked, NOT qualified: production's scoring run is not bound to the formation (the binding comes with protocol v1.0.3)"
    assert json.loads(result["manifest"])["v5"]["run_bound"] is False
    out = capsys.readouterr().out
    assert "production's scoring run NOT bound" in out and "the window's capture is NOT qualified" in out


def test_k17_the_frozen_nyse_calendar():
    for day in ("2025-11-27", "2025-12-25", "2026-01-01", "2026-04-03", "2026-06-19", "2026-07-03", "2026-11-26",
                "2026-12-25", "2027-01-01", "2027-03-26", "2027-06-18", "2027-07-05", "2027-12-24"):
        assert not cap.is_nyse_session(day), day
    for day in ("2026-11-27", "2026-12-24", "2026-12-31", "2027-01-04", "2026-11-18"):         # early closes are sessions
        assert cap.is_nyse_session(day), day
    assert len(cap.NYSE_CLOSURES) == 24 and all(cap.NYSE_TABLE_FROM <= d <= cap.NYSE_TABLE_TO for d in cap.NYSE_CLOSURES)
    at = lambda t: dt.datetime.fromisoformat(t).replace(tzinfo=UTC)
    assert cap.last_completed_session(at("2027-01-01T04:17:00")) == "2026-12-31"
    assert cap.last_completed_session(at("2026-12-31T20:59:00")) == "2026-12-30"              # 15:59 New York
    assert cap.last_completed_session(at("2026-12-31T21:00:00")) == "2026-12-31"
    assert cap.last_completed_session(at("2027-01-04T10:17:00")) == "2026-12-31"              # holiday and weekend
    assert cap.last_completed_session(at("2026-07-06T12:00:00")) == "2026-07-02"              # 3 July observed
    span = cap.nyse_sessions("2026-12-31", 260)
    assert len(span) == 260 and span[-1] == "2026-12-31" and "2026-11-26" not in span and span == sorted(span)
    assert cap.nyse_sessions("2025-07-10", 10) is None and cap.nyse_sessions("2028-01-03", 5) is None
    listed, bars, funds = world()                                                              # a capture outside the table stops
    res, src = run_capture(listed, bars, funds, mode="dry_run", window=None, start=dt.datetime(2026, 1, 5, 4, 17, tzinfo=UTC))
    assert not res["complete"] and res["reason"].startswith("the frozen NYSE calendar does not cover") and src.calls == []
    assert cap.SOURCE_SETTINGS["calendar"]["bars_calendar_days"] * 5 // 7 - 12 >= cap.CAL_CHECK_SESSIONS


def test_k18_an_interrupted_reservation_leaves_the_window_inconclusive(store, monkeypatch, capsys):
    real = cap.load_chunks

    def cut(session, project, dataset, location, table, rows, run_id):
        raise RuntimeError("runner lost")

    monkeypatch.setattr(cap, "load_chunks", cut)
    with pytest.raises(RuntimeError, match="runner lost"):
        store.go("2027-01-01T04:17:00", write=True)
    assert [a["mode"] for a in store.tables[cap.TABLE_ATTEMPTS]] == ["reserved"]
    monkeypatch.setattr(cap, "load_chunks", real)
    assert store.go("2027-01-01T10:17:00", write=True) == 0                                   # no replacement capture
    assert [a["mode"] for a in store.tables[cap.TABLE_ATTEMPTS]] == ["reserved"] and not store.tables.get(cap.TABLE_RAW)
    out = capsys.readouterr().out
    assert "window 1 is inconclusive: its capture was reserved and never locked" in out
    locked, unlocked = cap.taken(None, "p", "d", "US")
    assert locked == {} and list(unlocked) == [1]


def test_k19_a_table_check_outage_stops_the_run(store, monkeypatch):
    store.outage = True
    with pytest.raises(RuntimeError, match="HTTP 503"):
        store.go("2027-01-01T04:17:00", write=True)
    assert store.loads == []

    class S:
        def __init__(self, code):
            self.code = code

        def get(self, url, timeout=None):
            return Resp({}, status=self.code)

    real = REAL_TABLE_PRESENT
    assert real(S(200), "p", "d", "t") is True and real(S(404), "p", "d", "t") is False
    with pytest.raises(RuntimeError, match="table check"):
        real(S(503), "p", "d", "t")


def test_k20_sealing_is_not_armed(store, monkeypatch, capsys):
    assert cap.__dict__["SEALING_ARMED"] is True                    # the fixture's stand-in; the file's own value:
    assert re.search(r"^SEALING_ARMED = False\b", (ROOT / "scripts" / "score_v6_capture.py").read_text(encoding="utf-8"), re.M)
    monkeypatch.setattr(cap, "SEALING_ARMED", False)
    at = lambda t: dt.datetime.fromisoformat(t).replace(tzinfo=UTC)
    assert cap.decide(PROTO, at("2027-01-01T04:17:00"), [], False)[:2] == ("dry_run", None)
    assert cap.decide(PROTO, at("2027-01-01T10:17:00"), [], True)[0] == "idle"
    assert store.go("2027-01-01T04:17:00", write=True) == 0
    assert [a["mode"] for a in store.tables[cap.TABLE_ATTEMPTS]] == ["dry_run"]
    assert store.tables[cap.TABLE_ATTEMPTS][0]["window_no"] is None and not store.tables[cap.TABLE_ATTEMPTS][0]["sealed"]
    assert store.go("2027-01-01T10:17:00", write=True) == 0 and len(store.tables[cap.TABLE_ATTEMPTS]) == 1
    out = capsys.readouterr().out
    assert "window 1 is open but sealing is not armed: one dry run a day" in out and "RESERVED" not in out and "LOCKED" not in out


class _Resp:
    def __init__(self, code, body=None):
        self.status_code, self._body = code, body or {}

    def json(self):
        return self._body


class _Session:
    """BigQuery's tables endpoint: 404 on the first look, then it records what is created."""

    def __init__(self):
        self.created = {}

    def get(self, url, timeout=None):
        name = url.rsplit("/", 1)[-1]
        if name not in self.created:
            return _Resp(404)
        body = self.created[name]
        return _Resp(200, {"schema": body["schema"], **({"timePartitioning": body["timePartitioning"]}
                                                       if "timePartitioning" in body else {})})

    def post(self, url, json=None, timeout=None):
        self.created[json["tableReference"]["tableId"]] = json
        return _Resp(200)


def test_k21_the_real_table_helper_creates_every_table_and_accepts_it_again():
    """1.0.9: the dry run of 17 Dec stopped in archive_symbol_deep.ensure_table, which unpacks four parts from a
    spec; 1.0.8 gave two. The other tests replace ensure_table, so this one drives the real helper."""
    for spec in cap.TABLES.values():
        assert len(spec) == 4
        schema, part, cluster, desc = spec
        names = {f["name"] for f in schema}
        assert part is None and cluster and set(cluster) <= names and desc.startswith("Score v6 shadow")
    s = _Session()
    cap.ensure_tables(s, "p", "d")                                   # created, with the asked clustering
    assert set(s.created) == set(cap.TABLES)
    for table, (schema, _part, cluster, _desc) in cap.TABLES.items():
        assert s.created[table]["clustering"] == {"fields": cluster} and s.created[table]["schema"]["fields"] == schema
        assert "timePartitioning" not in s.created[table]
    cap.ensure_tables(s, "p", "d")                                   # found again with its own layout: no error
    assert asd.ensure_table(s, "p", "d", cap.TABLE_NAMES, spec=cap.TABLES[cap.TABLE_NAMES]) is False
