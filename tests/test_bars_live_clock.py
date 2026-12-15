"""archive_market_series 1.6.1 / archive_symbol_deep 1.5.1 [LIVE-CLOCK].

The Yahoo reader (parse_chart) leaves out the bars of a regular session that
is open at the clock it is given. Every read of a run used to be given the
run's STARTING clock, so a run that began minutes before a venue opened and
read it minutes after stored the session's in-progress price as the day's
bar. From these versions each read is given the start plus the time the run
has taken.

L1  the reader's rule: before the open the day's bar is kept, inside it is left out
L2  the defect, pinned: without a tick, a late read keeps the in-progress bar
L3  collect_bars with a tick: the in-progress bar is left out, the clock given is start + tick
L4  the tick is read at every symbol, not once
L5  collect_outcome_bars passes the tick on
L6  live_ts: no tick, a failing tick and a backward tick all give the start
L7  the market-series run gives each read its own clock, and its retry too
L8  both versions and both deployment pins moved together
L9  the loader's run gives the tick to the deep set and to the outcome set
"""
import datetime as dt
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import archive_market_series as ms  # noqa: E402
import archive_symbol_deep as sd  # noqa: E402

UTC = dt.timezone.utc


def _ts(day, hh, mm):
    return int(dt.datetime.strptime(day, "%Y-%m-%d").replace(hour=hh, minute=mm, tzinfo=UTC).timestamp())


OPEN, CLOSE = _ts("2026-12-14", 14, 30), _ts("2026-12-14", 21, 0)
START = dt.datetime(2026, 12, 14, 14, 24, 16, tzinfo=UTC)      # six minutes before the open
START_TS = int(START.timestamp())


def _payload():
    q = {"open": [50.0, 51.0], "high": [50.0, 51.0], "low": [50.0, 51.0], "close": [50.0, 51.0], "volume": [9, 9]}
    meta = {"gmtoffset": -18000, "currentTradingPeriod": {"regular": {"start": OPEN, "end": CLOSE}}}
    return {"chart": {"result": [{"meta": meta, "timestamp": [_ts("2026-12-11", 14, 30), OPEN],
                                  "indicators": {"quote": [q]}}], "error": None}}


def _fetch(seen):
    def fetch(sym, p1, p2, now_ts):
        seen.append(now_ts)
        return ms.parse_chart(_payload(), now_ts)
    return fetch


def _dates(rows):
    return sorted({r["date"] for r in rows})


def test_l1_reader_rule():
    assert [b["date"] for b in ms.parse_chart(_payload(), START_TS)] == ["2026-12-11", "2026-12-14"]
    assert [b["date"] for b in ms.parse_chart(_payload(), OPEN + 300)] == ["2026-12-11"]
    assert [b["date"] for b in ms.parse_chart(_payload(), CLOSE)] == ["2026-12-11", "2026-12-14"]


def test_l2_without_a_tick_the_late_read_keeps_the_open_bar():
    seen = []
    rows, missing = sd.collect_bars({"AAA.US": "holding"}, START, "c", "1", _fetch(seen), lambda s: None)
    assert seen == [START_TS] and not missing
    assert _dates(rows) == ["2026-12-11", "2026-12-14"]


def test_l3_with_a_tick_the_open_bar_is_left_out():
    seen = []
    rows, missing = sd.collect_bars({"AAA.US": "holding"}, START, "c", "1", _fetch(seen), lambda s: None,
                                    tick=lambda: 900.4)
    assert seen == [START_TS + 900] and not missing
    assert _dates(rows) == ["2026-12-11"]
    assert all(r["symbol"] == "AAA.US" and r["set_reason"] == "holding" for r in rows)


def test_l4_the_tick_is_read_at_every_symbol():
    ticks = iter([0.0, 400.0, 900.0])
    seen = []
    rows, _ = sd.collect_bars({"AAA.US": "a", "BBB.US": "b", "CCC.US": "c"}, START, "c", "1", _fetch(seen),
                              lambda s: None, tick=lambda: next(ticks))
    assert seen == [START_TS, START_TS + 400, START_TS + 900]
    by = {s: _dates([r for r in rows if r["symbol"] == s]) for s in ("AAA.US", "BBB.US", "CCC.US")}
    assert by == {"AAA.US": ["2026-12-11", "2026-12-14"], "BBB.US": ["2026-12-11"], "CCC.US": ["2026-12-11"]}


def test_l5_outcome_bars_pass_the_tick():
    seen = []
    rows, missing, asked = sd.collect_outcome_bars({"AAA.US": "outcome"}, START, "c", "1", _fetch(seen),
                                                   lambda s: None, clock=lambda: 0.0, tick=lambda: 600.0)
    assert (asked, missing, seen) == (1, [], [START_TS + 600])
    assert _dates(rows) == ["2026-12-11"]


def test_l6_live_ts():
    def boom():
        raise RuntimeError("clock")
    assert ms.live_ts(100) == 100
    assert ms.live_ts(100, lambda: 7.9) == 107
    assert ms.live_ts(100, lambda: -5.0) == 100
    assert ms.live_ts(100, boom) == 100


class _Resp:
    status_code = 200

    def json(self):
        return {}


class _Session:
    def get(self, url, **kw):
        return _Resp()


def test_l7_market_series_run_reads_on_its_own_clock(capsys):
    walls = iter([10.0, 10.0, 910.0, 1810.0])     # t0, then one reading at each read
    seen, state = [], {"n": 0}

    def fetch(sym, p1, p2, now_ts):
        seen.append(now_ts)
        state["n"] += 1
        if state["n"] == 1:
            return []                              # first read fails: the series is retried
        d0 = dt.date(2026, 12, 11)
        days = []
        while len(days) < 40:
            if d0.weekday() < 5:
                days.append(d0.isoformat())
            d0 -= dt.timedelta(days=1)
        return [{"date": d, "open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "adj_close": None, "volume": 1}
                for d in reversed(days)]

    rec = ms.series_records("^GSPC")[0]
    rc = ms.run(_Session(), project="p", dataset="d", location="US", records=[rec], days=60, now=START,
                run_id="1", write=False, fetch=fetch, sleep=lambda s: None, wall=lambda: next(walls))
    assert rc == 0
    assert seen == [START_TS, START_TS + 900]      # the retry carries the later clock
    assert "dry run" in capsys.readouterr().out


def test_l8_versions_and_pins():
    assert ms.__version__ == "1.6.1" and sd.__version__ == "1.5.1"
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("archive_market_series", "1.6.1"' in pins
    assert '("archive_symbol_deep", "1.5.1"' in pins


def _deep_tests():
    import importlib.util
    spec = importlib.util.spec_from_file_location("t_archive_symbol_deep", ROOT / "tests" / "test_archive_symbol_deep.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_l9_run_gives_the_tick_to_both_sets(monkeypatch, capsys):
    t = _deep_tests()
    for k, v in (("TFB_BQ_DEEP", "on"), ("TFB_BQ_PROJECT", t.PROJECT), ("TFB_BQ_DATASET", t.DATASET),
                 ("EODHD_API_KEY", t.TOKEN), ("TFB_DEEP_NEWS_WIDE", "off"), ("GITHUB_RUN_ID", "777"),
                 ("TFB_DEEP_OUTCOME_BARS", "on")):
        monkeypatch.setenv(k, v)
    for k in ("TFB_DEEP_EODHD", "TFB_DEEP_EODHD_MAX_SHARE"):
        monkeypatch.delenv(k, raising=False)
    bq = t.FakeBQ(rows=t.DEEP_ROWS + [("O1.T", "outcome")])
    seen, state = [], {"w": 0.0}

    def fetch(ysym, p1, p2, now_ts):
        seen.append((ysym, now_ts))
        return t.bars_fetch()(ysym, p1, p2, now_ts)

    def wall():                                    # the stopwatch starts at 600 and every reading is 600 s on
        state["w"] += 600.0
        return state["w"]

    rc = sd.main(["--only", "bars"], session=bq, now=START, fetch=fetch, opener=t.make_opener(),
                 sleep=lambda s: None, clock=lambda: 0.0, wall=wall)
    assert rc == 0
    assert seen and all(ts >= START_TS + 600 for _, ts in seen)
    assert sd.yahoo_symbol("O1.T") in [y for y, _ in seen]
    assert len({ts for _, ts in seen}) == len(seen)        # a new reading at every symbol
