"""core.mem_probe 1.0.0 + advanced_analysis 4.20.0 [MEM]: the worker's memory
reading on the Top-10 build, and the gated release of freed heap.

M* read the module alone (injected readers, no process state).
R* run the mounted opportunity endpoint with synthetic rows.
Every name and number here is synthetic.
"""

from __future__ import annotations

import copy
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest

from core import mem_probe as mp

MB = 1048576


@pytest.fixture(autouse=True)
def _clean_probe_state(monkeypatch):
    """Each test starts with no pending release, no last release, no counts."""
    monkeypatch.setattr(mp, "_pending", False)
    monkeypatch.setattr(mp, "_last_release", None)
    monkeypatch.setattr(mp, "_counts", {})
    monkeypatch.delenv(mp.ENV_MODE, raising=False)
    monkeypatch.delenv(mp.ENV_DELAY, raising=False)
    yield


# --------------------------------------------------------------------------- #
# M: the module                                                               #
# --------------------------------------------------------------------------- #
def test_m1_mode_default_is_observe_and_a_typo_never_switches_release_on(monkeypatch):
    assert mp.mode() == "observe"
    for word in ("off", "OFF", " 0 ", "false", "no", "disabled", "none"):
        assert mp.mode(word) == "off", word
    for word in ("on", "ON", " 1 ", "true", "yes", "enforce"):
        assert mp.mode(word) == "on", word
    for word in ("", "  ", "onn", "release", "observe", "2", "enable"):
        assert mp.mode(word) == "observe", word
    monkeypatch.setenv("TFB_MEM_RELEASE", "on")
    assert mp.mode() == "on"
    monkeypatch.setenv("TFB_MEM_RELEASE", "off")
    assert mp.mode() == "off"
    assert mp.MODES == ("off", "observe", "on")


def test_m2_delay_is_bounded_and_garbage_reads_as_the_default(monkeypatch):
    assert mp.delay_s() == 5.0
    assert mp.delay_s("0") == 0.0
    assert mp.delay_s("30") == 30.0
    assert mp.delay_s("120") == 120.0
    assert mp.delay_s("500") == 120.0
    for bad in ("-1", "nan", "soon", "", None):
        assert mp.delay_s(bad if bad is not None else "None") == 5.0, bad
    monkeypatch.setenv("TFB_MEM_RELEASE_DELAY_S", "12.5")
    assert mp.delay_s() == 12.5


def test_m3_rss_reads_statm_field_two_times_the_page_size(tmp_path):
    f = tmp_path / "statm"
    f.write_text("90000 25600 3000 1 0 20000 0\n")
    assert mp.rss_mb(str(f), page=4096) == 100.0
    assert mp.rss_mb(str(f), page=8192) == 200.0
    f.write_text("90000\n")
    assert mp.rss_mb(str(f), page=4096) is None
    f.write_text("90000 many 3000\n")
    assert mp.rss_mb(str(f), page=4096) is None
    f.write_text("90000 -5 3000\n")
    assert mp.rss_mb(str(f), page=4096) is None
    assert mp.rss_mb(str(tmp_path / "absent"), page=4096) is None


def test_m4_peak_reads_vmhwm_in_kb(tmp_path):
    f = tmp_path / "status"
    f.write_text("Name:\tworker\nVmPeak:\t  999999 kB\nVmHWM:\t  204800 kB\nVmRSS:\t  102400 kB\n")
    assert mp.peak_mb(str(f)) == 200.0
    f.write_text("Name:\tworker\nVmRSS:\t  102400 kB\n")
    assert mp.peak_mb(str(f)) is None
    f.write_text("VmHWM:\n")
    assert mp.peak_mb(str(f)) is None
    assert mp.peak_mb(str(tmp_path / "absent")) is None


class _FakeFn:
    def __init__(self, result=None, raises=None):
        self.result, self.raises, self.calls = result, raises, []

    def __call__(self, *args):
        self.calls.append(args)
        if self.raises:
            raise self.raises
        return self.result


class _FakeLib:
    def __init__(self, **fns):
        for name, fn in fns.items():
            setattr(self, name, fn)


def test_m5_heap_names_used_free_and_mapped_and_is_none_without_glibc():
    info = mp._Mallinfo2(uordblks=50 * MB, fordblks=20 * MB, hblkhd=10 * MB,
                         arena=70 * MB, keepcost=3 * MB)
    lib = _FakeLib(mallinfo2=_FakeFn(info))
    assert mp.heap(lib) == {"used_mb": 50.0, "free_mb": 20.0, "mmap_mb": 10.0}
    assert mp.heap(_FakeLib()) is None                       # symbol missing
    assert mp.heap(_FakeLib(mallinfo2=_FakeFn(raises=OSError("x")))) is None
    assert mp.heap(object()) is None


def test_m6_read_is_one_flat_reading_and_a_missing_part_is_none(monkeypatch):
    monkeypatch.setattr(mp, "_STARTED", 1000.0)
    got = mp.read(rss=lambda: 812.5, peak=lambda: 1900.0,
                  heap_of=lambda: {"used_mb": 300.0, "free_mb": 120.0, "mmap_mb": 40.0},
                  now=lambda: 1090.04)
    assert got["pid"] == os.getpid()
    assert got["worker_age_s"] == 90.0
    assert (got["rss_mb"], got["peak_mb"]) == (812.5, 1900.0)
    assert (got["heap_used_mb"], got["heap_free_mb"], got["heap_mmap_mb"]) == (300.0, 120.0, 40.0)
    assert isinstance(got["blocks"], int) and got["blocks"] > 0
    bare = mp.read(rss=lambda: None, peak=lambda: None, heap_of=lambda: None,
                   now=lambda: 900.0)            # a clock behind the start
    assert bare["worker_age_s"] == 0.0
    assert [bare[k] for k in ("rss_mb", "peak_mb", "heap_used_mb",
                              "heap_free_mb", "heap_mmap_mb")] == [None] * 5


def _clock(*ticks):
    it = iter(ticks)
    return lambda: next(it)


def test_m7_release_collects_then_trims_and_reports_what_moved():
    order = []
    sizes = iter([900.0, 650.0])

    def collect():
        order.append("collect")
        return 41

    def trim():
        order.append("trim")
        return True

    got = mp.release(collect=collect, trim=trim, rss=lambda: next(sizes),
                     clock=_clock(10.0, 10.25, 10.257), now=lambda: 5000.04)
    assert order == ["collect", "trim"]
    assert got == {
        "at": 5000.0, "pid": os.getpid(), "collected": 41, "gc_ms": 250.0,
        "trimmed": True, "trim_ms": 7.0, "before_mb": 900.0, "after_mb": 650.0,
        "freed_mb": 250.0,
    }


def test_m8_release_never_raises_and_says_what_it_could_not_do():
    def boom():
        raise RuntimeError("no")

    ran = []
    got = mp.release(collect=boom, trim=lambda: ran.append("trim") or False,
                     rss=lambda: 500.0, clock=_clock(1.0, 1.0, 1.0), now=lambda: 1.0)
    assert ran == ["trim"]                       # a failed collect still trims
    assert got["collected"] is None and got["trimmed"] is False
    assert got["freed_mb"] == 0.0
    got = mp.release(collect=lambda: 0, trim=boom, rss=lambda: None,
                     clock=_clock(1.0, 1.0, 1.0), now=lambda: 1.0)
    assert got["collected"] == 0 and got["trimmed"] is None
    assert got["before_mb"] is None and got["after_mb"] is None
    assert got["freed_mb"] is None               # unread sizes are not a zero


def test_m9_trim_is_true_false_or_none():
    assert mp._trim(_FakeLib(malloc_trim=_FakeFn(1))) is True
    assert mp._trim(_FakeLib(malloc_trim=_FakeFn(0))) is False
    fn = _FakeFn(1)
    mp._trim(_FakeLib(malloc_trim=fn))
    assert fn.calls == [(0,)]                    # trim everything, pad 0
    assert mp._trim(_FakeLib()) is None
    assert mp._trim(_FakeLib(malloc_trim=_FakeFn(raises=OSError("x")))) is None


class _FakeTimer:
    made = []

    def __init__(self, wait, fn, args=()):
        self.wait, self.fn, self.args = wait, fn, args
        self.daemon, self.started = False, False
        _FakeTimer.made.append(self)

    def start(self):
        self.started = True

    def fire(self):
        self.fn(*self.args)


@pytest.fixture
def timers():
    _FakeTimer.made = []
    return _FakeTimer.made


def test_m10_one_release_is_pending_at_a_time_and_its_result_is_kept(timers):
    done = []
    result = {"freed_mb": 250.0, "pid": 7}
    assert mp.last_release() is None
    assert mp.schedule_release(3.0, on_done=done.append, run=lambda: result,
                               timer=_FakeTimer) is True
    assert mp.release_pending() is True
    assert mp.schedule_release(3.0, on_done=done.append, run=lambda: result,
                               timer=_FakeTimer) is False
    assert len(timers) == 1
    t = timers[0]
    assert (t.wait, t.daemon, t.started) == (3.0, True, True)
    assert done == [] and mp.last_release() is None          # not yet run
    t.fire()
    assert mp.release_pending() is False
    assert done == [result] and done[0] is not result        # a copy
    assert mp.last_release() == result
    kept = mp.last_release()
    kept["freed_mb"] = -1
    assert mp.last_release() == result                       # a copy each time
    assert mp.schedule_release(0.0, run=lambda: {"freed_mb": 1.0},
                               timer=_FakeTimer) is True
    timers[1].fire()
    assert mp.last_release() == {"freed_mb": 1.0}


def test_m11_schedule_bounds_the_wait_and_reads_the_setting(timers, monkeypatch):
    for asked, want in ((500.0, 120.0), (-3.0, 0.0), (0.0, 0.0), (7.5, 7.5)):
        assert mp.schedule_release(asked, run=dict, timer=_FakeTimer) is True
        assert timers[-1].wait == want
        timers[-1].fire()
    monkeypatch.setenv("TFB_MEM_RELEASE_DELAY_S", "9")
    assert mp.schedule_release(run=dict, timer=_FakeTimer) is True
    assert timers[-1].wait == 9.0


def test_m12_a_failed_timer_or_run_or_callback_leaves_nothing_pending(timers):
    class _Dead(_FakeTimer):
        def start(self):
            raise RuntimeError("cannot start a thread")

    assert mp.schedule_release(1.0, run=dict, timer=_Dead) is False
    assert mp.release_pending() is False

    def boom():
        raise RuntimeError("no")

    done = []
    mp._last_release = {"freed_mb": 3.0}
    assert mp.schedule_release(1.0, on_done=done.append, run=boom,
                               timer=_FakeTimer) is True
    timers[-1].fire()
    assert mp.release_pending() is False
    assert done == [] and mp.last_release() == {"freed_mb": 3.0}

    def bad_callback(_result):
        raise RuntimeError("log sink is down")

    assert mp.schedule_release(1.0, on_done=bad_callback,
                               run=lambda: {"freed_mb": 4.0}, timer=_FakeTimer) is True
    timers[-1].fire()                                        # must not raise
    assert mp.release_pending() is False
    assert mp.last_release() == {"freed_mb": 4.0}


def test_m13_bump_counts_per_name():
    assert [mp.bump("a"), mp.bump("a"), mp.bump("b"), mp.bump("a")] == [1, 2, 1, 3]


@pytest.mark.skipif(not os.path.exists("/proc/self/statm"), reason="no /proc")
def test_m14_the_real_process_reads_and_releases_without_raising():
    assert mp.rss_mb() > 0
    assert mp.peak_mb() >= mp.rss_mb() - 1.0
    reading = mp.read()
    assert reading["rss_mb"] > 0 and reading["worker_age_s"] >= 0
    junk = [[{"k": i, "v": str(i) * 6} for i in range(500)] for _ in range(60)]
    del junk
    got = mp.release()
    assert got["trimmed"] in (True, False, None)
    assert got["collected"] is not None and got["gc_ms"] >= 0 and got["trim_ms"] >= 0
    assert got["freed_mb"] == round(got["before_mb"] - got["after_mb"], 1)


# --------------------------------------------------------------------------- #
# R: the mounted opportunity endpoint                                         #
# --------------------------------------------------------------------------- #
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from routes import advanced_analysis as advanced  # noqa: E402

PATH = "/sheet-rows/opportunity-candidates"
SYMBOLS = ("AAA.SR", "BBB.SR")


def _row(symbol, roi):
    from decision_evidence_fixtures import observed_price_fields
    return {
        **observed_price_fields(),
        "symbol": symbol, "name": "Synthetic " + symbol,
        "sector": "Energy", "market": "Tadawul", "currency": "SAR",
        "current_price": 100.0, "intrinsic_value": 130.0,
        "forecast_reliability_score": 82.0, "data_quality_score": 91.0,
        "risk_bucket": "Moderate", "provider_engine_conflict": "No",
        "volatility_30d": 4.0, "avg_volume_30d": 2_500_000,
        "expected_roi_12m": roi, "recommendation_detailed": "STRONG BUY",
        "investability_status": "INVESTABLE", "block_reason": "",
    }


def _body():
    from decision_evidence_fixtures import observed_portfolio
    return {
        "rows": [_row(SYMBOLS[0], 24.0), _row(SYMBOLS[1], 20.0)],
        "criteria": {
            "max_selected": 2, "max_per_sector": 2, "max_per_market": 10,
            "max_weight_pct": 100.0, "pf_max_sector_pct": 100.0,
            "min_ticket_sar": 5_000.0, "rank_by_engine_roi_enabled": True,
            "trust_gate_enabled": False,
        },
        "portfolio": observed_portfolio({"cash_available_sar": 10_000.0}, {"SAR": 1.0}),
        "fx_rates": {"SAR": 1.0},
    }


EVENTS = []                                      # "sent" (the last body chunk) and "schedule", in order


class _SentRecorder:
    """Outermost ASGI wrapper: notes the moment the last body chunk leaves."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        async def _send(message):
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body"):
                EVENTS.append("sent")

        await self.app(scope, receive, _send)


class _Probe:
    """Counts what the route asks of the probe and feeds it set sizes."""

    def __init__(self, monkeypatch, sizes=(100.0, 1500.0, 1600.0, 1550.0)):
        self.sizes, self.reads, self.scheduled = list(sizes), 0, []
        self.rss_calls, self.schedule_result = 0, True
        monkeypatch.setattr(mp, "rss_mb", self._rss)
        monkeypatch.setattr(mp, "read", self._read)
        monkeypatch.setattr(mp, "schedule_release", self._schedule)

    def _rss(self):
        self.rss_calls += 1
        return self.sizes.pop(0) if self.sizes else 0.0

    def _read(self):
        self.reads += 1
        return {"pid": 4242, "worker_age_s": 61.5, "rss_mb": 1550.0,
                "peak_mb": 1900.0, "heap_used_mb": 300.0, "heap_free_mb": 120.0,
                "heap_mmap_mb": 40.0, "blocks": 123456}

    def _schedule(self, wait, on_done=None):
        self.scheduled.append((wait, on_done))
        EVENTS.append("schedule")
        return self.schedule_result


@pytest.fixture
def mounted(monkeypatch):
    for key in list(os.environ):
        if key.startswith("TFB_OPP_") or key.startswith("TFB_T10_"):
            monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("TFB_OPP_ENABLED", "1")
    monkeypatch.setattr(advanced, "_auth_passed", lambda **_kwargs: True)
    monkeypatch.setattr(advanced, "_opp_build_offloop_enabled", lambda: False)
    monkeypatch.setattr(advanced, "_news_display_enabled", lambda: False)

    async def _health(_timeout_s=None):
        return {"unavailable": True, "reason": "synthetic-test"}

    async def _pool(**_kwargs):
        raise AssertionError("explicit rows must not collect the selector pool")

    async def _lease():
        return {"acquired": True, "reason": "synthetic-test"}

    async def _release(_lease):
        return None

    monkeypatch.setattr(advanced, "_enrich_rows_with_trends",
                        lambda rows: (copy.deepcopy(rows), {"enabled": False}))
    monkeypatch.setattr(advanced, "_provider_health_with_budget", _health)
    monkeypatch.setattr(advanced, "_opp_collect_pool", _pool)
    monkeypatch.setattr(advanced, "_opp_acquire_build_lease", _lease)
    monkeypatch.setattr(advanced, "_opp_release_build_lease", _release)
    del EVENTS[:]
    app = FastAPI()
    app.include_router(advanced.router)
    with TestClient(_SentRecorder(app)) as client:
        yield client


def _decision(payload):
    """Everything the caller decides on: the payload without its route notes
    and without the build's own clock stamp."""
    out = copy.deepcopy(payload)
    out["meta"].pop("route", None)
    out["meta"].pop("generated_at_utc", None)
    return out


def test_r1_off_reads_nothing_and_adds_no_key(mounted, monkeypatch):
    probe = _Probe(monkeypatch)
    monkeypatch.setenv("TFB_MEM_RELEASE", "off")
    got = mounted.post(PATH, json=_body()).json()
    assert got["status"] == "ok", got.get("message")
    assert "memory" not in got["meta"]["route"]
    assert (probe.rss_calls, probe.reads, probe.scheduled) == (0, 0, [])
    assert mp._counts == {}


def test_r2_observe_is_the_default_reports_the_phases_and_releases_nothing(mounted, monkeypatch):
    probe = _Probe(monkeypatch, sizes=(100.0, 1600.0, 1550.0))
    got = mounted.post(PATH, json=_body()).json()
    assert got["status"] == "ok", got.get("message")
    mem = got["meta"]["route"]["memory"]
    assert mem == {
        "mode": "observe", "probe_version": "1.0.0", "pid": 4242,
        "worker_age_s": 61.5, "build_no": 1,
        "rss_mb": {"start": 100.0, "build": 1600.0, "end": 1550.0},
        "grew_mb": 1450.0, "peak_mb": 1900.0, "heap_used_mb": 300.0,
        "heap_free_mb": 120.0, "heap_mmap_mb": 40.0, "blocks": 123456,
        "last_release": None,
    }
    assert probe.scheduled == [] and "release" not in mem
    assert (probe.rss_calls, probe.reads) == (3, 1)
    probe.sizes = [1550.0, 1560.0, 1555.0]
    again = mounted.post(PATH, json=_body()).json()["meta"]["route"]["memory"]
    assert again["build_no"] == 2 and again["grew_mb"] == 5.0


def test_r3_the_decision_is_the_same_in_every_mode(mounted, monkeypatch):
    seen, body = {}, _body()                     # one body: the rows carry clock stamps
    for word in ("off", "observe", "on"):
        _Probe(monkeypatch)
        monkeypatch.setenv("TFB_MEM_RELEASE", word)
        seen[word] = mounted.post(PATH, json=copy.deepcopy(body)).json()
    assert seen["off"]["status"] == "ok", seen["off"].get("message")
    assert _decision(seen["off"]) == _decision(seen["observe"]) == _decision(seen["on"])
    assert [t["symbol"] for t in seen["on"]["selected"]][:1] == [SYMBOLS[0]]   # a real decision
    assert seen["on"]["meta"]["route"]["memory"]["release"]["queued"] is True
    route_keys = {w: set(seen[w]["meta"]["route"]) for w in seen}
    assert route_keys["observe"] - route_keys["off"] == {"memory"}
    assert route_keys["on"] == route_keys["observe"]


def test_r4_on_starts_one_release_only_after_the_response_has_been_sent(mounted, monkeypatch):
    probe = _Probe(monkeypatch)
    monkeypatch.setenv("TFB_MEM_RELEASE", "on")
    monkeypatch.setenv("TFB_MEM_RELEASE_DELAY_S", "7")
    mem = mounted.post(PATH, json=_body()).json()["meta"]["route"]["memory"]
    assert mem["mode"] == "on"
    assert mem["release"] == {"queued": True, "delay_s": 7.0}
    assert probe.scheduled == [(7.0, advanced._opp_mem_log_release)]
    # Codex P2 on #1147: the wait starts once the body has gone, never inside the handler
    assert EVENTS == ["sent", "schedule"]
    # a wait of 0 is the case the finding names: still after the response
    del EVENTS[:]
    probe.sizes = [1.0, 2.0, 3.0]
    monkeypatch.setenv("TFB_MEM_RELEASE_DELAY_S", "0")
    mem = mounted.post(PATH, json=_body()).json()["meta"]["route"]["memory"]
    assert mem["release"] == {"queued": True, "delay_s": 0.0}
    assert probe.scheduled[-1] == (0.0, advanced._opp_mem_log_release)
    assert EVENTS == ["sent", "schedule"]


def test_r4b_a_pending_release_queues_no_second_one(mounted, monkeypatch, caplog):
    probe = _Probe(monkeypatch)
    monkeypatch.setenv("TFB_MEM_RELEASE", "on")
    monkeypatch.setattr(mp, "_pending", True)                # one is already waiting
    mem = mounted.post(PATH, json=_body()).json()["meta"]["route"]["memory"]
    assert mem["release"] == {"queued": False, "delay_s": 5.0}
    assert probe.scheduled == [] and EVENTS == ["sent"]
    # one that became pending between the handler and the post-response task: said, not raised
    monkeypatch.setattr(mp, "_pending", False)
    probe.sizes, probe.schedule_result = [1.0, 2.0, 3.0], False
    with caplog.at_level(logging.INFO, logger=advanced.logger.name):
        mem = mounted.post(PATH, json=_body()).json()["meta"]["route"]["memory"]
    assert mem["release"] == {"queued": True, "delay_s": 5.0}
    assert len(probe.scheduled) == 1
    assert any("opportunity memory release skipped" in r.getMessage() for r in caplog.records)


def test_r4c_the_release_waits_for_the_response_behind_the_service_middleware(monkeypatch):
    """The service wraps its routes in BaseHTTPMiddleware layers and GZip: the
    post-response task must still run, and still after the body has gone."""
    from starlette.middleware.base import BaseHTTPMiddleware
    from starlette.middleware.gzip import GZipMiddleware

    class _Pass(BaseHTTPMiddleware):
        async def dispatch(self, request, call_next):
            return await call_next(request)

    probe = _Probe(monkeypatch)
    monkeypatch.setenv("TFB_OPP_ENABLED", "1")
    monkeypatch.setenv("TFB_MEM_RELEASE", "on")
    monkeypatch.setenv("TFB_MEM_RELEASE_DELAY_S", "0")
    monkeypatch.setattr(advanced, "_auth_passed", lambda **_kwargs: True)
    monkeypatch.setattr(advanced, "_opp_build_offloop_enabled", lambda: False)
    monkeypatch.setattr(advanced, "_news_display_enabled", lambda: False)

    async def _health(_timeout_s=None):
        return {"unavailable": True, "reason": "synthetic-test"}

    async def _lease():
        return {"acquired": True, "reason": "synthetic-test"}

    async def _release(_lease):
        return None

    monkeypatch.setattr(advanced, "_provider_health_with_budget", _health)
    monkeypatch.setattr(advanced, "_opp_acquire_build_lease", _lease)
    monkeypatch.setattr(advanced, "_opp_release_build_lease", _release)
    del EVENTS[:]
    app = FastAPI()
    app.include_router(advanced.router)
    app.add_middleware(GZipMiddleware, minimum_size=1024)
    app.add_middleware(_Pass)
    app.add_middleware(_Pass)
    with TestClient(_SentRecorder(app)) as client:
        got = client.post(PATH, json=_body())
    assert got.status_code == 200 and got.json()["status"] == "ok"
    assert got.json()["meta"]["route"]["memory"]["release"] == {"queued": True, "delay_s": 0.0}
    assert probe.scheduled == [(0.0, advanced._opp_mem_log_release)]
    assert EVENTS == ["sent", "schedule"]


def test_r4d_the_post_response_task_never_raises(monkeypatch, caplog):
    def boom(*_a, **_k):
        raise RuntimeError("cannot start")

    monkeypatch.setattr(mp, "schedule_release", boom)
    with caplog.at_level(logging.WARNING, logger=advanced.logger.name):
        advanced._opp_mem_release_after_response(1.0)       # must not raise
    assert any("release not started" in r.getMessage() for r in caplog.records)
    caplog.clear()
    monkeypatch.setattr(advanced, "_mem_probe", None)
    with caplog.at_level(logging.INFO, logger=advanced.logger.name):
        advanced._opp_mem_release_after_response(1.0)       # unbound: nothing to do, nothing to say
    assert [r.getMessage() for r in caplog.records] == []


def test_r4e_without_a_post_response_hook_no_release_is_queued(monkeypatch):
    probe = _Probe(monkeypatch)
    monkeypatch.setenv("TFB_MEM_RELEASE", "on")
    out = advanced._opp_mem_finish("on", {"start": 1.0}, pool_source="body_rows", pool_count=2)
    assert out["release"] == {"queued": False, "delay_s": 5.0}
    assert probe.scheduled == []                             # never from inside the handler


def test_r5_the_next_build_shows_what_the_last_release_gave_back(mounted, monkeypatch):
    _Probe(monkeypatch)
    last = {"at": 5000.0, "pid": 4242, "collected": 12, "gc_ms": 30.0,
            "trimmed": True, "trim_ms": 7.0, "before_mb": 1550.0,
            "after_mb": 1100.0, "freed_mb": 450.0}
    monkeypatch.setattr(mp, "_last_release", dict(last))
    mem = mounted.post(PATH, json=_body()).json()["meta"]["route"]["memory"]
    assert mem["last_release"] == last


def test_r6_the_pool_mark_is_read_when_the_selector_pool_is_collected(mounted, monkeypatch):
    probe = _Probe(monkeypatch, sizes=(100.0, 1500.0, 1600.0, 1550.0))
    body = _body()
    rows = body.pop("rows")

    async def collect(**_kwargs):
        assert probe.rss_calls == 1              # start is read before the pool
        return copy.deepcopy(rows), {"coverage": "synthetic"}, "synthetic_selector"

    monkeypatch.setattr(advanced, "_opp_collect_pool", collect)
    got = mounted.post(PATH, json=body).json()
    assert got["status"] == "ok", got.get("message")
    mem = got["meta"]["route"]["memory"]
    assert mem["rss_mb"] == {"start": 100.0, "pool": 1500.0, "build": 1600.0, "end": 1550.0}
    assert list(mem["rss_mb"]) == ["start", "pool", "build", "end"]
    assert mem["grew_mb"] == 1450.0


def test_r7_an_unbound_or_failing_probe_costs_the_caller_nothing(mounted, monkeypatch):
    body = _body()
    monkeypatch.setenv("TFB_MEM_RELEASE", "off")
    base = mounted.post(PATH, json=copy.deepcopy(body)).json()
    monkeypatch.setenv("TFB_MEM_RELEASE", "on")

    def boom(*_a, **_k):
        raise RuntimeError("probe is broken")

    for name in ("rss_mb", "read", "schedule_release", "last_release", "bump", "release_pending"):
        monkeypatch.setattr(mp, name, boom)
    got = mounted.post(PATH, json=copy.deepcopy(body)).json()
    assert got["status"] == "ok" and "memory" not in got["meta"]["route"]
    assert _decision(got) == _decision(base)
    monkeypatch.setattr(mp, "mode", boom)
    assert advanced._opp_mem_mode() == "off"
    monkeypatch.setattr(advanced, "_mem_probe", None)
    assert advanced._opp_mem_mode() == "off"
    got = mounted.post(PATH, json=copy.deepcopy(body)).json()
    assert got["status"] == "ok" and "memory" not in got["meta"]["route"]
    assert _decision(got) == _decision(base)


def test_r8_an_unread_size_is_reported_as_unread_not_as_zero(mounted, monkeypatch):
    probe = _Probe(monkeypatch)
    monkeypatch.setattr(mp, "rss_mb", lambda: None)
    mem = mounted.post(PATH, json=_body()).json()["meta"]["route"]["memory"]
    assert mem["rss_mb"] == {"start": None, "build": None, "end": None}
    assert mem["grew_mb"] is None
    assert probe.reads == 1


def test_r9_a_caller_that_fails_auth_reads_nothing(mounted, monkeypatch):
    probe = _Probe(monkeypatch)
    monkeypatch.setattr(advanced, "_auth_passed", lambda **_kwargs: False)
    assert mounted.post(PATH, json=_body()).status_code == 401
    assert (probe.rss_calls, probe.reads, probe.scheduled) == (0, 0, [])


def test_r10_the_log_lines_carry_sizes_and_counts_only(mounted, monkeypatch, caplog):
    _Probe(monkeypatch)
    monkeypatch.setenv("TFB_MEM_RELEASE", "on")
    with caplog.at_level(logging.INFO, logger=advanced.logger.name):
        mounted.post(PATH, json=_body())
        advanced._opp_mem_log_release({
            "pid": 4242, "before_mb": 1550.0, "after_mb": 1100.0, "freed_mb": 450.0,
            "collected": 12, "gc_ms": 30.0, "trimmed": True, "trim_ms": 7.0})
    lines = [r.getMessage() for r in caplog.records if "opportunity memory" in r.getMessage()]
    assert len(lines) == 2
    build, released = lines
    assert ("mode=on pid=4242 build_no=1 age_s=61.5 rss_mb start=100.0 pool=None "
            "build=1500.0 end=1600.0 grew_mb=1500.0 peak_mb=1900.0 heap_used_mb=300.0 "
            "heap_free_mb=120.0 heap_mmap_mb=40.0 pool_source=body_rows pool_count=2 "
            "release=queued") in build
    assert ("release pid=4242 before_mb=1550.0 after_mb=1100.0 freed_mb=450.0 "
            "collected=12 gc_ms=30.0 trimmed=True trim_ms=7.0") in released
    for line in lines:
        assert not any(symbol in line for symbol in SYMBOLS)
        assert "Synthetic" not in line


def test_r11_the_release_word_in_the_log_follows_the_mode(mounted, monkeypatch, caplog):
    def word(mode_word, pending=False):
        _Probe(monkeypatch)
        monkeypatch.setattr(mp, "_pending", pending)
        monkeypatch.setenv("TFB_MEM_RELEASE", mode_word)
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=advanced.logger.name):
            mounted.post(PATH, json=_body())
        line = [r.getMessage() for r in caplog.records
                if "opportunity memory mode=" in r.getMessage()][0]
        return line.rsplit("release=", 1)[1]

    assert word("observe") == "no"
    assert word("on") == "queued"
    assert word("on", pending=True) == "pending"


def test_r12_versions_and_pins_agree():
    import re
    assert tuple(int(p) for p in advanced.ADVANCED_ANALYSIS_VERSION.split(".")) >= (4, 20, 0)
    assert mp.__version__ == "1.0.0"
    src = (Path(__file__).resolve().parent.parent / "scripts" / "verify_deployment.py").read_text()
    route_pin = re.search(
        r'\("routes\.advanced_analysis",\s*"ADVANCED_ANALYSIS_VERSION",\s*"([\d.]+)"', src)
    assert route_pin and route_pin.group(1) == advanced.ADVANCED_ANALYSIS_VERSION
    probe_pin = re.search(r"\(['\"]core\.mem_probe['\"],\s*['\"]__version__['\"],\s*['\"]([\d.]+)['\"]", src)
    assert probe_pin and probe_pin.group(1) == mp.__version__
