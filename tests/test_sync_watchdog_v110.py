"""scripts/sync_watchdog.py v1.1.0 [START-FAIL] and sync_watchdog.yml 1.1.0.

WHY (7 Dec 2026): the dispatcher's 22:22 Riyadh sync (run 47900255376) ended
startup_failure - GitHub never gave it a job - and v1.0.0 read it as "the
newest sync started 0.5 h ago", so the evening sync was lost. The watchdog's
cron was delivered twice that day. The run ids and times below are the real
7 Dec ones; the symbols-free run list is all this script ever reads.
  S1 a run that never started is not a sync: startup_failure, or queued with
     no job past the stuck limit while nothing is in progress
  S2 one prompt retry inside the window; later, the 10-hour gap rule decides
     from the newest sync that did start
  S3 two never-started runs in a row: blocked (exit 1, no request)
  S4 knobs and their clamps
  S5 main: the retry posts the dispatcher's request once; blocked posts nothing
  S6 workflow: runs after each Consistency Check, queues instead of
     cancelling, maps the two new knobs
  S7 a stuck queued run is read again and cancelled (only while still queued)
     before its replacement is sent; a failed cancel sends nothing
     (review on PR #1207)
"""
import datetime as dt
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import sync_watchdog as wd  # noqa: E402

UTC = dt.timezone.utc


def at(hhmm, day=7):
    h, m = hhmm.split(":")
    return dt.datetime(2026, 12, day, int(h), int(m), tzinfo=UTC)


def run(rid, status, created, conclusion="success", event="workflow_dispatch"):
    return {"id": rid, "event": event, "status": status, "conclusion": conclusion, "created_at": created}


GOOD = run(47808095879, "completed", "2026-12-07T11:14:31Z")
LOST = run(47900255376, "completed", "2026-12-07T19:22:29Z", "startup_failure")
DEC7 = [GOOD, LOST]


def test_s1_never_started_is_not_a_sync():
    assert wd.never_started(LOST, at("19:54"), 60, False) == "startup_failure"
    assert wd.never_started(GOOD, at("19:54"), 60, False) == ""
    # a failed sync did start: it still counts, as in v1.0.0
    failed = run(5, "completed", "2026-12-07T19:22:29Z", "failure")
    assert wd.never_started(failed, at("19:54"), 60, False) == ""
    # queued with no job: stuck only past the limit and only when nothing runs
    q = run(6, "queued", "2026-12-07T19:21:26Z", None)
    assert wd.never_started(q, at("20:30"), 60, False) == "queued 68 min with no job"
    assert wd.never_started(q, at("20:00"), 60, False) == ""
    assert wd.never_started(q, at("20:30"), 60, True) == ""
    assert wd.never_started(q, at("23:30"), None, False) == ""          # v1.0.0 reading
    # v1.0.0 said "started 0.5 h ago"; v1.1.0 measures from the 11:14 sync
    verdict, why = wd.decide(DEC7, at("19:54"), 10.0)
    assert verdict == "skip" and "run 47808095879" in why and "8.7 h ago" in why
    assert "run 47900255376 never started (startup_failure)" in why


def test_s2_one_prompt_retry_then_the_gap_rule():
    verdict, why = wd.decide(DEC7, at("19:54"), 10.0, 3.0, 60.0)
    assert verdict == "dispatch" and "one retry" in why and "0.5 h ago" in why
    # past the window, the gap from the 11:14 sync decides
    verdict, why = wd.decide(DEC7, at("22:00"), 12.0, 2.0, 60.0)
    assert verdict == "skip" and "10.8 h ago (limit 12.0 h)" in why and "never started" in why
    verdict, why = wd.decide(DEC7, at("22:00"), 10.0, 2.0, 60.0)
    assert verdict == "dispatch" and "no sync has started for 10.8 h" in why
    # retry 0 = no prompt retry
    assert wd.decide(DEC7, at("19:54"), 10.0, 0.0, 60.0)[0] == "skip"
    # the retry itself running or done: nothing more
    retry_run = run(47905000000, "in_progress", "2026-12-07T19:55:10Z", None)
    assert wd.decide(DEC7 + [retry_run], at("20:54"), 10.0, 3.0, 60.0)[0] == "skip"
    done = dict(retry_run, status="completed", conclusion="success")
    verdict, why = wd.decide(DEC7 + [done], at("21:54"), 10.0, 3.0, 60.0)
    assert verdict == "skip" and "run 47905000000" in why
    # a stuck queued sync gets the same single retry
    stuck = run(7, "queued", "2026-12-07T19:21:26Z", None)
    verdict, why = wd.decide([GOOD, stuck], at("20:30"), 10.0, 3.0, 60.0)
    assert verdict == "dispatch" and "queued 68 min with no job" in why
    # a young queued run, or one waiting behind a running sync, is a sync on its way
    assert wd.decide([GOOD, stuck], at("20:00"), 10.0, 3.0, 60.0)[0] == "skip"
    running = run(8, "in_progress", "2026-12-07T19:10:00Z", None)
    assert wd.decide([GOOD, running, stuck], at("21:00"), 10.0, 3.0, 60.0)[0] == "skip"


def test_s3_two_in_a_row_is_blocked():
    again = run(47905000000, "completed", "2026-12-07T19:55:10Z", "startup_failure")
    verdict, why = wd.decide(DEC7 + [again], at("20:54"), 10.0, 3.0, 60.0)
    assert verdict == "blocked" and "2 newest sync runs never started" in why
    assert "run 47905000000" in why and "run 47900255376" in why
    # blocked holds past the window and past the gap: no third request
    assert wd.decide(DEC7 + [again], at("23:54", 7), 10.0, 3.0, 60.0)[0] == "blocked"
    # one good start in between clears it
    ok = run(47906000000, "completed", "2026-12-07T21:00:00Z")
    assert wd.decide(DEC7 + [again, ok], at("21:54"), 10.0, 3.0, 60.0)[0] == "skip"
    # every listed run never started and only one exists past the window: unknown, never a dispatch
    assert wd.decide([LOST], at("23:54"), 10.0, 3.0, 60.0)[0] == "unknown"


@pytest.fixture
def env(monkeypatch):
    for k in ("TFB_SYNC_WATCHDOG", "TFB_SYNC_WATCHDOG_MAX_GAP_H", "TFB_SYNC_WATCHDOG_REF",
              "TFB_SYNC_WATCHDOG_RETRY_H", "TFB_SYNC_WATCHDOG_STUCK_MIN"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    return monkeypatch


def test_s4_knobs(env):
    for raw, want in (("", 3.0), ("0", 0.0), ("-1", 0.0), ("2.5", 2.5), ("9", 6.0), ("x", 3.0), ("nan", 3.0)):
        env.setenv("TFB_SYNC_WATCHDOG_RETRY_H", raw)
        assert wd.retry_h() == want
    for raw, want in (("", 60.0), ("10", 30.0), ("90", 90.0), ("999", 720.0), ("x", 60.0)):
        env.setenv("TFB_SYNC_WATCHDOG_STUCK_MIN", raw)
        assert wd.stuck_min() == want


class Api:
    def __init__(self, runs, now_status=None, fail_cancel=False):
        self.runs, self.calls = runs, []
        self.now_status, self.fail_cancel = now_status or {}, fail_cancel

    def __call__(self, method, path, token, body=None):
        self.calls.append((method, path, body))
        if method == "GET" and "event=" in path:
            ev = path.split("event=")[1].split("&")[0]
            return 200, {"workflow_runs": [r for r in self.runs if r["event"] == ev]}
        if method == "GET":
            rid = int(path.rsplit("/", 1)[1])
            return 200, {"id": rid, "status": self.now_status.get(rid, "queued")}
        if path.endswith("/cancel") and self.fail_cancel:
            raise OSError("409 conflict")
        return (202 if path.endswith("/cancel") else 204), None


def test_s5_main(env, capsys):
    env.setenv("TFB_SYNC_WATCHDOG", "on")
    api = Api(DEC7)
    assert wd.main([], api=api, now=at("19:54")) == 0
    assert [c[0] for c in api.calls] == ["GET", "GET", "POST"]
    assert api.calls[2][2] == {"ref": "main", "inputs": {"run_mode": "full_sync", "include_portfolio": "true"}}
    out = capsys.readouterr().out
    assert "retry 3 h | stuck 60 min | dispatch" in out and "dispatched one full sync" in out
    env.setenv("TFB_SYNC_WATCHDOG", "observe")
    api = Api(DEC7)
    assert wd.main([], api=api, now=at("19:54")) == 0 and [c[0] for c in api.calls] == ["GET", "GET"]
    assert "would dispatch" in capsys.readouterr().out
    env.setenv("TFB_SYNC_WATCHDOG", "on")
    again = run(47905000000, "completed", "2026-12-07T19:55:10Z", "startup_failure")
    api = Api(DEC7 + [again])
    assert wd.main([], api=api, now=at("20:54")) == 1 and [c[0] for c in api.calls] == ["GET", "GET"]
    assert "blocked" in capsys.readouterr().out
    env.setenv("TFB_SYNC_WATCHDOG_RETRY_H", "0")
    api = Api(DEC7)
    assert wd.main([], api=api, now=at("19:54")) == 0 and [c[0] for c in api.calls] == ["GET", "GET"]


def _wf(name):
    doc = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text(encoding="utf-8"))
    return doc, (doc.get("on") or doc.get(True))


def test_s6_workflow():
    doc, on = _wf("sync_watchdog.yml")
    assert on["schedule"] == [{"cron": "37 */2 * * *"}] and "workflow_dispatch" in on
    cc_doc, _ = _wf("consistency_check.yml")
    assert on["workflow_run"] == {"workflows": [cc_doc["name"]], "types": ["completed"]}
    assert doc["concurrency"] == {"group": "tfb-sync-watchdog", "cancel-in-progress": False}
    assert doc["permissions"] == {"contents": "read", "actions": "write"}
    step = [s for s in doc["jobs"]["sync_watchdog"]["steps"] if "sync_watchdog.py" in (s.get("run") or "")][0]
    assert step["env"]["TFB_SYNC_WATCHDOG_RETRY_H"] == "${{ vars.TFB_SYNC_WATCHDOG_RETRY_H || '3' }}"
    assert step["env"]["TFB_SYNC_WATCHDOG_STUCK_MIN"] == "${{ vars.TFB_SYNC_WATCHDOG_STUCK_MIN || '60' }}"
    text = (ROOT / ".github" / "workflows" / "sync_watchdog.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.1.0 (2026-12-08) -- A SYNC THAT NEVER STARTED IS NOT A SYNC" in text
    assert wd.__version__ == "1.1.0"


STUCK = run(47900181999, "queued", "2026-12-07T19:21:26Z", None)


def test_s7_stuck_run_is_cancelled_before_its_replacement(env, capsys):
    assert wd.stale_queued([GOOD, STUCK], at("20:30"), 60.0) == [47900181999]
    assert wd.stale_queued([GOOD, STUCK], at("20:00"), 60.0) == []          # not stuck yet
    assert wd.stale_queued(DEC7, at("19:54"), 60.0) == []                   # startup_failure: finished
    env.setenv("TFB_SYNC_WATCHDOG", "on")
    api = Api([GOOD, STUCK])
    assert wd.main([], api=api, now=at("20:30")) == 0
    assert [(c[0], c[1].rsplit("/", 2)[-2:]) for c in api.calls[2:]] == [
        ("GET", ["runs", "47900181999"]), ("POST", ["47900181999", "cancel"]),
        ("POST", ["daily_sync.yml", "dispatches"])]
    assert "cancelled stuck run 47900181999" in capsys.readouterr().out
    # it started in the meantime: never cancelled, nothing sent
    api = Api([GOOD, STUCK], now_status={47900181999: "in_progress"})
    assert wd.main([], api=api, now=at("20:30")) == 0
    assert [c[0] for c in api.calls] == ["GET", "GET", "GET"]
    # it finished in the meantime: not cancelled, the retry is still sent
    api = Api([GOOD, STUCK], now_status={47900181999: "completed"})
    assert wd.main([], api=api, now=at("20:30")) == 0
    assert [c[0] for c in api.calls] == ["GET", "GET", "GET", "POST"]
    assert api.calls[-1][1].endswith("/dispatches")
    # a cancel that fails sends nothing
    api = Api([GOOD, STUCK], fail_cancel=True)
    assert wd.main([], api=api, now=at("20:30")) == 1
    assert not any(c[1].endswith("/dispatches") for c in api.calls)
    # observe says both steps and posts nothing
    env.setenv("TFB_SYNC_WATCHDOG", "observe")
    api = Api([GOOD, STUCK])
    assert wd.main([], api=api, now=at("20:30")) == 0 and [c[0] for c in api.calls] == ["GET", "GET"]
    out = capsys.readouterr().out
    assert "would cancel the stuck run(s) 47900181999 first" in out and "would dispatch" in out
