"""The pages GitHub's schedule leaves behind now follow the hourly Exit Plan (21 Nov 2026, CHAIN).

The workflows are news_board.yml 1.1.0, trial_labels.yml 1.1.0 and pre_open_check.yml v1.2.0. Each also runs after
the Exit Plan workflow, which the workbook dispatches every hour (apps_script/29_Page_Refresh_Dispatch.gs), but only
in the UTC hours of its repository Variable. This is the rule of News & Macro Gate 1.1.0, which 1.1.1 aligns.

Why: since 19 Nov every scheduled News Board run started about 8 hours late. Since 9 Nov every scheduled Pre-Open
Check started after the US close and wrote nothing.

The hour gate is its own job ('due'), and the page job holds the concurrency group (Codex P2 on PR 1043). So a
chained run that is not due never enters the group, and cannot cancel or replace a run that publishes.

What is tested:
  C1  the wiring: the trigger, the crons kept, the two jobs, the concurrency on the page job only
  C2  the gate step, run in bash with a fixed clock
  C3  the pre-open window in both DST regimes, read by the script's own window function

11 Dec 2026 (pre_open_check.yml v1.3.0 NY-CLOCK): the pre-open check's chained hours are New York hours (8 and 9),
Monday to Friday in New York, so the same two looks land in winter and in summer: one about 48 minutes before the
open, one about 12 minutes after it. With UTC hours "12 13" only one winter look fell inside the window. The other
three workflows keep their UTC hours.
"""
from __future__ import annotations

import datetime as dt
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest
import yaml

from scripts import pre_open_check as pc

ROOT = Path(__file__).resolve().parents[1]
WF = ROOT / ".github" / "workflows"
EXIT_PLAN = "\U0001F3AF Exit Plan"
JOB_IF = "needs.due.outputs.run == 'true'"
# workflow: (page job, repository Variable, default UTC hours, weekdays only, the crons that stay, its concurrency)
CHAINS = {
    "news_board.yml": ("board", "TFB_NEWS_BOARD_CHAIN_HOURS", "4 13", False, ["55 4,13 * * *"],
                       {"group": "tfb-news-board", "cancel-in-progress": False}),
    "trial_labels.yml": ("labels", "TFB_TRIAL_LABELS_CHAIN_HOURS", "5 9 14", False, ["5 5,9,14 * * *"],
                         {"group": "tfb-trial-labels", "cancel-in-progress": False}),
    # v1.3.0: "ny" (or any number) arms the chain; the hours themselves are New York hours (NY_HOURS)
    "pre_open_check.yml": ("pre_open_check", "TFB_PREOPEN_CHAIN_HOURS", "ny", True, ["0 13,14 * * 1-5"],
                           {"group": "tfb-pre-open-check", "cancel-in-progress": True}),
    "news_macro_gate.yml": ("gate", "TFB_NEWS_GATE_CHAIN_HOURS", "6 9 12 13 16 19", False,
                            ["41 6 * * 0-4", "47 12 * * 1-5", "23 19 * * 1-5"],
                            {"group": "${{ github.workflow }}-${{ github.ref }}", "cancel-in-progress": False}),
}
PRE = "pre_open_check.yml"
NY_ENV = "${{ vars.TFB_PREOPEN_CHAIN_NY_HOURS || '8 9' }}"
UTC_CHAINS = [name for name in CHAINS if name != PRE]


def _wf(name):
    return yaml.safe_load((WF / name).read_text(encoding="utf-8"))


def _on(wf):
    return wf[True] if True in wf else wf["on"]


# ----------------------------------------------------------------------------- C1 wiring
def test_c1_the_pages_follow_the_exit_plan_keep_their_crons_and_gate_in_their_own_job():
    assert _wf("exit_plan.yml")["name"] == EXIT_PLAN                            # the name the chains wait for
    for name, (job, var, hours, weekdays, crons, conc) in CHAINS.items():
        wf = _wf(name)
        on = _on(wf)
        assert set(on) == {"schedule", "workflow_run", "workflow_dispatch"}, name
        assert on["workflow_run"] == {"workflows": [EXIT_PLAN], "types": ["completed"]}, name
        assert [c["cron"] for c in on["schedule"]] == crons, name                 # the cron stays as the backstop
        assert set(wf["jobs"]) == {"due", job}, name
        due = wf["jobs"]["due"]
        assert due["runs-on"] == "ubuntu-24.04" and due["timeout-minutes"] == 5 and "concurrency" not in due, name
        assert due["outputs"] == {"run": "${{ steps.due.outputs.run }}"} and len(due["steps"]) == 1, name
        gate = due["steps"][0]
        assert gate["id"] == "due" and "if" not in gate and gate["name"].endswith("Is a chained run due this hour?"), name
        env = {"EVENT_NAME": "${{ github.event_name }}", "CHAIN_HOURS": "${{ vars.%s || '%s' }}" % (var, hours)}
        if name == PRE:
            env["NY_HOURS"] = NY_ENV                                             # v1.3.0: the hours of the New York clock
        assert gate["env"] == env, name
        weekday = ('NY_DOW=$((10#$(TZ=America/New_York date -d "@$NOW" +%u)))' if name == PRE
                   else "DOW=$((10#$(date -u +%u)))")
        assert (weekday in gate["run"]) is weekdays, name
        assert ("TZ=America/New_York" in gate["run"]) is (name == PRE), name
        page = wf["jobs"][job]
        assert page["needs"] == "due" and page["if"] == JOB_IF, name
        # Codex P2 (PR 1043): the group is the page job's, never the workflow's, so a run that is not due stays out of it
        assert "concurrency" not in wf and page["concurrency"] == conc, name
        assert len(page["steps"]) >= 4 and not any("steps.due" in str(s.get("if", "")) for s in page["steps"]), name
        head = (WF / name).read_text(encoding="utf-8").split("\nname:", 1)[0]
        assert var in head and "29_Page_Refresh_Dispatch" in head and "The cron" in head, name
    # a chained run writes like a scheduled one: only a dispatch can ask for a dry run
    for name, script in (("news_board.yml", "news_board.py"), ("trial_labels.yml", "trial_labels.py")):
        step = [s for s in _wf(name)["jobs"][CHAINS[name][0]]["steps"] if script in str(s.get("run", ""))][0]
        assert 'if [[ "$EVENT_NAME" == "workflow_dispatch" && "$IN_DRY_RUN" == "true" ]]; then' in step["run"], name
    pre = [s for s in _wf("pre_open_check.yml")["jobs"]["pre_open_check"]["steps"] if "pre_open_check.py" in str(s.get("run", ""))][0]
    assert 'MODE="--write"' in pre["run"] and 'if [[ "${{ github.event_name }}" == "workflow_dispatch" ]]; then' in pre["run"]
    assert "tests/test_page_chains.py" in (WF / "ci.yml").read_text(encoding="utf-8")


# ----------------------------------------------------------------------------- C2 the gate, run
def _gate(name, event, utc, hours=None, ny_hours="8 9"):
    """Run the gate step of `name` in bash with `date` fixed at `utc`; return (run, stdout)."""
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("bash is not installed")
    step = _wf(name)["jobs"]["due"]["steps"][0]
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / "out"
        # "+%s" fixes the instant itself: the New York gate turns it into a New York hour and weekday with the real
        # `date` and the real time-zone rules (its calls carry -d "@<seconds>", which the stub passes through)
        stub = ('date() { case "$2" in "+%%H") echo %s ;; "+%%u") echo %d ;; "+%%s") echo %d ;; '
                '*) command date "$@" ;; esac; }\n' % (utc.strftime("%H"), utc.isoweekday(), int(utc.timestamp())))
        env = {"PATH": os.environ.get("PATH", ""), "GITHUB_OUTPUT": str(out), "EVENT_NAME": event,
               "CHAIN_HOURS": CHAINS[name][2] if hours is None else hours, "NY_HOURS": ny_hours}
        r = subprocess.run([bash, "-e", "-c", stub + step["run"]], env=env, capture_output=True, text=True, timeout=30)
        assert r.returncode == 0, r.stderr
        return out.read_text(encoding="utf-8").strip(), r.stdout


def _at(day, hour, minute=40):
    return dt.datetime(2026, 11, day, hour, minute, tzinfo=dt.timezone.utc)   # 23 Nov 2026 is a Monday


@pytest.mark.parametrize("name,hour,want", [
    ("news_board.yml", 4, True), ("news_board.yml", 13, True), ("news_board.yml", 5, False), ("news_board.yml", 14, False),
    ("trial_labels.yml", 5, True), ("trial_labels.yml", 9, True), ("trial_labels.yml", 14, True),
    ("trial_labels.yml", 4, False), ("trial_labels.yml", 13, False),
    ("news_macro_gate.yml", 6, True), ("news_macro_gate.yml", 19, True), ("news_macro_gate.yml", 7, False)])
def test_c2_a_chained_run_works_only_in_its_hours(name, hour, want):
    run, log = _gate(name, "workflow_run", _at(23, hour))
    assert run == "run=%s" % ("true" if want else "false"), (name, hour, run)
    assert "Chained run at UTC hour %d (hours: %s): run=%s" % (hour, CHAINS[name][2], str(want).lower()) in log


def _utc(year, month, day, hour, minute=40):
    return dt.datetime(year, month, day, hour, minute, tzinfo=dt.timezone.utc)


# winter: New York is UTC-5 (Mon 23 Nov 2026); summer: UTC-4 (Mon 13 Jul 2026)
@pytest.mark.parametrize("when,ny_hour,want", [
    (_utc(2026, 11, 23, 13), 8, True), (_utc(2026, 11, 23, 14), 9, True),
    (_utc(2026, 11, 23, 12), 7, False), (_utc(2026, 11, 23, 15), 10, False),
    (_utc(2026, 7, 13, 12), 8, True), (_utc(2026, 7, 13, 13), 9, True),
    (_utc(2026, 7, 13, 11), 7, False), (_utc(2026, 7, 13, 14), 10, False),
    # the week the clocks change: Fri 12 Mar 2027 is still winter time, Mon 15 Mar 2027 is summer time
    (_utc(2027, 3, 12, 13), 8, True), (_utc(2027, 3, 12, 12), 7, False),
    (_utc(2027, 3, 15, 12), 8, True), (_utc(2027, 3, 15, 14), 10, False),
    # and back: Fri 30 Oct 2026 summer time, Mon 2 Nov 2026 winter time
    (_utc(2026, 10, 30, 12), 8, True), (_utc(2026, 11, 2, 13), 8, True), (_utc(2026, 11, 2, 12), 7, False)])
def test_c2_the_pre_open_chain_follows_the_new_york_clock(when, ny_hour, want):
    for hours in (None, "ny", " NY ", "13 14", "12 13", "0"):                  # any number, or "ny", arms the chain
        run, log = _gate(PRE, "workflow_run", when, hours=hours)
        assert run == "run=%s" % str(want).lower(), (when, hours, run)
        assert "Chained run at New York hour %d, weekday %d (New York hours: 8 9; chain: " % (ny_hour, when.isoweekday()) in log
        assert log.rstrip().endswith("): run=%s" % str(want).lower())


def test_c2_the_pre_open_chain_off_weekends_and_its_own_hours():
    monday_8 = _utc(2026, 11, 23, 13)
    for event in ("schedule", "workflow_dispatch"):                            # never held back by the gate
        for hours in (None, "off", ""):
            assert _gate(PRE, event, _utc(2026, 11, 21, 2), hours=hours)[0] == "run=true", (event, hours)
    for hours in ("off", "OFF", "", "none", "8,9", "ny,", "x 1y"):             # no number and not "ny": cron only
        assert _gate(PRE, "workflow_run", monday_8, hours=hours)[0] == "run=false", hours
    # Saturday and Sunday in New York never; a Monday that is still Sunday evening in New York never
    assert _gate(PRE, "workflow_run", _utc(2026, 11, 21, 13))[0] == "run=false"
    assert _gate(PRE, "workflow_run", _utc(2026, 11, 22, 14))[0] == "run=false"
    assert _gate(PRE, "workflow_run", _utc(2026, 11, 23, 1), ny_hours="20")[0] == "run=false"     # Sun 20:40 New York
    assert _gate(PRE, "workflow_run", _utc(2026, 11, 28, 1), ny_hours="20")[0] == "run=true"      # Fri 20:40 New York
    assert _gate(PRE, "workflow_run", _utc(2026, 11, 20, 13))[0] == "run=true"                    # Friday 08:40
    # the hours themselves are the second Variable
    assert _gate(PRE, "workflow_run", monday_8, ny_hours="9")[0] == "run=false"
    assert _gate(PRE, "workflow_run", monday_8, ny_hours=" 08 ")[0] == "run=true"                 # base 10, not octal
    assert _gate(PRE, "workflow_run", monday_8, ny_hours="8,9")[0] == "run=false"                 # spaces only
    assert _gate(PRE, "workflow_run", monday_8, ny_hours="8h x8 +8")[0] == "run=false"            # whole numbers only
    assert _gate(PRE, "workflow_run", monday_8, ny_hours="")[0] == "run=false"
    assert _gate(PRE, "workflow_run", _utc(2026, 11, 23, 5), ny_hours="off 0")[0] == "run=true"   # 00:40 New York is hour 0
    assert _gate(PRE, "workflow_run", _utc(2026, 11, 23, 5), ny_hours="off")[0] == "run=false"    # "off" is not hour 0


def test_c2_schedule_dispatch_off_and_weekends():
    for name in UTC_CHAINS:
        for event in ("schedule", "workflow_dispatch"):                        # never held back by the gate
            assert _gate(name, event, _at(21, 2))[0] == "run=true", (name, event)
            assert _gate(name, event, _at(22, 7), hours="off")[0] == "run=true", (name, event)
        due = int(CHAINS[name][2].split()[0])
        assert _gate(name, "workflow_run", _at(23, due), hours="off")[0] == "run=false", name    # off = cron only
        assert _gate(name, "workflow_run", _at(23, due), hours="%d,99" % due)[0] == "run=false", name   # spaces only
        assert _gate(name, "workflow_run", _at(23, due), hours=" 0%d " % due)[0] == "run=true", name   # 04 reads as 4
        assert _gate(name, "workflow_run", _at(23, 8), hours="08 09")[0] == "run=true", name      # base 10, not octal
        assert _gate(name, "workflow_run", _at(23, 0), hours="off")[0] == "run=false", name       # "off" is not hour 0
    # the pre-open check has its own cases above (New York clock); the other two chain every day
    assert _gate("news_board.yml", "workflow_run", _at(21, 4))[0] == "run=true"
    assert _gate("trial_labels.yml", "workflow_run", _at(22, 9))[0] == "run=true"


# ----------------------------------------------------------------------------- C3 the pre-open window
class _Cal:
    def __init__(self, open_utc):
        self.open_utc = open_utc

    def is_session(self, day):
        return True

    def session_open(self, day):
        return self.open_utc


# winter (EST): the open is 14:30 UTC on Mon 23 Nov 2026; summer (EDT): 13:30 UTC on Mon 13 Jul 2026
@pytest.mark.parametrize("op", [dt.datetime(2026, 11, 23, 14, 30, tzinfo=dt.timezone.utc),
                                dt.datetime(2026, 7, 13, 13, 30, tzinfo=dt.timezone.utc)])
def test_c3_both_new_york_hours_land_inside_the_window_in_winter_and_in_summer(op):
    cal = _Cal(op)
    before, after = op.replace(hour=op.hour - 1), op                       # New York 08:xx and 09:xx, as UTC hours
    # the gate itself lets exactly these two hours through, and no other hour of the day
    due = [h for h in range(24) if _gate(PRE, "workflow_run", op.replace(hour=h, minute=40))[0] == "run=true"]
    assert due == [before.hour, after.hour]
    # the Exit Plan starts at :35 - :45 and runs a few minutes; the chained check reads the clock at :40 - :58
    for minute in (40, 45, 50, 55, 58):                                     # 08:4x New York: before the open
        now = before.replace(minute=minute)
        when, inside, why = pc.preopen_window(now, cal)
        assert inside and now < op and when == op, (now, why)
    # 09:4x New York is after the open: inside the window's 15 minutes after it at :40 - :45, outside from :50
    reads = [pc.preopen_window(after.replace(minute=m), cal)[1] for m in (40, 45, 50, 55, 58)]
    assert reads == [True, True, False, False, False], reads
    # the hour before (07:4x New York) is before the window: with UTC hours "12 13" that was one of the two winter looks
    assert not pc.preopen_window(op.replace(hour=op.hour - 2, minute=45), cal)[1]
    assert pc.WINDOW_BEFORE_MIN == 75 and pc.WINDOW_AFTER_MIN == 15
