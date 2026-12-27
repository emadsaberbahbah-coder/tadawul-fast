#!/usr/bin/env python3
"""
tests/test_tap_v1171_loss_limit_caution.py - today_action_plan 1.17.1 [PLAN-CAUTION]
====================================================================================
The first pick to carry cautions on the live page showed four of its five: the plan's loss limit under test ends its
note "would hold", not "would wait", and 1.17.0 read only the second. These tests hold the fifth in its place:

    H1  the loss limit's note is read, in a few words, with its own figures
    H2  its shorter shapes; any other check that "would hold" is given in the plan's words
    H3  what is not a caution: the limit not read, a note that only mentions holding
    H4  the plan's order is kept beside the other cautions
    H5  the buy step, the levels, a working order and the Final Decision cell say it
    H6  a pick without such a note reads as 1.17.0
    H7  version, header, pins and the lane; this file names no real holding

All symbols, prices and percentages are invented.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from scripts import today_action_plan as tap
from tests.test_tap_v1170_plan_caution import (  # noqa: F401  (_env: the autouse fixture that clears TFB_TAP_*)
    CONFIRM, COST, DO, NOT_READY, PLAIN, TAIL, _env, cards, final, pick, run_page)

ROOT = Path(__file__).resolve().parents[1]
LOSS = ("[observe] loss limit: the account is down 6.1% over the last 30 days (limit 4%) and 11.2% under its high of "
        "2026-09-03 (limit 10%), read to 2026-11-11 - no new buy until it is back inside the limit - would hold")
LOSS_SAID = ("loss limit: the account is down 6.1% over the last 30 days (limit 4%) and 11.2% under its high of "
             "2026-09-03 (limit 10%)")
ROW5 = " · ".join(PLAIN[:1] + [LOSS, CONFIRM, COST, PLAIN[1], NOT_READY])
SAID5 = ("%s; not confirmed (qualified on 0 of the last 2 market session(s)); round-trip commission 0.61%% of the "
         "ticket (limit 0.35%%); readiness NOT READY" % LOSS_SAID)
LEAD = ("Before buying QQB.US: the plan's checks under test say wait or not ready - %s. They do not bind, so the buy "
        "stays listed and the decision is yours. Then: ")


# ----------------------------------------------------------------------------- H1
def test_h1_the_loss_limits_note_is_read():
    assert tap.plan_cautions(LOSS) == [LOSS_SAID]
    assert tap.plan_cautions(LOSS[len("[observe] "):]) == [LOSS_SAID]          # with or without the mark
    said = tap.plan_cautions(LOSS)[0]
    assert "read to" not in said and "no new buy" not in said and "would hold" not in said
    assert "6.1%" in said and "(limit 4%)" in said and "11.2%" in said and "(limit 10%)" in said


# ----------------------------------------------------------------------------- H2
@pytest.mark.parametrize("note,clause", [
    ("[observe] loss limit: the account is down 6.1% over the last 30 days (limit 4%), read to 2026-11-11 - no new "
     "buy until it is back inside the limit - would hold",
     "loss limit: the account is down 6.1% over the last 30 days (limit 4%)"),
    ("[observe] loss limit: the account is 11.2% under its high of 2026-09-03 (limit 10%), read to 2026-11-11 - no "
     "new buy until it is back inside the limit - would hold",
     "loss limit: the account is 11.2% under its high of 2026-09-03 (limit 10%)"),
    ("loss limit: the account is down 6.1% over the last 30 days (limit 4%) - would hold",
     "loss limit: the account is down 6.1% over the last 30 days (limit 4%)"),
    ("[observe] loss limit: the account is down 6.1% over the last 30 days (limit 4%) - no new buy until it is back "
     "inside the limit - would hold", "loss limit: the account is down 6.1% over the last 30 days (limit 4%)"),
    ("[observe] sector watch: two names of one sector were stopped this week - would hold",
     "sector watch: two names of one sector were stopped this week"),          # another check: the plan's words
    ("[observe] loss limit: a wording this page does not know - would hold",
     "loss limit: a wording this page does not know"),
    ("[observe] loss limit: a wording this page does not know, read to 2026-11-11 - would hold",
     "loss limit: a wording this page does not know, read to 2026-11-11"),     # not shortened: the plan's words whole
])
def test_h2_its_other_shapes_and_any_other_check_that_would_hold(note, clause):
    assert tap.plan_cautions(note) == [clause]


# ----------------------------------------------------------------------------- H3
@pytest.mark.parametrize("note", [
    "loss limit not read (no account return on record): the rule is not applied",
    "loss limit not read (the account's return record ends 2026-11-01, 10 days before this plan; at most 6)",
    "[observe] loss limit: the account is down 6.1% over the last 30 days (limit 4%), read to 2026-11-11",
    "the plan would hold this name on a weak day",                             # no " - would hold" at its end
    "would hold",
    "sector watch: the plan - would hold on a weak day - reads the week",      # in the middle of a note, not its end
    "state rule: US market is in a shock and still falling: 50% of the size, 1 new name(s) a cut, risk limit 30",
    "",
])
def test_h3_what_is_not_a_caution(note):
    assert tap.plan_cautions(note) == []


# ----------------------------------------------------------------------------- H4
def test_h4_the_plans_order_is_kept():
    assert tap.plan_cautions(ROW5) == SAID5.split("; ")
    assert tap.caution_text({"labels": ROW5}) == SAID5
    back = " · ".join([CONFIRM, LOSS])
    assert tap.plan_cautions(back) == ["not confirmed (qualified on 0 of the last 2 market session(s))", LOSS_SAID]


# ----------------------------------------------------------------------------- H5
def test_h5_the_buy_step_and_its_levels_say_it():
    plain = tap.pick_step(pick(labels=" · ".join(PLAIN)), {}, True)
    only = tap.pick_step(pick(labels=LOSS), {}, True)
    assert only["do"] == LEAD % LOSS_SAID + DO
    assert only["levels"] == plain["levels"] + TAIL
    assert tap.step_kind(only) == tap.step_kind(plain) == "buy"
    five = tap.pick_step(pick(labels=ROW5), {}, True)
    assert five["do"] == LEAD % SAID5 + DO and five["why"].endswith(ROW5)      # the reason cell holds the whole note


def test_h5_an_order_already_working_is_told_the_same():
    assert tap._placed_caution(tap.caution_text({"labels": LOSS})) == (
        " The plan's checks under test say wait or not ready: %s. They do not bind - the decision to keep the order "
        "is yours." % LOSS_SAID)


def test_h5_the_page_and_the_final_decision_cell():
    b0, page0 = run_page(labels=" · ".join(PLAIN))
    b1, page1 = run_page(labels=LOSS)
    c0 = dict((c[1], c) for c in cards(page0))
    c1 = dict((c[1], c) for c in cards(page1))
    assert c0["QQB.US"][2] == DO and c1["QQB.US"][2] == LEAD % LOSS_SAID + DO
    assert c1["QQB.US"][4] == c0["QQB.US"][4] + TAIL
    f0, f1 = final(b0), final(b1)
    assert f1["QQB.US"]["Do today"] == LEAD % LOSS_SAID + DO and f1["QQB.US"]["Decision"] == "BUY"
    for col in ("Decision", "Qty", "Limit", "Stop"):
        assert f1["QQB.US"][col] == f0["QQB.US"][col], col
    for sym in f0:
        if sym != "QQB.US":
            assert f1[sym] == f0[sym], sym


def test_h5_the_run_log_counts_it(capsys):
    run_page(labels=LOSS)
    out = capsys.readouterr().out
    line = [ln for ln in out.splitlines() if "plan cautions (1.17.0)" in ln]
    assert len(line) == 1 and "1 open pick(s) carry a wait or not-ready note" in line[0]
    assert "QQB" not in line[0] and "6.1" not in line[0]                       # a count: no name, no figure


# ----------------------------------------------------------------------------- H6
@pytest.mark.parametrize("labels", ["", " · ".join(PLAIN), "loss limit not read (no account return on record): the "
                                    "rule is not applied"])
def test_h6_a_pick_without_such_a_note_reads_as_before(labels):
    st = tap.pick_step(pick(labels=labels), {}, True)
    assert st["do"] == DO and not st["levels"].endswith(TAIL)


# ----------------------------------------------------------------------------- H7
def test_h7_version_header_pins_and_the_lane():
    doc = tap.__doc__ or ""
    assert tap.__version__ in ("1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "v1.17.1 (2026-12-13)" in doc        # 1.17.2 [SKILL-UNPROVEN]
    assert "1.17.1: [PLAN-CAUTION] THE LOSS LIMIT'S NOTE IS A CAUTION TOO" in doc
    assert "v1.17.0 (2026-12-12)" in doc and "1.17.0: [PLAN-CAUTION]" in doc   # the history stays
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("            tests/test_tap_v1170_plan_caution.py \\\n"
            "            tests/test_tap_v1171_loss_limit_caution.py \\\n") in ci
    assert tap._HOLD_TAIL == " - would hold" and tap._WAIT_TAIL == " - would wait"


def test_h7_this_file_names_no_real_holding():
    me = (ROOT / "tests/test_tap_v1171_loss_limit_caution.py").read_text(encoding="utf-8")
    used = set(re.findall(r"\b[A-Z]{2,5}\.(?:US|SR)\b", me))
    assert used <= {"QQA.US", "QQB.US", "QQC.US", "QQD.US"}, used
