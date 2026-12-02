"""daily_plan 1.23.0 [SEAT-WAIT]: a name the main page has not sized yet waits, so the two pages agree.

Owner, 2 Dec 2026, pasting the main page: it showed no investment while the plan bought one. The main page held the
name as a fast-track research seat with its sizing suspended; the plan read that as a label only. Off in the code,
observe in the workflow; on makes such a name wait. Synthetic names and figures only.

S1  seat_unsized: which seat states are "not sized yet" (fast-track, sizing suspended) and which are not
S2  observe: one label on the name; no pick, size or reason changes; the counts
S3  on: the name waits and the next one takes its place; a grace-held seat, a selected row and an unheld name do not
S4  off = the plan as it was
W1  a whole run: counts in the run log and no symbol; the label reaches the ledger; on moves the pick
K1  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, NOW, ROOT, Sheet, _env, board, book, qrow,
)
from tests.test_daily_plan_v1180_confirm_group import DAY, labels, syms, waiting
from tests.test_daily_plan_v1210_choice_reentry import CAL2, SRC2, grid, held

FAST = ("Held research seat — FAST-TRACK (SIZING SUSPENDED); stability: FAST-TRACK (day 2, 2/3 confirmed); "
        "no executable allocation today")
GRACE = "Held research seat — GRACE-HELD; stability: GRACE (1/3 missed); no executable allocation today"
OBS, ON = {"seat_wait": "observe"}, {"seat_wait": "on"}
WORD = "seat wait:"


def qual(why_a=FAST, why_b="", why_c=GRACE):
    return [qrow(1, "AAA.US", "Financials", 30.0, why_a), qrow(2, "CCC.US", "Energy", 26.0, why_b),
            qrow(3, "DDD.US", "Technology", 24.0, why_c), qrow(4, "FFF.US", "Utilities", 20.0, "")]


def run(q=None, cash=40000.0, **kn):
    k = K(plan_date=DAY, **kn)
    return dp.decide(dp.read_qualified(board(qual=q or qual())), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []),
                     dp.read_ledger_lots(grid(held("HL3.US")), DAY, 10), cash, 2, k)


def said(p, sym):
    return [x for x in labels(p, sym) if WORD in x]


# ----------------------------------------------------------------------------- S1
def test_s1_which_seats_are_not_sized():
    r, lab = dp.engine_deferral(FAST, 48)
    assert (r, lab) == ("", "main page seat: fast-track (sizing suspended)")
    assert dp.seat_unsized(lab) == "fast-track (sizing suspended)"
    assert dp.seat_unsized(dp.engine_deferral(GRACE, 48)[1]) == ""                  # confirmed before, missed since
    for lab in ("", "main page seat: held", "main page seat: fast-track", "main page seat: sizing suspended",
                "analyst target held 3h", "confirmation 2/3", "fast-track (sizing suspended)",
                "[observe] main page seat: fast-track (sizing suspended)"):
        assert dp.seat_unsized(lab) == "", lab
    assert dp.seat_unsized("Main Page Seat: FAST-TRACK (SIZING SUSPENDED)") == "fast-track (sizing suspended)"
    assert dp.seat_unsized(" main page seat:  fast-track (sizing suspended) ") == "fast-track (sizing suspended)"


# ----------------------------------------------------------------------------- S2
def test_s2_observe_labels_only():
    off, obs = run(), run(**OBS)
    assert "AAA.US" in syms(obs)
    assert said(obs, "AAA.US") == [
        "[observe] seat wait: the main page has not sized this seat (fast-track (sizing suspended)) - would wait"]
    assert all(said(obs, s) == [] for s in syms(obs) + syms(obs, "pipeline") if s != "AAA.US")

    def shape(p):
        return ([(c["symbol"], c["qty"], c["alloc_sar"], c["stop"]) for c in p["picks"]],
                [(c["symbol"], c["waiting"]) for c in p["pipeline"]], p["nav"], p["deployable"], p["per_pick"])
    assert shape(obs) == shape(off)
    for s in syms(obs) + syms(obs, "pipeline"):
        assert [x for x in labels(obs, s) if WORD not in x] == labels(off, s)
    assert obs["seat_wait"] == {"mode": "observe", "names": 1, "picks": 1}
    # a name of the pipeline is counted too
    deep = run(q=qual(why_a="", why_b="", why_c=FAST), cash=8000.0, **OBS)
    assert deep["seat_wait"]["names"] == 1 and said(deep, "DDD.US")


# ----------------------------------------------------------------------------- S3
def test_s3_on_waits():
    obs, on = run(**OBS), run(**ON)
    assert "AAA.US" in syms(obs) and "AAA.US" not in syms(on)
    assert waiting(on, "AAA.US") == "main page seat not sized yet: fast-track (sizing suspended)"
    assert said(on, "AAA.US") == []                                                 # on says it as the reason
    assert syms(on) == [x for x in syms(obs) if x != "AAA.US"]                     # the others stay as they were
    assert waiting(on, "FFF.US").startswith("earnings in ")                          # (the next in line waits too)
    assert on["seat_wait"] == {"mode": "on", "names": 1, "picks": 0}
    # a grace-held seat, a selected row and a name with no seat are not held by it
    for why in (GRACE, "— selected", "", "not selected — ranked below the Max Selected cut"):
        p = run(q=qual(why_a=why), **ON)
        assert "AAA.US" in syms(p), why
        assert not (waiting(p, "AAA.US") if "AAA.US" in syms(p, "pipeline") else "")
    # what wins over it: the currency the account does not fund (the earlier rules keep their words)
    pence = [qrow(1, "GGG.L", "Real Estate", 22.0, FAST)] + qual()[1:]
    assert waiting(run(q=pence, **ON), "GGG.L").startswith("currency GBX is not fundable")


# ----------------------------------------------------------------------------- S4
def test_s4_off_is_the_plan_as_it_was():
    off = run()
    assert off["seat_wait"] == {"mode": "off", "names": 0, "picks": 0}
    assert not any(c.get("seat_wait") for c in off["picks"] + off["pipeline"])
    assert all(said(off, s) == [] for s in syms(off) + syms(off, "pipeline"))
    k = K(plan_date=DAY)
    k.pop("seat_wait", None)                                                        # a knob set without the key
    args = (dp.read_qualified(board(qual=qual())), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []),
            dp.read_ledger_lots(grid(held("HL3.US")), DAY, 10), 40000.0, 2)
    a, b = dp.decide(*args, k), dp.decide(*args, K(plan_date=DAY))
    a.pop("ranker"), b.pop("ranker")
    assert a == b


# ----------------------------------------------------------------------------- W1
def today_rows(b):
    return [r for r in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]


def test_w1_a_whole_run_says_counts_only(monkeypatch, capsys):
    q = qual(why_a="", why_b="", why_c="")
    b0 = book()
    assert dp.main([], book=b0, now=NOW) == 0
    out0 = capsys.readouterr().out
    rows0 = today_rows(b0)
    picks0 = [r["Symbol"] for r in rows0 if r["Kind"] == "PICK"]
    assert picks0 and "seat wait" not in out0 and not any(WORD in r["Labels"] for r in rows0)
    first = picks0[0]
    base = board()
    i = next(n for n, r in enumerate(base) if r and r[1:2] == [first])               # the first pick's qualified row
    base[i] = list(base[i])
    base[i][-1] = FAST
    del q
    monkeypatch.setenv("TFB_PLAN_SEAT_WAIT", "observe")
    b1 = book(Top_10_Investments=Sheet(base))
    assert dp.main([], book=b1, now=NOW) == 0
    out1 = capsys.readouterr().out
    rows1 = today_rows(b1)
    assert [(r["Symbol"], r["Qty"]) for r in rows1 if r["Kind"] == "PICK"] == [
        (r["Symbol"], r["Qty"]) for r in rows0 if r["Kind"] == "PICK"]
    line = [x for x in out1.splitlines() if x.startswith("seat wait ")]
    assert line == ["seat wait observe: 1 qualified name(s) on a main-page seat not sized yet; 1 of them a pick today"]
    assert ".US" not in line[0] and ".SR" not in line[0]
    assert ("[observe] seat wait: the main page has not sized this seat (fast-track (sizing suspended)) - would wait"
            in next(r["Labels"] for r in rows1 if r["Symbol"] == first))
    monkeypatch.setenv("TFB_PLAN_SEAT_WAIT", "on")
    b2 = book(Top_10_Investments=Sheet(base))
    assert dp.main([], book=b2, now=NOW) == 0
    out2 = capsys.readouterr().out
    rows2 = today_rows(b2)
    assert first not in [r["Symbol"] for r in rows2 if r["Kind"] == "PICK"]
    assert next(r["Waiting For"] for r in rows2 if r["Symbol"] == first) == (
        "main page seat not sized yet: fast-track (sizing suspended)")
    assert [x for x in out2.splitlines() if x.startswith("seat wait ")] == [
        "seat wait on: 1 qualified name(s) on a main-page seat not sized yet; 0 of them a pick today"]


# ----------------------------------------------------------------------------- K1
def test_k1_knobs_workflow_pin_and_lane(monkeypatch):
    assert dp.knobs()["seat_wait"] == "off"
    for raw, want in ((" Observe ", "observe"), ("on", "on"), (" ON ", "on"), ("off", "off"), ("1", "off"),
                      ("yes", "off"), ("", "off")):
        monkeypatch.setenv("TFB_PLAN_SEAT_WAIT", raw)
        assert dp.knobs()["seat_wait"] == want, raw
    assert dp.__version__ >= "1.23.0"                       # 1.24.0 bumped it
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "1.23.0 (2026-12-02): A NAME THE MAIN PAGE HAS NOT SIZED WAITS" in src
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    assert env["TFB_PLAN_SEAT_WAIT"] == "${{ vars.TFB_PLAN_SEAT_WAIT || 'observe' }}"
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("tests/test_call_outcomes.py \\\n            "
            "tests/test_daily_plan_v1230_seat_wait.py \\\n") in ci
