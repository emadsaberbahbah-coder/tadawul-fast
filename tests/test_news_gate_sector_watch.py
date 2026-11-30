"""news_macro_gate 1.15.0 [SECTOR-WATCH]: a US bank credit story names the banks for the Daily Plan, and the line is
carried for TFB_NEWS_SECTOR_WATCH_DAYS days; it never moves the verdict.

S1  sector_watch_now: MACRO credit_stress, falling, a headline naming a bank and the US, within 24 h, from two
    independent domains - each condition taken away in turn gives no hit; a reprint is one source; "United States"
    spelled out counts; a denial or a rumour does not (Codex P2s on #1132)
S2  sector_watch_carry: the newest line in the gate's log whose date is within the window; older, future or
    malformed lines are left out
S3  sector_watch_line: a new hit keeps a standing watch's date; a carried line is repeated as written
S4  main(): a standing line in the log comes back FIRST in the Drivers, the verdict is the same as without it,
    and the run log says "carried"; off reads nothing new and writes no line; the workflow passes both variables
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import yaml

from scripts import news_macro_gate as ng
from tests.test_news_macro_gate import armed  # noqa: F401 (a fixture)

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 11, 28, 13, 0, tzinfo=UTC)          # 16:00 Riyadh, Saturday 28 Nov 2026
_REPO = Path(__file__).resolve().parents[1]


def item(title, domain, hours_ago=2.0, etype="credit_stress", direction=-1, scope="MACRO"):
    return {"scope": scope, "event_type": etype, "direction": direction, "title": title, "domain": domain,
            "published": NOW - dt.timedelta(hours=hours_ago)}


FAIL_A = "United Fidelity shut by regulators in biggest U.S. bank failure in two years"
FAIL_B = "First Citizens Bank to take over United Fidelity in biggest US bank failure"


def test_s1_a_us_bank_credit_story_from_two_sources():
    hit = ng.sector_watch_now([item(FAIL_A, "investing.com", 5), item(FAIL_B, "seekingalpha.com", 1)], NOW)
    assert hit == {"sources": 2, "newest": NOW - dt.timedelta(hours=1), "headline": FAIL_B}
    one = [item(FAIL_A, "investing.com")]
    assert ng.sector_watch_now(one, NOW) is None                                            # one source
    assert ng.sector_watch_now(one + [item(FAIL_A, "investing.com", 3)], NOW) is None       # a reprint is one
    assert ng.sector_watch_now(one + [item(FAIL_A, "yahoo.com", 3)], NOW) is None           # a copy elsewhere too
    assert ng.sector_watch_now(one + [item(FAIL_B, "seekingalpha.com", 25)], NOW) is None   # older than 24 h
    assert ng.sector_watch_now(one + [item(FAIL_B, "seekingalpha.com", etype="trade_sanctions")], NOW) is None
    assert ng.sector_watch_now(one + [item(FAIL_B, "seekingalpha.com", direction=0)], NOW) is None
    assert ng.sector_watch_now(one + [item(FAIL_B, "seekingalpha.com", scope="FRST.US")], NOW) is None
    paraguay = "Paraguay ex-minister arrested in latest bank failure fallout"                # not a US bank
    assert ng.sector_watch_now([item(paraguay, "arabnews.com"), item(paraguay + " again", "aljazeera.com")],
                               NOW) is None
    plain = "Credit markets wobble as US junk spreads widen"                                  # not a bank
    assert ng.sector_watch_now([item(plain, "a.com"), item(plain + " more", "b.com")], NOW) is None
    assert ng.sector_watch_now([item("FDIC closes lender in Ohio", "a.com"),
                                item("Regional banks slide after a lender is seized", "b.com")], NOW)["sources"] == 2
    assert ng.sector_watch_now([], NOW) is None and ng.SECTOR_WATCH_MIN_SOURCES == 2
    # Codex P2s on #1132: "United States" spelled out counts; a denial or a rumour does not confirm
    us_long = [item("United States bank failure sparks deposit flight", "a.com"),
               item("Regulators close lender after United States bank failure", "b.com")]
    assert ng.sector_watch_now(us_long, NOW)["sources"] == 2
    denied = [dict(item("FDIC denies reports of US bank failure", "a.com"), denial=True),
              dict(item("US bank failure report denied by regulators", "b.com"), denial=True)]
    assert ng.sector_watch_now(denied, NOW) is None
    assert ng.sector_watch_now(one + [dict(item(FAIL_B, "seekingalpha.com"), rumor=True)], NOW) is None
    assert ng.sector_watch_now(one + [dict(item(FAIL_B, "seekingalpha.com"), denial=False)], NOW)["sources"] == 2


def _row(day, drivers):
    return [day + " 09:00:00", "r0", "CAUTION", drivers]


LINE = "sector watch: Financials (banks) since 2026-11-28 - credit stress named by 3 independent sources: x"


def test_s2_the_newest_standing_line_is_carried():
    now = dt.datetime(2026, 11, 30, 9, 0, tzinfo=UTC)
    rows = [_row("2026-11-28", LINE + " | scheduled: y"), _row("2026-11-29", "macro: a/b grade 1, 3 sources: z")]
    assert ng.sector_watch_carry(rows, now, 7) == {"since": dt.date(2026, 11, 28), "line": LINE}
    assert ng.sector_watch_carry(rows, now, 1) is None                                       # 2 days > 1
    newer = LINE.replace("2026-11-28", "2026-11-29")
    assert ng.sector_watch_carry(rows + [_row("2026-11-29", newer)], now, 7)["line"] == newer
    future = LINE.replace("2026-11-28", "2026-12-05")
    assert ng.sector_watch_carry([_row("2026-11-29", future), ["bad"], [None, None, None, None]], now, 7) is None
    assert ng.sector_watch_carry([_row("2026-11-29", LINE.replace("2026-11-28", "2026-13-40"))], now, 7) is None
    assert ng.sector_watch_carry([], now, 7) is None


def test_s3_the_line_keeps_a_standing_date():
    hit = {"sources": 4, "newest": NOW, "headline": FAIL_A}
    assert ng.sector_watch_line(hit, None, NOW) == (
        "sector watch: Financials (banks) since 2026-11-28 - credit stress named by 4 independent sources: " + FAIL_A[:90])
    old = {"since": dt.date(2026, 11, 26), "line": "old line"}
    assert ng.sector_watch_line(hit, old, NOW).startswith("sector watch: Financials (banks) since 2026-11-26 - ")
    assert ng.sector_watch_line(None, old, NOW) == "old line"
    assert ng.sector_watch_line(None, None, NOW) == ""
    assert not ng._SITUATION_RE.search(ng.sector_watch_line(hit, None, NOW))   # never read as a situation


def test_s4_main_carries_the_line_first_and_keeps_the_verdict(armed, monkeypatch, capsys):
    from tests.test_news_macro_gate import NOW as RUN_NOW, _run, workbook
    (rc0, rep0), _ = _run()
    base = rep0["gate"]
    seeded = workbook()
    day = (RUN_NOW - dt.timedelta(days=2)).astimezone(ng.RIYADH).strftime("%Y-%m-%d")
    line = "sector watch: Financials (banks) since %s - credit stress named by 3 independent sources: x" % day
    seeded.tabs[ng.GATE_TAB] = [list(ng.GATE_HEADER), _row(day, line)]
    capsys.readouterr()
    (rc, rep), sh = _run(sheets=seeded)
    g = rep["gate"]
    assert g["drivers"][0] == line and g["drivers"][1:] == base["drivers"]
    assert g["verdict"] == base["verdict"] and g["sector_watch"] == line
    assert "sector watch: Financials (banks), carried since %s" % day in capsys.readouterr().out
    assert sh.tabs[ng.GATE_TAB][-1][3].startswith(line)                                     # written first
    monkeypatch.setenv("TFB_NEWS_SECTOR_WATCH", "off")
    assert ng.sector_watch_mode() == "off"
    (rc2, rep2), _ = _run(sheets=seeded)
    assert rep2["gate"]["drivers"] == base["drivers"] and "sector_watch" not in rep2["gate"]
    monkeypatch.setenv("TFB_NEWS_SECTOR_WATCH", "junk")
    assert ng.sector_watch_mode() == "on"
    old = workbook()                                                                      # default: 7 days
    stale = (RUN_NOW - dt.timedelta(days=9)).astimezone(ng.RIYADH).strftime("%Y-%m-%d")
    old.tabs[ng.GATE_TAB] = [list(ng.GATE_HEADER), _row(stale, line.replace(day, stale))]
    (rc4, rep4), _ = _run(sheets=old)
    assert rep4["gate"]["sector_watch"] == ""
    monkeypatch.setenv("TFB_NEWS_SECTOR_WATCH_DAYS", "1")
    (rc3, rep3), _ = _run(sheets=seeded)
    assert rep3["gate"]["sector_watch"] == "" and rep3["gate"]["drivers"] == base["drivers"]


def test_s5_workflow_and_version():
    assert ng.__version__ == "1.15.0"
    wf = yaml.safe_load((_REPO / ".github" / "workflows" / "news_macro_gate.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    assert env["TFB_NEWS_SECTOR_WATCH"] == "${{ vars.TFB_NEWS_SECTOR_WATCH || 'on' }}"
    assert env["TFB_NEWS_SECTOR_WATCH_DAYS"] == "${{ vars.TFB_NEWS_SECTOR_WATCH_DAYS || '7' }}"
