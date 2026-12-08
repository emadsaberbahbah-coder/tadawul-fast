"""tests/test_rebound_watch_v120.py - scripts/rebound_watch.py 1.2.0 [EARN-DROP].

WHY (8 Dec 2026): the Daily Plan's one pick came from the list's first place - a name that reported on 1 Dec, fell
19 % the next session on the report and 5 % more after, with an analyst target left at the same value on every day
from 3 to 8 Dec. Invented names only (AAA.US ... ZZZ.US): no holding of the account appears here.
  E1 a name 10 % or more under its last close before a report of the last 20 days is left out, with the reason
  E2 a name in the window whose close was not read is left out; a name outside the window, or above the line, stays
  E3 off: 0 days, no close reader, or no last report read; a reader that fails leaves the window's names out
  E4 the list after the rule: the next names move up, arm E follows, the page names the rule and the names
  E5 a whole run: the closes are asked only for the window's names, the log shows counts only, the frozen rows
     carry the reason
  E6 knobs, version, workflow mapping, pin and CI lane
  E7 a name whose next date is known is asked for its last report too (Codex P2 on #1210)
  E8 1.2.1 (CG-10): a last-report read that fails, or dates under a quarter of the names, leaves every name out
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import yaml

from scripts import rebound_watch as rw
from tests import test_rebound_watch as base
from tests.test_rebound_watch import _env  # noqa: F401 - the base suite's autouse environment, here too

NOW = base.NOW
DAY = NOW.date()
ROOT = Path(__file__).resolve().parents[1]


def _cands(last):
    """The base screen's candidates, with `last` = {symbol: days since its last report}."""
    cands, _ = rw.screen(base.ROWS, rw.knobs(), NOW)
    for c in cands:
        n = last.get(c["symbol"])
        c["earn_last"] = DAY - dt.timedelta(days=n) if n is not None else None
        c["earn_days"] = None
    return cands


def test_e1_a_drop_since_a_fresh_report_is_left_out():
    cands = _cands({"AAA.US": 5})
    price = {c["symbol"]: c["price"] for c in cands}["AAA.US"]          # 70.0
    asked = []

    def close(asks):
        asked.append(list(asks))
        return {"aaa.us": price / 0.88}                                   # 12 % under the close before the report
    n = rw.earn_drop(cands, DAY, rw.knobs(), close)
    assert n == 1 and asked == [[("AAA.US", DAY - dt.timedelta(days=5))]]
    by = {c["symbol"]: c for c in cands}
    assert by["AAA.US"]["earn_drop"] == "fresh report drop (fell 12.0 %% since the report of %s)" % (
        DAY - dt.timedelta(days=5)).isoformat()
    assert all(by[s]["earn_drop"] == "" for s in by if s != "AAA.US")
    left = rw.build_list(cands, rw.knobs())
    assert by["AAA.US"]["left_out"].startswith("fresh report drop (fell 12.0 %") and by["AAA.US"]["list_rank"] is None
    assert left.get("fresh report drop") == 1 and rw.left_key(by["AAA.US"]["left_out"]) == "fresh report drop"


def test_e2_window_line_and_unread_close():
    cands = _cands({"AAA.US": 20, "BBB.US": 21, "CCC.US": 3, "DDD.US": 0})
    px = {c["symbol"]: c["price"] for c in cands}
    closes = {"AAA.US": px["AAA.US"] / 0.90,                               # exactly 10 % under: out
              "BBB.US": px["BBB.US"] / 0.50,                               # 21 days: outside the window, not asked
              "CCC.US": px["CCC.US"] / 0.95}                               # 5 % under: stays
    asked = []

    def close(asks):
        asked.extend(s for s, _ in asks)
        return closes
    assert rw.earn_drop(cands, DAY, rw.knobs(), close) == 3
    assert sorted(asked) == ["AAA.US", "CCC.US", "DDD.US"]
    by = {c["symbol"]: c for c in cands}
    assert by["AAA.US"]["earn_drop"].startswith("fresh report drop (fell 10.0 %")
    assert by["BBB.US"]["earn_drop"] == "" and by["CCC.US"]["earn_drop"] == ""
    assert by["DDD.US"]["earn_drop"] == "fresh report (the move since the report of %s was not read)" % DAY.isoformat()
    rw.build_list(cands, rw.knobs())
    assert rw.left_key(by["DDD.US"]["left_out"]) == "fresh report" and by["CCC.US"]["list_rank"]


def test_e3_off_switches_and_a_failing_reader():
    k0 = dict(rw.knobs(), earn_drop_d=0)
    for k, reader in ((k0, lambda a: {}), (rw.knobs(), None)):
        cands = _cands({"AAA.US": 2})
        assert rw.earn_drop(cands, DAY, k, reader) == 0 and all(c["earn_drop"] == "" for c in cands)
    cands = _cands({})                                                    # no last report read: nothing asked
    called = []
    assert rw.earn_drop(cands, DAY, rw.knobs(), lambda a: called.append(a) or {}) == 0 and called == []

    def boom(asks):
        raise OSError("network")
    cands = _cands({"AAA.US": 2, "CCC.US": 40})
    assert rw.earn_drop(cands, DAY, rw.knobs(), boom) == 1
    by = {c["symbol"]: c for c in cands}
    assert by["AAA.US"]["earn_drop"].startswith("fresh report (the move") and by["CCC.US"]["earn_drop"] == ""
    # earnings() carries the last report it read onto each candidate
    cands, _ = rw.screen(base.ROWS, rw.knobs(), NOW)
    rw.earnings(cands, DAY, lambda s: {}, {}, lambda s: {"BBB.US": (DAY - dt.timedelta(days=4)).isoformat()}, 60)
    by = {c["symbol"]: c for c in cands}
    assert by["BBB.US"]["earn_last"] == DAY - dt.timedelta(days=4) and by["AAA.US"]["earn_last"] is None


def test_e4_the_list_and_the_page_after_the_rule():
    cands = _cands({"AAA.US": 5})
    px = {c["symbol"]: c["price"] for c in cands}
    rw.earn_drop(cands, DAY, rw.knobs(), lambda a: {"AAA.US": px["AAA.US"] / 0.80})
    left = rw.build_list(cands, rw.knobs())
    listed = sorted([c for c in cands if c["list_rank"]], key=lambda c: c["list_rank"])
    assert [c["symbol"] for c in listed][:2] == ["BBB.US", "CCC.US"]       # the next names move up
    assert [c["symbol"] for c in cands if c["arm_e"]][0] == "BBB.US"
    page = rw.page_rows(cands, [("rows read", 15)], left, rw.knobs(), "checked", 5, "2026-11-30 07:20", "x", [])
    flat = [r[0] for r in page if isinstance(r[0], str)]
    assert any(t.startswith("Fresh-report check (1.2.0): a name that reported in the last 20 days and trades 10 % or "
                            "more under its last close before the report is left out") for t in flat)
    assert any(t.startswith("Left out after a fresh report (the best by upside): AAA.US - fresh report drop (fell "
                            "20.0 %") for t in flat)
    assert any("fresh report drop 1" in t for t in flat if t.startswith("Left out after the upside screen"))
    off = rw.page_rows(cands, [], {}, dict(rw.knobs(), earn_drop_d=0), "checked", 5, "c", "x", [])
    assert "Fresh-report check: off" in [r[0] for r in off]


def test_e5_a_whole_run(capsys, monkeypatch):
    calls = []

    def fetch_last(syms):
        return {"AAA.US": (DAY - dt.timedelta(days=6)).isoformat(), "EEE.US": (DAY - dt.timedelta(days=50)).isoformat()}

    def fetch_close(asks):
        calls.append([s for s, _ in asks])
        return {"AAA.US": 70.0 / 0.85}
    query, bq = base.Query(), base.BQ()
    book = base.Book({"Global_Markets": base.GridSheet(base.grid(base.ROWS)), "Calendar_Events": base.Sheet(base.CAL)})
    rc = rw.run_once(False, book=book, session=object(), now=NOW, query=query, ensure=bq.ensure, load=bq.load,
                     fetch_earnings=lambda syms: {"EEE.US": "2027-02-01"}, fetch_last_earnings=fetch_last,
                     fetch_close=fetch_close)
    assert rc == 0 and calls == [["AAA.US"]]
    out = capsys.readouterr().out
    assert "fresh-report check: 1 name(s) reported in the last 20 day(s); 1 left out" in out
    for word in ("AAA", "BBB", "CCC", "DDD", "EEE"):
        assert word not in out, word
    rows = {r["symbol"]: r for r in bq.loads[0][2]}
    assert rows["AAA.US"]["left_out"].startswith("fresh report drop (fell 15.0 %") and rows["AAA.US"]["arm_e"] is False
    assert rows["BBB.US"]["list_rank"] == 1 and "earn_last" not in rows["AAA.US"] and "earn_drop" not in rows["AAA.US"]


def test_e6_knobs_version_workflow_pin_lane(monkeypatch):
    k = rw.knobs()
    assert (k["earn_drop_d"], k["earn_drop_pct"]) == (20, 10.0)
    monkeypatch.setenv("TFB_REBOUND_EARN_DROP_D", "500")                  # out of range: the default
    monkeypatch.setenv("TFB_REBOUND_EARN_DROP_PCT", "0")
    assert (rw.knobs()["earn_drop_d"], rw.knobs()["earn_drop_pct"]) == (20, 10.0)
    monkeypatch.setenv("TFB_REBOUND_EARN_DROP_D", "0")                    # 0 turns the check off
    monkeypatch.setenv("TFB_REBOUND_EARN_DROP_PCT", "15")
    assert (rw.knobs()["earn_drop_d"], rw.knobs()["earn_drop_pct"]) == (0, 15.0)
    src = (ROOT / "scripts/rebound_watch.py").read_text(encoding="utf-8")
    assert rw.__version__ in ("1.2.0", "1.2.1", "1.3.0") and "v1.2.0 (2026-12-08) [EARN-DROP]" in src and src.isascii()
    wf = yaml.safe_load((ROOT / ".github/workflows/rebound_watch.yml").read_text(encoding="utf-8"))
    env = [s for s in wf["jobs"]["watch"]["steps"] if s.get("name", "").startswith("\U0001F501")][0]["env"]
    assert env["TFB_REBOUND_EARN_DROP_D"] == "${{ vars.TFB_REBOUND_EARN_DROP_D || '20' }}"
    assert env["TFB_REBOUND_EARN_DROP_PCT"] == "${{ vars.TFB_REBOUND_EARN_DROP_PCT || '10' }}"
    assert '("rebound_watch", "%s", "rebound watch")' % rw.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
    assert "tests/test_rebound_watch_v120.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")


def test_e7_a_name_whose_next_date_is_known_is_checked_too():
    """Codex P2 on #1210: a name that reported last week and has already announced its next date is asked too."""
    asked, calls = [], []

    def fetch_last(syms):
        asked.append(sorted(syms))
        return {"AAA.US": (DAY - dt.timedelta(days=6)).isoformat(),
                "BBB.US": (DAY - dt.timedelta(days=40)).isoformat()}           # 2 of 5 dated: the read counts (1.2.1)

    def fetch_close(asks):
        calls.append([s for s, _ in asks])
        return {"AAA.US": 100.0}                                          # 70 against 100: 30 % under
    query, bq = base.Query(), base.BQ()
    book = base.Book({"Global_Markets": base.GridSheet(base.grid(base.ROWS)), "Calendar_Events": base.Sheet(base.CAL)})
    rc = rw.run_once(False, book=book, session=object(), now=NOW, query=query, ensure=bq.ensure, load=bq.load,
                     fetch_earnings=lambda syms: {"AAA.US": "2027-03-04", "EEE.US": "2027-02-01"},
                     fetch_last_earnings=fetch_last, fetch_close=fetch_close)
    assert rc == 0 and asked == [["AAA.US", "BBB.US", "CCC.US", "DDD.US", "EEE.US"]] and calls == [["AAA.US"]]
    rows = {r["symbol"]: r for r in bq.loads[0][2]}
    assert rows["AAA.US"]["left_out"].startswith("fresh report drop (fell 30.0 %")
    assert rows["AAA.US"]["earn_date"] == "2027-03-04"                    # its next date is kept on the row
    assert rows["AAA.US"]["earn_answered"] == 3              # the 1.1.0 count: AAA, EEE (next dates), BBB (last, 40 d)
    # with the check off, only the names with no next date are asked, as in 1.1.0
    cands, _ = rw.screen(base.ROWS, rw.knobs(), NOW)
    asked.clear()
    rw.earnings(cands, DAY, lambda s: {"AAA.US": "2027-03-04"}, {}, fetch_last, 60, 0)
    assert asked == [["BBB.US", "CCC.US", "DDD.US", "EEE.US"]]
    assert {c["symbol"]: c["earn_last"] for c in cands}["AAA.US"] is None


def test_e8_an_unread_last_report_calendar_leaves_the_names_out(capsys):
    """1.2.1 (CG-10): an outage must not read as 'no recent report'."""
    def run_with(fetch_last):
        query, bq = base.Query(), base.BQ()
        book = base.Book({"Global_Markets": base.GridSheet(base.grid(base.ROWS)),
                          "Calendar_Events": base.Sheet(base.CAL)})
        rc = rw.run_once(False, book=book, session=object(), now=NOW, query=query, ensure=bq.ensure, load=bq.load,
                         fetch_earnings=lambda syms: {"EEE.US": "2027-02-01"}, fetch_last_earnings=fetch_last,
                         fetch_close=lambda asks: {})
        return rc, {r["symbol"]: r for r in bq.loads[0][2]}

    def boom(syms):
        raise OSError("network")
    for reader in (boom, lambda syms: {}, lambda syms: {"AAA.US": (DAY - dt.timedelta(days=70)).isoformat()}):
        rc, rows = run_with(reader)                                     # raised; nothing dated; 1 of 5 dated
        assert rc == 0
        assert all(r["left_out"] == "fresh report (the last reports were not read)" for s, r in rows.items()
                   if s != "DDD.US"), rows                               # DDD.US: earnings in 2 days comes first
        assert not any(r["list_rank"] for r in rows.values()) and not any(r["arm_e"] for r in rows.values())
    out = capsys.readouterr().out
    assert "the last-report read dated 0 of 5 name(s): read as not read" in out
    assert "the last-report read dated 1 of 5 name(s): read as not read" in out
    # two of five dated, none recent: the read counts and no name is left out for it
    rc, rows = run_with(lambda syms: {"AAA.US": (DAY - dt.timedelta(days=70)).isoformat(),
                                      "BBB.US": (DAY - dt.timedelta(days=80)).isoformat()})
    assert rows["AAA.US"]["list_rank"] == 1 and not any(
        text.startswith("fresh report") for text in (r["left_out"] or "" for r in rows.values()))
    # the check off (0 days): the 1.1.0 read, nothing left out for it
    cands, _ = rw.screen(base.ROWS, rw.knobs(), NOW)
    rw.earnings(cands, DAY, lambda s: {}, {}, boom, 60, 0)
    assert rw.earn_drop(cands, DAY, dict(rw.knobs(), earn_drop_d=0), lambda a: {}) == 0


def test_e9_a_name_whose_own_last_report_was_not_read(monkeypatch, capsys):
    """1.3.0 [EARN-UNKNOWN] (CG-21): the calendar answered, but not for this name - 'not known' is not 'no report'."""
    last = {"AAA.US": (DAY - dt.timedelta(days=70)).isoformat(), "BBB.US": (DAY - dt.timedelta(days=80)).isoformat()}

    def run_with():
        query, bq = base.Query(), base.BQ()
        book = base.Book({"Global_Markets": base.GridSheet(base.grid(base.ROWS)),
                          "Calendar_Events": base.Sheet(base.CAL)})
        rc = rw.run_once(False, book=book, session=object(), now=NOW, query=query, ensure=bq.ensure, load=bq.load,
                         fetch_earnings=lambda syms: {"EEE.US": "2027-02-01"},
                         fetch_last_earnings=lambda syms: dict(last), fetch_close=lambda asks: {})
        return rc, {r["symbol"]: r for r in bq.loads[0][2]}

    # keep (the code's default): two of five dated, the read counts, no name is left out for it - 1.2.1
    monkeypatch.delenv("TFB_REBOUND_EARN_UNKNOWN", raising=False)
    assert rw.knobs()["earn_unknown"] == "keep"
    rc, rows = run_with()
    assert rc == 0 and not any((r["left_out"] or "").startswith("fresh report") for r in rows.values())
    assert "last reports: 3 of 5 name(s) not dated by the calendar - kept" in capsys.readouterr().out
    # out (the workflow): the three names the calendar did not date are left out; the two it dated stay
    monkeypatch.setenv("TFB_REBOUND_EARN_UNKNOWN", "out")
    assert rw.knobs()["earn_unknown"] == "out"
    rc, rows = run_with()
    undated = {s for s, r in rows.items() if r["left_out"] == "fresh report (its last report was not read)"}
    assert undated == {"CCC.US", "EEE.US"}, rows                          # DDD.US: earnings in 2 days comes first
    assert rows["AAA.US"]["list_rank"] == 1 and rows["BBB.US"]["list_rank"]
    assert not rows["CCC.US"]["list_rank"] and not rows["CCC.US"]["arm_e"]
    assert "last reports: 3 of 5 name(s) not dated by the calendar - left out" in capsys.readouterr().out
    # pure: the flag is set by earnings() and read by earn_drop(); an unread calendar stays 1.2.1's case
    cands, _ = rw.screen(base.ROWS, rw.knobs(), NOW)
    rw.earnings(cands, DAY, lambda s: {}, {}, lambda syms: dict(last), 60, 20)
    assert {c["symbol"] for c in cands if c["earn_undated"]} == {"CCC.US", "DDD.US", "EEE.US"}
    assert rw.earn_drop(cands, DAY, rw.knobs(), lambda a: {}) == 3
    cands, _ = rw.screen(base.ROWS, rw.knobs(), NOW)
    rw.earnings(cands, DAY, lambda s: {}, {}, lambda syms: {}, 60, 20)       # nothing dated: not read at all
    assert not any(c["earn_undated"] for c in cands) and all(c["earn_unread"] for c in cands)
    rw.earn_drop(cands, DAY, rw.knobs(), lambda a: {})
    assert {c["earn_drop"] for c in cands} == {"fresh report (the last reports were not read)"}
    # the check off: no name is flagged
    cands, _ = rw.screen(base.ROWS, rw.knobs(), NOW)
    rw.earnings(cands, DAY, lambda s: {}, {}, lambda syms: dict(last), 60, 0)
    assert not any(c["earn_undated"] for c in cands)
    # the page says the rule; the workflow sets it; the version
    page = rw.page_rows.__doc__ or ""
    src = (ROOT / "scripts/rebound_watch.py").read_text(encoding="utf-8")
    assert "A name whose own last report the calendar did not date is left out too (1.3.0)." in src and page is not None
    raw = (ROOT / ".github/workflows/rebound_watch.yml").read_text(encoding="utf-8")
    assert "TFB_REBOUND_EARN_UNKNOWN: ${{ vars.TFB_REBOUND_EARN_UNKNOWN || 'out' }}" in raw
    assert "# VERSION 1.3.0 (2026-12-08)" in raw and "# VERSION 1.2.0 (2026-12-08)" in raw
    assert rw.__version__ == "1.3.0" and "v1.3.0 (2026-12-08) [EARN-UNKNOWN]" in src
