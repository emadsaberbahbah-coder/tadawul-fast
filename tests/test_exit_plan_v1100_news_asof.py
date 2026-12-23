"""exit_plan 1.10.0 [NEWS-ASOF] [LOT-CARRY]: no news from after the run, time zones read, the stop of a lot that grew.

Owner, Fri 4 Dec 2026 19:37 Riyadh, passing on an outside audit of the decision path: a news item dated the next day
tightened the stop (108.5125 -> 112.6750 on the same prices); "16:00 +03:00" was read as 16:00 UTC; buying more shares
changed the lot's ledger key and its stop record was not read; a lot bought before the first bar took its first ATR
from later bars without saying so.
"""
from __future__ import annotations

import datetime as dt
from copy import deepcopy

import pytest
import yaml

from scripts import exit_plan as ep
import json

from tests.test_exit_plan import (  # noqa: F401  (_env is the autouse fixture)
    NOW, PLAN, PORT, ROOT, SERIES, TODAY, Book, Resp, Sheet, _env, chart, days, lv, mk, opener,
)

UTC = dt.timezone.utc
RIYADH = dt.timezone(dt.timedelta(hours=3))
NEWS_HEAD = ["Item ID", "First Seen (Riyadh)", "Published (UTC)", "Scope", "Event Type", "Direction", "Severity",
             "Cluster Grade", "Headline"]


def _item(i, pub, seen="", scope="DDI.US", head="DDI cut to sell"):
    return [str(i), seen, pub, scope, "rating", "-1", "H", "2", head]


# ----------------------------------------------------------------------------- A1 time zones
@pytest.mark.parametrize("raw, tz, want", [
    ("2026-12-04 16:00", UTC, dt.datetime(2026, 12, 4, 16, 0, tzinfo=UTC)),
    ("2026-12-04 16:00 +03:00", UTC, dt.datetime(2026, 12, 4, 13, 0, tzinfo=UTC)),
    ("2026-12-04T16:00:00+03:00", UTC, dt.datetime(2026, 12, 4, 13, 0, tzinfo=UTC)),
    ("2026-12-04T16:00:00.5Z", RIYADH, dt.datetime(2026, 12, 4, 16, 0, tzinfo=UTC)),
    ("2026-12-04 08:00-0500", UTC, dt.datetime(2026, 12, 4, 13, 0, tzinfo=UTC)),
    ("2026-12-04 16:00+05:30", UTC, dt.datetime(2026, 12, 4, 10, 30, tzinfo=UTC)),
    ("2026-12-04 16:00", RIYADH, dt.datetime(2026, 12, 4, 13, 0, tzinfo=UTC)),
    ("2026-12-04", UTC, dt.datetime(2026, 12, 4, 0, 0, tzinfo=UTC)),
])
def test_a1_a_trailing_offset_wins_over_the_columns_zone(raw, tz, want):
    assert ep._parse_ts(raw, tz) == want


def test_a1_not_a_time():
    assert ep._parse_ts("") is None and ep._parse_ts("soon") is None


# ----------------------------------------------------------------------------- A2 the news reader
def test_a2_an_item_from_after_the_run_is_left_out_and_counted():
    grid = [NEWS_HEAD, _item(1, "2026-11-10 12:00", "2026-11-10 15:05", head="kept"),
            _item(2, "2026-11-12 12:00", head="tomorrow"),                            # published after the run
            _item(3, "2026-11-10 12:00", "2026-11-11 09:00", head="seen later"),      # 06:00 UTC, after 04:30
            _item(4, (NOW + dt.timedelta(minutes=4)).strftime("%Y-%m-%d %H:%M"), head="within the clock"),
            _item(5, "2026-11-10 12:00", "2026-11-11 07:34", head="seen within the clock")]   # 04:34 UTC
    got = ep.read_news(grid, NOW, 3, True)
    assert got["DDI.US"]["n"] == 3 and got["DDI.US"]["future"] == 2
    assert got["DDI.US"]["headline"] == "within the clock"
    old = ep.read_news(grid, NOW, 3)                                                    # 1.9.0: asof off
    assert old["DDI.US"]["n"] == 5 and "future" not in old["DDI.US"] and old["DDI.US"]["headline"] == "tomorrow"


def test_a2_a_scope_with_only_items_from_after_the_run_counts_nothing():
    got = ep.read_news([NEWS_HEAD, _item(1, "2026-11-12 12:00", scope="GLPI.US")], NOW, 3, True)
    assert got == {"GLPI.US": {"n": 0, "headline": "", "at": None, "ignored": 0, "future": 1}}
    plain = [["Published (UTC)", "Scope", "Direction", "Severity", "Headline"],
             ["2026-11-10 12:00", "GLPI.US", "-1", "H", "no first seen column"]]
    assert ep.read_news(plain, NOW, 3, True)["GLPI.US"]["n"] == 1


def test_a2_the_audit_case_on_the_stop():
    closes = [100.0] * 30 + [104.0, 108.0, 112.0, 121.0, 120.0]
    base = lv(mk(closes, 0.015))
    assert base["stop"] == pytest.approx(108.5125)
    future = ep.read_news([NEWS_HEAD, _item(1, "2026-11-12 12:00", scope="AAA.US")], NOW, 3, True)
    assert lv(mk(closes, 0.015), info={"news_neg": (future.get("AAA.US") or {}).get("n", 0)})["stop"] == pytest.approx(
        108.5125)
    counted = ep.read_news([NEWS_HEAD, _item(1, "2026-11-12 12:00", scope="AAA.US")], NOW, 3)
    assert lv(mk(closes, 0.015), info={"news_neg": counted["AAA.US"]["n"]})["stop"] == pytest.approx(112.675)


PORT_NO_FC = [list(r) for r in PORT]
PORT_NO_FC[1][4] = ""                                     # no 1-month forecast: only the news can tighten the trail


def _book(news=None, lots=None, ledger=None):
    tabs = {"_Portfolio_CostBasis": Sheet(lots or LOTS), "My_Portfolio": Sheet(PORT_NO_FC), "_Daily_Plan": Sheet(PLAN)}
    if news is not None:
        tabs["_News_Items"] = Sheet(news)
    if ledger is not None:
        tabs["_Exit_Plan"] = Sheet(ledger)
    return Book(tabs)


LOTS = [["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"],
        ["DDI.US", "DoubleDown", "USD", "Active", days(30)[29].isoformat(), "100", "240"]]


def _ddi(b):
    led = b.tabs["_Exit_Plan"].values
    row = [r for r in led[1:] if r[2] == "DDI.US"][-1]
    page = "\n".join(" | ".join(str(c) for c in r) for r in b.tabs["Exit_Plan"].values)
    return row, page


def test_a3_the_run_leaves_out_an_item_from_after_it(monkeypatch, capsys):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setitem(SERIES, "DDI", [100.0] * 30 + [104.0, 108.0, 112.0, 121.0, 120.0])
    none = _book(news=[NEWS_HEAD])
    assert ep.run(False, False, book=none, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    later = _book(news=[NEWS_HEAD, _item(1, "2026-11-12 12:00")])
    assert ep.run(False, False, book=later, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    (r0, _), (r1, page) = _ddi(none), _ddi(later)
    assert r1[10] == r0[10] and "1 news item(s) dated after this run left out" in page
    out = capsys.readouterr().out
    assert "news: 1 item(s) dated after this run left out" in out and "DDI cut" not in out
    monkeypatch.setenv("TFB_EXIT_NEWS_ASOF", "off")                                   # 1.9.0
    off = _book(news=[NEWS_HEAD, _item(1, "2026-11-12 12:00")])
    assert ep.run(False, False, book=off, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    r2, page = _ddi(off)
    assert r2[10] > r0[10] and "dated after this run" not in page


# ----------------------------------------------------------------------------- A4 the lot record (pure)
def _led(*rows):
    h = ep.LEDGER_HEADERS
    out = []
    for date, sym, key, stop in rows:
        out.append([date, "x", sym, key, 100, 10, 104, 104, 3, 1, stop, 109, "no", "HOLD", "", date, 1, "", "", stop])
    return ep.parse_ledger([h] + out)


def test_a4_the_record_of_a_position_held_on_the_last_run_day():
    led = _led(("2026-11-09", "AAA.US", "AAA.US|2026-10-01|100.0000", 95.0),
               ("2026-11-10", "AAA.US", "AAA.US|2026-10-01|100.0000", 99.0),
               ("2026-11-10", "BBB.US", "BBB.US|2026-10-01|50.0000", 45.0))
    key, prev = ep.carried_row(led, "AAA.US", "AAA.US|2026-11-10|96.0000", TODAY)
    assert key == "AAA.US|2026-10-01|100.0000" and prev["Stop"] == 99.0
    assert ep.carried_row(led, "AAA.US", "AAA.US|2026-10-01|100.0000", TODAY) == ("", {})      # its own row
    assert ep.carried_row(led, "CCC.US", "CCC.US|2026-11-10|10.0000", TODAY) == ("", {})       # never held
    gap = _led(("2026-11-08", "AAA.US", "AAA.US|2026-10-01|100.0000", 99.0),
               ("2026-11-10", "BBB.US", "BBB.US|2026-10-01|50.0000", 45.0))
    assert ep.carried_row(gap, "AAA.US", "AAA.US|2026-11-10|96.0000", TODAY) == ("", {})       # closed, bought again
    assert ep.carried_row([], "AAA.US", "k", TODAY) == ("", {})
    same_day = _led(("2026-11-11", "AAA.US", "AAA.US|2026-10-01|100.0000", 99.0))
    assert ep.carried_row(same_day, "AAA.US", "AAA.US|2026-11-10|96.0000", TODAY) == ("", {})  # today is not before


def test_a4_the_lots_held_now_decide_continuity():
    led = _led(("2026-11-05", "AAA.US", "AAA.US|2026-09-01|90.0000", 85.0),
               ("2026-11-09", "AAA.US", "AAA.US|2026-10-01|100.0000", 95.0),
               ("2026-11-10", "AAA.US", "AAA.US|2026-10-01|100.0000", 99.0))
    new_key = "AAA.US|2026-11-10|96.0000"
    held = [dt.date(2026, 10, 1), dt.date(2026, 11, 10)]
    key, prev = ep.carried_row(led, "AAA.US", new_key, TODAY, None, held)
    assert key == "AAA.US|2026-10-01|100.0000" and prev["Stop"] == 99.0
    # the flat book (Codex P2): the ledger's last day still shows the old key - no run wrote a row since - but its
    # lots are gone: the new position starts afresh
    assert ep.carried_row(led, "AAA.US", new_key, TODAY, None, [dt.date(2026, 11, 10)]) == ("", {})
    assert ep.carried_row(led, "AAA.US", new_key, TODAY, None, []) == ("", {})
    # the latest record of a lot still held, even when it is not on the ledger's last day
    gap = _led(("2026-11-05", "AAA.US", "AAA.US|2026-10-01|100.0000", 97.0),
               ("2026-11-10", "BBB.US", "BBB.US|2026-10-01|50.0000", 45.0))
    assert ep.carried_row(gap, "AAA.US", new_key, TODAY, None, held)[1]["Stop"] == 97.0
    assert ep.carried_row(led, "AAA.US", new_key, TODAY, None, [dt.date(2026, 9, 1)])[0] == "AAA.US|2026-09-01|90.0000"
    every = held + [dt.date(2026, 9, 1)]
    assert ep.carried_row(led, "AAA.US", new_key, TODAY, None, every)[0] == "AAA.US|2026-10-01|100.0000"  # the latest
    both = led + _led(("2026-11-10", "AAA.US", new_key, 101.0))
    assert ep.carried_row(both, "AAA.US", new_key, TODAY, None, every) == ("", {})          # its own record exists
    today_row = _led(("2026-11-11", "AAA.US", "AAA.US|2026-10-01|100.0000", 98.0))
    assert ep.carried_row(today_row, "AAA.US", new_key, TODAY, None, held)[1]["Stop"] == 98.0   # an earlier run today
    assert ep.carried_row(today_row, "AAA.US", new_key, TODAY) == ("", {})                  # without lots: days before
    assert ep._key_day("AAA.US|2026-10-01|100.0000") == dt.date(2026, 10, 1) and ep._key_day("junk") is None
    assert ep.read_lots(LOTS)["DDI.US"]["dates"] == [days(30)[29]]


def _fbars(factors):
    return [(d, 100.0, 101.0, 99.0, 100.0, f) for d, f in zip(days(len(factors)), factors)]


def test_a4_the_carried_stops_are_rebased_to_the_new_lots_dividend_basis():
    bars = _fbars([0.8] * 20 + [1.0] * 10)
    old_day, new_day = bars[5][0], bars[25][0]
    assert ep.factor_at(bars, old_day) == 0.8 and ep.factor_at(bars, new_day) == 1.0
    assert ep.factor_at(bars, dt.date(2020, 1, 1)) == 1.0 and ep.factor_at(bars, None) == 1.0
    prev = {"Stop": 95.0, "StopNorm": 118.75, "WasNorm": 112.5, "StopNNNorm": 100.0, "TP1 Reached": "yes"}
    got = ep.rebase_carried(prev, bars, old_day, new_day)
    assert got["StopNorm"] == pytest.approx(95.0) and got["WasNorm"] == pytest.approx(90.0)
    assert got["StopNNNorm"] == pytest.approx(80.0) and got["TP1 Reached"] == "yes" and prev["StopNorm"] == 118.75
    assert ep.rebase_carried(prev, bars, old_day, old_day)["StopNorm"] == pytest.approx(118.75)   # same basis
    assert ep.rebase_carried({"Stop": 95.0}, bars, old_day, new_day) == {"Stop": 95.0}


def _div_opener(split_at):
    """The DDI series with every bar before index `split_at` adjusted by 0.9 (a dividend went ex there)."""
    def op(req, timeout):
        sym = req.full_url.split("/chart/")[1].split("?")[0]
        if sym != "DDI":
            return opener(req, timeout)
        bars = mk(SERIES["DDI"], 0.015)
        ts = [int(dt.datetime(b[0].year, b[0].month, b[0].day, 14, 30, tzinfo=UTC).timestamp()) for b in bars]
        c = [b[4] for b in bars]
        adj = [x * (0.9 if i < split_at else 1.0) for i, x in enumerate(c)]
        return Resp(json.dumps(chart(ts, [b[1] for b in bars], [b[2] for b in bars], [b[3] for b in bars], c,
                                     adj=adj, off=0)).encode())
    return op


def test_a5_the_record_is_carried_on_the_new_lots_basis(monkeypatch):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    b = _book()
    assert ep.run(False, False, book=b, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    first, _ = _ddi(b)
    monkeypatch.setitem(SERIES, "DDI", SERIES["DDI"] + [104.0])
    grown = deepcopy(LOTS) + [["DDI.US", "DoubleDown", "USD", "Active", days(33)[32].isoformat(), "92", "10"]]
    later = NOW + dt.timedelta(days=1)
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "on")
    c = _book(lots=grown, ledger=b.tabs["_Exit_Plan"].values)
    assert ep.run(False, False, book=c, now=later, opener=_div_opener(32), mailer=lambda *a: None) == 0
    row, _ = _ddi(c)
    assert row[10] == pytest.approx(first[10] * 0.9, abs=0.01) and row[13] != "SELL"
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "observe")
    o = _book(lots=grown, ledger=b.tabs["_Exit_Plan"].values)
    assert ep.run(False, False, book=o, now=later, opener=_div_opener(32), mailer=lambda *a: None) == 0
    assert "carries the stop %s (key" % ep.fmt(first[10] * 0.9) in _ddi(o)[1]


def test_a5_the_note_states_the_old_stop_on_todays_bars(monkeypatch):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    b = _book()
    assert ep.run(False, False, book=b, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    first, _ = _ddi(b)
    monkeypatch.setitem(SERIES, "DDI", SERIES["DDI"] + [104.0])
    grown = deepcopy(LOTS) + [["DDI.US", "DoubleDown", "USD", "Active", days(33)[32].isoformat(), "92", "10"]]
    monkeypatch.setenv("TFB_EXIT_LOT_CARRY", "observe")
    o = _book(lots=grown, ledger=b.tabs["_Exit_Plan"].values)                  # every bar adjusted 0.9 since
    assert ep.run(False, False, book=o, now=NOW + dt.timedelta(days=1), opener=_div_opener(33),
                  mailer=lambda *a: None) == 0
    assert "carries the stop %s (key" % ep.fmt(first[10] * 0.9) in _ddi(o)[1]


def test_a5_no_note_when_the_record_is_lower(monkeypatch):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setitem(SERIES, "DDI", [100.0] * 32)
    b = _book()
    assert ep.run(False, False, book=b, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    first, _ = _ddi(b)
    monkeypatch.setitem(SERIES, "DDI", [100.0] * 32 + [125.0])
    dear = deepcopy(LOTS) + [["DDI.US", "DoubleDown", "USD", "Active", days(33)[32].isoformat(), "120", "240"]]
    o = _book(lots=dear, ledger=b.tabs["_Exit_Plan"].values)
    assert ep.run(False, False, book=o, now=NOW + dt.timedelta(days=1), opener=opener, mailer=lambda *a: None) == 0
    row, page = _ddi(o)
    assert row[10] > first[10] and "earlier lot record" not in page


def test_a5_a_position_closed_and_bought_again_starts_afresh(monkeypatch):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    b = _book()
    assert ep.run(False, False, book=b, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    first, _ = _ddi(b)
    monkeypatch.setitem(SERIES, "DDI", SERIES["DDI"] + [104.0])
    again = deepcopy(LOTS)
    again[1][3] = "Closed"                                      # the old lot was sold; the ledger kept its last row
    again.append(["DDI.US", "DoubleDown", "USD", "Active", days(33)[32].isoformat(), "92", "10"])
    later = NOW + dt.timedelta(days=1)
    for mode in ("on", "observe"):
        monkeypatch.setenv("TFB_EXIT_LOT_CARRY", mode)
        c = _book(lots=again, ledger=b.tabs["_Exit_Plan"].values)
        assert ep.run(False, False, book=c, now=later, opener=opener, mailer=lambda *a: None) == 0
        row, page = _ddi(c)
        assert row[10] < first[10] and "earlier lot record" not in page


def test_a5_the_run_observes_and_carries_the_record(monkeypatch):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    b = _book()
    assert ep.run(False, False, book=b, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    first, _ = _ddi(b)
    assert first[13] == "TAKE PROFIT" and first[10] >= 100.0                       # +1R: the stop is at break-even
    monkeypatch.setitem(SERIES, "DDI", SERIES["DDI"] + [104.0])                    # the next close
    grown = deepcopy(LOTS) + [["DDI.US", "DoubleDown", "USD", "Active", days(33)[32].isoformat(), "92", "10"]]
    later = NOW + dt.timedelta(days=1)
    for mode in ("observe", "on", "off"):
        monkeypatch.setenv("TFB_EXIT_LOT_CARRY", mode)
        c = _book(lots=grown, ledger=b.tabs["_Exit_Plan"].values)
        assert ep.run(False, False, book=c, now=later, opener=opener, mailer=lambda *a: None) == 0
        row, page = _ddi(c)
        assert row[3] != first[3]                                                   # the key changed
        if mode == "observe":
            assert row[10] < first[10]
            assert ("[observe] the position's earlier lot record carries the stop %s (key %s): this lot's key starts "
                    "at %s - carrying it would keep %s" % (ep.fmt(first[10]), first[3], ep.fmt(row[10]),
                                                           ep.fmt(first[10]))) in page
        elif mode == "on":
            assert row[10] >= first[10] and row[12] == "yes"                        # never down; TP1 stays reached
            assert "the position's earlier lot record (key %s) is carried" % first[3] in page
        else:
            assert row[10] < first[10] and "earlier lot record" not in page


def test_a5_the_mode():
    for word, want in (("", "observe"), ("observe", "observe"), ("junk", "observe"), ("on", "on"), ("TRUE", "on"),
                       ("off", "off"), ("0", "off")):
        import os
        os.environ["TFB_EXIT_LOT_CARRY"] = word
        try:
            assert ep.lot_carry_mode() == want, word
        finally:
            del os.environ["TFB_EXIT_LOT_CARRY"]


# ----------------------------------------------------------------------------- A6 the first ATR of an old lot
def test_a6_a_lot_older_than_the_history_says_where_its_first_atr_comes_from():
    bars = mk([100.0] * 40, 0.015)
    res = lv(bars, entry_date=dt.date(2026, 8, 1))
    assert res["atr_note"] == ("the first stop uses the ATR of the bars to %s, after the buy date of 2026-08-01: an "
                               "estimate made when the history became available" % bars[14][0].isoformat())
    assert "atr_note" not in lv(bars)                                                # bought inside the history


def test_a6_the_run_shows_it(monkeypatch):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    old = deepcopy(LOTS)
    old[1][4] = "2026-08-01"
    b = _book(lots=old)
    assert ep.run(False, False, book=b, now=NOW, opener=opener, mailer=lambda *a: None) == 0
    assert "after the buy date of 2026-08-01: an estimate made when the history became available" in _ddi(b)[1]


# ----------------------------------------------------------------------------- A7 knobs, workflow, pin
def test_a7_knobs_workflow_pin_version(monkeypatch):
    assert ep.__version__ in ("1.10.0", "1.11.0", "1.12.0", "1.13.0", "1.13.1", "1.13.2", "1.14.0", "1.14.1", "1.14.2", "1.15.0", "1.16.0", "1.17.0") and "1.10.0 (4 Dec 2026)" in (ep.__doc__ or "")
    k = ep.knobs()
    assert k["news_asof"] is True and k["lot_carry"] == "observe"
    monkeypatch.setenv("TFB_EXIT_NEWS_ASOF", "off")
    assert ep.knobs()["news_asof"] is False
    assert "First Seen (Riyadh)" in ep.NEWS_COLS and ep.NEWS_CLOCK_TOL == dt.timedelta(minutes=5)
    wf = yaml.safe_load((ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8"))
    step = [s for s in wf["jobs"]["exit_plan"]["steps"] if "exit_plan.py" in str(s.get("run", ""))][0]
    assert step["env"]["TFB_EXIT_NEWS_ASOF"] == "${{ vars.TFB_EXIT_NEWS_ASOF || 'on' }}"
    assert step["env"]["TFB_EXIT_LOT_CARRY"] == "${{ vars.TFB_EXIT_LOT_CARRY || 'on' }}"
    assert '("exit_plan", "%s", "exit plan")' % ep.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_exit_plan_v1100_news_asof.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
