"""exit_plan 1.12.0 [STATE]: the exits follow the US market's state.

Study of 6 Dec 2026 (45,209 trial entries on 523 US shares, two years): a wider trail and no half sale while the
market is calm or rising out of a shock kept more of each trade, and a first stop sold on a day the whole market is
in a shock and still falling was the costliest sale.

T1  the modes, the start date and the knobs; off is 1.11.0 value for value
T2  the trail: 4 x ATR while the market is calm or rising out of a shock, the usual one otherwise; never down
T3  the half sale: no TAKE PROFIT in a calm or rising market; it comes on a close above the target in a weak one
T4  the first stop of a lot bought from the start date in a calm or rising market: 4 x ATR between 10 and 15 %
T5  a first stop reached on a falling shock day reads HOLD above the floor; an armed stop, the floor, a rising or
    weak market still SELL
T6  observe: every level and action as without the rule, with a note where it would act
T7  pick_levels: the wide first stop for a US pick only
T8  the run: one read of the states, the page's rule line, the ledger's action; an unread state changes nothing
T9  the workflow and the pins
"""
from __future__ import annotations

import datetime as dt

import pytest
import yaml

from scripts import exit_plan as ep
from tests import test_exit_plan as base

NOW, TODAY, days, mk, Sheet, Book, ROOT = base.NOW, base.TODAY, base.days, base.mk, base.Sheet, base.Book, base.ROOT

CALM = {"state": "calm", "rising": True, "deep": False, "label": "calm"}
WEAK = {"state": "weak", "rising": False, "deep": False, "label": "weak"}
FALLING = {"state": "shock", "rising": False, "deep": False, "label": "drawdown"}
RISING = {"state": "shock", "rising": True, "deep": False, "label": "stress"}


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith("TFB_EXIT_") or name == "TFB_CORPORATE_OFFERS_FILE":
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")           # 1.16.0: this suite's bars end weeks before its clock; the rule has its own suite
    monkeypatch.setenv("TFB_EXIT_LOG_DETAIL", "on")
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)


def K(mode="enforce", **over):
    k = ep.knobs()
    k["state_mode"] = mode
    k.update(over)
    return k


def lv(bars, k, now=None, entry_state=None, entry_date=None, prev=None, sym="AAA.US", entry=100.0):
    info = {}
    if now is not None:
        info["state_now"] = now
    if entry_state is not None:
        info["state_entry"] = entry_state
    return ep.exit_levels(sym, entry, entry_date or bars[29][0], bars, info, prev or {}, k, TODAY)


RUN_UP = [100.0] * 30 + [104.0, 108.0, 112.0, 116.0, 120.0, 124.0, 128.0, 130.0, 129.0, 128.0]
AT_TARGET = [100.0] * 30 + [102.0, 104.0, 106.0, 108.5]              # the first close above entry + 8 %
SLIDE = [100.0] * 30 + [98.0, 96.0, 94.0, 91.5]                      # under the first stop (92), over the floor (85)


# ----------------------------------------------------------------------------- T1
def test_t1_modes_dates_and_knobs(monkeypatch):
    k = ep.knobs()
    assert (k["state_mode"], k["wide_atr_init"], k["wide_min_pct"], k["wide_max_pct"], k["wide_trail"],
            k["state_floor_pct"], k["state_from"]) == ("off", 4.0, 10.0, 15.0, 4.0, 15.0, dt.date(2026, 12, 7))
    for word, want in (("enforce", "enforce"), (" Observe ", "observe"), ("on", "off"), ("", "off")):
        monkeypatch.setenv("TFB_EXIT_STATE", word)
        assert ep.state_mode() == want, word
    monkeypatch.setenv("TFB_EXIT_STATE_FROM", "2027-01-04")
    assert ep.state_from() == dt.date(2027, 1, 4)
    monkeypatch.setenv("TFB_EXIT_STATE_FROM", "next week")
    assert ep.state_from() == dt.date(2026, 12, 7)
    monkeypatch.setenv("TFB_EXIT_WIDE_MIN_PCT", "20")
    monkeypatch.setenv("TFB_EXIT_WIDE_MAX_PCT", "12")
    k = ep.knobs()
    assert (k["wide_min_pct"], k["wide_max_pct"]) == (12.0, 12.0)                   # the band never inverts
    assert ep._state_wide(CALM) and ep._state_wide(RISING) and not ep._state_wide(FALLING)
    assert not ep._state_wide(WEAK) and not ep._state_wide({}) and not ep._state_wide(None)
    # off: the states on the info change nothing, whatever they say
    for path in (RUN_UP, AT_TARGET, SLIDE):
        bars = mk(path)
        plain = ep.exit_levels("AAA.US", 100.0, bars[29][0], bars, {}, {}, ep.knobs(), TODAY)
        for now in (CALM, FALLING):
            assert lv(bars, K("off"), now, CALM) == plain


# ----------------------------------------------------------------------------- T2
def test_t2_the_trail_follows_the_market():
    bars = mk(RUN_UP)
    a_now = ep.atr(bars, len(bars) - 1)
    usual = lv(bars, K(), WEAK)
    assert usual["trail_k"] == 3.0 and usual["stop"] == pytest.approx(130.0 - 3.0 * a_now)
    for state in (CALM, RISING):
        wide = lv(bars, K(), state)
        assert wide["trail_k"] == 4.0 and wide["stop"] == pytest.approx(130.0 - 4.0 * a_now)
        assert wide["stop"] < usual["stop"]
        assert any(w.startswith("state rule: the US market is") and w.endswith("the trail is 4xATR")
                   for w in wide["why"])
    assert lv(bars, K(), FALLING)["stop"] == usual["stop"]
    assert lv(bars, K())["stop"] == usual["stop"]                                    # a state that was not read
    assert lv(bars, K(wide_trail=5.0), CALM)["stop"] == pytest.approx(130.0 - 5.0 * a_now)
    # the stop never moves down: the usual trail's stop of the last run stays when the market turns calm
    kept = lv(bars, K(), CALM, prev={"Stop": usual["stop"], "TP1 Reached": "no"})
    assert kept["stop"] == pytest.approx(usual["stop"])
    # a tightening reason still tightens, in any market
    bad = ep.exit_levels("AAA.US", 100.0, bars[29][0], bars, {"state_now": CALM, "news_neg": 1}, {}, K(), TODAY)
    assert bad["trail_k"] == 2.0
    assert lv(bars, K(), CALM, sym="1120.SR")["trail_k"] == 4.0                       # the caller gives a state to US names only


# ----------------------------------------------------------------------------- T3
def test_t3_no_half_sale_while_the_market_is_calm_or_rising():
    bars = mk(AT_TARGET)
    for state in (WEAK, FALLING, None):
        r = lv(bars, K(), state)
        assert r["action"] == "TAKE PROFIT", state
    for state in (CALM, RISING):
        r = lv(bars, K(), state)
        assert r["action"] == "RAISE STOP" and ep.tp1_flag(r) == "no"                # the stop still rises to the entry
        assert r["stop"] >= 100.0 * 1.003 - 1e-9
        assert any(w.startswith("state rule: first target 108.00 reached (+1R) while the US market is")
                   and w.endswith("no half is sold; the half sale waits for a weak or falling market")
                   for w in r["why"])
    # the half sale comes later, on a close above the target in a weak market (TP1 Reached stayed "no")
    later = mk(AT_TARGET + [109.0])
    r = lv(later, K(), WEAK, prev={"Stop": 100.3, "TP1 Reached": "no"})
    assert r["action"] == "TAKE PROFIT"
    # and never twice
    again = lv(later, K(), WEAK, prev={"Stop": 100.3, "TP1 Reached": "yes"})
    assert again["action"] != "TAKE PROFIT"


# ----------------------------------------------------------------------------- T4
def test_t4_the_first_stop_of_a_lot_bought_in_a_calm_or_rising_market():
    bars = mk([100.0] * 80)                                                          # ATR 2 % of the price
    buy = next(b[0] for b in bars if b[0] >= dt.date(2026, 12, 7))
    usual = lv(bars, K(), CALM, WEAK, entry_date=buy)
    assert (usual["dist_pct"], usual["init_stop"]) == (8.0, 92.0)                    # bought in a weak market
    for state in (CALM, RISING):
        wide = lv(bars, K(), CALM, state, entry_date=buy)
        assert (wide["dist_pct"], wide["init_stop"], wide["stop"]) == (10.0, 90.0, 90.0)
        assert any(w.startswith("state rule: bought in a market that was") and
                   w.endswith("the first stop is 4xATR, kept between 10% and 15% of the entry") for w in wide["why"])
    assert lv(bars, K(), CALM, FALLING, entry_date=buy)["init_stop"] == 92.0
    assert lv(bars, K(), CALM, None, entry_date=buy)["init_stop"] == 92.0            # the state at the buy not read
    early = lv(bars, K(), CALM, CALM)                                                # bought before the start date
    assert early["init_stop"] == 92.0 and not any("bought in a market" in w for w in early["why"])
    assert lv(bars, K(state_from=bars[29][0]), CALM, CALM)["init_stop"] == 90.0      # the date is a setting
    hot = mk([100.0] * 80, spread=0.025)                                             # ATR 5 %: 4 x ATR = 20 %, capped
    assert lv(hot, K(), CALM, CALM, entry_date=buy)["dist_pct"] == 15.0
    assert lv(hot, K(), CALM, WEAK, entry_date=buy)["dist_pct"] == 12.0
    # the first target moves with the first stop
    assert lv(bars, K(), CALM, CALM, entry_date=buy)["target"] == pytest.approx(110.0)


# ----------------------------------------------------------------------------- T5
def test_t5_a_first_stop_on_a_falling_shock_day_is_not_sold_above_the_floor():
    bars = mk(SLIDE)
    assert lv(bars, K("off"))["action"] == "SELL"
    r = lv(bars, K(), FALLING)
    assert r["action"] == "HOLD" and r["state_pause"] is True and r["stop"] == 92.0  # the stop of record stays
    assert r["why"][0] == ("last close 91.50 is at or below the first stop 92.00 on a day the US market is in a shock "
                           "and still falling: the state rule does not sell it while the close stays above 85.00 (15% "
                           "under the entry); the stop of record is unchanged, and a stop order working at the broker "
                           "still fills")
    for state in (RISING, WEAK, CALM, None):
        assert lv(bars, K(), state)["action"] == "SELL", state
    deep = mk([100.0] * 30 + [95.0, 90.0, 85.0])                                     # at the floor: a SELL
    assert lv(deep, K(), FALLING)["action"] == "SELL"
    assert lv(mk([100.0] * 30 + [95.0, 90.0, 85.1]), K(), FALLING)["action"] == "HOLD"
    assert lv(bars, K(state_floor_pct=8.0), FALLING)["action"] == "SELL"            # the floor is a setting
    # an armed stop (the lot reached +1R) is never paused
    armed = mk(RUN_UP + [118.0])
    a = lv(armed, K(), FALLING, prev={"Stop": 120.0, "TP1 Reached": "yes"})
    assert a["r_high"] >= 1 and a["action"] == "SELL" and "state_pause" not in a


# ----------------------------------------------------------------------------- T6
def test_t6_observe_changes_no_level_or_action():
    keys = ("action", "stop", "init_stop", "dist_pct", "target", "trail_k", "r", "stop_no_news")
    buy_bars = mk([100.0] * 80)
    buy = next(b[0] for b in buy_bars if b[0] >= dt.date(2026, 12, 7))
    cases = ((mk(RUN_UP), CALM, None, None), (mk(AT_TARGET), CALM, None, None), (mk(SLIDE), FALLING, None, None),
             (buy_bars, CALM, CALM, buy))
    for bars, now, entry_state, entry_date in cases:
        plain = ep.exit_levels("AAA.US", 100.0, entry_date or bars[29][0], bars, {}, {}, ep.knobs(), TODAY)
        obs = lv(bars, K("observe"), now, entry_state, entry_date=entry_date)
        for key in keys:
            assert obs[key] == plain[key], key
        assert "state_pause" not in obs
    target = lv(mk(AT_TARGET), K("observe"), CALM)
    assert "[observe] state rule: the US market is calm - no half would be sold at the first target" in target["why"]
    slide = lv(mk(SLIDE), K("observe"), FALLING)
    assert ("[observe] state rule: the US market is in a shock and still falling - a first stop would not be sold "
            "while the close stays above 85.00") in slide["why"]
    first = lv(buy_bars, K("observe"), CALM, CALM, entry_date=buy)
    assert ("[observe] state rule: bought in a market that was calm - the first stop would be 4xATR, kept between "
            "10% and 15% of the entry") in first["why"]


# ----------------------------------------------------------------------------- T7
def test_t7_pick_levels():
    bars = mk([100.0] * 40)
    k = K()
    usual = ep.pick_levels("AAA.US", 100.0, bars, k)
    assert (usual["dist_pct"], usual["stop"], usual["target"]) == (8.0, 92.0, 108.0)
    assert ep.pick_levels("AAA.US", 100.0, bars, k, False) == usual
    wide = ep.pick_levels("AAA.US", 100.0, bars, k, True)
    assert (wide["dist_pct"], wide["stop"], wide["target"]) == (10.0, 90.0, 110.0)
    assert ep.pick_levels("1120.SR", 100.0, bars, k, True) == ep.pick_levels("1120.SR", 100.0, bars, k)


# ----------------------------------------------------------------------------- T8
def _book():
    lots = [["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"],
            ["KD1.US", "Bank One", "USD", "Active", days(30)[29].isoformat(), "100", "10"]]
    port = [["Symbol", "Name", "Asset Class", "Current Price", "Forecast Price (1M)", "Forecast Reliability Score"],
            ["KD1.US", "Bank One", "Equity", 91, "", ""]]
    return Book({"_Portfolio_CostBasis": Sheet(lots), "My_Portfolio": Sheet(port), "_Daily_Plan": Sheet(base.PLAN)})


def _states(row):
    return {"ok": True, "by_day": {d: dict(row) for d in days(45)}, "last": days(45)[-1]}


def _action(b):
    return [r for r in ep.parse_ledger(b.tabs["_Exit_Plan"].values) if r["Symbol"] == "KD1.US"][-1]["Action"]


def _page(b):
    return "\n".join(" | ".join(str(c) for c in r) for r in b.tabs["Exit_Plan"].values)


def test_t8_the_run_reads_the_states_once(monkeypatch, capsys):
    fall9 = [100.0] * 30 + [100.0 * (1 - 0.09 * (i + 1) / 15) for i in range(15)]    # to 91: under the first stop
    monkeypatch.setitem(base.SERIES, "KD1", fall9)
    mkt = {"us": {"label": "drawdown", "day": dt.date(2026, 11, 10), "text": "the US market in a drawdown"}}
    closes = {"us": [(d, 100.0) for d in days(45)]}
    args = dict(now=NOW, opener=base.opener, market=mkt, market_closes=closes)
    b0 = _book()
    assert ep.run(False, False, book=b0, **args) == 0                               # off: the 1.11.0 page
    assert _action(b0) == "SELL" and "Market state" not in _page(b0)
    assert "US market state" not in capsys.readouterr().out
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    b1 = _book()
    assert ep.run(False, False, book=b1, states=_states(FALLING), **args) == 0
    out = capsys.readouterr().out
    assert out.count("US market state: in a shock and still falling on %s - state rule enforce"
                     % days(45)[-1].isoformat()) == 1
    assert _action(b1) == "HOLD"
    page = _page(b1)
    assert "Market state (enforce): for a US share, while the US market is calm or rising out of a shock" in page
    assert "the state rule does not sell it while the close stays above 85.00" in page
    b2 = _book()
    assert ep.run(False, False, book=b2, states=_states(WEAK), **args) == 0
    assert _action(b2) == "SELL"
    # a state that cannot be read changes nothing and says so; the live read is one call
    calls = []

    def reader(now, opener):
        calls.append(now)
        return {"ok": False, "why": "URLError"}

    monkeypatch.setattr(ep, "read_states", reader)
    b3 = _book()
    assert ep.run(False, False, book=b3, **args) == 0 and len(calls) == 1
    assert _action(b3) == "SELL"
    assert "US market states not read (URLError): the state rule changes nothing this run" in capsys.readouterr().out
    monkeypatch.setenv("TFB_EXIT_STATE", "observe")
    b4 = _book()
    assert ep.run(False, False, book=b4, states=_states(FALLING), **args) == 0
    assert _action(b4) == "SELL" and "It is a note and changes no level or action." in _page(b4)
    assert "[observe] state rule: the US market is in a shock and still falling" in _page(b4)


# ----------------------------------------------------------------------------- T8b (Codex P2 on #1199)
def test_t8b_the_entry_state_is_the_last_session_before_the_buy(monkeypatch, capsys):
    d = days(45)
    by = {x: dict(CALM) for x in d}
    buy = d[29]
    by[buy] = dict(WEAK)                                         # the buy day's own close: not known at the purchase
    assert ep.state_before(by, buy) == CALM and ep.state_before(by, d[30]) == WEAK
    assert ep.state_before(by, d[0]) == {} and ep.state_before(by, None) == {} and ep.state_before({}, buy) == {}
    assert ep.state_before({d[5]: dict(FALLING)}, d[40]) == FALLING   # the newest earlier session, however old
    # a whole run: a lot bought after a calm close keeps the wide first stop when its own day closes weak
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_STATE_FROM", buy.isoformat())
    monkeypatch.setitem(base.SERIES, "KD1", [100.0] * 45)
    mkt = {"us": {"label": "calm", "day": dt.date(2026, 11, 10), "text": "the US market is calm"}}
    args = dict(now=NOW, opener=base.opener, market=mkt, market_closes={"us": [(x, 100.0) for x in d]})
    b = _book()
    assert ep.run(False, False, book=b, states={"ok": True, "by_day": by, "last": d[-1]}, **args) == 0
    assert "state rule: bought in a market that was calm - the first stop is 4xATR" in _page(b)
    by2 = {x: dict(WEAK) for x in d}
    by2[buy] = dict(CALM)                                         # calm only on the buy day's own close: not read
    b2 = _book()
    assert ep.run(False, False, book=b2, states={"ok": True, "by_day": by2, "last": d[-1]}, **args) == 0
    assert "bought in a market that was" not in _page(b2)


# ----------------------------------------------------------------------------- T9
def test_t9_workflow_and_pins():
    wf = yaml.safe_load((ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_EXIT_STATE"] == "${{ vars.TFB_EXIT_STATE || 'enforce' }}"
    assert env["TFB_EXIT_STATE_FROM"] == "${{ vars.TFB_EXIT_STATE_FROM || '2026-12-07' }}"
    assert env["TFB_EXIT_WIDE_ATR_INIT"] == "${{ vars.TFB_EXIT_WIDE_ATR_INIT || '4' }}"
    assert env["TFB_EXIT_WIDE_MIN_PCT"] == "${{ vars.TFB_EXIT_WIDE_MIN_PCT || '10' }}"
    assert env["TFB_EXIT_WIDE_MAX_PCT"] == "${{ vars.TFB_EXIT_WIDE_MAX_PCT || '15' }}"
    assert env["TFB_EXIT_WIDE_TRAIL_ATR"] == "${{ vars.TFB_EXIT_WIDE_TRAIL_ATR || '4' }}"
    assert env["TFB_EXIT_STATE_FLOOR_PCT"] == "${{ vars.TFB_EXIT_STATE_FLOOR_PCT || '15' }}"
    assert env["TFB_EXIT_LOT_CARRY"] == "${{ vars.TFB_EXIT_LOT_CARRY || 'on' }}"
    assert env["TFB_EXIT_MARKET_TURN"] == "${{ vars.TFB_EXIT_MARKET_TURN || 'observe' }}"   # the sell rule stays a note
    raw = (ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.12.0 (2026-12-06)" in raw
    assert ep.__version__ in ("1.12.0", "1.13.0", "1.13.1", "1.13.2", "1.14.0", "1.14.1", "1.14.2", "1.15.0", "1.16.0", "1.17.0") and "1.12.0 (6 Dec 2026): THE EXITS FOLLOW" in (ep.__doc__ or "")
    assert '("exit_plan", "%s", "exit plan")' % ep.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
    assert "tests/test_exit_plan_v1120_state.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
