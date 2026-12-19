"""portfolio_evidence 1.0.3: one place and one slot per verified issuer (plan item 2). Offline; synthetic codes."""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence as tp  # noqa: E402

pe = tp.pe
UTC = dt.timezone.utc


def _names(rows):
    """rows: (code, upside, issuer, basis)."""
    return {c: {"eligible": True, "upside": up, "issuer": iss, "issuer_basis": basis} for c, up, iss, basis in rows}


def test_two_codes_of_one_verified_issuer_take_one_c2_place():
    names = _names([("ZQA.US", 40.0, "S1", "security_id"), ("ZQB.US", 30.0, "S1", "security_id"),
                    ("ZQC.US", 20.0, "S2", "security_id")])
    pe.rank_c2(names)
    assert [names[c]["c2_rank"] for c in ("ZQA.US", "ZQB.US", "ZQC.US")] == [1, None, 2]
    assert [names[c]["c2_keep"] for c in ("ZQA.US", "ZQB.US", "ZQC.US")] == [True, False, False]   # n = 2, keep 1


def test_without_verified_issuers_every_code_is_its_own_identity():
    names = _names([("ZQA.US", 40.0, "S1", "code-level"), ("ZQB.US", 30.0, "S1", "code-level"),
                    ("ZQC.US", 20.0, None, None)])
    pe.rank_c2(names)
    assert [names[c]["c2_rank"] for c in ("ZQA.US", "ZQB.US", "ZQC.US")] == [1, 2, 3]
    assert [names[c]["c2_keep"] for c in ("ZQA.US", "ZQB.US", "ZQC.US")] == [True, True, False]


def test_the_issuers_better_code_keeps_the_place_whatever_the_code_order():
    names = _names([("ZQA.US", 10.0, "S1", "security_id"), ("ZQB.US", 30.0, "S1", "security_id")])
    pe.rank_c2(names)
    assert names["ZQB.US"]["c2_rank"] == 1 and names["ZQA.US"]["c2_rank"] is None


def test_two_codes_of_one_issuer_never_take_two_slots_in_one_formation():
    sectors = {"ZQA.US": "Tech", "ZQB.US": "Other", "ZQC.US": "Energy"}
    issuers = {"ZQA.US": "S1", "ZQB.US": "S1", "ZQC.US": "S2"}
    assert pe.choose(["ZQA.US", "ZQB.US", "ZQC.US"], set(), [], sectors, issuers) == ["ZQA.US", "ZQC.US"]
    assert pe.choose(["ZQA.US", "ZQB.US", "ZQC.US"], set(), [], sectors, {}) == ["ZQA.US", "ZQB.US"]   # code-level


def test_a_held_issuer_still_blocks_its_other_code():
    sectors = {"ZQA.US": "Tech", "ZQB.US": "Other"}
    assert pe.choose(["ZQB.US"], {"S1"}, [], sectors, {"ZQA.US": "S1", "ZQB.US": "S1"}) == []


def _captured(calls):
    """The world's calls with each target's archive capture time: at the signal's own stamp (before the open)."""
    return [dict(c, after_known_at=c["after_at"], before_known_at=c["before_at"]) for c in calls]


def test_a_frozen_session_is_ranked_once_per_verified_issuer():
    days, calls = tp.world()
    calls = _captured(calls)
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    eps = [{"symbol": c, "security_id": "S1", "status": "verified", "valid_from": None, "valid_to": None}
           for c in ("ZQA.US", "ZQB.US")]
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, eps, {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)
    names = res["new_frozen"][pe.FREEZE_FROM]["names"]
    assert names["ZQA.US"]["issuer"] == names["ZQB.US"]["issuer"] == "S1"
    assert [names[c]["c2_rank"] for c in ("ZQA.US", "ZQB.US", "ZQC.US")] == [1, None, 2]
    assert [c for c in names if names[c]["c2_keep"]] == ["ZQA.US"]
    assert pe.candidates("c2", pe.FREEZE_FROM, sorted(res["new_frozen"]), res["new_frozen"], {}) == ["ZQA.US"]


# --------------------------------------------------------------------------- plan item 6: the forward calendar
def test_the_forward_record_needs_the_calendar_through_its_last_exit():
    assert pe.forward_calendar_need() == "2029-02-02"          # 104th formation Friday 2028-12-29, 4 held weeks, 1 exit
    cfg, _ = pe.load_config()
    cal = pe.Calendar.from_config(cfg)
    assert cal.last == "2028-12-31"                             # NYSE's published calendar on 19 Dec 2026
    pe.check_forward_calendar(cal, False)                       # held: nothing to check
    try:
        pe.check_forward_calendar(cal, True)
    except pe.Stop as exc:
        assert "through 2029-02-02" in str(exc) and "only to 2028-12-31" in str(exc)
    else:
        raise AssertionError("switched on with a calendar that ends too early")
    pe.check_forward_calendar(pe.Calendar([], [], "2026-01-01", "2029-02-02"), True)


def test_main_refuses_to_switch_the_forward_record_on_early(monkeypatch, tmp_path, capsys):
    cfg, sha_ = pe.load_config()
    on = dict(cfg, periods=dict(cfg["periods"], forward_enabled=True))
    monkeypatch.setattr(pe, "load_config", lambda: (on, sha_))
    days, calls = tp.world()
    arc = tp.Archive(days, calls)
    rc, _ = tp.run(monkeypatch, arc, tmp_path)
    assert rc == 1 and arc.sql == [] and "needs the exchange calendar through 2029-02-02" in capsys.readouterr().err


# --------------------------------------------------------------------------- plan item 7: no look-ahead at the open
def test_an_opening_execution_never_uses_that_days_close():
    days, calls = tp.world()
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    now = dt.datetime(2027, 1, 30, tzinfo=UTC)

    def entries(rows):
        res = pe.compute(calls, snaps, rows, {}, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL,
                         "pre_open_snapshot", now)
        sims = res["periods"]["history"]["sims"]
        return {(arm, t["symbol"], t["entry_date"]): (t["entry_price"], t["shares"], t["entry_fee"])
                for arm in pe.ARMS for t in sims[arm]["base"]["trades"]}

    base = entries(bars)
    days_entered = sorted({d for _a, _s, d in base})
    assert days_entered
    for d in days_entered[:3]:                    # each execution day alone: its closes moved threefold, adjusted too
        moved = [dict(r, close=float(r["close"]) * 3.0, adj_close=float(r["adj_close"]) * 3.0)
                 if str(r["date"])[:10] == d and r.get("close") else r for r in bars]
        assert pe.detect_events(moved, pe.SINCE) == pe.detect_events(bars, pe.SINCE)   # a price move, not an event
        after = entries(moved)
        same_day = {k: v for k, v in base.items() if k[2] == d}
        assert same_day and all(after.get(k) == v for k, v in same_day.items()), d


# --------------------------------------------------------------------------- plan item 3: targets held before the open
T0 = dt.datetime(2027, 1, 5, 15, 0, tzinfo=UTC)
CUT = dt.datetime(2027, 1, 6, 14, 30, tzinfo=UTC)


def _r(after_k="ok", before_k="ok", after=True, before=True):
    iso = lambda t: t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731
    k = {"ok": iso(T0 + dt.timedelta(minutes=5)), "late": iso(CUT), "later": iso(CUT + dt.timedelta(hours=1)), None: None}
    return {"after_at": iso(T0 + dt.timedelta(seconds=30)) if after else None, "after_upside": "40" if after else None,
            "after_known_at": k[after_k],
            "before_at": iso(T0 - dt.timedelta(days=1)) if before else None, "before_upside": "25" if before else None,
            "before_known_at": k[before_k]}


@pytest.mark.parametrize("rec,captured,want", [
    (_r(), True, 40.0),
    (_r(after_k="late"), True, 25.0),                       # captured exactly at the open: too late, the earlier target
    (_r(after_k="later"), True, 25.0),
    (_r(after_k=None), True, 25.0),                         # never shown captured
    (_r(after_k="later", before_k="later"), True, None),
    (_r(after=False, before_k=None), True, None),
    (_r(after_k="later", before_k="later"), False, 40.0),   # the history (first-appearance vintage): unchanged
])
def test_a_target_first_held_after_the_open_decides_nothing(rec, captured, want):
    assert pe.record_upside(rec, CUT, captured=captured) == want


def test_the_records_query_carries_each_targets_capture_time():
    sql = pe.sql_records("p", "d", pe.SINCE)
    assert "s.captured_at AS k" in sql and "AS after_known_at" in sql and "AS before_known_at" in sql
    assert "SELECT symbol, recorded_at, captured_at, target_upside_pp" in sql


def test_only_the_pre_open_vintage_checks_capture_times():
    days, calls = tp.world()
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    pre, _ = pe.assign(calls, days, tp.CAL, [pe._ts(x) for x in snaps], "pre_open_snapshot")
    first, _ = pe.assign(calls, days, tp.CAL, [pe._ts(x) for x in snaps], "first_appearance")
    some = sorted(pre)[5]
    assert all(v["upside"] is None for v in pre[some]["names"].values())          # no capture time: nothing decides
    assert all(v["upside"] is not None for v in first[sorted(first)[5]]["names"].values())
    held, _ = pe.assign(_captured(calls), days, tp.CAL, [pe._ts(x) for x in snaps], "pre_open_snapshot")
    assert all(v["upside"] is not None for v in held[some]["names"].values())


# --------------------------------------------------------------------------- plan item 4: effective-dated maps
def test_session_maps_use_the_sessions_own_record_over_the_fallback():
    mem = {"2027-01-08": {"names": {"ZQA.US": {"sector": "Tech", "issuer": "S1"}, "ZQB.US": {}}},
           "2027-01-15": {"names": {"ZQA.US": {"sector": "Energy", "issuer": "S9"}}}}
    sec, iss = pe.session_maps(mem, "2027-01-08", {"ZQA.US": "Energy", "ZQB.US": "Retail"}, {"ZQA.US": "S9"})
    assert (sec["ZQA.US"], iss["ZQA.US"], sec["ZQB.US"], iss.get("ZQB.US", "ZQB.US")) == ("Tech", "S1", "Retail", "ZQB.US")
    sec, iss = pe.session_maps(mem, "2027-01-15", {}, {})
    assert (sec["ZQA.US"], iss["ZQA.US"]) == ("Energy", "S9")
    sec, iss = pe.session_maps({"2026-10-02": {"names": {"ZQA.US": {"upside": 1.0}}}}, "2026-10-02", {"ZQA.US": "F"}, {})
    assert sec["ZQA.US"] == "F" and iss.get("ZQA.US", "ZQA.US") == "ZQA.US"          # the history: unchanged


def test_a_later_sessions_sector_never_reaches_an_earlier_entry():
    days, calls = tp.world()
    calls = _captured(calls)
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    now = dt.datetime(2027, 1, 30, tzinfo=UTC)
    secs = {"ZQA.US": "Tech", "ZQB.US": "Retail", "ZQC.US": "Energy"}
    res = pe.compute(calls, snaps, bars, secs, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL,
                     "pre_open_snapshot", now, forward_enabled=True)
    fz = pe.freeze_rows(res, "pe-x", "2027-01-30T00:00:00.000000Z", "pre_open_snapshot")
    back = pe.read_frozen(fz["sessions"], fz["members"])
    for s in back:
        if s >= "2027-01-19":
            back[s]["names"]["ZQA.US"]["sector"] = "Retail"         # later it shares ZQB's sector
    res2 = pe.compute(calls, snaps, bars, secs, {d: "calm" for d in days}, {}, [], back, fz["bars"], [], tp.CAL,
                      "pre_open_snapshot", now, forward_enabled=True)
    trades = [t for arm in pe.ARMS for t in res2["periods"]["forward"]["sims"][arm]["base"]["trades"]
              if t["symbol"] == "ZQA.US"]
    early = [t for t in trades if t["formation"] < "2027-01-19"]
    assert early and all(t["sector"] == "Tech" for t in early)
    first = min(t["formation"] for t in early)                  # chosen on the formation's own map: both names enter
    c2 = {t["symbol"] for t in res2["periods"]["forward"]["sims"]["c2"]["base"]["trades"] if t["formation"] == first}
    assert {"ZQA.US", "ZQB.US"} <= c2


# --------------------------------------------------------------------------- plan item 1: the queue at the cutoff
def test_the_matched_queue_at_the_cutoff_must_be_on_record(monkeypatch):
    import test_portfolio_evidence_review_8eea6f2d as rv
    original = rv._book

    def queue(value):
        def book(forms, c3, shock_week):
            b = original(forms, c3, shock_week)
            if value is not None:
                b["queued_at"] = {day: value for day, _ in forms}
            return b
        return book
    monkeypatch.setattr(rv, "_book", queue(0))
    ok = rv._decision(104)
    assert ok["matched_queued_at_end"] == 0 and all(ok["checks"].values())        # on record and empty: qualifies
    monkeypatch.setattr(rv, "_book", queue(None))
    unknown = rv._decision(104)
    assert unknown["matched_queued_at_end"] is None and not unknown["checks"]["matched_resolved"]
    assert unknown["mean_vs_matched"] is None and unknown["reading"] == "not met"
    monkeypatch.setattr(rv, "_book", queue(1))
    assert not rv._decision(104)["checks"]["matched_resolved"]
