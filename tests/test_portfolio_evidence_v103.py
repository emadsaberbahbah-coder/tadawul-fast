"""portfolio_evidence 1.0.3: one place and one slot per verified issuer (plan item 2). Offline; synthetic codes."""
from __future__ import annotations

import datetime as dt
import json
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
    assert sql.count("s.captured_at, 'UTC') AS k") == 2 and "a.c AS after_candidates" in sql and "b.c AS before_candidates" in sql
    assert "ORDER BY s.recorded_at, s.captured_at)) AS c" in sql and "ORDER BY s.recorded_at DESC, s.captured_at)) AS c" in sql
    assert " LIMIT " not in sql.split("after AS (")[1].split("SELECT r.record_id")[0]
    assert "SELECT symbol, recorded_at, captured_at, target_upside_pp" in sql and "QUALIFY ROW_NUMBER() OVER (PARTITION BY r.record_id" not in sql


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
                      "pre_open_snapshot", now, forward_enabled=True, frozen_owners=fz["owners"],
                      owner_receipts=fz["owner_receipts"])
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
            else:
                b.pop("queued_at", None)                      # the inherited evidence removed explicitly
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


# --------------------------------------------------------------------------- review of 1570df7b (own)
def _c(t, k, u):
    return {"t": t, "k": k, "u": u}


def test_candidates_come_from_the_query_json_or_one_flat_target():
    js = json.dumps([_c("2027-01-05T22:00:05Z", "2027-01-06T15:00:00Z", 90), _c("2027-01-05T22:00:10Z", "2027-01-06T02:00:00Z", 40)])
    assert [x["u"] for x in pe.target_candidates({"after_candidates": js}, "after")] == [90, 40]
    assert pe.target_candidates({"after_at": "2027-01-05T22:00:05Z", "after_upside": "7"}, "after")[0]["u"] == "7"
    assert pe.target_candidates({}, "before") == [] and pe.target_candidates({"before_candidates": "[]"}, "before") == []


def test_pre_open_takes_the_nearest_available_candidate_and_history_the_nearest():
    js = json.dumps([_c("2027-01-05T22:00:05Z", "2027-01-06T15:00:00Z", 90), _c("2027-01-05T22:00:10Z", "2027-01-06T02:00:00Z", 40)])
    r = {"after_candidates": js, "before_candidates": json.dumps([_c("2027-01-05T21:00:00Z", "2027-01-05T21:01:00Z", 5)])}
    assert pe.record_upside(r, CUT, captured=True) == 40
    assert pe.record_upside(r, CUT, captured=False) == 90
    late = {"after_candidates": json.dumps([_c("2027-01-05T22:00:05Z", "2027-01-06T15:00:00Z", 90)]),
            "before_candidates": json.dumps([_c("2027-01-05T21:00:00Z", "2027-01-06T16:00:00Z", 5),
                                             _c("2027-01-05T20:00:00Z", "2027-01-05T20:01:00Z", 3)])}
    assert pe.record_upside(late, CUT, captured=True) == 3            # the latest before-target that was available


def test_a_week_after_a_nonpositive_matched_wealth_has_no_matched_return():
    sim = {"at_formation": {"a": (100.0, 100.0), "b": (101.0, 0.0), "c": (102.0, 50.0), "d": (103.0, 51.0)}, "meta": {}}
    w = pe.weekly(sim, [("a", "x"), ("b", "y"), ("c", "z"), ("d", None)])
    assert [x["matched_ret"] is None for x in w] == [True, True, False]
    assert [x["matched_inconclusive"] for x in w] == [True, True, False]


def test_a_code_held_under_another_identity_is_never_chosen_again():
    sectors = {"ZQA.US": "Tech", "ZQB.US": "Retail"}
    assert pe.choose(["ZQA.US", "ZQB.US"], {"S1"}, [], sectors, {"ZQA.US": "S2"}, {"ZQA.US"}) == ["ZQB.US"]
    assert pe.choose(["ZQA.US", "ZQB.US"], {"S1"}, [], sectors, {"ZQA.US": "S2"}) == ["ZQA.US", "ZQB.US"]


def test_the_latest_capture_speaks_for_its_issuer():
    t0, t1 = dt.datetime(2027, 1, 5, 21, tzinfo=UTC), dt.datetime(2027, 1, 5, 22, tzinfo=UTC)
    names = {"ZQA.US": {"eligible": True, "upside": 40.0, "recorded_at": t0, "issuer": "S1", "issuer_basis": "security_id"},
             "ZQB.US": {"eligible": False, "upside": 10.0, "recorded_at": t1, "issuer": "S1", "issuer_basis": "security_id"},
             "ZQC.US": {"eligible": True, "upside": 20.0, "recorded_at": t0, "issuer": "ZQC.US", "issuer_basis": "code-level"}}
    pe.latest_per_issuer(names)
    assert names["ZQA.US"]["eligible"] is False and names["ZQA.US"]["alias_of"] == "ZQB.US"
    assert names["ZQB.US"]["eligible"] is False and names["ZQC.US"]["eligible"] is True and "alias_of" not in names["ZQC.US"]
    same = {c: dict(v, recorded_at=t0, eligible=True) for c, v in names.items() if c != "ZQC.US"}
    pe.latest_per_issuer(same)                                        # simultaneous: the higher upside keeps it
    assert same["ZQA.US"]["eligible"] is True and same["ZQB.US"]["alias_of"] == "ZQA.US"


def test_the_records_digest_binds_the_candidate_lists(monkeypatch, tmp_path):
    days, calls = tp.world()

    def digest(cands):
        rows = [dict(c, after_candidates=cands) for c in calls]
        archive = tp.Archive(days, rows)
        code, _ = tp.run(monkeypatch, archive, tmp_path, "--write")
        assert code == 0
        run, = dict(archive.loads)[pe.T_RUNS]
        return json.loads(run["inputs"])["records"]["digest"]
    one = json.dumps([_c("2027-01-05T22:00:05Z", "2027-01-06T02:00:00Z", 40)])
    two = json.dumps([_c("2027-01-05T22:00:05Z", "2027-01-06T03:00:00Z", 40)])
    assert digest(one) != digest(two)


def test_a_stress_matched_wealth_below_zero_between_formations_withholds(monkeypatch):
    import test_portfolio_evidence_review_8eea6f2d as rv
    original = pe.report_of

    def probe(res, bootstrap=True):
        stress = res["periods"]["forward"]["sims"]["c3"]["stress"]
        stress["daily"][20]["matched_wealth"] = -1.0             # a daily low only; every formation close stays positive
        return original(res, bootstrap=bootstrap)
    monkeypatch.setattr(pe, "report_of", probe)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda *a, **k: 0.001)
    reading = rv._decision(105)
    assert not reading["checks"]["stress_vs_matched"] and reading["stress_advantage_vs_matched"] is None


def test_the_equal_weight_arm_never_holds_one_code_twice_either():
    days, calls = tp.world()
    calls = _captured(calls)
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    eps = [{"symbol": "ZQA.US", "security_id": "S1", "status": "verified", "valid_from": None, "valid_to": "2027-01-14"},
           {"symbol": "ZQA.US", "security_id": "S2", "status": "verified", "valid_from": "2027-01-15", "valid_to": None}]
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, eps, {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)
    for arm in pe.ARMS:
        open_a = [t for t in res["periods"]["forward"]["sims"][arm]["base"]["trades"]
                  if t["symbol"] == "ZQA.US" and not t["exit_date"]]
        assert len(open_a) <= 1, arm


# --------------------------------------------------------------------------- review of 98d98010 (own)
def _reassigned_world(start):
    days, calls = tp.world()
    calls = _captured(calls)
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    last = (dt.date.fromisoformat(start) - dt.timedelta(days=1)).isoformat()
    eps = [{"symbol": "ZQA.US", "security_id": "S1", "status": "verified", "valid_from": None, "valid_to": last},
           {"symbol": "ZQA.US", "security_id": "S2", "status": "verified", "valid_from": start, "valid_to": None}]
    return pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, eps, {}, [], [], tp.CAL,
                      "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)


def test_a_holding_whose_code_changes_hands_is_withheld_at_its_last_mark():
    sim = _reassigned_world("2027-01-15")["periods"]["forward"]["sims"]["c3"]["base"]
    held = [t for t in sim["trades"] if t["symbol"] == "ZQA.US" and t["issuer"] == "S1"]
    assert len(held) == 1 and held[0]["status"] == "identity" and sim["flags"]["identity_withheld"] == 1
    assert held[0]["dividends"] == 0 and held[0]["exit_date"] is None


def test_a_fill_across_a_change_of_hands_is_refused_and_counted():
    sim = _reassigned_world("2027-01-11")["periods"]["forward"]["sims"]["c3"]["base"]
    assert not [t for t in sim["trades"] if t["symbol"] == "ZQA.US" and t["issuer"] == "S1"]
    assert sim["flags"]["identity_unfilled"] >= 1


def test_the_window_is_the_formation_calendar_and_gaps_withhold(monkeypatch):
    import test_portfolio_evidence_review_8eea6f2d as rv
    original = pe.report_of
    seen = []

    def probe(res, bootstrap=True):
        p = res["periods"]["forward"]
        seen.append(p["forms"][104][0])
        p["sims"]["c2"]["stress"]["at_formation"].pop(p["forms"][40][0])          # one C-2 stress mark missing
        return original(res, bootstrap=bootstrap)
    monkeypatch.setattr(pe, "report_of", probe)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda *a, **k: 0.001)
    reading = rv._decision(105)
    assert reading["terminal_cutoff"] == seen[0] and reading["checks"]["evidence_complete"] is False
    assert all(v for k, v in reading["checks"].items() if k != "evidence_complete")


def test_a_non_finite_matched_wealth_inside_the_window_withholds(monkeypatch):
    import test_portfolio_evidence_review_8eea6f2d as rv
    original = pe.report_of

    def probe(res, bootstrap=True):
        res["periods"]["forward"]["sims"]["c3"]["base"]["daily"][30]["matched_wealth"] = float("nan")
        return original(res, bootstrap=bootstrap)
    monkeypatch.setattr(pe, "report_of", probe)
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda *a, **k: 0.001)
    reading = rv._decision(105)
    assert reading["mean_vs_matched"] is None and not reading["checks"]["evidence_complete"]


def test_a_corporate_action_on_the_new_owners_code_never_touches_the_withheld_holding():
    days, calls = tp.world()
    calls = _captured(calls)
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    for b in bars:
        if b["symbol"] == "ZQA.US" and b["date"] >= "2027-01-20":
            b["close"] *= 3.0                                     # an unadjusted jump: a corporate action on 01-20
    eps = [{"symbol": "ZQA.US", "security_id": "S1", "status": "verified", "valid_from": None, "valid_to": "2027-01-14"},
           {"symbol": "ZQA.US", "security_id": "S2", "status": "verified", "valid_from": "2027-01-15", "valid_to": None}]
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, eps, {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)
    sim = res["periods"]["forward"]["sims"]["c3"]["base"]
    held = [t for t in sim["trades"] if t["symbol"] == "ZQA.US" and t["issuer"] == "S1"]
    assert len(held) == 1 and held[0]["status"] == "identity" and sim["flags"]["corporate_actions"] == 0


# --------------------------------------------------------------------------- review of ed5ef6d9 (own)
def test_ownership_is_frozen_for_every_forward_session_priced_or_not():
    names = [f["name"] for f in pe.SCHEMA_OWNERS]
    assert names[:4] == ["symbol", "date", "issuer", "issuer_basis"] and pe.T_OWNERS in pe.SPECS
    assert "issuer, issuer_basis" in pe.sql_frozen("p", "d", pe.T_OWNERS)
    assert "issuer" not in [f["name"] for f in pe.SCHEMA_BARS]                   # prices and owners stay apart
    days, calls = tp.world()
    calls = _captured(calls)
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = [b for b in tp.Archive(days, calls).query("symbol_bars_daily") if not (b["symbol"] == "ZQA.US" and b["date"] >= "2027-01-12")]
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)
    own = {(o["symbol"], o["date"]) for o in res["new_owners"]}
    fwd = [d for d in days if d >= pe.FREEZE_FROM]
    assert all(("ZQA.US", d) in own for d in fwd)                               # unpriced sessions included
    fz = pe.freeze_rows(res, "pe-x", "2027-01-30T00:00:00.000000Z", "pre_open_snapshot")
    assert len(fz["owners"]) == len(res["new_owners"]) and all(o["recorded_run"] == "pe-x" for o in fz["owners"])
    res2 = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL,
                      "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True,
                      frozen_owners=fz["owners"], owner_receipts=fz["owner_receipts"])
    assert res2["new_owners"] == []                                              # nothing frozen twice


def test_an_owner_row_without_an_issuer_stops_the_run():
    days, calls = tp.world()
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    bad = [{"symbol": "ZQA.US", "date": "2027-01-12", "issuer": None, "issuer_basis": "security_id",
            "recorded_run": "pe-x", "recorded_on": "2027-01-13T00:00:00.000000Z"}]
    with pytest.raises(pe.Stop, match="ownership evidence is incomplete"):
        pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL,
                   "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True, frozen_owners=bad)


def test_each_period_records_the_sessions_its_books_value():
    days, calls = tp.world()
    calls = _captured(calls)
    snaps = [(tp.CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = tp.Archive(days, calls).query("symbol_bars_daily")
    res = pe.compute(calls, snaps, bars, {}, {d: "calm" for d in days}, {}, [], {}, [], [], tp.CAL,
                     "pre_open_snapshot", dt.datetime(2027, 1, 30, tzinfo=UTC), forward_enabled=True)
    for period in ("history", "forward"):
        p = res["periods"][period]
        valued = [d["date"] for d in p["sims"]["c3"]["base"]["daily"] if not d.get("at_open")]
        assert p["session_dates"][: len(valued)] == valued and p["session_dates"][0] == p["forms"][0][0]


def test_a_forward_write_publishes_the_owners_and_the_next_run_reads_them(monkeypatch, tmp_path):
    cfg, sha_ = pe.load_config()
    on = dict(cfg, periods=dict(cfg["periods"], forward_enabled=True))
    monkeypatch.setattr(pe, "load_config", lambda: (on, sha_))
    monkeypatch.setattr(pe, "check_forward_calendar", lambda cal, enabled: None)  # the guard is tested on its own
    days, calls = tp.world()

    class Serving(tp.Archive):                                  # answers the run-scoped read-back from what it stored
        def query(self, sql):
            for table in (pe.T_OWNER_RUNS, pe.T_OWNERS):
                if f".{table}`" in sql and "WHERE recorded_run" in sql:
                    self.sql.append(sql)
                    return [dict(r) for t, rows in self.loads if t == table for r in rows]
            return super().query(sql)
    arc = Serving(days, _captured(calls))
    rc, _ = tp.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and sum(1 for q in arc.sql if "WHERE recorded_run" in q) == 2
    owners = dict(arc.loads).get(pe.T_OWNERS)
    assert owners and {o["symbol"] for o in owners} >= {"ZQA.US", "ZQB.US", "ZQC.US"}
    order = [t for t, _ in arc.loads]
    assert order.index(pe.T_OWNERS) < order.index(pe.T_OWNER_RUNS) < order.index(pe.T_MEMBERS)   # ownership first
    frozen = {pe.T_OWNERS: owners, pe.T_OWNER_RUNS: dict(arc.loads)[pe.T_OWNER_RUNS],
              pe.T_MEMBERS: dict(arc.loads)[pe.T_MEMBERS], pe.T_SESSIONS: dict(arc.loads)[pe.T_SESSIONS],
              pe.T_BARS: dict(arc.loads)[pe.T_BARS]}

    class Again(tp.Archive):
        def query(self, sql):
            for table, rows in frozen.items():
                if f".{table}`" in sql:
                    self.sql.append(sql)
                    return [dict(r) for r in rows]
            return super().query(sql)
    arc2 = Again(days, _captured(calls))
    rc2, _ = tp.run(monkeypatch, arc2, tmp_path, "--write", tables=tuple(frozen))
    assert rc2 == 0 and any(f".{pe.T_OWNERS}`" in q for q in arc2.sql)
    assert not dict(arc2.loads).get(pe.T_OWNERS)                                 # everything already frozen


# --------------------------------------------------------------------------- review of 4616d91d (own)
SESS = ["2027-01-04", "2027-01-05", "2027-01-06"]


def _owners(run="pe-a", codes=("ZQA.US", "ZQB.US"), days=SESS, issuer=lambda c, d: "S-" + c):
    return [{"symbol": c, "date": d, "issuer": issuer(c, d), "issuer_basis": "security_id", "recorded_run": run,
             "recorded_on": "2027-01-07T00:00:00.000000Z"} for c in codes for d in days]


def test_verified_owners_pass_and_every_tamper_stops():
    rows = _owners()
    rc_ = [pe.owner_receipt(rows, "pe-a", "2027-01-07T00:00:00.000000Z")]
    assert len(pe.verify_owners(rows, rc_, SESS, {})) == 6
    assert pe.verify_owners([], [], SESS, {}) == {}
    cases = {
        "no receipt": (rows, []),
        "receipt twice": (rows, rc_ + rc_),
        "row missing": (rows[1:], rc_),
        "altered": ([dict(rows[0], issuer="S-X")] + rows[1:], rc_),
        "coverage": (rows, [dict(rc_[0], coverage_to="2027-01-05")]),
        "batch missing": ([], rc_),
    }
    for name, (rs, rcs) in cases.items():
        with pytest.raises(pe.Stop):
            pe.verify_owners(rs, rcs, SESS, {})
        assert name


def test_a_gap_or_a_double_inside_the_frozen_rectangle_stops():
    a = _owners(days=SESS[:2])
    b = _owners(run="pe-b", codes=("ZQA.US",), days=SESS[2:])                    # ZQB.US lacks 2027-01-06
    rcs = [pe.owner_receipt(a, "pe-a", "2027-01-07T00:00:00.000000Z"), pe.owner_receipt(b, "pe-b", "2027-01-07T00:00:00.000000Z")]
    with pytest.raises(pe.Stop, match="missing for a frozen interval"):
        pe.verify_owners(a + b, rcs, SESS, {})
    dup = _owners(run="pe-b", codes=("ZQA.US",), days=SESS[:1])
    rcs = [pe.owner_receipt(a, "pe-a", "2027-01-07T00:00:00.000000Z"), pe.owner_receipt(dup, "pe-b", "2027-01-07T00:00:00.000000Z")]
    with pytest.raises(pe.Stop, match="frozen twice"):
        pe.verify_owners(a + dup, rcs, SESS, {})


def test_a_frozen_member_must_agree_with_its_sessions_owner():
    rows = _owners()
    rcs = [pe.owner_receipt(rows, "pe-a", "2027-01-07T00:00:00.000000Z")]
    good = {"2027-01-05": {"names": {"ZQA.US": {"issuer": "S-ZQA.US", "issuer_basis": "security_id"}}}}
    assert pe.verify_owners(rows, rcs, SESS, good)
    for bad in ({"2027-01-05": {"names": {"ZQA.US": {"issuer": "S-OTHER", "issuer_basis": "security_id"}}}},
                {"2027-01-05": {"names": {"ZQC.US": {"issuer": "ZQC.US", "issuer_basis": "code-level"}}}}):
        with pytest.raises(pe.Stop, match="conflicts with, or lacks"):
            pe.verify_owners(rows, rcs, SESS, bad)


# --------------------------------------------------------------------------- review of 6740c651 (own)
def test_a_calendar_that_ends_before_the_frozen_coverage_stops():
    rows = _owners()
    rcs = [pe.owner_receipt(rows, "pe-a", "2027-01-07T00:00:00.000000Z")]
    with pytest.raises(pe.Stop, match="ends before the frozen ownership coverage"):
        pe.verify_owners(rows, rcs, SESS[:2], {})
    with pytest.raises(pe.Stop, match="ends before"):
        pe.verify_owners(rows, rcs, [], {})


def test_a_receipt_must_name_its_distinct_codes():
    rows = _owners()
    good = pe.owner_receipt(rows, "pe-a", "2027-01-07T00:00:00.000000Z")
    assert good["codes"] == 2 and pe.verify_owners(rows, [dict(good, codes="2")], SESS, {})
    with pytest.raises(pe.Stop):
        pe.verify_owners(rows, [dict(good, codes=3)], SESS, {})


@pytest.mark.parametrize("run", ["pe-x", "pe-20270107T000000Z-0123abcd' OR TRUE --"])
def test_the_read_back_needs_a_well_formed_run(run):
    with pytest.raises(pe.Stop, match="well-formed run id"):
        pe.verify_published_owners(object(), "p", "d", "us", run, _owners(), {})


@pytest.mark.parametrize("provenance", ["same", "other"])
def test_the_read_back_checks_each_rows_run(monkeypatch, provenance):
    run = "pe-20270107T000000Z-0123abcd"
    rows = _owners(run=run)
    receipt = pe.owner_receipt(rows, run, "2027-01-07T00:00:00.000000Z")
    back = [dict(r, recorded_run=run if provenance == "same" else "pe-20270106T000000Z-0123abcd") for r in rows]

    def query(session, project, location, sql, label=None):
        return [dict(receipt)] if f".{pe.T_OWNER_RUNS}`" in sql else [dict(r) for r in back]
    monkeypatch.setattr(pe.cs, "query_all", query)
    if provenance == "same":
        pe.verify_published_owners(object(), "p", "d", "us", run, rows, receipt)
    else:
        with pytest.raises(pe.Stop, match="read back differs"):
            pe.verify_published_owners(object(), "p", "d", "us", run, rows, receipt)
