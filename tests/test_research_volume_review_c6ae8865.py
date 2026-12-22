"""Review regressions for c6ae8865. Synthetic data only.

Place in tests/ beside test_research_volume.py. Reuse its small archive and
adapt the SQL fake as the production queries and required evidence change.
The REST shape test passes the raw cells through capture_safety.query_all.
"""

import base64
import copy
import datetime as dt
import hashlib
import json
import sys
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_volume as tv

rv = tv.rv


def _run(arc, forms=None):
    t, bound = rv.bind_inputs(arc.query, "p", "d", arc.present)
    res = rv.decide(t, bound, arc.query, forms_override=forms or tv.FORMS, verified=tv.verified_of(arc))
    return res, bound


def _form(res, universe="MAIN", index=0):
    return [x for x in res["formations"] if x["universe"] == universe][index]


def _receipt():
    a = tv.world()
    page = dict(a.raw[0])
    body = base64.b64decode(page["body_b64"])
    page.update(
        part="splits",
        key="ZQA.US",
        http=200,
        outcome="accepted",
        body_bytes=len(body),
        body_sha256=hashlib.sha256(body).hexdigest(),
        attempt=1,
        page=0,
    )
    return a, page, body


def test_unmodified_receipt_is_accepted():
    a, page, _ = _receipt()
    assert rv.check_raw({"ZQA.US": a.events}, {"ZQA.US": page["fetch_id"]}, [page]) == {"ZQA.US"}


def _rest(rows, sql, repeated):
    # QueryResponse JSON wraps each repeated element in its own {"v": ...}.
    keys = list(rows[0])
    fields = [
        {"name": k, "type": "STRING", "mode": "REPEATED" if k in repeated else "NULLABLE"} for k in keys
    ]

    def cell(name, value):
        if name in repeated:
            return {"v": [{"v": x} for x in value]}
        return {"v": str(value)}

    page = {
        "jobComplete": True,
        "totalRows": str(len(rows)),
        "schema": {"fields": fields},
        "rows": [{"f": [cell(k, r[k]) for k in keys]} for r in rows],
    }
    client = SimpleNamespace(post=lambda *a, **kw: SimpleNamespace(status_code=200, json=lambda: page))
    return rv.cs.query_all(client, "p", "US", sql)


def test_repeated_codes_real_bigquery_wire_format():
    arc = tv.world()
    get = arc.query

    def query(sql):
        rows = get(sql)
        if rows and "codes" in rows[0] and isinstance(rows[0]["codes"], list):
            if "TO_JSON_STRING(codes)" in sql:
                return _rest([dict(r, codes=json.dumps(r["codes"])) for r in rows], sql, set())
            return _rest(rows, sql, {"codes"})
        return rows

    arc.query = query
    res, _ = _run(arc)
    assert [[m["security_id"] for m in _form(res, index=i)["members"]] for i in (0, 1)] == [
        ["RSE", "RSA"]
    ] * 2


def test_equal_decimal_dollar_volume_detail():
    assert rv.as_traded(5.02, 10_000_000.0, Fraction(1)) == 50_200_000


def test_equal_decimal_dollar_volume_at_rank_1500():
    arc = tv.world()
    arc.rows["ZQB.US"] = tv.series(tv.SESSIONS, close=5.02, vol=10_000_000.0)
    arc.rows["ZQE.US"] = tv.series(tv.SESSIONS, close=50.2, vol=1_000_000.0)
    res, _ = _run(arc)
    pair = [m for m in _form(res, "WIDE")["members"] if m["security_id"] in ("RSB", "RSE")]
    pad = [tv.cand("N" + str(i), 100_000_000) for i in range(1499)]
    got = rv.decide_formation(pad + pair, [1, 2], top=1500)["members"]
    assert got[-1]["security_id"] == "RSB"


def test_earlier_gap_donor_does_not_relabel_security_at_formation():
    arc = tv.world()
    e = next(x for x in arc.eps if x["symbol"] == "ZQE.US")
    e.update(role="duplicate", combined=True)
    e = next(x for x in arc.eps if x["symbol"] == "ZQF.US")
    e.update(role="canonical", combined=None)
    arc.rows["ZQF.US"] = [r for r in arc.rows["ZQF.US"] if r["date"] != tv.SESSIONS[370]]
    res, _ = _run(arc)
    linked = next(m for m in _form(res, index=1)["members"] if m["security_id"] == "RSE")
    assert linked["symbol"] == "ZQF.US"


def test_tier2_price_exclusion_is_not_a_main_exclusion():
    arc = tv.world()
    arc.rows["ZQB.US"] = tv.series(tv.SESSIONS, close=4.0, vol=10_000_000.0)
    res, _ = _run(arc)
    assert _form(res, "WIDE")["counts"]["excluded"].get("price", 0) == 1
    assert _form(res, "MAIN")["counts"]["excluded"].get("price", 0) == 0


@pytest.mark.parametrize("edge", ["start", "end"])
def test_calendar_must_cover_lookback_and_end_of_final_month(monkeypatch, edge):
    # Month labels alone cannot establish a 253-session lookback or October's last session.
    if edge == "start":
        sessions = tv.weekdays(dt.date(2004, 12, 31), 5800)
    else:
        sessions = [d for d in tv.weekdays(dt.date(2003, 1, 1), 6600) if d <= "2026-10-01"]
    monkeypatch.setattr(tv, "SESSIONS", sessions)
    monkeypatch.setattr(tv, "CAL_DIGEST", rv.ri.sessions_digest(sessions))
    arc = tv.world()
    arc.rows = {"ZQB.US": tv.series(sessions[:420]), "ZQE.US": tv.series(sessions[:420])}
    forms = rv.formations(sessions)
    assert len(forms) == 263
    try:
        res, bound = _run(arc, forms)
    except (rv.Stop, rv.ri.Stop):
        return
    rep = rv.make_report(res, bound)
    assert not rep["complete"] and not rep["clear"]


@pytest.mark.parametrize("drop", ["episodes", "candidates", "tiers"])
def test_a_broken_join_cannot_certify_clear_empty_universes(monkeypatch, tmp_path, drop):
    arc = tv.world()
    old = arc.query

    def query(sql):
        rows = old(sql)
        if "ep.role, ep.status, ep.combined, ls.tier" in sql:
            if drop == "episodes":
                return []
            if drop == "tiers":
                return [dict(e, tier=None) for e in rows]
        if drop == "candidates" and "FROM dec WHERE reason = 'candidate'" in sql:
            return []  # disagrees with the independent counts query
        return rows

    arc.query = query
    rc, report = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc != 0 or not report["clear"]


def test_changed_split_outcomes_cannot_clear_against_old_identity(monkeypatch, tmp_path):
    arc = tv.world()
    # All eligible names have usable windows so the stale snapshot is the only blocker.
    arc.rows = {k: v for k, v in arc.rows.items() if k not in {"ZQC.US", "ZQD.US"}}
    next(x for x in arc.eps if x["symbol"] == "ZQD.US")["status"] = "single"
    arc.bound["split_outcomes"] = {"n": len(arc.cov), "digest": "0" * 64, "by_status": []}
    rc, report = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc != 0 or not report["clear"]


@pytest.mark.parametrize("fault", ["short", "wrong_members"])
def test_verified_manifest_never_follows_lost_or_changed_eligibility(monkeypatch, fault):
    arc = tv.world()
    t, bound = rv.bind_inputs(arc.query, "p", "d", arc.present)
    res = rv.decide(t, bound, arc.query, forms_override=tv.FORMS, verified=tv.verified_of(arc))
    report = rv.make_report(res, bound)
    report["registry_sha256"] = rv.check_registry()
    recorded = {}

    def load(s, p, d, loc, table, day, rows, run_id, **kw):
        recorded[table] = copy.deepcopy(rows)
        if table == rv.TABLE_ELIG:
            if fault == "short":
                recorded[table].pop()
            else:
                recorded[table][0]["members"] = "[]"
        return len(recorded[table])

    monkeypatch.setattr(rv.asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(rv.asd, "load", load)

    def query(session, project, location, sql, **kwargs):
        for table in [rv.TABLE_ELIG, rv.TABLE_SPLITS, rv.TABLE_RUNS]:
            if table in sql:
                return copy.deepcopy(recorded.get(table, []))
        raise AssertionError("Unrecognized readback query")

    monkeypatch.setattr(rv.cs, "query_all", query)
    try:
        rv.write(object(), "p", "d", "US", res, report, json.dumps(report), bound, dt.datetime.now(dt.UTC))
    except (rv.Stop, RuntimeError):
        pass
    assert rv.TABLE_RUNS not in recorded


def test_registry_hash_is_a_pin_not_a_substring_match(tmp_path):
    registry = json.loads(rv.REGISTRY_PATH.read_text())
    registry["track_b"]["eligible_at_formation"][1] = (
        "at least 1253 bars up to and including the formation date"
    )
    path = tmp_path / "registry.json"
    path.write_text(json.dumps(registry))
    with pytest.raises(rv.Stop):
        rv.check_registry(path)


def test_duplicate_stored_split_must_never_square_the_factor():
    a = tv.world()
    a.events.append(dict(a.events[0]))
    try:
        result, _ = _run(a)
    except rv.Stop:
        return
    p = result["plans"]["ZQA.US"]
    assert p["unresolved_before"] == rv.UNRESOLVED_ALL, p


@pytest.mark.parametrize("bad", ["duplicate_page", "bad_hash", "bad_length", "wrong_key", "wrong_http"])
def test_raw_receipt_and_multiplicity(bad):
    a, page, body = _receipt()
    page.update(
        {
            "duplicate_page": {},
            "bad_hash": {"body_sha256": "0" * 64},
            "bad_length": {"body_bytes": len(body) + 1},
            "wrong_key": {"key": "ZQB.US"},
            "wrong_http": {"http": 206},
        }[bad]
    )
    pages = [page, dict(page)] if bad == "duplicate_page" else [page]
    try:
        codes = rv.check_raw({"ZQA.US": a.events}, {"ZQA.US": page["fetch_id"]}, pages)
    except rv.Stop:
        return
    assert "ZQA.US" not in codes


@pytest.mark.parametrize("extra", ["duplicate_event", "duplicate_split_key", "date_suffix", "bad_base64"])
def test_strict_raw_split_list(extra):
    a, page, body = _receipt()
    if extra == "duplicate_event":
        body = body[:-1] + b"," + body[1:]
    elif extra == "duplicate_split_key":
        body = body.replace(b'{"date"', b'{"split":"3/1","date"')
    elif extra == "date_suffix":
        body = body.replace(a.events[0]["date"].encode(), a.events[0]["date"].encode() + b"junk")
    page["body_b64"] = base64.b64encode(body).decode()
    page.update(body_sha256=hashlib.sha256(body).hexdigest(), body_bytes=len(body))
    if extra == "bad_base64":
        page["body_b64"] += "!!"
    try:
        codes = rv.check_raw({"ZQA.US": a.events}, {"ZQA.US": page["fetch_id"]}, [page])
    except rv.Stop:
        return
    assert "ZQA.US" not in codes


def test_event_after_last_bar_cannot_be_validated_by_a_prior_jump():
    sessions = tv.SESSIONS
    rows = tv.bars(sessions[:20], split_at=sessions[19])
    d = sessions[20]
    evs = [tv.ev(d, "2/1")]
    p = rv.plan_code(evs, "complete", sessions[100], rv.confirmed_dates(rows, evs, sessions))
    assert not p["steps"] and p["unresolved_before"] >= d


def test_price_factor_near_one_cannot_be_confirmed_by_no_movement():
    sessions = tv.SESSIONS
    rows = tv.bars(sessions[:20])
    d = sessions[12]
    evs = [tv.ev(d, "101/100")]
    p = rv.plan_code(evs, "complete", sessions[100], rv.confirmed_dates(rows, evs, sessions))
    assert not p["steps"] and p["unresolved_before"] >= d


def test_equal_decimal_liquidity_tie_on_candidates():
    a = tv.world()
    a.rows["ZQA.US"] = tv.series(tv.SESSIONS, close=10.04, vol=100, split_at=tv.SESSIONS[370])
    a.rows["ZQB.US"] = tv.series(tv.SESSIONS, close=25.10, vol=20)
    result, _ = _run(a)
    for row in result["formations"]:
        if row["universe"] == "WIDE":
            pair = [c for c in row["members"] if c["symbol"] in ("ZQA.US", "ZQB.US")]
            # Both dates and both candidates are worth exactly 502 in decimal-source dollars.
            assert [c["symbol"] for c in pair] == ["ZQA.US", "ZQB.US"], pair
            assert all(c["median"] == 502 for c in pair)


def test_repeated_security_cannot_occupy_two_seats():
    one = tv.cand("RSA", 50)
    try:
        result = rv.decide_formation([one, dict(one), tv.cand("RSB", 40)], [1], top=2)
    except (rv.Stop, rv.ri.Stop):
        return
    ids = [x["security_id"] for x in result["members"]]
    assert not result["clear"] or ids == ["RSA", "RSB"]


def test_duplicate_formation_does_not_replace_missing_universe():
    res, bound = _run(tv.world())
    # Isolate the cross-product check from the calendar-length check.
    res["range_ok"] = True
    res["formations"][1] = copy.deepcopy(res["formations"][0])
    try:
        rep = rv.make_report(res, bound)
    except (rv.Stop, rv.ri.Stop):
        return
    assert not rep["complete"]


def test_unknown_unit_is_not_forced_to_zero():
    result = rv.decide_formation([tv.cand("RSA", None, naive=10), tv.cand("RSB", 40)], [1], top=1)
    assert result["contenders"] == 1 and not result["clear"]
    assert [m["security_id"] for m in result["members"]] == ["RSB"]


def test_duplicate_detail_day_must_not_replace_another_session():
    a = tv.world()
    query = a.query

    def duplicate(sql):
        rows = query(sql)
        if "FROM UNNEST([STRUCT(DATE" in sql:
            sub = [j for j, r in enumerate(rows) if r["security_id"] == "RSA" and r["f"] == tv.FORMS[1]]
            assert len(sub) == 63
            rows[sub[1]] = dict(rows[sub[0]])
        return rows

    a.query = duplicate
    try:
        res, _ = _run(a)
    except (rv.Stop, rv.ri.Stop):
        return
    assert "RSA" not in {x["security_id"] for x in _form(res, index=1)["members"]}


def test_duplicate_list_is_not_certified_via_set_equality():
    # Receipt metadata remains correct for the original response.
    arc, page, _ = _receipt()
    duplicated = [arc.events[0], dict(arc.events[0])]
    try:
        got = rv.check_raw({"ZQA.US": duplicated}, {"ZQA.US": page["fetch_id"]}, [page])
    except rv.Stop:
        return
    assert "ZQA.US" not in got
