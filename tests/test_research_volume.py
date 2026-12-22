"""scripts/research_volume.py 1.2.0 - step 4: dollar volume as traded and the monthly eligibility of MAIN and WIDE.

V1  the ratio: exact fraction from the text, equal to the stored numbers; anything else is unreadable
V2  the plan of a code: coverage unknown, applied, future, same day, unconfirmed, unreadable, several events
V3  as traded: the NVDA-like case (10:1) and the AAPL-like case (4:1), a reverse split, exact arithmetic
V4  the price check confirms a split, not a spin-off without a jump, not an event after the last bar
V5  the volume diagnostic: genuine activity doubling at a 2:1 split, overlapping bands - and it never decides
V6  the archived raw answer must equal the stored events
V7  the window median (the 32nd of 63, zeros for missing sessions) and the window state
V8  one formation: ranking, ties at the last place, contenders withhold clearance, the naive comparison apart
V9  the formations: last stored session of each month, December 2004 to October 2026 (263)
V10 the whole run against a fake archive: binding, coverage, quarantine, a split inside a window, write order
V11 the registry, the pin, the workflow and CI
V12 ChatGPT's review of c6ae8865: episode dates, the identity publication verified, the read-back (R1-R5)
"""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
from decimal import Decimal
import json
import math
import re
import sys
from fractions import Fraction
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_volume as rv  # noqa: E402

F = Fraction


# --------------------------------------------------------------------------- V1
@pytest.mark.parametrize("text,new,old,want", [
    ("10/1", 10, 1, F(10)), ("1/20", 1, 20, F(1, 20)), ("3/2", 3.0, 2.0, F(3, 2)), ("4/1", None, None, F(4)),
    ("1.0526/1", 1.0526, 1, F(10526, 10000)), (" 2 / 1 ", 2, 1, F(2)),
    ("2/1", 3, 1, None), ("0/1", 0, 1, None), ("1/0", 1, 0, None), ("2:1", 2, 1, None), ("", None, None, None),
    ("-2/1", -2, 1, None), ("2/1/1", 2, 1, None)])
def test_v1_ratio(text, new, old, want):
    assert rv.parse_ratio(text, new, old) == want


# --------------------------------------------------------------------------- V2
def ev(date, split="2/1", raw_ok=True):
    n, o = split.split("/")
    return {"date": date, "split": split, "new_shares": float(n), "old_shares": float(o), "raw_ok": raw_ok}


def test_v2_plan_coverage_unknown_is_unresolved_everywhere():
    p = rv.plan_code([], "unknown", "2026-12-17", set())
    assert p["unresolved_before"] == rv.UNRESOLVED_ALL and p["steps"] == []


def test_v2_plan_complete_without_events_is_resolved():
    p = rv.plan_code([], "complete", "2026-12-17", set())
    assert p["unresolved_before"] == "" and p["steps"] == []


def test_v2_plan_treatments():
    evs = [ev("2010-01-04", "2/1"), ev("2015-06-01", "1/20"), ev("2018-03-01", "1.05/1"),
           ev("2020-05-01", "3/2", raw_ok=False), ev("2026-12-17", "2/1"), ev("2027-01-15", "4/1")]
    p = rv.plan_code(evs, "complete", "2026-12-17", confirmed={"2010-01-04", "2015-06-01", "2020-05-01"},
                     verified={"2010-01-04", "2015-06-01", "2020-05-01"})
    assert p["treatments"] == {"2010-01-04": "applied", "2015-06-01": "applied", "2018-03-01": "review",
                               "2020-05-01": "unreadable", "2026-12-17": "same_day", "2027-01-15": "future"}
    assert p["steps"] == [("2010-01-04", F(2)), ("2015-06-01", F(1, 20))]
    assert p["unresolved_before"] == "2026-12-17"          # the same-day event leaves everything before it open


def test_v2_plan_unconfirmed_event_opens_only_the_sessions_before_it():
    p = rv.plan_code([ev("2010-01-04", "2/1"), ev("2018-03-01", "3/2")], "complete", "2026-12-17",
                     confirmed={"2010-01-04"}, verified={"2010-01-04"})
    assert p["treatments"]["2018-03-01"] == "unconfirmed" and p["unresolved_before"] == "2018-03-01"
    assert rv.factor_at(p["steps"], "2019-01-02") == 1 and rv.factor_at(p["steps"], "2009-12-31") == 2


def test_v2_spin_offs_in_the_split_field_go_to_review():
    """R3: the provider's split field carries spin-offs as ratios (104/100, 1281/1000); their volume treatment is
    not documented, so they are never applied - every session before them is unresolved."""
    assert rv.split_like(F(2)) and rv.split_like(F(3, 2)) and rv.split_like(F(1, 20)) and rv.split_like(F(11, 10))
    assert not rv.split_like(F(104, 100)) and not rv.split_like(F(1281, 1000)) and not rv.split_like(F(101, 100))
    p = rv.plan_code([ev("2019-02-26", "104/100"), ev("2021-08-02", "1/8")], "complete", "2026-12-17",
                     confirmed={"2019-02-26", "2021-08-02"}, verified={"2019-02-26", "2021-08-02"})
    assert p["treatments"] == {"2019-02-26": "review", "2021-08-02": "applied"}
    assert p["unresolved_before"] == "2019-02-26" and p["steps"] == [("2021-08-02", F(1, 8))]


# --------------------------------------------------------------------------- V3
def test_v3_nvda_like_ten_for_one():
    steps = [("2024-06-10", F(10))]
    pre = rv.as_traded(1208.88, 412386000.0, rv.factor_at(steps, "2024-06-07"))
    post = rv.as_traded(121.79, 313434100.0, rv.factor_at(steps, "2024-06-10"))
    assert pre == F("1208.88") * F("412386000") / 10 and float(pre) == pytest.approx(1208.88 * 41238600, rel=1e-12)
    assert post == F("121.79") * F("313434100")
    naive = 1208.88 * 412386000.0
    assert naive / float(pre) == pytest.approx(10.0)


def test_v3_aapl_like_four_for_one_and_a_reverse_split():
    steps = [("2020-08-31", F(4)), ("2023-02-01", F(1, 10))]
    assert rv.factor_at(steps, "2020-08-28") == F(4, 10)       # both later events: 4 x 1/10
    assert rv.factor_at(steps, "2021-01-04") == F(1, 10)
    assert rv.factor_at(steps, "2023-02-01") == 1
    assert rv.as_traded(2.0, 100.0, F(1, 10)) == 2000          # a reverse split: fewer shares were stored


def test_v3_exact_decimal_source():
    """R4: equal decimal products are equal - 5.02 x 10,000,000 and 50.20 x 1,000,000 - whatever binary noise the
    floats carry, and a REST cell's 17-digit text names the same float."""
    assert rv.as_traded(5.02, 10_000_000.0, F(1)) == rv.as_traded(50.2, 1_000_000.0, F(1)) == 50_200_000
    assert rv.stored_number("5.0199999999999996") == F("5.02") == rv.stored_number(5.02)
    assert rv.stored_number("1e+21") == 10 ** 21 and rv.exact_decimal("50200000.000") == 50_200_000
    for bad in ("nan", "inf", None, True, "1,5"):
        with pytest.raises(rv.Stop):
            rv.stored_number(bad)


# --------------------------------------------------------------------------- V4
def weekdays(start, n):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def bars(dates, split_at=None, ratio=2.0, base=100.0, vol=1000.0, adj_jump=False):
    """Valid observations: raw closes that drop by ratio at split_at, adjusted closes continuous."""
    out = []
    for d in dates:
        after = split_at is not None and d >= split_at
        close = base / ratio if after else base
        adj = base / ratio
        if adj_jump and after:
            adj = close
        out.append({"date": d, "close": close, "adj_close": adj, "volume": vol})
    return out


def test_v4_price_check():
    sessions = weekdays(dt.date(2020, 1, 1), 400)
    rows = bars(sessions[:300], split_at=sessions[150])
    assert rv.confirmed_dates(rows, [ev(sessions[150], "2/1")], sessions) == {sessions[150]}
    assert rv.confirmed_dates(rows, [ev(sessions[152], "2/1")], sessions) == {sessions[152]}      # within 3 sessions
    assert rv.confirmed_dates(rows, [ev(sessions[160], "2/1")], sessions) == set()                # too far
    flat = bars(sessions[:300])                                                                     # a spin-off: no jump
    assert rv.confirmed_dates(flat, [ev(sessions[150], "1.05/1")], sessions) == set()
    assert rv.confirmed_dates(rows, [ev(sessions[350], "2/1")], sessions) == set()                # after the last bar


def test_v4_two_events_are_matched_one_to_one():
    sessions = weekdays(dt.date(2020, 1, 1), 400)
    rows = bars(sessions[:300], split_at=sessions[150])
    got = rv.confirmed_dates(rows, [ev(sessions[150], "2/1"), ev(sessions[151], "2/1")], sessions)
    assert len(got) == 1                                       # one jump confirms one event, not both


# --------------------------------------------------------------------------- V5
def test_v5_volume_diagnostic_is_reported_and_never_decides():
    sessions = weekdays(dt.date(2020, 1, 1), 60)
    rows = [{"date": d, "close": 10.0, "volume": 100.0 if d < sessions[30] else 200.0} for d in sessions]
    d = rv.volume_diagnostic(rows, sessions[30], F(2))
    assert d["looks"] == "as_traded" and d["log_change"] == pytest.approx(0.693147, abs=1e-6)
    # the same pattern from genuinely doubled activity in an adjusted series: the plan still applies the documented
    # chain - the diagnostic is not a classifier (ChatGPT, 18 Dec, item B)
    p = rv.plan_code([ev(sessions[30], "2/1")], "complete", "2026-12-17", confirmed={sessions[30]}, verified={sessions[30]})
    assert p["treatments"][sessions[30]] == "applied"
    small = rv.volume_diagnostic(rows, sessions[30], F(5, 4))
    assert small["looks"] in ("ambiguous", "as_traded", "adjusted")
    both = rv.volume_diagnostic([{"date": d, "close": 1.0, "volume": 100.0} for d in sessions], sessions[30], F(5, 4))
    assert both["looks"] == "ambiguous"                         # ln(1.25) < ln(1.5): the bands overlap
    assert rv.volume_diagnostic(rows[:35], sessions[30], F(2))["looks"] == "insufficient"


# --------------------------------------------------------------------------- V6
def b64(obj):
    return base64.b64encode(json.dumps(obj).encode()).decode()


def page_of(sym, fetch, obj, page=0, **over):
    """An accepted archived page with its receipt fields, as research_reference 1.0.1 stores it."""
    body = json.dumps(obj).encode()
    row = {"fetch_id": fetch, "part": "splits", "key": sym, "page": page, "attempt": 1, "http": 200,
           "outcome": "accepted", "body_b64": base64.b64encode(body).decode(), "body_bytes": len(body),
           "body_sha256": hashlib.sha256(body).hexdigest()}
    row.update(over)
    return row


def receipt_of(sym, pages_):
    bodies = [base64.b64decode(p["body_b64"]) for p in pages_]
    n = sum(len(json.loads(b)) for b in bodies)
    return {"status": "ok", "part": "splits", "key": sym, "http": 200, "rows": n, "pages": len(bodies),
            "answer_bytes": sum(len(b) for b in bodies), "answer_sha256": rv._answer_sha(bodies)}


def test_v6_raw_answer_must_equal_the_stored_events():
    events = {"ZQA.US": [{"date": "2024-06-10", "split": "10/1"}], "ZQB.US": [{"date": "2020-08-31", "split": "4/1"}]}
    fetch = {"ZQA.US": "sp-a", "ZQB.US": "sp-b"}
    raw = [page_of("ZQA.US", "sp-a", [{"date": "2024-06-10", "split": "10/1"}]),
           page_of("ZQB.US", "sp-b", [{"date": "2020-08-31", "split": "4/1.000"}])]
    assert rv.check_raw(events, fetch, raw) == {"ZQA.US"}
    assert rv.check_raw(events, fetch, raw[:1]) == {"ZQA.US"}                 # no raw page: not confirmed
    assert rv.raw_events(base64.b64encode(b"{}").decode()) is None
    assert rv.raw_events("@@") is None


def test_v6_the_fetch_receipt_must_agree():
    """R3: the fetch row's rows, pages, bytes and SHA-256 must be the pages'; a rejected attempt beside the accepted
    page is not read; a second accepted page 0 or a missing page 1 fails."""
    obj = [{"date": "2024-06-10", "split": "10/1"}]
    good = page_of("ZQA.US", "sp-a", obj)
    events = {"ZQA.US": obj}
    rec = {"sp-a": receipt_of("ZQA.US", [good])}
    rejected = dict(good, outcome="rejected", http=206, body_b64=b64([]), attempt=2)
    assert rv.check_raw(events, {"ZQA.US": "sp-a"}, [good, rejected], rec) == {"ZQA.US"}
    for field, value in (("rows", 2), ("pages", 2), ("answer_bytes", 1), ("answer_sha256", "0" * 64),
                         ("status", "no_data"), ("key", "ZQB.US"), ("http", 206)):
        bad = {"sp-a": dict(rec["sp-a"], **{field: value})}
        assert rv.check_raw(events, {"ZQA.US": "sp-a"}, [good], bad) == set(), field
    assert rv.check_raw(events, {"ZQA.US": "sp-a"}, [good], {}) == set()          # a receipt is required
    two = [page_of("ZQA.US", "sp-a", obj), page_of("ZQA.US", "sp-a", [], page=1)]
    assert rv.check_raw(events, {"ZQA.US": "sp-a"}, two, {"sp-a": receipt_of("ZQA.US", two)}) == {"ZQA.US"}
    assert rv.check_raw(events, {"ZQA.US": "sp-a"}, two[1:], {"sp-a": receipt_of("ZQA.US", two[1:])}) == set()


# --------------------------------------------------------------------------- V7
def test_v7_median63():
    vals = [F(i) for i in range(1, 64)]
    assert rv.median63(vals, 63) == 32
    assert rv.median63([F(i) for i in range(1, 51)], 50) == 19          # 13 zeros first: the 19th of the valid values
    assert rv.median63([F(5)] * 31, 31) == 0                              # 32 zeros
    with pytest.raises(rv.Stop):
        rv.median63([F(1)] * 40, 41)


def test_v7_window_state():
    plans = {"A": {"unresolved_before": "", "steps": [("2024-06-10", F(10))]},
             "B": {"unresolved_before": "2024-01-01", "steps": []},
             "C": {"unresolved_before": rv.UNRESOLVED_ALL, "steps": []}}
    assert rv.window_state(["A"], plans, "2024-03-01", "2024-03-01", "2024-05-31") == "constant"
    assert rv.window_state(["A"], plans, "2024-04-01", "2024-04-01", "2024-06-28") == "detail"
    assert rv.window_state(["B"], plans, "2023-11-01", "2023-11-01", "2024-01-31") == "unresolved"
    assert rv.window_state(["B"], plans, "2024-01-02", "2023-11-01", "2024-01-31") == "constant"   # first obs after
    assert rv.window_state(["C"], plans, "2024-01-02", "2024-01-02", "2024-03-29") == "unresolved"
    assert rv.window_state(["A", "B"], plans, "2024-03-01", "2024-03-01", "2024-05-31") == "detail"
    assert rv.window_state(["Z"], plans, "2024-03-01", "2024-03-01", "2024-05-31") == "unresolved"


# --------------------------------------------------------------------------- V8
def cand(sid, med, naive=None, tier=1, sym=None):
    return {"security_id": sid, "symbol": sym or sid + ".US", "tier": tier,
            "median": None if med is None else F(med), "naive": float(naive if naive is not None else (med or 0))}


def test_v8_ranking_ties_and_contenders():
    cs = [cand("RSB", 10), cand("RSA", 10), cand("RSC", 5), cand("RSD", 1, tier=2), cand("RSE", None, naive=50)]
    main = rv.decide_formation(cs, (1,), top=2)
    assert [m["security_id"] for m in main["members"]] == ["RSA", "RSB"]      # equal medians: the code decides
    assert main["contenders"] == 1 and not main["clear"]
    assert main["counts"]["contenders_at_or_above_naive_cutoff"] == 1
    wide = rv.decide_formation(cs, (1, 2), top=10)
    assert [m["security_id"] for m in wide["members"]] == ["RSA", "RSB", "RSC", "RSD"]
    clear = rv.decide_formation([c for c in cs if c["median"] is not None], (1, 2), top=3)
    assert clear["clear"] and clear["counts"]["contenders"] == 0


def test_v8_naive_comparison_is_separate_from_contenders():
    # a name that split later looks ten times bigger to the naive ranking
    cs = [cand("RSA", 100, naive=1000), cand("RSB", 200, naive=200), cand("RSC", 150, naive=150)]
    d = rv.decide_formation(cs, (1,), top=2)
    assert [m["security_id"] for m in d["members"]] == ["RSB", "RSC"]
    assert d["counts"]["naive_only"] == 1 and d["counts"]["as_traded_only"] == 1 and d["clear"]


# --------------------------------------------------------------------------- V9
def test_v9_formations():
    sessions = weekdays(dt.date(2004, 11, 1), 5800)
    f = rv.formations(sessions)
    assert f[0] == "2004-12-31" and f[-1] == "2026-10-30" and len(f) == 263
    assert all(f[i] < f[i + 1] for i in range(len(f) - 1))


# --------------------------------------------------------------------------- V10 the whole run against a fake archive
SESSIONS = weekdays(dt.date(2023, 1, 2), 420)
AT = "2026-12-18 07:40:00.000000+00"
RUN = "ri-20261218T063700Z-0000abcd"
LIST = "rl-20261217T072551Z-0000abcd"
CAL_DIGEST = hashlib.sha256("\n".join(SESSIONS).encode()).hexdigest()
FORMS = [SESSIONS[300], SESSIONS[400]]


class Archive:
    """Answers each query from a small world, computing the per-formation windows the way the SQL does."""

    def __init__(self, eps, cov, events, raw, rows, bound=None, tables=None):
        self.eps, self.cov, self.events, self.raw, self.rows = eps, cov, events, raw, rows
        self.bound = bound or {"list_id": LIST, "accepted_bars": {"n": 9, "digest": "d1"},
                               "calendar": {"fetch_id": "fb-spy", "n": len(SESSIONS), "digest": CAL_DIGEST},
                               "split_outcomes": {"n": len(cov), "digest": "s" * 64, "by_status": []}}
        self.tables = tables if tables is not None else {"research_identity_runs", "research_security_episodes",
                                                         "research_reference_fetches", "research_split_events",
                                                         "research_reference_raw"}
        self.sql, self.loads, self.ensured = [], [], []

    def ireport(self):
        """The identity report the fake publication carries, from the episodes as they stand."""
        st = {}
        for e in self.eps:
            st[e["status"]] = st.get(e["status"], 0) + 1
        dup = [e for e in self.eps if e["role"] == "duplicate"]
        return {"names": len(self.eps), "securities": len({e["security_id"] for e in self.eps}), "status": st,
                "linked": {"duplicates": len(dup), "combined": sum(1 for e in dup if e.get("combined"))}, "complete": True,
                "clear": st.get("quarantined", 0) == 0}

    def tier_of(self, sid):
        return next(e["tier"] for e in self.eps if e["security_id"] == sid and e["role"] in ("canonical", "sole"))

    def picks(self):
        """One valid observation a security and session: canonical/sole first, else a combined duplicate."""
        by = {}
        roles = {e["symbol"]: e for e in self.eps}
        for sym, rs in self.rows.items():
            e = roles[sym]
            if not (e["role"] in ("canonical", "sole") or e.get("combined")):
                continue
            pref = 0 if e["role"] in ("canonical", "sole") else 1
            lo, hi = e.get("valid_from") or "0001-01-01", e.get("valid_to") or "9999-12-31"
            for r in rs:
                if r["close"] > 0 and r["volume"] > 0 and lo <= r["date"] <= hi:
                    key = (e["security_id"], r["date"])
                    if key not in by or (pref, sym) < by[key][0]:
                        by[key] = ((pref, sym), dict(r, symbol=sym, security_id=e["security_id"]))
        out = {}
        for (sid, d), (_, r) in by.items():
            out.setdefault(sid, []).append(r)
        for sid in out:
            out[sid].sort(key=lambda r: r["date"])
        return out

    def windows(self, f):
        k = SESSIONS.index(f)
        lo = SESSIONS[max(0, k - 62)]
        res = []
        for sid, rs in self.picks().items():
            w = [r for r in rs if lo <= r["date"] <= f]
            if not w:
                continue
            upto = sum(1 for r in rs if r["date"] <= f)
            on = [r for r in w if r["date"] == f]
            dv = sorted(Decimal(repr(r["close"])) * Decimal(repr(r["volume"])) for r in w)   # BIGNUMERIC, exact
            n = len(w)
            naive = "0" if 63 - n >= 32 else str(dv[31 - (63 - n)])
            if not on:
                reason = "no_bar"
            elif upto < 253:
                reason = "history"
            elif on[0]["close"] < 5:
                reason = "price"
            elif n < 50:
                reason = "traded"
            else:
                reason = "candidate"
            res.append({"f": f, "security_id": sid, "tier": self.tier_of(sid), "codes": sorted({r["symbol"] for r in w}),
                        "n_valid": n,
                        "first_d": w[0]["date"], "close_f": on[0]["close"] if on else None, "upto_f": upto,
                        "naive": naive, "reason": reason, "obs": w,
                        "vol_f": on[0]["volume"] if on else None})
        # as the SQL: DENSE_RANK over the candidates by formation close and stored volume
        keys = sorted({(w["close_f"], w["vol_f"]) for w in res if w["reason"] == "candidate"})
        for w in res:
            w["dgroup"] = keys.index((w["close_f"], w["vol_f"])) + 1 if w["reason"] == "candidate" else None
        return res

    def dup_pairs(self, f):
        """Query C as the SQL does it: candidates with the same formation-date close and stored volume, then their
        picked observations joined by session, counted apart."""
        cands = [w for w in self.windows(f) if w["reason"] == "candidate"]
        out = []
        cols = ("open", "high", "low", "close", "volume")
        for a in cands:
            for b in cands:
                if not a["security_id"] < b["security_id"]:
                    continue
                fa = [o for o in a["obs"] if o["date"] == f][0]
                fb_ = [o for o in b["obs"] if o["date"] == f][0]
                if (fa["close"], fa["volume"]) != (fb_["close"], fb_["volume"]):
                    continue
                by_b = {o["date"]: o for o in b["obs"]}
                n = eq = mm = ind = 0
                fs = False
                for x in a["obs"]:
                    y = by_b.get(x["date"])
                    if y is None:
                        continue
                    n += 1
                    fs = fs or x["date"] == f
                    diff = any(x.get(c) is not None and y.get(c) is not None and x.get(c) != y.get(c) for c in cols)
                    gap = any(x.get(c) is None or y.get(c) is None for c in cols)
                    if diff:
                        mm += 1
                    elif gap:
                        ind += 1
                    else:
                        eq += 1
                out.append({"f": f, "s1": a["security_id"], "s2": b["security_id"], "shared": n, "equal": eq,
                            "mismatch": mm, "indeterminate": ind, "f_shared": fs})
        return out

    def query(self, sql):
        self.sql.append(sql)
        if "CURRENT_TIMESTAMP()" in sql:
            return [{"at": AT}]
        if "WHERE r.complete ORDER BY r.decided_at DESC" in sql:
            rep_ = self.ireport()
            text = json.dumps(rep_)
            return [{"identity_run": RUN, "list_id": LIST, "bound": json.dumps(self.bound), "report": text,
                     "report_sha256": hashlib.sha256(text.encode()).hexdigest(), "config_sha256": rv.ri.CONFIG_SHA256,
                     "clear": rep_.get("clear"), "decided_at": "2026-12-18T06:40:00.000000Z"}]
        if "COUNT(DISTINCT ls.symbol) AS n" in sql:
            return [{"n": len(self.eps)}]
        if "WHERE x.volume_run = '" in sql:                      # the read-back of the rows just loaded
            run = re.search(r"volume_run = '([^']+)'", sql).group(1)
            table = re.search(r"`p\.d\.(\w+)`", sql).group(1)
            return [dict(r) for t_, rows in self.loads if t_ == table for r in rows if r["volume_run"] == run]
        if "STRING_AGG(CONCAT(acc.symbol, ' ', acc.f.fetch_id)" in sql:
            return [{"n": 9, "digest": "d1"}]
        if "AS fetch_id, COUNT(fb.date) AS n" in sql:
            return [{"fetch_id": "fb-spy", "n": len(SESSIONS), "digest": CAL_DIGEST}]
        if "sf.part = 'splits'" in sql and "by_status" in sql:
            return [{"n": len(self.cov), "digest": "s" * 64, "by_status": "[]"}]
        if "ep.role, ep.status, ep.combined, ls.tier" in sql:
            return [dict(e) for e in self.eps]
        if "SELECT cov.symbol, cov.bars_day" in sql:
            return [dict({"bars_fetch": "bf-" + str(c["symbol"])}, **c) for c in self.cov]
        if "FROM evs ORDER BY symbol, date" in sql:
            return [dict(e) for e in self.events]
        if "rw.body_b64" in sql:
            return [dict(r) for r in self.raw]
        if "SELECT DISTINCT ser.symbol" in sql:
            # as the SQL: each valid observation's predecessor on the complete series, THEN the +/-40-day slices
            out = []
            for s_, rs in self.rows.items():
                days = [dt.date.fromisoformat(e["date"]) for e in self.events if e["symbol"] == s_]
                if not days:
                    continue
                valid = [r for r in sorted(rs, key=lambda r: r["date"]) if r["close"] > 0 and r["volume"] > 0
                         and r["date"] in SESSIONS]                             # 1.2.0: exchange sessions only
                for i, r in enumerate(valid):
                    prev = valid[i - 1] if i else None
                    if any(abs((dt.date.fromisoformat(r["date"]) - d).days) <= rv.NEAR_DAYS for d in days):
                        out.append(dict(r, symbol=s_, prev_date=prev["date"] if prev else None,
                                        prev_close=prev["close"] if prev else None,
                                        prev_adj=prev["adj_close"] if prev else None))
            return out
        if "AS before_a" in sql:                                                # 1.2.0: the event evidence
            out = []
            for e in self.events:
                valid = [r for r in sorted(self.rows.get(e["symbol"], []), key=lambda r: r["date"])
                         if r["close"] > 0 and r["volume"] > 0 and r["date"] in SESSIONS]
                k = rv.EVIDENCE_SESSIONS
                b4 = [r for r in valid if r["date"] < e["date"]][-k:]
                af = [r for r in valid if r["date"] >= e["date"]][:k]
                vb, va = (sorted(float(r["volume"]) for r in x) for x in (b4, af))
                mid = lambda v: (v[k // 2 - 1], v[k // 2]) if len(v) == k else (None, None)  # noqa: E731
                out.append({"symbol": e["symbol"], "event": e["date"], "n_before": len(b4), "n_after": len(af),
                            "d0": (b4 + af)[0]["date"] if b4 + af else None,
                            "d1": (b4 + af)[-1]["date"] if b4 + af else None, "before_a": mid(vb)[0],
                            "before_b": mid(vb)[1], "after_a": mid(va)[0], "after_b": mid(va)[1]})
            return out
        if "FROM UNNEST([STRUCT(DATE" in sql:
            want = re.findall(r"DATE '(\d{4}-\d{2}-\d{2})' AS f, '([A-Za-z0-9]+)' AS security_id", sql)
            out = []
            for f, sid in want:
                for w in self.windows(f):
                    if w["security_id"] == sid:
                        out += [{"f": f, "security_id": sid, "symbol": o["symbol"], "date": o["date"],
                                 "close": o["close"], "volume": o["volume"]} for o in w["obs"]]
            return out
        if "FROM sh GROUP BY f, s1, s2" in sql:                     # the duplicate screen (query C)
            forms = re.findall(r"DATE '(\d{4}-\d{2}-\d{2})'", sql.split("form AS")[1].split("win AS")[0])
            return [r for f in forms for r in self.dup_pairs(f)]
        if "FROM dec WHERE reason = 'candidate'" in sql or "reason, tier, COUNT(*) AS n FROM dec" in sql:
            forms = re.findall(r"DATE '(\d{4}-\d{2}-\d{2})'", sql.split("form AS")[1].split("win AS")[0])
            ws = [w for f in forms for w in self.windows(f)]
            if "reason, tier, COUNT(*) AS n" in sql:
                agg = {}
                for w in ws:
                    key = (w["f"], w["reason"], w["tier"])
                    agg[key] = agg.get(key, 0) + 1
                return [{"f": f, "reason": r, "tier": t_, "n": n} for (f, r, t_), n in sorted(agg.items())]
            return [{k: v for k, v in w.items() if k not in ("obs", "reason", "vol_f")} for w in ws
                    if w["reason"] == "candidate"]
        if "SELECT CAST(fb.date AS STRING) AS date FROM" in sql:
            return [{"date": d} for d in SESSIONS]
        raise AssertionError("an unexpected query: " + sql[:160])

    def present(self, table):
        return table in self.tables


def series(dates, close=20.0, vol=100000.0, split_at=None, ratio=2.0, zero=()):
    out = []
    for d in dates:
        after = split_at is not None and d >= split_at
        out.append({"date": d, "close": close / ratio if after else close, "adj_close": close / ratio,
                    "volume": 0.0 if d in zero else vol})
    return out


def cov_receipt(rec):
    """A fetch receipt as sql_coverage returns it beside the coverage row."""
    names = {"status": "r_status", "part": "r_part", "key": "r_key", "http": "r_http", "rows": "r_rows",
             "pages": "r_pages", "answer_bytes": "r_bytes", "answer_sha256": "r_sha"}
    return {names[k]: v for k, v in rec.items()}


def world():
    S = SESSIONS
    split = S[370]                                             # inside the second formation's window
    eps = [{"security_id": "RSA", "symbol": "ZQA.US", "role": "sole", "status": "single", "combined": None, "tier": 1},
           {"security_id": "RSB", "symbol": "ZQB.US", "role": "sole", "status": "single", "combined": None, "tier": 2},
           {"security_id": "RSC", "symbol": "ZQC.US", "role": "sole", "status": "single", "combined": None, "tier": 1},
           {"security_id": "RSD", "symbol": "ZQD.US", "role": "sole", "status": "quarantined", "combined": None, "tier": 1},
           {"security_id": "RSE", "symbol": "ZQE.US", "role": "canonical", "status": "linked", "combined": None, "tier": 1},
           {"security_id": "RSE", "symbol": "ZQF.US", "role": "duplicate", "status": "linked", "combined": True, "tier": 1},
           {"security_id": "RSG", "symbol": "ZQG.US", "role": "sole", "status": "single", "combined": None, "tier": 3}]
    events = [{"symbol": "ZQA.US", "date": split, "split": "2/1", "new_shares": 2.0, "old_shares": 1.0, "fetch_id": "sp-ZQA.US"}]
    raw = [page_of("ZQA.US", "sp-ZQA.US", [{"date": split, "split": "2/1"}])] + \
          [page_of(s, "sp-" + s, []) for s in ("ZQB.US", "ZQD.US", "ZQE.US", "ZQF.US", "ZQG.US")]
    cov = [dict({"symbol": s, "bars_day": "2026-12-17", "split_fetch": "sp-" + s, "split_status": "ok", "complete": True},
                **cov_receipt(receipt_of(s, [r for r in raw if r["fetch_id"] == "sp-" + s])))
           for s in ("ZQA.US", "ZQB.US", "ZQD.US", "ZQE.US", "ZQF.US", "ZQG.US")] + \
          [{"symbol": "ZQC.US", "bars_day": "2026-12-17", "split_fetch": "sp-c", "split_status": "no_data", "complete": False}]
    gap = set(S[380:390])
    rows = {"ZQA.US": series(S, close=40.0, vol=50000.0, split_at=split),      # adjusted volume: pre-split doubled
            "ZQB.US": series(S, close=10.0, vol=90000.0),
            "ZQC.US": series(S, close=30.0, vol=80000.0),
            "ZQD.US": series(S, close=30.0, vol=70000.0),
            "ZQE.US": [r for r in series(S, close=25.0, vol=60000.0) if r["date"] not in gap],
            "ZQF.US": series(S, close=25.0, vol=60000.0),
            "ZQG.US": series(S, close=50.0, vol=99999.0)}
    for e in eps:                                              # identity's episode dates: first and last valid session
        valid = [r["date"] for r in rows[e["symbol"]] if r["close"] > 0 and r["volume"] > 0]
        e.update(valid_from=valid[0], valid_to=valid[-1])
    return Archive(eps, cov, events, raw, rows)


def verified_of(arc):
    """Every readable event of the archive as a verified entry, bound to the archive's own fetches."""
    cov = {str(c["symbol"]): c for c in arc.cov}
    out = {}
    for e in arc.events:
        r = rv.parse_ratio(e.get("split"), e.get("new_shares"), e.get("old_shares"))
        if r is not None and e["symbol"] in cov:
            c = cov[e["symbol"]]
            out[(e["symbol"], e["date"])] = {"symbol": e["symbol"], "date": e["date"], "ratio": rv.frac_text(r), "evidence": "test",
                                             "bars_fetch": c.get("bars_fetch") or "bf-" + e["symbol"], "split_fetch": str(c.get("split_fetch"))}
    return list(out.values())


def verify_events(monkeypatch, arc):
    """1.2.0: the suites written before it test what an applied split does; they verify every event of their archive.
    An archive with .verified = None runs with the shipped file, which verifies nothing."""
    if getattr(arc, "verified", "all") == "all":
        sha = rv.load_verified()[1]
        monkeypatch.setattr(rv, "load_verified", lambda *a, **k: (verified_of(arc), sha))


def run(monkeypatch, arc, tmp_path, *args):
    verify_events(monkeypatch, arc)
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setattr(rv.cs, "query_all", lambda session, project, location, sql, label=None: arc.query(sql))
    monkeypatch.setattr(rv.cs, "table_present", lambda session, project, dataset, table: arc.present(table))
    monkeypatch.setattr(rv.asd, "ensure_table", lambda *a, **k: arc.ensured.append(a[3]) or False)
    monkeypatch.setattr(rv.asd, "load", lambda s, p, d, loc, table, day, rows, run_id, **k: arc.loads.append((table, rows)) or len(rows))
    monkeypatch.setattr(rv, "formations", lambda sessions, *a, **k: list(FORMS))
    if not getattr(arc, "truncated", False):
        monkeypatch.setattr(rv, "expected_months", lambda *a, **k: sorted({f[:7] for f in FORMS}))
    out = tmp_path / "r.json"
    rc = rv.main(["--out", str(out), *args], session=object())
    return rc, (json.loads(out.read_text()) if out.exists() else None)


def test_v10_whole_run(monkeypatch, tmp_path, capsys):
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0, capsys.readouterr().err
    assert [t for t, _ in arc.loads] == [rv.TABLE_SPLITS, rv.TABLE_ELIG, rv.TABLE_RUNS]     # the run row last
    elig = {(r["formation_date"], r["universe"]): r for r in arc.loads[1][1]}
    assert len(elig) == 4
    f1, f2 = FORMS
    m1 = json.loads(elig[(f1, "MAIN")]["members"])
    # f1: the split lies after the window, so ZQA's stored volume is twice what traded: 40 x 50000 / 2
    assert [m[0] for m in m1] == ["RSE", "RSA"] and F(m1[1][2]) == F(40) * 50000 / 2        # exact, as 'n/d' text
    assert [m[1] for m in m1] == ["ZQE.US", "ZQA.US"]                          # labelled by the canonical code
    c1 = json.loads(elig[(f1, "MAIN")]["counts"])
    assert c1["contenders"] == 2 and not elig[(f1, "MAIN")]["clear"]           # ZQC (no_data) and ZQD (quarantined)
    # f2: the split lies inside the window - each session at its own factor; the gap of ZQE is filled by ZQF
    m2 = {m[0]: F(m[2]) for m in json.loads(elig[(f2, "MAIN")]["members"])}
    assert m2["RSA"] == 20 * 50000 and m2["RSE"] == 25 * 60000
    w2 = {m[0] for m in json.loads(elig[(f2, "WIDE")]["members"])}
    assert "RSB" in w2 and "RSG" not in w2                                     # tier 2 in WIDE only; tier 3 nowhere
    assert "RSB" not in {m[0] for m in json.loads(elig[(f2, "MAIN")]["members"])}
    assert rep["coverage"] == {"complete": 6, "unknown": 1} and rep["events"]["treatment"] == {"applied": 1}
    assert rep["identity_run"] == RUN and rep["clear"] is False and rep["complete"] is True
    log = capsys.readouterr().err
    assert "ZQ" not in log and "RS" not in log.replace("RS:", "")                 # no symbol, no id in the log
    assert all(re.fullmatch(r"[0-9a-f]{64}", r["members_sha256"]) for r in arc.loads[1][1])


def test_v10_no_write_writes_nothing(monkeypatch, tmp_path):
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path)
    assert rc == 0 and arc.loads == [] and rep["formations"] == 2


def test_v10_changed_inputs_stop(monkeypatch, tmp_path, capsys):
    arc = world()
    arc.bound["accepted_bars"]["digest"] = "other"
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 1 and rep is None and arc.loads == []
    assert "changed since the identity publication" in capsys.readouterr().err


def test_v10_missing_input_table_stops(monkeypatch, tmp_path, capsys):
    arc = world()
    arc.tables.discard("research_reference_raw")
    rc, _ = run(monkeypatch, arc, tmp_path)
    assert rc == 1 and "not there yet" in capsys.readouterr().err


def test_v10_raw_mismatch_leaves_the_code_unresolved(monkeypatch, tmp_path):
    arc = world()
    arc.raw[0] = {"fetch_id": "sp-ZQA.US", "page": 0, "body_b64": b64([{"date": SESSIONS[370], "split": "3/1"}])}
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and rep["events"]["treatment"] == {"unreadable": 1}
    elig = {(r["formation_date"], r["universe"]): r for r in arc.loads[1][1]}
    assert "RSA" not in {m[0] for m in json.loads(elig[(FORMS[0], "MAIN")]["members"])}
    assert json.loads(elig[(FORMS[0], "MAIN")]["counts"])["contenders"] == 3
    assert rep["coverage"] == {"complete": 5, "unknown": 2} and rep["raw_mismatch_codes"] == 1


def test_v10_a_split_missing_from_the_stored_list_makes_the_code_unknown(monkeypatch, tmp_path):
    """Codex P2 on #1299: a raw answer holding a split the stored list lacks (here: none stored) - the stored event
    dates cannot bound what is missing, so the whole code is unknown."""
    arc = world()
    i = [r["fetch_id"] for r in arc.raw].index("sp-ZQB.US")
    arc.raw[i] = {"fetch_id": "sp-ZQB.US", "page": 0, "body_b64": b64([{"date": "2020-01-02", "split": "10/1"}])}
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and rep["raw_mismatch_codes"] == 1
    elig = {(r["formation_date"], r["universe"]): r for r in arc.loads[1][1]}
    assert "RSB" not in {m[0] for m in json.loads(elig[(FORMS[1], "WIDE")]["members"])}
    assert json.loads(elig[(FORMS[1], "WIDE")]["counts"])["contenders"] == 3


def test_v10_a_truncated_formation_range_never_certifies(monkeypatch, tmp_path):
    """Codex P2 on #1299: formations that do not cover December 2004 to October 2026 are not complete."""
    arc = world()
    arc.truncated = True
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and rep["formation_range"]["complete"] is False and rep["formation_range"]["expected"] == 263
    assert rep["formation_range"]["calendar"]["months"] is False
    assert rep["complete"] is False and rep["clear"] is False
    assert rv.expected_months()[0] == "2004-12" and rv.expected_months()[-1] == "2026-10" and len(rv.expected_months()) == 263


def test_v10_switch_off(monkeypatch, tmp_path):
    monkeypatch.setenv("TFB_RESEARCH_VOLUME", "off")
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path)
    assert rc == 0 and arc.sql == [] and rep is None


# --------------------------------------------------------------------------- V11
def test_v11_registry_pin_workflow_and_ci():
    assert re.fullmatch(r"[0-9a-f]{64}", rv.check_registry())
    assert rv.__version__ == "1.2.2"
    assert '("research_volume", "1.2.2", "research volume")' in (ROOT / "scripts" / "verify_deployment.py").read_text()
    wf = (ROOT / ".github" / "workflows" / "research_volume.yml").read_text()
    assert "TFB_RESEARCH_VOLUME: ${{ vars.TFB_RESEARCH_VOLUME || 'on' }}" in wf
    assert "vars.TFB_RESEARCH_VOLUME_WRITE == 'on'" in wf and "contents: read" in wf and "contents: write" not in wf
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert "tests/test_research_volume.py" in ci and "tests/test_research_volume_duplicates.py" in ci


def test_v11_registry_with_other_numbers_stops(tmp_path):
    reg = json.loads((ROOT / "config" / "research_registry_v1_0_4.json").read_text())
    reg["track_b"]["eligible_at_formation"] = [x.replace("1500", "1000") for x in reg["track_b"]["eligible_at_formation"]]
    p = tmp_path / "reg.json"
    p.write_text(json.dumps(reg))
    with pytest.raises(rv.Stop):
        rv.check_registry(p)


# --------------------------------------------------------------------------- V12 the review of c6ae8865 (R1-R5)
def test_v12_episode_dates_bound_the_observations(monkeypatch, tmp_path):
    """R2/R4: a code supplies sessions only inside its episode; ZQF ends before the gap of ZQE, so the gap is not
    filled and RSE trades on fewer sessions."""
    arc = world()
    next(e for e in arc.eps if e["symbol"] == "ZQF.US")["valid_to"] = SESSIONS[379]
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0
    elig = {(r["formation_date"], r["universe"]): r for r in arc.loads[1][1]}
    rse = {m[0]: F(m[2]) for m in json.loads(elig[(FORMS[1], "MAIN")]["members"])}["RSE"]
    assert rse == 25 * 60000                                                    # 53 sessions: the median is unchanged
    windows = [w for w in arc.windows(FORMS[1]) if w["security_id"] == "RSE"]
    assert windows[0]["n_valid"] == 53 and windows[0]["codes"] == ["ZQE.US"]


@pytest.mark.parametrize("fault", ["report_sha", "config", "names", "incomplete", "list", "clear_column", "clear_report"])
def test_v12_the_identity_publication_is_verified(monkeypatch, tmp_path, capsys, fault):
    arc = world()
    old = arc.query

    def query(sql):
        rows = old(sql)
        if "WHERE r.complete ORDER BY r.decided_at DESC" in sql:
            r = dict(rows[0])
            if fault == "report_sha":
                r["report_sha256"] = "0" * 64
            elif fault == "config":
                r["config_sha256"] = "0" * 64
            elif fault == "incomplete":
                rep_ = dict(json.loads(r["report"]), complete=False)
                r["report"] = json.dumps(rep_)
                r["report_sha256"] = hashlib.sha256(r["report"].encode()).hexdigest()
            elif fault == "list":
                r["bound"] = json.dumps(dict(json.loads(r["bound"]), list_id="rl-20200101T000000Z-00000000"))
            elif fault == "clear_column":                     # the run column says clear, the hashed report does not
                r["clear"] = True
            elif fault == "clear_report":                     # the report says clear while it counts a quarantine
                rep_ = dict(json.loads(r["report"]), clear=True)
                r["report"] = json.dumps(rep_)
                r["report_sha256"] = hashlib.sha256(r["report"].encode()).hexdigest()
                r["clear"] = True
            return [r]
        if fault == "names" and "COUNT(DISTINCT ls.symbol) AS n" in sql:
            return [{"n": len(arc.eps) + 1}]
        return rows

    arc.query = query
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 1 and rep is None and arc.loads == []


def test_v12_a_run_row_that_does_not_read_back_is_reported(monkeypatch, tmp_path, capsys):
    """R5: the run row is read back; a run row that is not the one written fails the run and the artifact says the
    publication is not recorded."""
    arc = world()
    old = arc.query

    def query(sql):
        rows = old(sql)
        if "research_volume_runs" in sql and "WHERE x.volume_run" in sql:
            return rows + rows                                                  # two rows with one id
        return rows

    arc.query = query
    out = tmp_path / "r.json"
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setattr(rv.cs, "query_all", lambda session, project, location, sql, label=None: arc.query(sql))
    monkeypatch.setattr(rv.cs, "table_present", lambda session, project, dataset, table: arc.present(table))
    monkeypatch.setattr(rv.asd, "ensure_table", lambda *a, **k: False)
    monkeypatch.setattr(rv.asd, "load", lambda s, p, d, loc, table, day, rows, run_id, **k: arc.loads.append((table, rows)) or len(rows))
    monkeypatch.setattr(rv, "formations", lambda sessions, *a, **k: list(FORMS))
    monkeypatch.setattr(rv, "expected_months", lambda *a, **k: sorted({f[:7] for f in FORMS}))
    assert rv.main(["--out", str(out), "--write"], session=object()) == 1
    assert json.loads(out.read_text())["recorded"] is False
    assert "read back is not the one written" in capsys.readouterr().err


def test_v12_a_verified_publication_is_marked_recorded(monkeypatch, tmp_path):
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    runs = arc.loads[2][1]
    assert rc == 0 and rep["recorded"] is True and rep["volume_run"] == runs[0]["volume_run"]
    assert runs[0]["eligibility_rows"] == 4 and runs[0]["splits_rows"] == 1
    assert runs[0]["eligibility_sha256"] == rv.rows_digest(arc.loads[1][1], rv.ELIG_FIELDS)
    assert runs[0]["bound_sha256"] == hashlib.sha256(runs[0]["bound"].encode()).hexdigest()


def test_v12_the_identity_evidence_is_bound(monkeypatch, tmp_path):
    """1.2.2: the report carries the digest of the mappings it was decided with, and the bound inputs that of the
    identity publication's own bound text. A quarantine that moves to another code changes no count, but this digest."""
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    bound = json.loads(arc.loads[2][1][0]["bound"])
    assert rc == 0 and rep["episodes_sha256"] == rv.rows_digest(arc.eps, rv.EPISODE_FIELDS)
    assert bound["identity"]["bound_sha256"] == hashlib.sha256(json.dumps(arc.bound).encode()).hexdigest()
    seen = {rep["episodes_sha256"]}
    for k, field in enumerate(rv.EPISODE_FIELDS):
        moved = [dict(e, **({field: "changed"} if i == 0 else {})) for i, e in enumerate(arc.eps)]
        seen.add(rv.rows_digest(moved, rv.EPISODE_FIELDS))
        assert len(seen) == k + 2, field


def test_v12_a_jump_is_taken_on_the_complete_series():
    """R3 (review of 7e57754f): each row carries its predecessor from the complete series; two slices never make a
    jump, and the NVDA-like case confirms on its own date."""
    sessions = weekdays(dt.date(2024, 1, 1), 200)
    rows = [{"date": d, "close": 10.0, "adj_close": 10.0, "volume": 1.0, "prev_date": p, "prev_close": 20.0 if i == 0 else 10.0,
             "prev_adj": 10.0} for i, (d, p) in enumerate(zip(sessions[150:160], [sessions[100]] + sessions[150:159]))]
    assert rv.confirmed_dates(rows, [ev(sessions[150], "2/1")], sessions) == {sessions[150]}   # 20 -> 10 at 150
    flat = [dict(r, prev_close=10.0) for r in rows]
    assert rv.confirmed_dates(flat, [ev(sessions[150], "2/1")], sessions) == set()


def test_v12_rest_text_reads_back_as_written():
    """The read-back digest sees REST text: 'true' for True, '' for None."""
    mine = [{"formation_date": "2024-01-31", "universe": "MAIN", "members": "[]", "members_sha256": "x", "counts": "{}",
             "clear": True}]
    back = [{k: ("true" if v is True else v) for k, v in mine[0].items()}]
    assert rv.rows_digest(back, rv.ELIG_FIELDS) == rv.rows_digest(mine, rv.ELIG_FIELDS)
    assert rv.rows_digest([dict(back[0], clear="false")], rv.ELIG_FIELDS) != rv.rows_digest(mine, rv.ELIG_FIELDS)


# --------------------------------------------------------------------------- V13 (1.2.0)
def test_v13_a_confirmed_split_is_not_a_confirmed_adjustment():
    """ChatGPT's reproduction, 22 Dec 2026: an unadjusted 1 for 10 reverse split turned a dollar volume of 1 M USD into
    10 M USD. Without a verified adjustment the sessions before it are unresolved."""
    e = [ev("2015-06-01", "1/10")]
    p = rv.plan_code(e, "complete", "2026-12-17", confirmed={"2015-06-01"})
    assert p == {"unresolved_before": "2015-06-01", "steps": [], "treatments": {"2015-06-01": "unverified"}}
    p = rv.plan_code(e, "complete", "2026-12-17", confirmed={"2015-06-01"}, verified={"2015-06-01"})
    assert p["treatments"] == {"2015-06-01": "applied"} and p["steps"] == [("2015-06-01", F(1, 10))]
    p = rv.plan_code(e, "complete", "2026-12-17", confirmed=set(), verified={"2015-06-01"})
    assert p["treatments"] == {"2015-06-01": "unconfirmed"} and p["steps"] == []      # verified alone applies nothing


def test_v13_the_shipped_file_verifies_nothing_and_is_pinned(tmp_path):
    got, sha = rv.load_verified()
    assert got == [] and sha == rv.VERIFIED_SHA256
    other = tmp_path / "v.json"
    other.write_text(rv.VERIFIED_PATH.read_text(encoding="utf-8").replace('"events": []', '"events": [1]'), encoding="utf-8")
    with pytest.raises(rv.Stop):
        rv.load_verified(other)


def test_v13_a_whole_run_with_the_shipped_file(monkeypatch, tmp_path):
    arc = world()
    arc.verified = None
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and rep["events"]["treatment"] == {"unverified": 1} and rep["clear"] is False
    assert rep["verified_sha256"] == rv.VERIFIED_SHA256 and rep["events"]["evidence"]["full"] in (0, 1)
    rows = [r for t, rs in arc.loads if t == rv.TABLE_SPLITS for r in rs]
    e = json.loads(rows[0]["evidence"])
    assert set(e) == {"n", "median", "span", "isolated", "log_change"} and e["n"][0] <= 40 and e["n"][1] <= 40


def evidence_row(**kw):
    return dict({"n_before": 40, "n_after": 40, "d0": "2015-04-01", "d1": "2015-07-28", "before_a": 100.0,
                 "before_b": 102.0, "after_a": 10.0, "after_b": 10.2}, **kw)


def test_v13_the_evidence_of_an_event():
    d = "2015-06-01"
    e = rv.event_evidence(evidence_row(), d, [d])
    assert e["median"] == ["101/1", "101/10"] and e["isolated"] is True and e["n"] == [40, 40]
    assert e["log_change"] == pytest.approx(math.log(0.1), abs=1e-9)
    assert rv.event_evidence(evidence_row(), d, [d, "2015-07-28"])["isolated"] is False        # any class, edge included
    assert rv.event_evidence(evidence_row(), d, [d, "2015-07-29"])["isolated"] is True
    short = rv.event_evidence(evidence_row(n_after=39, after_a=None, after_b=None), d, [d])
    assert short["median"] == ["101/1", None] and short["log_change"] is None
    empty = evidence_row(n_before=0, n_after=0, d0=None, d1=None, before_a=None, before_b=None, after_a=None, after_b=None)
    assert rv.event_evidence(empty, d, [d]) == {"n": [0, 0], "median": [None, None], "span": [None, None],
                                                "isolated": False, "log_change": None}


@pytest.mark.parametrize("bad", [{"n_before": 41}, {"n_after": -1}, {"after_a": None}, {"n_after": 39}, {"before_a": 0.0, "before_b": 0.0}])
def test_v13_impossible_evidence_stops_the_run(bad):
    with pytest.raises(rv.Stop):
        rv.event_evidence(evidence_row(**bad), "2015-06-01", ["2015-06-01"])


def test_v13_the_evidence_query_reads_forty_valid_sessions_and_never_decides():
    t = rv.rr.Tables("p-1", "d", AT)
    sql = rv.sql_event_evidence(t)
    assert "BETWEEN nth.nb - 39 AND nth.nb + 40" in sql and "INTERVAL" not in sql and sql.count("LEFT JOIN ser") == 2
    assert sql.count("OFFSET(19)") == 2 and sql.count("OFFSET(20)") == 2
    src = (ROOT / "scripts" / "research_volume.py").read_text(encoding="utf-8")
    body = src[src.index("def plan_code("):src.index("def as_traded(")] + src[src.index("def decide_formation("):src.index("def sql_identity_run(")]
    assert "evidence" not in body.replace("dup_evidence", "").replace("evidence.append", "").replace("evidence:", "")


def test_v13_an_entry_holds_only_for_its_ratio_and_its_two_fetches():
    e = [ev("2015-06-01", "1/10")]
    ok = {"symbol": "ZQA.US", "date": "2015-06-01", "ratio": "1/10", "bars_fetch": "b1", "split_fetch": "s1", "evidence": "x"}
    assert rv.verified_dates([ok], e, "b1", "s1") == {"2015-06-01"}
    for change in ({"ratio": "1/8"}, {"bars_fetch": "b2"}, {"split_fetch": "s2"}, {"date": "2015-06-02"}):
        assert rv.verified_dates([dict(ok, **change)], e, "b1", "s1") == set()
    assert rv.read_verified([ok]) == [ok]
    for bad in ([dict(ok, ratio="0.1")], [dict(ok, evidence=" ")], [{k: v for k, v in ok.items() if k != "bars_fetch"}],
                [ok, ok], [dict(ok, date="2015-6-1")], {"a": 1}):
        with pytest.raises(rv.Stop):
            rv.read_verified(bad)


def test_v13_a_saturday_bar_does_not_hide_a_split(monkeypatch, tmp_path):
    """ChatGPT's case on 00bdd8be: a stray Saturday bar at the new price stood between the Friday and the Monday."""
    arc = world()
    split = arc.events[0]["date"]
    day = next(d for d in SESSIONS if d > split and dt.date.fromisoformat(d).weekday() == 0)
    arc.events[0]["date"] = day
    arc.raw[0] = page_of("ZQA.US", "sp-ZQA.US", [{"date": day, "split": "2/1"}])
    for c in arc.cov:
        if c["symbol"] == "ZQA.US":
            c.update(cov_receipt(receipt_of("ZQA.US", [arc.raw[0]])))
    rows = series(SESSIONS, split_at=day)
    saturday = (dt.date.fromisoformat(day) - dt.timedelta(days=2)).isoformat()
    arc.rows["ZQA.US"] = rows + [dict(next(r for r in rows if r["date"] == day), date=saturday)]
    arc.verified = None
    rc, rep = run(monkeypatch, arc, tmp_path)
    assert rc == 0 and rep["events"]["treatment"] == {"unverified": 1}            # the close confirms it


def test_v13_only_exchange_sessions_enter_the_series_before_lag():
    sql = " ".join(rv.sql_event_rows(rv.rr.Tables("p-1", "d", AT)).split())
    ser = sql[sql.index("ser AS ("):sql.index("SELECT DISTINCT ser.symbol")]
    assert "LAG(b.date)" in ser and "JOIN cal ON cal.date = b.date" in ser and "'SPY.US'" in sql
    monday, friday, saturday = "2024-06-10", "2024-06-07", "2024-06-08"
    rows = [{"date": friday, "close": 20.0, "adj_close": 10.0}, {"date": saturday, "close": 10.0, "adj_close": 10.0},
            {"date": monday, "close": 10.0, "adj_close": 10.0}]
    days = ["2024-06-05", "2024-06-06", friday, monday, "2024-06-11"]
    assert rv.confirmed_dates(rows, [ev(monday, "2/1")], days) == set()           # why the query must leave it out
    assert rv.confirmed_dates([rows[0], rows[2]], [ev(monday, "2/1")], days) == {monday}


@pytest.mark.parametrize("fault", ["foreign_date", "missing", "twice"])
def test_v13_the_evidence_covers_exactly_the_accepted_events(monkeypatch, tmp_path, capsys, fault):
    arc = world()
    plain = arc.query

    def query(sql):
        rows = plain(sql)
        if "AS before_a" in sql:
            if fault == "foreign_date":
                rows[0]["event"] = "2001-01-02"
            elif fault == "missing":
                rows = rows[1:]
            else:
                rows = rows + rows
        return rows

    arc.query = query
    rc, _ = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 1 and not arc.loads and "evidence" in capsys.readouterr().err
