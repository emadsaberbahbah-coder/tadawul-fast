"""scripts/research_volume.py 1.1.0 - the duplicate screen (config/research_duplicates_v1.json 1.0.0).

D0  the conventions are pinned by SHA-256 and their numbers are the ones applied
D1  pair classification: exact, indeterminate (a missing open/high/low), a mismatch, too few shared sessions, the
    37/49/50 boundaries, the formation date must be shared
D2  components: a chain, a cross-tier intermediary (MAIN untouched by a tier-2 name)
D3  the treatment in a formation: quarantined names are contenders (never ranked, no figure), the formation is not
    clear, the members they could displace, the B and C sensitivities as counts only
D4  the pair rows are checked: two of the formation's candidates, once, ordered, counts that add up
D5  the whole run through query C: bars-only duplicates whatever identity says (no ISIN, two ISINs, a retained alias),
    a one-day coincidence, a long gap before the window, a reused ticker, appended future bars, and the shortlist
    against the exhaustive comparison
"""
from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_volume as tv  # noqa: E402

rv = tv.rv


# --------------------------------------------------------------------------- D0
def test_d0_conventions_pinned(tmp_path):
    assert rv.check_duplicates() == rv.DUPLICATES_SHA256
    bad = tmp_path / "d.json"
    bad.write_text(rv.DUPLICATES_PATH.read_text().replace("37", "36", 1))
    with pytest.raises(rv.Stop):
        rv.check_duplicates(bad)
    assert (rv.DUP_MIN_SHARED, rv.DUP_HIGH, rv.WINDOW) == (37, 50, 63)


# --------------------------------------------------------------------------- D1
def row(s1, s2, shared, mismatch=0, indeterminate=0, f_shared=True, f="2024-06-28"):
    return {"f": f, "s1": s1, "s2": s2, "shared": shared, "equal": shared - mismatch - indeterminate,
            "mismatch": mismatch, "indeterminate": indeterminate, "f_shared": f_shared}


TIERS = {"A": 1, "B": 1, "C": 1, "T2": 2}


@pytest.mark.parametrize("r,kind", [
    (row("A", "B", 63), "exact"),
    (row("A", "B", 50), "exact"),
    (row("A", "B", 37), "exact"),                                       # exactly 37: still a candidate
    (row("A", "B", 36), None),                                          # 36: too few
    (row("A", "B", 63, mismatch=1), None),                              # one isolated mismatch removes it
    (row("A", "B", 63, indeterminate=1), "indeterminate"),              # D1: a missing value, nothing mismatching
    (row("A", "B", 63, mismatch=1, indeterminate=5), None),             # a known mismatch wins over missing values
    (row("A", "B", 60, f_shared=False), None),                          # the formation date must be shared
])
def test_d1_pair_classification(r, kind):
    s = rv.screen_pairs([r], TIERS, (1,))
    c = s["counts"]
    if kind is None:
        assert s["quarantined"] == set() and c["exact"] == c["indeterminate"] == 0
    else:
        assert s["quarantined"] == {"A", "B"} and c[kind] == 1


@pytest.mark.parametrize("shared,prio", [(49, "review"), (50, "high"), (37, "review"), (63, "high")])
def test_d1_priority_boundary(shared, prio):
    c = rv.screen_pairs([row("A", "B", shared)], TIERS, (1,))["counts"]
    assert c[prio] == 1 and c["high" if prio == "review" else "review"] == 0


# --------------------------------------------------------------------------- D2
def test_d2_a_chain_is_one_component_even_with_an_a_c_mismatch():
    rows = [row("A", "B", 63), row("B", "C", 63), row("A", "C", 63, mismatch=3)]
    s = rv.screen_pairs(rows, TIERS, (1,))
    assert s["components"] == [["A", "B", "C"]] and s["counts"]["mismatched"] == 1


def test_d2_a_tier_two_intermediary_never_joins_two_main_names():
    rows = [row("A", "T2", 63), row("B", "T2", 63)]
    main = rv.screen_pairs(rows, TIERS, (1,))
    wide = rv.screen_pairs(rows, TIERS, (1, 2))
    assert main["quarantined"] == set() and main["counts"]["shortlisted"] == 0
    assert wide["components"] == [["A", "B", "T2"]]


# --------------------------------------------------------------------------- D3
def cands():
    return [tv.cand("A", 900), tv.cand("B", 900), tv.cand("C", 500), tv.cand("D", 400), tv.cand("E", 300)]


def test_d3_quarantined_names_are_contenders_never_ranked():
    dup = rv.screen_pairs([row("A", "B", 63)], {k: 1 for k in "ABCDE"}, (1,))
    d = rv.decide_formation(cands(), (1,), top=2, dup=dup)
    assert [c["security_id"] for c in d["members"]] == ["C", "D"]           # A and B hold no seat
    assert d["clear"] is False and d["contenders"] == 2
    du = d["counts"]["duplicates"]
    assert du["quarantined"] == 2 and du["could_displace"] == 2 and du["components"] == 1
    # B: the component once, by its alphabetically first canonical code, would take a seat: C would lose its seat
    assert du["sensitivity_b_changed_names"] == 2                        # a substitution: two names
    assert du["at_or_above_cutoff"] == 2
    # C: ranked as is, A and B take both seats - one extra seat for one security
    assert du["sensitivity_c_extra_seats"] == 1
    plain = rv.decide_formation(cands(), (1,), top=2)
    assert [c["security_id"] for c in plain["members"]] == ["A", "B"] and plain["clear"] is True


def test_d3_a_quarantined_name_below_the_cutoff_cannot_displace():
    dup = rv.screen_pairs([row("D", "E", 63)], {k: 1 for k in "ABCDE"}, (1,))
    d = rv.decide_formation(cands(), (1,), top=2, dup=dup)
    assert [c["security_id"] for c in d["members"]] == ["A", "B"] and d["clear"] is False
    assert d["counts"]["duplicates"]["could_displace"] == 0
    assert d["counts"]["duplicates"]["sensitivity_c_extra_seats"] == 0


# --------------------------------------------------------------------------- D4
def group(*names, g=1, n=63, f="2024-06-28", **more):
    """The candidates of one formation with their server-side close-and-volume group and valid count."""
    out = {k: {"security_id": k, "dgroup": g, "n_valid": n} for k in names}
    for k, (g_, n_) in more.items():
        out[k] = {"security_id": k, "dgroup": g_, "n_valid": n_}
    return {f: out}


@pytest.mark.parametrize("r", [
    row("A", "Z", 63),                                                  # Z is not a candidate of the formation
    row("B", "A", 63),                                                  # not ordered
    dict(row("A", "B", 63), equal=10),                                  # counts that do not add up
    dict(row("A", "B", 64), equal=64),                                  # more than 63 sessions
    row("A", "B", 63, f="2024-07-31"),                                  # a formation that was not asked
    row("A", "B", 63, f_shared=False),                                  # both have a formation bar: must be shared
    row("A", "B", 63, f_shared=None),
    dict(row("A", "B", 63), shared="63.0"),                             # not a whole number
    dict(row("A", "B", 63), shared=True),
    row("A", "B", 62),                                                  # below n1 + n2 - 63 for two full windows
])
def test_d4_pair_rows_are_checked(r):
    with pytest.raises(rv.Stop):
        rv.check_dup_rows([r], group("A", "B", C=(2, 63)))


def test_d4_a_pair_twice_stops():
    with pytest.raises(rv.Stop):
        rv.check_dup_rows([row("A", "B", 63), row("A", "B", 63)], group("A", "B"))


def test_d4_the_shortlist_is_bound_to_the_groups():
    # three candidates in one group: all three pairs, no fewer
    rows = [row("A", "B", 63), row("A", "C", 63), row("B", "C", 63)]
    assert len(rv.check_dup_rows(rows, group("A", "B", "C"))["2024-06-28"]) == 3
    with pytest.raises(rv.Stop):
        rv.check_dup_rows(rows[:2], group("A", "B", "C"))
    # two candidates in different groups cannot be a pair, and need none
    with pytest.raises(rv.Stop):
        rv.check_dup_rows([row("A", "B", 63)], group("A", B=(2, 63)))
    assert rv.check_dup_rows([], group("A", B=(2, 63))) == {"2024-06-28": []}
    # a group the server did not give stops
    with pytest.raises(rv.Stop):
        rv.check_dup_rows([row("A", "B", 63)], group("A", "B", g=None))


@pytest.mark.parametrize("n1,n2,shared,ok", [
    (63, 63, 63, True), (63, 63, 62, False), (50, 50, 37, True), (50, 50, 36, False), (63, 50, 50, True),
    (63, 50, 51, False), (49, 63, 49, False), (60, 55, 52, True), (60, 55, 51, False),
])
def test_d4_overlap_bounds(n1, n2, shared, ok):
    cs_ = group(A=(1, n1), B=(1, n2))
    if ok:
        rv.check_dup_rows([row("A", "B", shared)], cs_)
    else:
        with pytest.raises(rv.Stop):
            rv.check_dup_rows([row("A", "B", shared)], cs_)


def test_d4_component_priority_is_the_highest_edge():
    rows = [row("A", "B", 63), row("B", "C", 40), row("D", "E", 40), row("F", "G", 40)]
    c = rv.screen_pairs(rows, {k: 1 for k in "ABCDEFG"}, (1,))["counts"]
    assert (c["high"], c["review"], c["components"], c["components_high"], c["components_review"]) == (1, 3, 3, 1, 2)


def test_d4_the_evidence_keeps_every_pair_of_the_universe():
    rows = [row("A", "B", 63), row("A", "C", 63, mismatch=1), row("B", "C", 30), row("A", "T2", 63)]
    ev = rv.screen_pairs(rows, TIERS, (1,))["evidence"]
    assert [(e["s1"], e["s2"], e["classification"], e["priority"], e["component"]) for e in ev] == [
        ("A", "B", "exact", "high", "A"), ("A", "C", "mismatched", None, None),
        ("B", "C", "too_few_shared", None, None)]                      # T2 is not in MAIN


# --------------------------------------------------------------------------- D5 (the whole run, query C)
def add(arc, sid, sym, rows, tier=1, status="single", role="sole"):
    """A security of its own in identity's eyes (no ISIN, another ISIN, or an alias it kept apart)."""
    arc.eps.append({"security_id": sid, "symbol": sym, "role": role, "status": status, "combined": None, "tier": tier,
                    "valid_from": rows[0]["date"], "valid_to": rows[-1]["date"]})
    page = tv.page_of(sym, "sp-" + sym, [])
    arc.raw.append(page)
    arc.cov.append(dict({"symbol": sym, "bars_day": "2026-12-17", "split_fetch": "sp-" + sym, "split_status": "ok",
                         "complete": True}, **tv.cov_receipt(tv.receipt_of(sym, [page]))))
    arc.rows[sym] = rows
    arc.bound["split_outcomes"]["n"] = len(arc.cov)


def ohlc(rows):
    """Bars with open, high and low (the archive's are nullable, D1); the base world's bars carry none."""
    for r in rows:
        r.update(open=r["close"], high=r["close"] * 1.01, low=r["close"] * 0.99)
    return rows


def clone(rows, **change):
    """The same bars, with chosen sessions changed: {date: {field: value}}."""
    out = copy.deepcopy(rows)
    for r in out:
        r.update(change.get(r["date"], {}))
    return out


def elig(arc):
    return {(r["formation_date"], r["universe"]): r for t, rows in arc.loads if t == rv.TABLE_ELIG for r in rows}


def dupc(e, f, u):
    return json.loads(e[(f, u)]["counts"])["duplicates"]


def test_d5_bars_alone_decide_whatever_identity_says(monkeypatch, tmp_path, capsys):
    arc = tv.world()
    # ZQH (identity: its own security, no ISIN) carries ZQC's bars exactly - a vendor's retained alias
    ohlc(arc.rows["ZQC.US"])
    add(arc, "RSH", "ZQH.US", clone(arc.rows["ZQC.US"]))
    rc, rep = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0, capsys.readouterr().err
    e = elig(arc)
    for f in tv.FORMS:
        for u in ("MAIN", "WIDE"):
            d = dupc(e, f, u)
            assert (d["exact"], d["components"], d["quarantined"], d["high"]) == (1, 1, 2, 1)
            members = [m[0] for m in json.loads(e[(f, u)]["members"])]
            assert "RSH" not in members and "RSC" not in members and e[(f, u)]["clear"] is False
    assert rep["universes"]["MAIN"]["duplicates"]["quarantined"] == 4                   # two formations x two names
    assert "ZQH" not in capsys.readouterr().err                                          # counts only


def test_d5_a_one_day_coincidence_is_not_a_duplicate(monkeypatch, tmp_path):
    arc = tv.world()
    f1, f2 = tv.FORMS
    # equal on the formation dates only (the shortlist), different on every other session
    other = [dict(r, close=31.0) if r["date"] not in (f1, f2) else dict(r) for r in arc.rows["ZQC.US"]]
    add(arc, "RSH", "ZQH.US", other)
    rc, rep = tv.run(monkeypatch, arc, tmp_path, "--write")
    d = dupc(elig(arc), f1, "MAIN")
    assert rc == 0 and d["shortlisted"] == 1 and d["mismatched"] == 1 and d["quarantined"] == 0


def test_d5_a_missing_open_is_indeterminate_and_withholds_clearance(monkeypatch, tmp_path):
    arc = tv.world()
    f1 = tv.FORMS[0]
    for r in arc.rows["ZQC.US"]:
        r.update(open=30.0, high=31.0, low=29.0)
    twin = clone(arc.rows["ZQC.US"], **{tv.SESSIONS[290]: {"open": None}})          # nullable OHLC (D1)
    add(arc, "RSH", "ZQH.US", twin)
    rc, rep = tv.run(monkeypatch, arc, tmp_path, "--write")
    d = dupc(elig(arc), f1, "MAIN")
    assert rc == 0 and (d["indeterminate"], d["exact"], d["quarantined"]) == (1, 0, 2)
    assert elig(arc)[(f1, "MAIN")]["clear"] is False


def test_d5_a_long_gap_before_the_window_does_not_hide_a_duplicate(monkeypatch, tmp_path):
    arc = tv.world()
    f2 = tv.FORMS[1]                                     # late enough for 253 valid bars despite the gap
    lo = tv.SESSIONS.index(f2) - 62
    gap = set(tv.SESSIONS[lo - 80:lo - 10])                                       # over 60 days, before the window
    ohlc(arc.rows["ZQC.US"])
    add(arc, "RSH", "ZQH.US", [r for r in clone(arc.rows["ZQC.US"]) if r["date"] not in gap])
    rc, _ = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and dupc(elig(arc), f2, "MAIN")["exact"] == 1                    # continuity, not legal identity


def test_d5_a_reused_ticker_shares_no_session(monkeypatch, tmp_path):
    arc = tv.world()
    f1, f2 = tv.FORMS
    # one code, two issuers: the first ends before f1's window, the second starts after f1 - never both candidates
    cut = tv.SESSIONS.index(f1) - 70
    first = [r for r in arc.rows["ZQC.US"] if r["date"] < tv.SESSIONS[cut]]
    add(arc, "RSH", "ZQH.US", first)
    rc, _ = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and all(dupc(elig(arc), f, u)["shortlisted"] == 0 for f in tv.FORMS for u in ("MAIN", "WIDE"))


def test_d5_a_main_pair_is_not_joined_through_a_wide_name(monkeypatch, tmp_path):
    arc = tv.world()
    f1 = tv.FORMS[0]
    k = tv.SESSIONS.index(f1)
    head = set(tv.SESSIONS[k - 62:k - 49])                 # the window's first 13 sessions
    base = ohlc(arc.rows["ZQC.US"])
    # ZQH (tier 1) differs from ZQC on those 13 sessions only; ZQW (tier 2) lacks them and equals both elsewhere:
    # ZQC-ZQW and ZQW-ZQH are exact (50 shared), ZQC-ZQH mismatches - only the tier-2 name joins them
    add(arc, "RSH", "ZQH.US", clone(base, **{d: {"close": 33.0, "open": 33.0} for d in head}))
    add(arc, "RSW", "ZQW.US", [r for r in clone(base) if r["date"] not in head], tier=2)
    rc, _ = tv.run(monkeypatch, arc, tmp_path, "--write")
    e = elig(arc)
    main, wide = dupc(e, f1, "MAIN"), dupc(e, f1, "WIDE")
    assert rc == 0
    assert (main["shortlisted"], main["mismatched"], main["quarantined"]) == (1, 1, 0)   # D2: MAIN untouched
    assert (wide["exact"], wide["components"], wide["quarantined"]) == (2, 1, 3)


def test_d5_future_bars_never_change_an_earlier_formation(monkeypatch, tmp_path):
    arc = tv.world()
    f1 = tv.FORMS[0]
    add(arc, "RSH", "ZQH.US", clone(arc.rows["ZQC.US"]))
    rc, _ = tv.run(monkeypatch, arc, tmp_path, "--write")
    before = {k: v for k, v in elig(arc).items() if k[0] == f1}
    arc2 = tv.world()
    later = {d: {"close": 99.0} for d in tv.SESSIONS if d > f1}                    # the copy diverges after f1
    add(arc2, "RSH", "ZQH.US", clone(arc2.rows["ZQC.US"], **later))
    rc2, _ = tv.run(monkeypatch, arc2, tmp_path, "--write")
    after = {k: v for k, v in elig(arc2).items() if k[0] == f1}
    assert rc == rc2 == 0
    assert {k: (v["members"], v["counts"], v["clear"]) for k, v in before.items()} == \
        {k: (v["members"], v["counts"], v["clear"]) for k, v in after.items()}      # D3: only bars up to f1
    assert dupc(elig(arc2), tv.FORMS[1], "MAIN")["quarantined"] == 0                # f2 sees the divergence


def test_d5_the_shortlist_agrees_with_the_exhaustive_comparison():
    arc = tv.world()
    add(arc, "RSH", "ZQH.US", clone(arc.rows["ZQC.US"]))
    add(arc, "RSI", "ZQI.US", [dict(r, close=31.0) if r["date"] not in tv.FORMS else dict(r)
                               for r in arc.rows["ZQB.US"]], tier=2)
    for f in tv.FORMS:
        cs = [w for w in arc.windows(f) if w["reason"] == "candidate"]
        exhaustive = set()
        for a in cs:
            for b in cs:
                if a["security_id"] < b["security_id"]:
                    ob = {o["date"]: o for o in b["obs"]}
                    shared = [(o, ob[o["date"]]) for o in a["obs"] if o["date"] in ob]
                    if len(shared) >= 37 and any(x["date"] == f for x, _ in shared) and all(
                            x["close"] == y["close"] and x["volume"] == y["volume"] for x, y in shared):
                        exhaustive.add((a["security_id"], b["security_id"]))
        screened = {(r["s1"], r["s2"]) for r in arc.dup_pairs(f)
                    if r["mismatch"] == 0 and r["shared"] >= 37 and r["f_shared"]}
        assert screened == exhaustive and ("RSC", "RSH") in screened


def test_d5_the_query_joins_by_session_first():
    t = rv.rr.Tables("p", "d", tv.AT)
    sql = rv.sql_dup_pairs(t, "ri-20261218T000000Z-0000abcd", tv.LIST, tv.FORMS)
    assert "JOIN pick y ON y.security_id = sw.s2 AND y.k = x.k" in sql                # the session, not the values
    assert "a.close_f = b.close_f AND a.vol_f = b.vol_f AND a.security_id < b.security_id" in sql
    assert all(f"x.{c} != y.{c}" in sql for c in ("open", "high", "low", "close", "volume"))
    assert "portfolio" not in sql.lower() and "holding" not in sql.lower()            # D6: holdings untouched


# --------------------------------------------------------------------------- D6 (pair evidence, review of 68a46f81)
def dup_world():
    arc = tv.world()
    ohlc(arc.rows["ZQC.US"])
    add(arc, "RSH", "ZQH.US", clone(arc.rows["ZQC.US"]))
    return arc


def test_d6_the_pair_evidence_is_written_read_back_and_bound_to_the_run_row(monkeypatch, tmp_path, capsys):
    arc = dup_world()
    rc, rep = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0, capsys.readouterr().err
    assert [t for t, _ in arc.loads] == [rv.TABLE_SPLITS, rv.TABLE_ELIG, rv.TABLE_DUPS, rv.TABLE_RUNS]
    dups = arc.loads[2][1]
    assert len(dups) == 4                                               # two formations x MAIN and WIDE
    for r in dups:
        assert (r["s1"], r["s2"], r["classification"], r["priority"], r["component"]) == (
            "RSC", "RSH", "exact", "high", "RSC")
        assert (r["shared"], r["equal"], r["mismatch"], r["indeterminate"], r["f_shared"]) == (63, 63, 0, 0, True)
    run_row = arc.loads[3][1][0]
    assert run_row["dup_pairs_rows"] == 4
    assert run_row["dup_pairs_sha256"] == rv.rows_digest(dups, rv.DUP_FIELDS)
    assert "RSH" not in json.dumps(rep) and "RSH" not in capsys.readouterr().err        # private: counts only
    c = dupc(elig(arc), tv.FORMS[0], "MAIN")
    assert (c["components_high"], c["components_review"]) == (1, 0)


@pytest.mark.parametrize("fault", ["missing", "changed", "extra"])
def test_d6_a_pair_row_that_does_not_read_back_leaves_no_run_row(monkeypatch, tmp_path, fault):
    arc = dup_world()
    original = arc.query

    def query(sql):
        rows = original(sql)
        if rv.TABLE_DUPS in sql and "WHERE x.volume_run" in sql:
            if fault == "missing":
                rows = rows[1:]
            elif fault == "changed":
                rows[0] = dict(rows[0], priority="review")
            else:
                rows = rows + [dict(rows[0], s2="RSZ")]
        return rows

    arc.query = query
    rc, _ = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc != 0
    assert rv.TABLE_RUNS not in [t for t, _ in arc.loads]


def test_d6_a_run_without_duplicates_records_zero_pair_rows(monkeypatch, tmp_path):
    arc = tv.world()
    rc, _ = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and rv.TABLE_DUPS not in [t for t, _ in arc.loads]
    run_row = [rows for t, rows in arc.loads if t == rv.TABLE_RUNS][0][0]
    assert run_row["dup_pairs_rows"] == 0 and run_row["dup_pairs_sha256"] == rv.rows_digest([], rv.DUP_FIELDS)
