"""PR 1301 review at 68a46f81. Synthetic observations and in-memory tables only.

Place next to test_research_volume.py and test_research_volume_duplicates.py.
Keep the SQL adapter consistent with the actual projections when changing them.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_volume_duplicates as td  # noqa: E402

tv, rv = td.tv, td.rv


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("TFB_RESEARCH_VOLUME", "on")

    def unexpected(*args, **kwargs):
        pytest.fail("Unexpected live access")

    monkeypatch.setattr(rv.ams, "make_session", unexpected)
    monkeypatch.setattr(rv.ams, "_default_opener", unexpected)


def archive(groups="00", missing=()):
    """Each group shares all five fields. Different groups differ only in open."""
    arc = tv.Archive([], [], [], [], {})
    for key, group in zip("ABCDE", groups):
        bars = td.ohlc(tv.series(tv.SESSIONS))
        for bar in bars:
            bar["open"] += int(group) / 10
        if key == "B" and missing:
            bars = [b for b in bars if b["date"] not in missing]
        td.add(arc, "RS" + key, "ZQ" + key + ".US", bars)
    arc.bound["accepted_bars"]["n"] = len(arc.rows)
    original = arc.query

    def query(sql):
        rows = original(sql)
        if "STRING_AGG(CONCAT(acc.symbol, ' ', acc.f.fetch_id)" in sql:
            rows[0]["n"] = len(arc.rows)
        return rows

    arc.query = query
    return arc


@pytest.mark.parametrize("variant", ["exact", "indeterminate", "mismatch", "distinct"])
def test_control_full_run(monkeypatch, tmp_path, variant):
    arc = archive()
    if variant in ("indeterminate", "mismatch"):
        for date in tv.FORMS:
            r = next(x for x in arc.rows["ZQB.US"] if x["date"] == date)
            r["open"] = None
            if variant == "mismatch":
                r["high"] += 0.125   # a known difference wins even with another field missing
    if variant == "distinct":
        for r in arc.rows["ZQB.US"]:
            r["volume"] += 1
    rc, rep = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and rep["complete"] and rep["recorded"]
    quarantined = variant in ("exact", "indeterminate")
    assert rep["clear"] is (not quarantined)
    for key, record in td.elig(arc).items():
        counts = json.loads(record["counts"])
        dup = counts["duplicates"]
        assert (len(json.loads(record["members"])), counts["contenders"]) == (
            (0, 2) if quarantined else (2, 0))
        assert dup["exact"] == int(variant == "exact")
        assert dup["indeterminate"] == int(variant == "indeterminate")
        assert dup["mismatched"] == int(variant == "mismatch")
        assert dup["shortlisted"] == int(variant != "distinct")


@pytest.mark.parametrize("fault", [
    "missing_flag", "false_flag", "bad_flag", "fewer_than_37", "below_intersection",
    "above_smaller_window", "omitted_pair",
])
def test_query_c_result_cannot_falsely_clear(monkeypatch, tmp_path, fault):
    # Inject a bad result at the query boundary. All underlying candidates and
    # published input receipts are identical to the good run. On the other
    # formation use a legitimate non-match so it cannot mask a false clear.
    f1, f2 = tv.FORMS
    missing = [tv.SESSIONS[tv.SESSIONS.index(f1) - 2]] if fault == "above_smaller_window" else []
    arc = archive(missing=missing)
    next(r for r in arc.rows["ZQB.US"] if r["date"] == f2)["high"] += 0.125
    source = arc.dup_pairs
    first, = source(f1)
    assert first["shared"] == first["equal"] == 63 - len(missing)
    assert first["f_shared"] is True
    touched = []

    def answer(f):
        rows = source(f)
        if f != f1:
            return rows
        touched.append(f)
        r, = rows
        if fault == "missing_flag":
            del r["f_shared"]
        elif fault == "false_flag":
            r["f_shared"] = "false"
        elif fault == "bad_flag":
            r["f_shared"] = "unknown"
        elif fault == "fewer_than_37":
            r.update(shared=36, equal=36)
        elif fault == "below_intersection":
            r.update(shared=62, equal=61, mismatch=1)  # both have 63 valid dates
        elif fault == "above_smaller_window":
            r.update(shared=63, equal=62, mismatch=1)  # second has only 62 valid dates
        elif fault == "omitted_pair":
            return []
        return rows

    arc.dup_pairs = answer
    rc, rep = tv.run(monkeypatch, arc, tmp_path, "--write")
    assert touched == [f1], "Update the query adapter to exercise the intended fault"
    if rc:
        assert not arc.loads
        return
    assert not rep["clear"], "A corrupted pair result cleared the whole run"
    for (day, _), row in td.elig(arc).items():
        if day == f1:
            assert row["clear"] is False


def decision(names, top, pair):
    dup = rv.screen_pairs([td.row(*pair, 63)], {x["security_id"]: 1 for x in names}, (1,))
    result = rv.decide_formation(names, (1,), top=top, dup=dup)
    assert not result["clear"] and result["contenders"] == 2
    primary = {x["security_id"] for x in result["members"]}
    assert not primary.intersection(pair)
    # Independent C ranking. No other unresolved input in these examples.
    selected = sorted(names, key=lambda x: (-x["median"], x["symbol"]))[:top]
    lost = primary - {x["security_id"] for x in selected}
    return result["counts"]["duplicates"]["could_displace"], len(lost)


@pytest.mark.parametrize("limit,expected", [(1, 1), (2, 2), (3, 1), (4, 0)])
def test_displacement_counts_members_actually_lost(limit, expected):
    names = [tv.cand(k, v) for k, v in zip("ABCD", [100, 90, 800, 800])]
    got, displaced = decision(names, limit, ("C", "D"))
    assert displaced == expected
    assert got == displaced


def test_no_member_can_be_displaced_from_an_empty_selection():
    got, displaced = decision([tv.cand(k, 100) for k in "AB"], rv.TOP, ("A", "B"))
    assert got == displaced == 0


def test_alphabetical_tie_at_the_actual_cutoff():
    names = [tv.cand(f"A{i:04d}", 100000) for i in range(rv.TOP)]
    names.extend(tv.cand(k, 100000) for k in ("Y", "Z"))
    got, displaced = decision(names, rv.TOP, ("Y", "Z"))
    assert got == displaced == 0


def test_component_priority_is_reported_separately_from_pair_priority():
    # All pairs inside ABC and DE are candidates. Both inputs have two high
    # and two review pairs. High edges are in one component vs both.
    def counts(ns):
        rows = [td.row(a, b, n) for (a, b), n in zip(("AB", "AC", "BC", "DE"), ns)]
        screen = rv.screen_pairs(rows, {x: 1 for x in "ABCDE"}, (1,))
        d = rv.decide_formation([tv.cand(x, 100) for x in "ABCDE"], (1,), dup=screen)
        c = d["counts"]["duplicates"]
        assert (c["high"], c["review"], c["components"]) == (2, 2, 2)
        return c

    assert counts((50, 50, 37, 37)) != counts((50, 37, 37, 50))


def test_published_private_evidence_distinguishes_different_pairings(monkeypatch, tmp_path):
    # The same four identities, identical medians, no members, two distinct
    # pairings. Only the raw opens differ between these synthetic worlds.
    def read(groups, expected):
        arc = archive(groups)
        pairs = {(r["s1"], r["s2"]) for r in arc.dup_pairs(tv.FORMS[0]) if r["equal"] == 63}
        assert pairs == expected
        rc, rep = tv.run(monkeypatch, arc, tmp_path, "--write")
        assert rc == 0 and rep["recorded"] and not rep["clear"]
        assert all("RS" + s not in json.dumps(rep) for s in "ABCD")
        # Ignore run-specific timestamps and IDs. Allow a private table or
        # private fields on the eligibility rows. The public report is excluded.
        return sorted(json.dumps([table, {k: v for k, v in row.items()
                                          if k not in ("volume_run", "decided_at", "report", "report_sha256")}],
                                 sort_keys=True)
                      for table, rows in arc.loads for row in rows)

    left = read("0011", {("RSA", "RSB"), ("RSC", "RSD")})
    right = read("0101", {("RSA", "RSC"), ("RSB", "RSD")})
    assert left != right, "Two different sets of quarantined pairs left identical private evidence"
