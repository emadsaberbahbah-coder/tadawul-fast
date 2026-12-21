"""The receipt's repeated work, fixed by result and by count, never by the clock (score v6, PR1 follow-up).

The registered budget for building, serializing and signing a 25-row receipt is 60 ms on the CI runner. On
2026-12-21 one run on a slow runner measured 61.8 ms (the 24th of 25 samples, all 25 near 60). Two things were done
more often than the receipt needs: each base list of the envelope was digested again for every alias it was compared
with, and every text was measured through a function call. These tests hold the change to the same receipt:
- the output section still equals digests taken directly from the envelope, in every shape;
- each base list and each matrix row is digested once;
- a digest is only reused for the part it was taken from;
- the size estimate gives the same decision at every boundary.
All symbols are invented (ZQ...).
"""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_77a7a7db import clean_env, pr

assert clean_env  # the fixture, imported for the tests below

KEYS = ["symbol", "name", "overall_score"]
ROW_ALIASES = ("items", "records", "data", "quotes")
MATRIX_ALIASES = ("rows", "matrix")


def rows_of(n=5):
    return [{"symbol": "ZQWO%02d.US" % i, "name": "Name %d \u2013 \u0633" % i, "overall_score": 60.0 + i} for i in range(n)]


def envelope(rows, copies=True):
    """A legacy envelope whose aliases are equal copies (as the route delivers them) or the same objects."""
    matrix = [[r.get(k) for k in KEYS] for r in rows]
    out = {"keys": list(KEYS), "headers": ["Symbol", "Name", "Score"], "row_objects": rows, "rows_matrix": matrix}
    for alias in ROW_ALIASES:
        out[alias] = [dict(r) for r in rows] if copies else rows
    for alias in MATRIX_ALIASES:
        out[alias] = [list(m) for m in matrix] if copies else matrix
    return out


def direct(env):
    """The output section's digests, each taken on its own from the envelope."""
    matrix, rows = list(env.get("rows_matrix") or []), list(env.get("row_objects") or [])
    return {"rows_matrix_sha256": pr.digest(matrix), "row_objects_sha256": pr.digest(rows),
            "envelope_sha256": pr.digest(env), "headers_sha256": pr.digest(list(env.get("headers") or [])),
            "keys_sha256": pr.digest(env["keys"]), "row_count": len(rows)}, \
        [pr.digest(matrix[i]) if i < len(matrix) and matrix[i] is not None else pr.sha256_hex(b"null")
         for i in range(len(rows))]


def changed_row(env):
    env["row_objects"][2]["overall_score"] = 1.0


def changed_matrix_cell(env):
    env["rows_matrix"][1][2] = 1.0


def changed_alias(env):
    env["quotes"][0]["name"] = "other"


def short_matrix(env):
    env["rows_matrix"] = env["rows_matrix"][:3]


def none_row(env):
    env["rows_matrix"][4] = None


def tuples(env):
    for name in ("row_objects", "rows_matrix") + ROW_ALIASES + MATRIX_ALIASES:
        env[name] = tuple(env[name])


def no_lists(env):
    env["row_objects"] = env["rows_matrix"] = None


ROWS_DIFFER = ["alias:" + a for a in ROW_ALIASES]
MATRIX_DIFFERS = ["alias:" + a for a in MATRIX_ALIASES]
SHORT = ["matrix_rows:3!=5"] + MATRIX_DIFFERS + ["row:3", "row:4"]


@pytest.mark.parametrize("change, with_copies, with_shared_objects", [
    (None, [], []),
    (changed_row, ROWS_DIFFER + ["row:2"], ["row:2"]),
    (changed_matrix_cell, MATRIX_DIFFERS + ["row:1"], ["row:1"]),
    (changed_alias, ["alias:quotes"], ["row:0"]),            # a shared row changes in the base list as well
    (short_matrix, SHORT, SHORT),
    (none_row, MATRIX_DIFFERS + ["row:4"], ["row:4"]),
    (tuples, [], []),
    (no_lists, MATRIX_DIFFERS + ROWS_DIFFER, MATRIX_DIFFERS + ROWS_DIFFER)])
@pytest.mark.parametrize("copies", [True, False])
def test_the_output_section_equals_digests_taken_directly(copies, change, with_copies, with_shared_objects):
    env = envelope(rows_of(), copies)
    if change is not None:
        change(env)
    section, rows, keys, cells = pr._output_section(env)
    expected, expected_cells = direct(env)
    assert {k: section[k] for k in expected} == expected
    assert cells == expected_cells
    assert section["shape"] == "legacy" and keys == KEYS and len(rows) == expected["row_count"]
    assert section["inconsistencies"] == (with_copies if copies else with_shared_objects)
    assert section["consistent"] is (not section["inconsistencies"])


def test_each_base_list_and_each_matrix_row_is_digested_once(monkeypatch):
    env = envelope(rows_of())
    base = {id(env["row_objects"]): "row_objects", id(env["rows_matrix"]): "rows_matrix"}
    base.update({id(m): "row %d" % i for i, m in enumerate(env["rows_matrix"])})
    whole = {pr.digest(env["row_objects"]): "rows", pr.digest(env["rows_matrix"]): "matrix"}
    taken, real = [], pr.digest

    def counting(value, memo=None):
        out = real(value, memo)
        taken.append((base.get(id(value)), whole.get(out)))
        return out

    monkeypatch.setattr(pr, "digest", counting)
    section = pr._output_section(env)[0]
    assert section["consistent"]
    names = [n for n, _ in taken if n]
    assert sorted(names) == sorted(base.values()), "a base part digested twice, or not at all"
    # the row content: once for the base list and once for each of its four aliases; the matrix: once and two aliases
    assert [w for _, w in taken].count("rows") == 1 + len(ROW_ALIASES)
    assert [w for _, w in taken].count("matrix") == 1 + len(MATRIX_ALIASES)


class ListKind(list):
    """Not an exact list: the alias checks read it as empty, the output section reads its members."""


@pytest.mark.parametrize("name", ["row_objects", "rows_matrix"])
def test_a_digest_is_not_reused_for_a_list_the_alias_checks_read_as_empty(name):
    env = envelope(rows_of())
    env[name] = ListKind(env[name])
    section, _, _, cells = pr._output_section(env)
    expected, expected_cells = direct(env)
    assert {k: section[k] for k in ("rows_matrix_sha256", "row_objects_sha256")} == {
        k: expected[k] for k in ("rows_matrix_sha256", "row_objects_sha256")}
    assert cells == expected_cells and not section["consistent"]


def test_a_digest_that_raises_is_not_kept_and_raises_again():
    taken = {}
    bad = [{1: "x", "a": object()}]
    for _ in range(2):
        with pytest.raises(Exception):
            pr._digest_once(taken, "row_objects", bad, None)
        assert taken == {}
    assert pr._digest_once(taken, "row_objects", [1], None) == pr.digest([1])
    assert pr._digest_once(taken, "row_objects", [2], None) == pr.digest([1]), "kept by the part's name"
    assert pr._digest_once(taken, "rows_matrix", [2], None) == pr.digest([2])


class Text(str):
    pass


TEXTS = ["", "a", "ZQWO01.US", 'quo"te', "back\\slash", "tab\t", "line\n", "nul\x00", "del\x7f", "caf\u00e9", "\u00a0",
         "\u0633\u0639\u0631", "\U0001f600", "\ud800", " " * 40, "x" * 5000]


def decided_at(value, total):
    """The estimate of value is exactly `total`: it fits that limit and no smaller one."""
    return pr._fits(value, total) and not pr._fits(value, total - 1)


@pytest.mark.parametrize("kind", [str, Text])
@pytest.mark.parametrize("text", TEXTS)
def test_the_size_estimate_of_a_text_is_unchanged_wherever_it_stands(text, kind):
    """The hot lines measure an exact text in place: the same number as _text_cost, as a member and as a key."""
    t = kind(text)
    cost = pr._text_cost(t)
    n = len(text)
    assert cost == (12 * n + 2 if not text.isascii() else n + 2 if text.isprintable() else 6 * n + 2)
    assert decided_at(t, cost)
    member = cost if kind is str else 8 + cost                          # a subclass waits on the stack first
    assert decided_at([t], 2 + 1 + 56 + 8 + member)
    assert decided_at([t, t, 1.5], 2 + 3 + 56 + 24 + 2 * member + 16)
    assert decided_at({t: None}, 2 + 2 + 64 + 40 + cost + 16)
    if kind is str:
        assert decided_at({"k": t}, 2 + 2 + 64 + 40 + 3 + cost)


# --- ChatGPT's requirements for this change (22 Dec 2026): reuse stays inside one envelope and one invocation, and
# every alias is still verified on its own -------------------------------------------------------------------------
@pytest.mark.parametrize("alias", ROW_ALIASES + MATRIX_ALIASES)
def test_one_divergent_alias_is_the_only_one_reported(alias):
    env = envelope(rows_of())
    if alias in ROW_ALIASES:
        env[alias][3]["name"] = "changed"
    else:
        env[alias][3][1] = "changed"
    assert pr._output_section(env)[0]["inconsistencies"] == ["alias:" + alias]


@pytest.mark.parametrize("name", ["row_objects", "rows_matrix"])
def test_a_second_invocation_reads_the_mutated_envelope(name):
    env = envelope(rows_of())
    first, _, _, first_cells = pr._output_section(env)
    if name == "row_objects":
        env[name][0]["overall_score"] = 99.5
    else:
        env[name][0][2] = 99.5
    second, _, _, second_cells = pr._output_section(env)
    expected, expected_cells = direct(env)
    assert second[name + "_sha256"] == expected[name + "_sha256"] != first[name + "_sha256"]
    assert second["envelope_sha256"] == expected["envelope_sha256"] != first["envelope_sha256"]
    assert second_cells == expected_cells and (second_cells != first_cells) is (name == "rows_matrix")
    assert first["consistent"] and not second["consistent"]


def test_two_envelopes_never_share_a_digest():
    one, two = envelope(rows_of(5)), envelope(rows_of(6))
    a, b = pr._output_section(one)[0], pr._output_section(two)[0]
    assert a["row_objects_sha256"] == pr.digest(one["row_objects"])
    assert b["row_objects_sha256"] == pr.digest(two["row_objects"]) != a["row_objects_sha256"]


def test_the_compact_shape_is_unchanged():
    rows = rows_of()
    env = {"response_shape": "market-objects.v1", "contract": {"keys": list(KEYS), "headers": ["A", "B", "C"]},
           "rows": rows}
    section, out, keys, cells = pr._output_section(env)
    assert section["shape"] == "market-objects.v1" and section["consistent"] and keys == KEYS and out == rows
    assert section["rows_sha256"] == pr.digest(rows) and section["envelope_sha256"] == pr.digest(env)
    assert cells == [pr.digest([r[k] for k in KEYS]) for r in rows]
