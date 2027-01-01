"""selection_arms 1.1.3: a name that the engine's market hold took from the page is not a contradiction.

The registry leaves the market-hold gate out of the live rule. When the US reads "weak" the engine demotes every US row that is
still INVESTABLE to WATCHLIST with the Block Reason "Market on hold: ...", so the page labels none of them while the rule still
labels them. Only such names are left out of the comparison; every other difference still stops the run. Invented symbols."""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))

import selection_arms as x  # noqa: E402
from test_selection_arms import PROTO, REG, RULE, raw  # noqa: E402
from test_selection_arms import group as _group  # noqa: E402


def group(n):
    return _group(n, overall_score=75.0)                                     # over the rule's floor of 70

HOLD = "Market on hold: US weak as of 2026-12-31 (SPY 1.2% under its 50-day mean)"


def rows_with(names, reasons, page="Global_Markets"):
    out = raw("2026-12-31", names, page)
    for r in out:
        r["block_reason"] = reasons.get(r["symbol"])
    return out


def week(reasons, n=6):
    names = group(n)
    got = x.weekly_names(rows_with(names, reasons), {}, PROTO)["2026-12-31"]
    return got, {s for s, v in got.items() if x.has_label(v, RULE)}


def told(symbols):
    return [(s, "GM") for s in sorted(symbols)]


def test_the_rule_labels_the_invented_names():
    _got, rule = week({})
    assert len(rule) == 6                                                    # the fixture's names all pass the live rule


def test_every_name_held_and_no_label_on_the_page_is_the_same():
    got, rule = week({s: HOLD for s in group(6)})
    assert all(v[x.HELD] for v in got.values())
    assert x.same_labels(got, REG, told(()))                                # the hold took every label: no contradiction
    assert not x.same_labels(got, REG, told(rule))                          # a held name the page still labels: contradiction


def test_only_held_names_are_excused():
    names = group(6)
    held = set(sorted(names)[:3])
    got, rule = week({s: HOLD for s in held})
    free = rule - held
    assert x.same_labels(got, REG, told(free))
    assert not x.same_labels(got, REG, told(free - {sorted(free)[0]}))      # a name that is not held and lost its label still stops it
    assert not x.same_labels(got, REG, told(free | {"ZZ9.US"}))             # a label the rule does not give still stops it


def test_another_block_reason_is_not_a_hold():
    got, rule = week({s: "Selection gate: consensus 9.0% under 15%" for s in group(6)})
    assert not any(v[x.HELD] for v in got.values())
    assert not x.same_labels(got, REG, told(()))
    assert x.same_labels(got, REG, told(rule))
    for text in (None, "", "market on hold: lower case", " Market on hold: spaced", 7):
        assert x.market_held(text) is (isinstance(text, str) and text.strip().startswith("Market on hold:"))


def test_the_block_reason_is_in_no_digest_and_makes_no_conflict():
    names = group(4)
    plain = raw("2026-12-31", names)
    held = rows_with(names, {s: HOLD for s in names})
    assert x.rows_digest(plain) == x.rows_digest(held)                      # the week's pinned digest is untouched
    two = held + rows_with({s: n for s, n in names.items()}, {})            # the same page gives each name twice, held and not held
    got = x.weekly_names(two, {}, PROTO)["2026-12-31"]
    assert not any(v["conflict"] for v in got.values())                     # a Block Reason alone makes no conflict
    assert all(v[x.HELD] for v in got.values())                             # the page labels a name only when every row is labelled


def test_the_rollback_gives_the_old_check(monkeypatch):
    got, _rule = week({s: HOLD for s in group(6)})
    monkeypatch.setenv("TFB_SELECTION_ARMS_HOLD_AWARE", "off")
    assert not x.same_labels(got, REG, told(()))
    monkeypatch.setenv("TFB_SELECTION_ARMS_HOLD_AWARE", "on")
    assert x.same_labels(got, REG, told(()))


def test_the_query_reads_the_block_reason_beside_the_rows():
    sql = x.sql_rows("p", "d", [("2026-12-31", "Global_Markets", "2026-12-31T21:40:00Z")])
    assert "CAST(v.block_reason AS STRING) AS block_reason" in sql and x.__version__ == "1.1.3"
