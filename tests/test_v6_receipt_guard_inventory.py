"""The receipt's identity guard must cover every row name the scorer can read (ZQ-26, round 26).

The inventory is derived from core/scoring.py itself: every string literal passed to _get, _get_float or a
.get call, and every list or tuple of three or more lower-case names, in compute_scores and in every module
function it reaches. A name the scorer starts reading later fails this test until the guard covers it.
"""
import ast
import re
from pathlib import Path

from core import producer_receipt as pr

SCORING = Path(__file__).resolve().parent.parent / "core" / "scoring.py"
_NAME = re.compile(r"[A-Za-z0-9_]+")
_LOWER = re.compile(r"[a-z_][a-z0-9_]*")


def _scorer_reads():
    tree = ast.parse(SCORING.read_text(encoding="utf-8"))
    defs = {n.name: n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    reach, todo = set(), ["compute_scores"]
    while todo:
        name = todo.pop()
        if name in reach or name not in defs:
            continue
        reach.add(name)
        todo.extend(n.id for n in ast.walk(defs[name]) if isinstance(n, ast.Name) and n.id in defs)
    keys = set()
    for name in reach:
        for n in ast.walk(defs[name]):
            if isinstance(n, ast.Call):
                f = n.func
                fn = f.id if isinstance(f, ast.Name) else (f.attr if isinstance(f, ast.Attribute) else None)
                if fn in ("_get", "_get_float", "get"):
                    keys.update(a.value for a in n.args if isinstance(a, ast.Constant) and isinstance(a.value, str))
            if isinstance(n, (ast.List, ast.Tuple)) and len(n.elts) >= 3 and all(
                    isinstance(e, ast.Constant) and isinstance(e.value, str) for e in n.elts):
                values = [e.value for e in n.elts]
                if all(_LOWER.fullmatch(v) for v in values):
                    keys.update(values)
    return reach, {k for k in keys if _NAME.fullmatch(k)}


def test_scorer_entry_point_is_found():
    reach, keys = _scorer_reads()
    assert "compute_scores" in reach and len(reach) > 10
    assert {"roe", "returnOnEquity", "warnings", "target_price", "data_sources", "ai_confidence"} <= keys


def test_every_scorer_read_is_guarded():
    _reach, keys = _scorer_reads()
    import core.data_engine_v2  # noqa: F401  (the settlement source fields come from the engine)

    guarded = set(pr._source_fields())
    assert guarded, "the guard has no names"
    missing = sorted(keys - guarded)
    assert not missing, missing


def test_guard_changes_with_any_scorer_read():
    _reach, keys = _scorer_reads()
    import core.data_engine_v2  # noqa: F401

    base = {"symbol": "ZQGL00.US", "current_price": 10.0}
    g0 = pr._source_digest(base)
    assert g0 is not None
    for key in sorted(keys - {"symbol", "current_price"}):
        assert pr._source_digest(dict(base, **{key: 1.5})) != g0, key


def test_guard_streams_long_values():
    import core.data_engine_v2  # noqa: F401

    long_text = {"symbol": "ZQGL00.US", "name": "x" * 3_000_000}
    long_bytes = {"symbol": "ZQGL00.US", "name": b"y" * 3_000_000}
    assert pr._source_digest(long_text) is not None
    assert pr._source_digest(long_bytes) is not None
    assert pr._source_digest(long_text) != pr._source_digest(dict(long_text, name="x" * 2_999_999 + "z"))
