"""The receipt's identity guard must cover every row name the scorer can read (ZQ-26; reviews of ea130f03 and fd2d0d94).

The inventory is derived from the scorer's source itself: every string literal, or module constant holding
one, passed to _get, _get_float or a .get call or tested with `in` / `not in`, and every list or tuple of
three or more lower-case names, in compute_scores and in every function it reaches, including the functions
it reaches through imports from other core modules (core.financial_units.margin_value reads MARGIN_UNIT_KEY).
A name the scorer starts reading later, directly or through a helper, fails this test until the guard covers it.
"""
import ast
import re
from pathlib import Path

from core import producer_receipt as pr

CORE = Path(__file__).resolve().parent.parent / "core"
SCORING = CORE / "scoring.py"
_NAME = re.compile(r"[A-Za-z0-9_]+")
_LOWER = re.compile(r"[a-z_][a-z0-9_]*")


def _module_level(tree):
    """Module-level statements, the bodies of module-level try statements included (guarded imports)."""
    out = []
    for node in tree.body:
        out.append(node)
        if isinstance(node, ast.Try):
            out.extend(node.body + node.orelse + node.finalbody)
            for handler in node.handlers:
                out.extend(handler.body)
    return out


_MODULES = {}


def _module(path):
    """(function definitions, module string constants, imported names -> (module path, name)) of one module."""
    if path in _MODULES:
        return _MODULES[path]
    tree = ast.parse(path.read_text(encoding="utf-8"))
    defs = {n.name: n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    consts, imports = {}, {}
    for node in _module_level(tree):
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) \
                and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            consts[node.targets[0].id] = node.value.value
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) \
                and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            consts[node.target.id] = node.value.value
        elif isinstance(node, ast.ImportFrom) and node.module:
            target = CORE / (node.module.split(".")[-1] + ".py")
            if node.module.split(".")[0] in ("core", node.module) and target.is_file():
                for alias in node.names:
                    imports.setdefault(alias.asname or alias.name, (target, alias.name))
    _MODULES[path] = (defs, consts, imports)
    return _MODULES[path]


def _text(node, path):
    """A string literal, or a name bound to a module string constant (in this module or imported into it)."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        _defs, consts, imports = _module(path)
        if node.id in consts:
            return consts[node.id]
        if node.id in imports:
            target, name = imports[node.id]
            return _module(target)[1].get(name)
    return None


def _scorer_reads():
    reach, todo = set(), [(SCORING, "compute_scores")]
    while todo:
        path, name = todo.pop()
        defs, _consts, imports = _module(path)
        if (path, name) in reach or name not in defs:
            continue
        reach.add((path, name))
        for n in ast.walk(defs[name]):
            if isinstance(n, ast.Name):
                if n.id in defs:
                    todo.append((path, n.id))
                elif n.id in imports:
                    todo.append(imports[n.id])
    keys = set()
    for path, name in reach:
        node = _module(path)[0][name]
        # in the scorer's own module every such read counts (as before); in a helper module only the reads
        # of the row itself (the function's first parameter), not of the records nested in it
        row_arg = node.args.args[0].arg if path != SCORING and node.args.args else None
        for n in ast.walk(node):
            if isinstance(n, ast.Call):
                f = n.func
                fn = f.id if isinstance(f, ast.Name) else (f.attr if isinstance(f, ast.Attribute) else None)
                on_row = path == SCORING or (isinstance(f, ast.Attribute) and isinstance(f.value, ast.Name)
                                             and f.value.id == row_arg)
                if fn in ("_get", "_get_float", "get") and on_row:
                    keys.update(v for v in (_text(a, path) for a in n.args) if v is not None)
            if isinstance(n, ast.Compare) and isinstance(n.left, ast.Name) and len(n.ops) == 1 \
                    and isinstance(n.ops[0], (ast.In, ast.NotIn)) and isinstance(n.comparators[0], ast.Name) \
                    and (path == SCORING or n.comparators[0].id == row_arg):
                v = _text(n.left, path)          # a named key tested for presence in the row (not a substring)
                if v is not None:
                    keys.add(v)
            if isinstance(n, (ast.List, ast.Tuple)) and len(n.elts) >= 3 and all(
                    isinstance(e, ast.Constant) and isinstance(e.value, str) for e in n.elts):
                values = [e.value for e in n.elts]
                if all(_LOWER.fullmatch(v) for v in values):
                    keys.update(values)
    return {name for _path, name in reach}, {k for k in keys if _NAME.fullmatch(k)}


def test_scorer_entry_point_is_found():
    reach, keys = _scorer_reads()
    assert "compute_scores" in reach and len(reach) > 10
    assert {"roe", "returnOnEquity", "warnings", "target_price", "data_sources", "ai_confidence"} <= keys
    assert {"margin_value", "margin_unit_valid"} <= reach          # reached through the import
    assert "_margin_unit_basis" in keys                             # read through MARGIN_UNIT_KEY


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
