"""Regressions for ChatGPT's review of 984c5245 (HOLD, three P1 findings), under the frozen ZQ-26 acceptance scope.

Written by Claude, alongside ChatGPT's own file for this review (tests/test_v6_receipt_review_984c5245.py):
- provider and dispatch names are read as exact text through str's own operations: a text subclass is never
  stripped, lowered, compared or converted through its own methods, and any other value is refused;
- the admissible candidate is selected by exact names only;
- the legacy envelope's alias and row checks compare by identity or canonical digest, never by ==, and never
  hash or compare a key that is not exact text.
All symbols are invented (ZQ...).
"""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_77a7a7db import clean_env, pr

assert clean_env  # the fixture, imported for the tests below


class Trap(Exception):
    pass


def strict_text(calls):
    """A text subclass whose own methods record that they ran, then refuse."""

    def refuse(name):
        def method(self, *args, **kwargs):
            calls.append(name)
            raise Trap(name)
        return method

    names = ("strip", "rstrip", "lstrip", "lower", "upper", "__eq__", "__ne__", "__str__", "__len__", "__getitem__",
             "__iter__", "__contains__", "__bool__", "__format__", "encode", "split")
    attrs = {name: refuse(name) for name in names}
    attrs["__hash__"] = str.__hash__
    return type("Strict", (str,), attrs)


def test_short_name_reads_text_subclasses_in_place():
    calls = []
    Strict = strict_text(calls)
    assert pr._short_name(Strict("  FALLBACK_ERROR \n")) == "FALLBACK_ERROR"
    assert type(pr._short_name(Strict("  schema_only "))) is str
    assert pr._short_name(Strict("  schema_only "), strip=False) == "  schema_only "
    assert pr._short_name(Strict(" " * 5000 + "zq" + " " * 5000)) == "zq"
    assert pr._short_name(Strict("z" * 65)) == ""
    assert pr._short_name(Strict("z" * 64 + " q")) == ""
    assert pr._short_name(Strict("z" * 65), strip=False) == ""
    assert pr._short_name(Strict("   ")) == ""
    assert calls == []
    assert pr._short_name(None) == ""
    assert pr._short_name(7) is None and pr._short_name(True) is None     # not text: _names_fallback decides
    assert pr._short_name(object()) is None and pr._short_name(["schema_only"]) is None
    assert pr._short_name(b"schema_only") is None


def test_exact_name_never_runs_application_code():
    calls = []
    Strict = strict_text(calls)
    name = pr._exact_name(Strict("instrument_mode"))
    assert name == "instrument_mode" and type(name) is str
    assert pr._exact_name(None) is None
    assert pr._exact_name(Strict("z" * 65)) not in (None, "z" * 65)
    assert pr._exact_name(object()) != "instrument_mode"
    assert calls == []


@pytest.mark.parametrize("dispatch", ["schema_only", "analysis_wrapper_fail_soft"])
def test_classify_fallback_dispatch_subclass(dispatch):
    calls = []
    Strict = strict_text(calls)
    row = {"symbol": "ZQRA01.US", "data_provider": "eodhd", "overall_score": 71.0}
    assert pr._classify(row, Strict(dispatch), [], None, None)[0] == "fallback_row"
    assert calls == []


@pytest.mark.parametrize("provider", ["fallback_error", " Placeholder_No_Live_Data "])
def test_classify_fallback_provider_subclass(provider):
    calls = []
    Strict = strict_text(calls)
    row = {"symbol": "ZQRA02.US", "data_provider": Strict(provider), "overall_score": 71.0}
    assert pr._classify(row, "external_proxy", [], None, None)[0] == "fallback_row"
    assert calls == []


@pytest.mark.parametrize("value", [object(), b"eodhd", {"eodhd"}, ["eodhd", object()]])
def test_classify_refuses_unsupported_names(value):
    row = {"symbol": "ZQRA03.US", "data_provider": "eodhd", "overall_score": 71.0}
    assert pr._classify(row, value, [], None, None)[0] == "fallback_row"
    assert pr._classify(dict(row, data_provider=value), "external_proxy", [], None, None)[0] == "fallback_row"


@pytest.mark.parametrize("value", [["schema_only"], {"name": "schema_only"}, ("x", {"via": ["schema_only"]})])
def test_classify_structured_fallback_dispatch(value):
    row = {"symbol": "ZQRA0A.US", "data_provider": "eodhd", "overall_score": 71.0}
    assert pr._classify(row, value, [], None, None)[0] == "fallback_row"


@pytest.mark.parametrize("value", [{"name": "eodhd"}, ["eodhd", "yahoo"], {"name": " Fallback_Error "}])
def test_classify_structured_provider(value):
    row = {"symbol": "ZQRA0B.US", "data_provider": value, "overall_score": 71.0}
    fallback = isinstance(value, dict) and value["name"].strip().lower() == "fallback_error"
    # without evidence the row is unresolved; only an explicit fallback label makes it a fallback row
    assert pr._classify(row, "external_proxy", [], None, None)[0] == ("fallback_row" if fallback else "unresolved")


def test_names_fallback_bounds_and_types():
    names = pr.FALLBACK_PROVIDERS
    assert pr._names_fallback(None, names, True, True) is False
    assert pr._names_fallback(7, names, True, True) is False and pr._names_fallback(10 ** 5000, names, True, True) is False
    assert pr._names_fallback(2.5, names, True, True) is False and pr._names_fallback(True, names, True, True) is False
    assert pr._names_fallback({"fallback_error": 1}, names, True, True) is True      # a key names it too
    deep = "eodhd"
    for _ in range(pr.MAX_ENCODE_DEPTH):            # the scorer capture's own nesting limit
        deep = [deep]
    assert pr._names_fallback(deep, names, True, True) is False
    assert pr._names_fallback([deep], names, True, True) is None
    assert pr._names_fallback({"name": "eodhd", "stats": list(range(253))}, names, True, True) is False
    wide = [0] * pr.MAX_RECORD_RAW_BYTES             # each item costs at least one byte of a kept record
    assert pr._names_fallback(wide[:-1], names, True, True) is False
    assert pr._names_fallback(wide, names, True, True) is None
    assert pr._names_fallback([["x"] * 3, {"a": ("y", {"b": " fallback_error "})}], names, True, True) is True
    np = pytest.importorskip("numpy")
    assert pr._names_fallback(np.float64(1.5), names, True, True) is False
    assert pr._names_fallback(np.bytes_(b"x"), names, True, True) is None


def envelope(rows, keys):
    matrix = [[r.get(k) for k in keys] for r in rows]
    out = {"keys": keys, "row_objects": rows, "rows_matrix": matrix, "rows": matrix, "matrix": matrix}
    for alias in ("items", "records", "data", "quotes"):
        out[alias] = rows
    return out


def test_legacy_consistent_envelope():
    rows = [{"symbol": "ZQRA04.US", "overall_score": 70.0}, {"symbol": "ZQRA05.US", "overall_score": 64.5}]
    env = envelope(rows, ["symbol", "overall_score"])
    assert pr._legacy_inconsistencies(env) == []
    env["records"] = [dict(r) for r in rows]          # equal copies: same canonical content
    env["matrix"] = [list(m) for m in env["rows_matrix"]]
    assert pr._legacy_inconsistencies(env) == []
    env["data"] = [dict(rows[0]), dict(rows[1], overall_score=64.6)]
    assert pr._legacy_inconsistencies(env) == ["alias:data"]


def test_legacy_alias_values_never_compared_by_application_code():
    calls = []
    Strict = strict_text(calls)
    rows = [{"symbol": "ZQRA06.US", "top_factors": {Strict("a"): 1, Strict("b"): 2}}]
    env = envelope(rows, ["symbol", "top_factors"])
    env["items"] = [{"symbol": "ZQRA06.US", "top_factors": {Strict("a"): 1, Strict("b"): 2}}]
    reasons = pr._legacy_inconsistencies(env)
    assert calls == []
    # equal only by canonical digest; content the digest refuses (text-subclass keys) is a mismatch, never compared
    assert set(reasons) <= {"alias:items", "row:0"}


def test_legacy_row_keys_not_exact_text_are_never_looked_up():
    calls = []
    Strict = strict_text(calls)
    row = {Strict("symbol"): "ZQRA07.US", "overall_score": 70.0}
    env = envelope([{"symbol": "ZQRA07.US", "overall_score": 70.0}], ["symbol", "overall_score"])
    env["row_objects"] = [row]
    for alias in ("items", "records", "data", "quotes"):
        env[alias] = [row]
    assert pr._legacy_inconsistencies(env) == ["row:0"]
    assert calls == []


def test_legacy_envelope_keys_not_exact_text():
    calls = []
    Strict = strict_text(calls)
    rows = [{"symbol": "ZQRA08.US"}]
    env = envelope(rows, ["symbol"])
    env["keys"] = [Strict("symbol")]
    assert pr._legacy_inconsistencies(env) == ["keys", "row:0"]
    assert calls == []


def test_legacy_row_must_be_exact_dict():
    class Row(dict):
        def get(self, *args):
            raise Trap("get")

        def __getitem__(self, key):
            raise Trap("getitem")

    rows = [Row(symbol="ZQRA09.US")]
    env = envelope([{"symbol": "ZQRA09.US"}], ["symbol"])
    env["row_objects"] = rows
    for alias in ("items", "records", "data", "quotes"):
        env[alias] = rows
    assert pr._legacy_inconsistencies(env) == ["row:0"]


def test_candidate_selection_uses_exact_names():
    calls = []
    Strict = strict_text(calls)
    assert pr._exact_name(Strict("instrument_mode")) == "instrument_mode"
    assert pr._exact_name(Strict("external_proxy")) == "external_proxy"
    assert calls == []
