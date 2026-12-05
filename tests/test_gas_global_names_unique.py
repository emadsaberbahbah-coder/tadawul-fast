"""tests/test_gas_global_names_unique.py - one global name, one meaning, across the Apps Script files.

Every .gs file of the bound project shares one global scope: a later top-level function or variable declaration
with the same name replaces the earlier one, and which one wins depends on the order of the files in the project.
The deep audit of 5 Dec 2026 found tfbAutomaticYieldPoint_ declared in 02_Core.gs (returns an object) and in
11_Manual_Refresh_Coordinator.gs (returns true/false), so the automatic refresh's yield to a manual refresh depended
on the file order (fixed in 11_Manual_Refresh_Coordinator.gs v1.1.1).

  G1  no top-level name is declared twice, except the reviewed duplicates below
  G2  the reviewed duplicates that must stay identical are identical
  G3  tfbAutomaticYieldPoint_ is declared once, in 02_Core.gs, and returns an object
"""
from __future__ import annotations

import collections
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GAS = ROOT / "apps_script"

# Reviewed duplicates (deep audit, 5 Dec 2026). A new duplicate fails G1.
REVIEWED = {
    # identical bodies in both files (G2 keeps them identical)
    "_isCandlestickFieldHeader_": "identical in 13_AutoRefresh.gs and 99_Diag.gs",
    "_isScoringErrorsHeader_": "identical in 13_AutoRefresh.gs and 99_Diag.gs",
    # same behaviour: the 12_Diagnostics.gs runner logs and calls the 03_Schema.gs helper
    "diagnoseSchemaContractStatus": "03_Schema.gs delegates; 12_Diagnostics.gs wraps with logging",
    # the same column-letter algorithm twice in one file
    "dp2ColLetter_": "two equivalent definitions in 27_Decision_Pages_v2.gs",
    # 01_Menu.gs fallbacks that call the first available installer; 13_AutoRefresh.gs's call the same installers
    "menuConfigureAutoStartSchedule_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
    "menuFireAutoRefreshNow_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
    "menuInstallAutoRefreshTrigger_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
    "menuRemoveAutoRefreshTrigger_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
    "menuRunCompletenessAuditNow_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
    "menuShowAutoRefreshStatus_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
    "menuToggleAuditAfterRefresh_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
    "menuToggleAutoResumeOnOpen_": "01_Menu.gs fallback / 13_AutoRefresh.gs",
}
MUST_STAY_IDENTICAL = ("_isCandlestickFieldHeader_", "_isScoringErrorsHeader_")

_STR = re.compile(r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\"|`(?:\\.|[^`\\])*`")


def _top_level(path: Path):
    """(kind, name, line) for each top-level function and var/let/const declaration of one file."""
    text = path.read_text(encoding="utf-8")
    text = re.sub(r"/\*.*?\*/", lambda m: "\n" * m.group(0).count("\n"), text, flags=re.S)
    out, depth = [], 0
    for ln, line in enumerate(text.split("\n"), 1):
        code = re.sub(r"(?<!:)//.*$", "", _STR.sub("''", line.replace("\\{", "").replace("\\}", "")))
        if depth == 0:
            m = re.match(r"\s*function\s+([A-Za-z_$][\w$]*)\s*\(", code)
            if m:
                out.append(("function", m.group(1), ln))
            m = re.match(r"\s*(?:var|let|const)\s+([A-Za-z_$][\w$]*)\s*=", code)
            if m:
                out.append(("var", m.group(1), ln))
        depth = max(0, depth + code.count("{") - code.count("}"))
    return out


def _declarations():
    seen = collections.defaultdict(list)
    for path in sorted(GAS.glob("*.gs")):
        for kind, name, ln in _top_level(path):
            seen[name].append((path.name, ln, kind))
    return seen


def _function_text(file_name: str, line: int) -> str:
    lines = (GAS / file_name).read_text(encoding="utf-8").split("\n")[line - 1:]
    out, depth, started = [], 0, False
    for raw in lines:
        out.append(raw)
        code = _STR.sub("''", raw.replace("\\{", "").replace("\\}", ""))
        depth += code.count("{") - code.count("}")
        started = started or "{" in code
        if started and depth <= 0:
            break
    return re.sub(r"\s+", " ", "\n".join(out)).strip()


def test_g0_every_file_parses_back_to_the_top_level():
    for path in sorted(GAS.glob("*.gs")):
        text = re.sub(r"/\*.*?\*/", lambda m: "\n" * m.group(0).count("\n"), path.read_text(encoding="utf-8"), flags=re.S)
        depth = 0
        for line in text.split("\n"):
            code = re.sub(r"(?<!:)//.*$", "", _STR.sub("''", line.replace("\\{", "").replace("\\}", "")))
            depth = max(0, depth + code.count("{") - code.count("}"))
        assert depth == 0, "%s: the brace count ends at depth %d, so later declarations would be missed" % (path.name, depth)


def test_g1_no_new_duplicate_global_names():
    dup = {name: places for name, places in _declarations().items() if len(places) > 1}
    unexpected = {name: places for name, places in dup.items() if name not in REVIEWED}
    assert not unexpected, "top-level names declared more than once across apps_script/*.gs: %r" % unexpected
    assert len(_declarations()) > 2000                       # the parse sees the whole project


def test_g2_reviewed_identical_duplicates_stay_identical():
    decl = _declarations()
    for name in MUST_STAY_IDENTICAL:
        bodies = {_function_text(f, ln) for f, ln, kind in decl[name] if kind == "function"}
        assert len(bodies) == 1, "%s differs between its declarations: %r" % (name, decl[name])


def test_g3_the_yield_point_has_one_declaration_returning_an_object():
    decl = _declarations()["tfbAutomaticYieldPoint_"]
    assert [(f, kind) for f, _, kind in decl] == [("02_Core.gs", "function")]
    body = _function_text("02_Core.gs", decl[0][1])
    assert "return { yield: false" in body and "yield: true" in body
    coordinator = (GAS / "11_Manual_Refresh_Coordinator.gs").read_text(encoding="utf-8")
    assert "function tfbCoordinatorYieldPoint_(label)" in coordinator
    assert "return tfbCoordinatorYieldPoint_(boundaryLabel || label);" in coordinator
    # the callers that read .yield get the object version
    core = (GAS / "02_Core.gs").read_text(encoding="utf-8")
    assert "var pre = tfbAutomaticYieldPoint_(label || 'automatic-refresh');" in core and "if (pre.yield) {" in core
