"""21_Portfolio_Ledger v1.5.2 (pounds are not pence; no dividend on the ex-date): run the native harness
(the REAL Apps Script source in a node vm) so the whole-suite CI job collects it."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_pl_v152_gbp_exdate.js"


def _node():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "", "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_pl_v152_native_harness():
    node = _node()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().startswith("PASS") and "FAIL" not in result.stdout, result.stdout[-2000:]


def test_ledger_fx_key_matches_python_subunit_rule():
    """The Python side keeps GBp apart from GBP (core/data_engine_v2._pf_fx_key); the ledger must too."""
    gs = (ROOT / "apps_script" / "21_Portfolio_Ledger.gs").read_text(encoding="utf-8")
    assert "map[plCcyKey_(ccy)] = rate;" in gs
    assert "map[ccy.toUpperCase()] = rate;" not in gs
