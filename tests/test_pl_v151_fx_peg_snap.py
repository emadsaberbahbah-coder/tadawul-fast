"""21_Portfolio_Ledger v1.5.1 (active lots at the 3.75 USD peg, consistency_check C6): run the native harness
(the REAL Apps Script source in a node vm) so the whole-suite CI job collects it, and pin the C6 rule it serves."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_pl_v151_fx_peg_snap.js"


def _node():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "", "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_pl_v151_native_harness():
    node = _node()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().endswith("PASS 7/7"), result.stdout[-2000:]


def test_c6_rule_is_the_peg_the_ledger_now_uses():
    src = (ROOT / "scripts" / "consistency_check.py").read_text(encoding="utf-8")
    assert '"C6": "USD is valued at the 3.75 peg on every page."' in src
    gs = (ROOT / "apps_script" / "21_Portfolio_Ledger.gs").read_text(encoding="utf-8")
    assert "var PL_FX_PEG_STATIC = { USD: 3.75, SAR: 1 };" in gs
