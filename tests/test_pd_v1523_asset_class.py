"""10_My_Portfolio v1.5.23 [ASSET-CLASS] (a position whose IBKR capture omits its asset class still links to its row,
so Portfolio_Decision does not show that holding BLOCK): run the native harness (the REAL Apps Script source in a vm;
the v1.5.22 base rebuilt from tests/js/pd_edits_v1523.json, SHA-256 pinned) so the whole-suite CI job collects it.
Mirrors tests/test_pd_v1522_total_return.py."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_pd_v1523_asset_class.js"


def node_binary():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "",
                      "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_pd_v1523_asset_class_native_harness():
    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().endswith("PASS 5/5"), result.stdout[-2000:]
    assert "mutants killed 4/4" in result.stdout, result.stdout[-2000:]


def test_the_python_capture_reader_never_needed_the_asset_class():
    """The Python pages (Daily Plan, Today Action Plan) read the same capture without the field."""
    src = (ROOT / "scripts" / "ibkr_capture.py").read_text(encoding="utf-8")
    assert "asset_class" not in src
