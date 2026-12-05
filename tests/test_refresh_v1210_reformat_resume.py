"""05_Refresh.gs v1.21.0 [REFORMAT-RESUME] and 01_Menu.gs v2.20.4: run the native harness (the REAL Apps Script source in a vm, the v1.20.0 file
rebuilt through tests/js/refresh_history.js for the golden negative) so the whole-suite CI job collects it."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_refresh_v1210_reformat_resume.js"


def node_binary():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "", "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_refresh_v1210_reformat_resume_native_harness():
    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().endswith("PASS 10/10"), result.stdout[-2000:]
