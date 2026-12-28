"""31_Final_Decision_Column (the FINAL DECISION column on Top_10_Investments, Portfolio_Decision and My_Portfolio;
since 1.3.0 the two Holding_Read columns on Portfolio_Decision; since 1.4.0 the two
Trial_Labels columns on both pages; since 1.5.0 [ONE-WORD] the main page marks the engine's research against the
plan; since 1.7.0 [FEED-GUARD] no page shows a decision that is no longer today's, and an engine ticket never reads
as an order): run the native harness (the REAL Apps Script source in a vm) so the whole-suite CI job collects it."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_fdc_v100_final_decision_column.js"


def node_binary():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "",
                      "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_fdc_v100_final_decision_column_native_harness():
    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().endswith("PASS 38/38"), result.stdout[-2000:]
