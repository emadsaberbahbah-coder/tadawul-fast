#!/usr/bin/env python3
"""
tests/conftest.py
================================================================================
Pytest shared configuration and fixtures for Tadawul Fast Bridge.
================================================================================
Emad Bahbah -- Tadawul Fast Bridge

Auto-loaded by pytest before any test in tests/ runs. Single source of truth for:
  - sys.path bootstrap (tests can import core/, routes/, integrations/, etc.)
  - environment variable defaults for the test process
  - shared fixtures used across multiple test files

Why this file exists
--------------------
- FIX: tests previously scattered between repo root and tests/ caused
       inconsistent pytest discovery. Centralizing here ensures pytest finds
       and configures every test the same way regardless of invocation cwd.
- FIX: tests calling FastAPI routes used to 401 because REQUIRE_AUTH defaults
       to true. We force open-mode + auth-off here so route tests don't need
       real tokens.
- FIX: providers used to occasionally try real network I/O during unit tests
       depending on import order. We set DISABLE_NETWORK_AT_IMPORT so any
       provider checking that flag stays offline.

Notes
-----
- Production env vars on Render are NOT affected -- os.environ.setdefault only
  sets a value if it isn't already present.
- Add new fixtures below as the test suite grows. The _StubEngine pattern
  currently inlined inside test_schema_alignment.py belongs here long-term.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

# =============================================================================
# Path bootstrap
# =============================================================================
# Ensures `from core import ...`, `from routes import ...`, `from integrations
# import ...` etc. resolve correctly when pytest is invoked from any directory
# (repo root, tests/, CI runner, IDE test runners).
_REPO_ROOT = Path(__file__).resolve().parent.parent
_REPO_ROOT_STR = str(_REPO_ROOT)
if _REPO_ROOT_STR not in sys.path:
    sys.path.insert(0, _REPO_ROOT_STR)

# 2026-10-11: several suites import the shared helper by its bare module name
# (`from decision_evidence_fixtures import ...`). That only resolved when an
# earlier file in the same process had put tests/ on sys.path itself
# (test_ob_quote_evidence.py, test_ob_portfolio_certification.py), so
# test_ob_board_funding.py and test_ob_research_diversify.py failed to collect
# when run alone or in a different order, and one collection error aborts a whole
# CI pytest step.
# Appending tests/ here gives every order the import path the forward order
# already had; the bare name keeps resolving to the same single module object.
_TESTS_DIR_STR = str(Path(__file__).resolve().parent)
if _TESTS_DIR_STR not in sys.path:
    sys.path.append(_TESTS_DIR_STR)


# =============================================================================
# Test environment defaults
# =============================================================================
# Auth / open mode -- route tests should not need real X-APP-TOKEN values.
os.environ.setdefault("TFB_OPEN_MODE", "true")
os.environ.setdefault("OPEN_MODE", "true")
os.environ.setdefault("REQUIRE_AUTH", "false")
os.environ.setdefault("TFB_REQUIRE_AUTH", "false")

# Environment markers
os.environ.setdefault("APP_ENV", "testing")
os.environ.setdefault("TFB_APP_ENV", "testing")

# Logging -- keep test output clean
os.environ.setdefault("LOG_LEVEL", "WARNING")
os.environ.setdefault("LOG_JSON", "false")

# Network safety -- providers that respect this flag will not hit external
# APIs (Yahoo, EODHD, Finnhub, Argaam, Tadawul) during unit tests.
os.environ.setdefault("DISABLE_NETWORK_AT_IMPORT", "true")
os.environ.setdefault("PROVIDERS_OFFLINE_MODE", "true")

# Engine init -- defer heavy bootstrapping during tests
os.environ.setdefault("INIT_ENGINE_ON_BOOT", "false")
os.environ.setdefault("DEFER_ROUTER_MOUNT", "false")

# Performance budgets -- relax for slower CI machines
os.environ.setdefault("TFB_TEST_SCORE_BUDGET_MS", "200")


# =============================================================================
# Shared fixtures (add as needed)
# =============================================================================
@pytest.fixture(autouse=True)
def _restore_policy_environment():
    """Legacy batteries may set policies directly; each test owns its changes.

    WHY (WP-11): whole-suite discovery must not let one test's off/enforce
    settings become another test's defaults. This also restores removed keys.
    Tests that use monkeypatch retain pytest's normal fixture teardown order.
    """
    with patch.dict(os.environ):
        yield


# 2026-11-15 (portfolio_actions 1.18.0 [CUSTODY-TIER], default enforce): the
# suites below were written for the v1.15-v1.17 protective contract ("a row
# without a certified packet is BLOCK") and prove TFB_PF_CUSTODY_TIER=off is
# that contract unchanged. The tier itself is tested in
# tests/test_pf_custody_tier.py. Every test also starts without a custody
# receipt left in the imported module by an earlier test.
_PF_PROTECTIVE_CONTRACT_SUITES = frozenset({
    "test_portfolio_action_reconciliation", "test_portfolio_reconciliation_route",
    "test_pf_research_view_p06", "test_portfolio_actions",
})


@pytest.fixture(autouse=True)
def _pf_custody_tier_scope(request, monkeypatch):
    module = sys.modules.get("core.analysis.portfolio_actions")
    if module is not None and hasattr(module, "_CUSTODY_RECEIPT"):
        monkeypatch.setattr(module, "_CUSTODY_RECEIPT", None)
    name = getattr(getattr(request, "module", None), "__name__", "")
    if name.rsplit(".", 1)[-1] in _PF_PROTECTIVE_CONTRACT_SUITES:
        monkeypatch.setenv("TFB_PF_CUSTODY_TIER", "off")
    yield


# 2026-12-25 (the freeze of O1): see tests/registry_draft.py. While the registry of the repository is a draft this does nothing.
@pytest.fixture(scope="session")
def _registry_of_the_tests(tmp_path_factory):
    import registry_draft
    if json.loads(registry_draft.PATH.read_text(encoding="utf-8"))["status"] == "draft":
        return None
    root = tmp_path_factory.mktemp("registry_draft")
    (root / "config").mkdir()
    (root / "config" / registry_draft.PATH.name).write_text(registry_draft.text(), encoding="utf-8")
    return root


@pytest.fixture(autouse=True)
def _registry_is_a_draft(_registry_of_the_tests, monkeypatch):
    """A test that names a registry of its own - another root, another path - reads that one."""
    if _registry_of_the_tests is not None:
        from scripts import decision_receipt
        read, name, home = decision_receipt.registry_stamp, decision_receipt.REGISTRY, decision_receipt.ROOT
        monkeypatch.setattr(decision_receipt, "registry_stamp", lambda root=home: read(_registry_of_the_tests if root == home and decision_receipt.REGISTRY == name else root))
    yield


# opportunity_builder 1.31.0 [CAP-NO-NEW-MONEY] defaults to enforce. These suites were written before it and use
# invented names whose 12-month forecasts sit above the 34% line (50-60%); their contracts (sizing, research
# diversification, the board-funding route) are pinned with the rule off. tests/test_ob_cap_no_new_money.py tests
# the rule. Several of these suites clear every TFB_OPP_* variable in their own fixtures, so the reader itself is
# pinned rather than the environment.
_OB_PRE_CAP_RULE_SUITES = frozenset({
    "test_board_funding_route", "test_ob_conviction_sizing", "test_ob_research_diversify", "test_ob_risk_sizing",
})


@pytest.fixture(autouse=True)
def _ob_cap_rule_scope(request, monkeypatch):
    name = getattr(getattr(request, "module", None), "__name__", "")
    if name.rsplit(".", 1)[-1] in _OB_PRE_CAP_RULE_SUITES:
        module = sys.modules.get("core.analysis.opportunity_builder")
        if module is None:
            import importlib
            module = importlib.import_module("core.analysis.opportunity_builder")
        monkeypatch.setattr(module, "_env_cap_no_new_money", lambda: "off")
    yield


# 2026-12-04: the opportunity builder writes the age of every quote at the time of a build (freshness_detail.age_min
# to 0.1 minute, the gate text "live Nm old", trust_detail.age_hours to 0.1 hour), so two builds of one input
# disagree whenever a rounding step of an age falls between them. tests/test_ob_cash_floor_pct.py::test_t7_idempotent
# failed that way on one of two whole-suite runs of one commit, and six more tests compared two builds the same way.
# During a test the builder's clock therefore stands still at the instant the test began.
# - A test that needs another clock installs its own: monkeypatch.setattr(builder, "datetime", ...).
# - The hold goes through the test's own `monkeypatch`, the one such tests use. One undo list then puts everything
#   back in reverse order and ends at the real clock. A hold released by this fixture itself would be released
#   BEFORE monkeypatch undoes the test's clock (monkeypatch is set up first, by the fixtures above), and that undo
#   would then put the held clock back for good: every later test would read a clock that stopped minutes ago, and
#   the builder rejects a quote stamped more than 60 seconds ahead of its clock.
# - A quote that a test stamps later is ahead of the held clock by the test's own run time, within those 60 seconds.
# - A builder module that is not loaded yet when a test starts is not held for that test.
# - 2026-12-22: the evidence a module stamped at import gets the time of the test first (refresh_observed), so a test
#   gives the same result whether its module runs one minute or one hour after collection.
@pytest.fixture(autouse=True)
def _ob_clock_held(request, monkeypatch):
    if "decision_evidence_fixtures" in sys.modules and getattr(request, "module", None) is not None:
        sys.modules["decision_evidence_fixtures"].refresh_observed(request.module)
    module = sys.modules.get("core.analysis.opportunity_builder")
    if module is not None and hasattr(module, "datetime"):
        from decision_evidence_fixtures import held_clock
        monkeypatch.setattr(module, "datetime", held_clock(module.datetime))
    yield


# Example placeholder -- uncomment and expand when shared fixtures are needed:
#
# import pytest
#
# @pytest.fixture(scope="session")
# def repo_root() -> Path:
#     """Absolute path to the repository root."""
#     return _REPO_ROOT
#
# @pytest.fixture
# def stub_engine():
#     """Lightweight engine stub for route tests that don't need live data."""
#     from tests._stubs import StubEngine  # extract from test_schema_alignment
#     return StubEngine()
