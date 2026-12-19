"""Offline B1 review at e3543e8d. Run from tests/ beside the d0b4c415 review file.

The positive integration case calls the production formatting functions on
synthetic inputs. No service, workflow, real symbol or credential is used.
"""
from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
for path in (ROOT, ROOT / "tests", ROOT / "scripts"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import test_v6_bind_publication_review_d0b4c415 as old  # noqa: E402
from scripts import v6_bind_publication as vb  # noqa: E402


@pytest.fixture
def from_sync(monkeypatch):
    from scripts import run_dashboard_sync as sync

    w = old.World()
    monkeypatch.setenv("GITHUB_RUN_ID", old.SRC)
    monkeypatch.setenv("TFB_SYNC_STATUS_TRUTH", "1")
    monkeypatch.setenv("TFB_SYNC_STATUS_FRESH_MIN", "95")
    monkeypatch.setenv("TFB_SYNC_FETCHFAIL_TRUTH", "off")
    monkeypatch.setattr(sync, "_status_ts_str", lambda: old.STAMP)
    for page in vb.PAGES:
        meta = dict(requested=2, fetched_origin=2, fresh_lineage_known=True,
                    acquisition_known=True, acquired_fresh=2, rb_status="MATCH")
        task = SimpleNamespace(sheet_name=page, status="success", rows_written=2,
                               rows_failed=0, symbols_requested=2, _stamp_meta=meta)
        msg = sync._status_stamp_row(page, task, len(w.grids[page][0]))
        state, coverage = sync._uv_page_state(task)
        assert (msg[2], state, coverage) == ("SUCCESS", "OK", 100.0)
        w.status(page)[:10] = msg
        w.status(page)[12] = f"{state} | cov={coverage} | run={old.SRC} | {old.STAMP}"
    return w


def test_healthy_producer_output_is_accepted(from_sync):
    res = from_sync.bind()
    assert res["publication_verified"] is True, res["evidence"]
    assert len(res["pages"]) == 8 and len(res["rows"]) == 8
    assert res["bound"] is False
    assert res["scorer_verified"] is None and res["common_vintage_verified"] is None


def test_page_success_is_not_a_feed_token():
    w = old.World()
    w.status()[12] = w.status()[12].replace("OK |", "SUCCESS |")
    assert w.bind()["publication_verified"] is not True


def test_a_failed_writer_stamp_is_still_refused(from_sync):
    from_sync.status()[2] = "FAILED"
    assert from_sync.bind()["publication_verified"] is not True


def test_original_format_control():
    res = old.World().bind()
    assert res["publication_verified"] is True
    assert res["diagnostics"]["scored"] == 8


@pytest.mark.parametrize("field", [1, 12], ids=["column_B", "feed"])
def test_offset_minutes_must_be_valid_before_conversion(field):
    w = old.World()
    # fromisoformat can silently turn +02:60 into +03:00.
    w.status()[field] = w.status()[field].replace("+03:00", "+02:60")
    assert "+02:60" in w.status()[field]
    assert w.bind()["publication_verified"] is not True


@pytest.mark.parametrize("tab", [old.PF, old.TOP])
def test_rerun_cannot_inherit_yesterdays_cockpit(tab):
    w = old.World(attempt=2)
    w.grids[tab][1][1] = w.grids[tab][1][1].replace("2026-12-18", "2026-12-17")
    receipt = vb.awaiter.surface_receipt(w.grids[tab])
    assert receipt["consumed_run"] == old.SRC and receipt["state"] == "OK"
    assert receipt["run_riyadh"].startswith("2026-12-17")
    assert w.bind()["publication_verified"] is not True


def test_both_reads_stably_lost_the_score_columns():
    w = old.World()
    assert w.status()[7] == 7
    w.grids[old.GM] = [row[:2] for row in w.grids[old.GM]]
    assert w.bind()["publication_verified"] is not True


def test_same_width_but_missing_the_score_header():
    w = old.World()
    w.grids[old.GM][0][2] = "Unrelated"
    assert w.bind()["publication_verified"] is not True


def test_short_data_row_with_omitted_trailing_blank_is_valid():
    w = old.World()
    w.grids[old.GM][1].pop()
    assert w.bind()["publication_verified"] is True


def manifest(w):
    res = w.bind()
    assert res["publication_verified"] is True, res["evidence"]
    tables = vb.rows_of(res, code_sha="c" * 40, recorded=w.now())
    return tables[vb.TABLE_RUNS][0]["manifest_sha256"]


def test_identical_evidence_and_clocks_have_identical_manifests():
    assert manifest(old.World()) == manifest(old.World())


@pytest.mark.parametrize("changed", ["feed", "message", "writer_interval"])
def test_manifest_commits_to_the_evidence_used_for_publication(changed):
    # Independent stable runs, identical deterministic clocks. Only one
    # item of valid supporting evidence is different across the two.
    w = old.World()
    if changed == "feed":
        w.status()[12] = w.status()[12].replace("cov=100.0", "cov=99.0")
    elif changed == "message":
        w.status()[3] += " fresh=2"
    else:
        w.proof["jobs"][1]["started_at"] = "2026-12-18T03:29:00Z"
    assert manifest(w) != manifest(old.World())
