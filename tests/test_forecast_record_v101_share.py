#!/usr/bin/env python3
"""
tests/test_forecast_record_v101_share.py - forecast_record 1.0.1
================================================================
The view divides Delivered % by Promised % whenever the promise is above zero; a band whose mean promise is a
hundredth of a point showed ratios in the hundreds. The page leaves the cell blank under 0.10 points.

    S1  shown_share: the threshold, missing and unreadable promises
    S2  the page: only that cell changes, the row count and every other cell stay
    S3  version, pin, lane; the view is not touched and nobody else reads the column
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from scripts import forecast_record as fr

ROOT = Path(__file__).resolve().parents[1]


def row(promised, share, **more):
    d = {"market": "M", "horizon": "1W", "band": "low", "period": "all", "low_to_pp": 0.01, "mid_to_pp": 0.02,
         "promise_from_pp": 0.0, "promise_to_pp": 0.01, "calls": 59, "symbols": 12, "days": 40,
         "first_call": "2026-07-21", "last_call": "2026-10-07", "scored_through": "2026-11-11",
         "promised_pp": promised, "delivered_pp": -2.39, "share_of_promise": share, "rose_pct": 35.6,
         "index_symbol": "IDX", "index_pp": -0.8, "excess_pp": -1.59, "beat_pct": 39.0,
         "reading": "lost money", "suffixes": "XX"}
    d.update(more)
    return d


# ----------------------------------------------------------------------------- S1
@pytest.mark.parametrize("promised,share,want", [
    (0.01, -309.51, None), (0.0, None, None), (0.09, 12.0, None), (0.099, 3.0, None),
    (0.10, 0.5, 0.5), (0.1, -1.25, -1.25), (3.89, -0.008, -0.008), (8.84, 0.147, 0.147),
    ("0.01", 38.107, None), ("3.89", 0.5, 0.5), (None, 2.0, None), ("", 2.0, None), ("n/a", 2.0, None),
    (float("nan"), 2.0, None), (-0.5, None, None), (5.0, None, None),
])
def test_s1_shown_share(promised, share, want):
    got = fr.shown_share({"promised_pp": promised, "share_of_promise": share})
    assert got == want
    assert fr.MIN_PROMISE_PP == 0.10
    assert fr.shown_share({}) is None


# ----------------------------------------------------------------------------- S2
def test_s2_only_that_cell_changes():
    col = fr.HEAD.index("Share Of Promise")
    tiny, real = row(0.01, -309.51), row(3.89, -0.008, market="N", band="all")
    page = fr.page_rows([tiny, real], "2026-11-10 10:00")
    body = [r for r in page if len(r) == fr.WIDTH and r != fr.HEAD]
    by = {r[0]: r for r in body}
    assert by["M"][col] == "" and by["N"][col] == -0.008
    for r, src in ((by["M"], tiny), (by["N"], real)):
        for i, (_, key, kind) in enumerate(fr.COLUMNS):
            if i != col:
                assert r[i] == fr.cell_value(src[key], kind), key        # every other cell as the view gave it
    assert by["M"][fr.HEAD.index("Promised %")] == 0.01 and by["M"][fr.HEAD.index("Delivered %")] == -2.39
    assert by["M"][fr.HEAD.index("Excess %")] == -1.59 and by["M"][fr.HEAD.index("Reading")] == "lost money"
    # the same number of rows, the same header, in the same place: the Daily Plan reads this table
    assert page.index(fr.HEAD) == 5 and len(page) == 6 + 2 + 2
    how = page[2][0]
    assert "Share Of Promise their ratio, left blank where the promise is under 0.10 points" in how


def test_s2_the_values_seen_on_the_live_page_are_gone():
    col = fr.HEAD.index("Share Of Promise")
    rows = [row(0.01, v, market="M%d" % i) for i, v in enumerate((-309.51, 194.074, 234.602, 38.107, 18.913))]
    page = fr.page_rows(rows, "2026-11-10 10:00")
    assert [r[col] for r in page if len(r) == fr.WIDTH and r != fr.HEAD] == [""] * 5


# ----------------------------------------------------------------------------- S3
def test_s3_version_pin_lane_and_scope():
    doc = fr.__doc__ or ""
    assert fr.__version__ in ("1.0.1", "1.0.2") and "v1.0.1 (2026-12-13)" in doc and "v1.0.0 (2026-11-28)" in doc      # 1.0.2: the build line says the row count and the keys' digest; the share is as it was
    assert "MIN_PROMISE_PP" in doc and "shown_share" in doc
    assert '("forecast_record", "%s", "forecast record")' % fr.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert re.search(r"\n\s+tests/test_forecast_record_v101_share\.py \\\n", ci)
    view = (ROOT / "sql/bigquery/152_v_forecast_record.sql").read_text(encoding="utf-8")
    assert "ROUND(IF(g.promised > 0, g.delivered / g.promised, NULL), 3) AS share_of_promise" in view   # untouched
    for path in sorted((ROOT / "scripts").glob("*.py")):
        if path.name != "forecast_record.py":
            assert "share_of_promise" not in path.read_text(encoding="utf-8"), path.name
            assert "Share Of Promise" not in path.read_text(encoding="utf-8"), path.name
