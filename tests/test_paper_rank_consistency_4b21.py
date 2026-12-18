"""The comparison population includes the pick once. A pick cannot beat itself."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import paper_recommendations as pr  # noqa: E402


@pytest.mark.parametrize("delta", [0.0, 5e-7, -5e-7])
def test_matched_pick_has_at_least_half_a_tie_and_cannot_beat_itself(delta):
    f, s = "2026-10-30", "ZQX.US"
    rec = {"formation": f, "symbol": s, "gross": 0.10 + delta, "state": "closed"}
    pool = {s: 0.10, "ZXY.US": -0.10 if delta >= 0 else 0.20, "ZXX.US": 0.0 if delta >= 0 else 0.30}
    result = pr.universe_rank([rec], {f: pool})
    if result["closed_ranked"] == 0 and delta:
        assert result["closed_unranked"] == 1
        return
    expected = (2.5 if delta >= 0 else 0.5) / len(pool)
    assert rec["universe_percentile"] == pytest.approx(expected)
