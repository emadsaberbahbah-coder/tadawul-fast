"""Synthetic formation and matched-universe probes for PR 1287 at 45b4e3e6.

Run in the checkout root with python -m pytest -q tests/test_paper_rank_review.py.
The rank tests require a matched symbol and consistent gross return in the
formation universe. Quarantine mismatches, or reconcile before this function.
"""
from datetime import timedelta
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import paper_recommendations as pr  # noqa: E402
import portfolio_evidence as pe  # noqa: E402

F, E, X = "2026-10-30", "2026-11-02", "2026-11-30"
S = "ZX0001.US"
CAL = pe.Calendar.from_config(pe.load_config()[0])


def pick():
    return {"symbol": S, "formation": F, "state": "closed", "gross": 0.10}


def test_exact_alignment_positive_control():
    rec = pick()
    result = pr.universe_rank([rec], {F: {S: 0.10, "ZX0002.US": -0.20, "ZX0003.US": -0.10}})
    assert result["closed_ranked"] == result["top_quartile"] == 1
    assert rec["universe_percentile"] == pytest.approx(2.5 / 3)


@pytest.mark.parametrize("missing", [{}, {S: None}, {S: -0.40}], ids=["absent", "unpriced", "conflicting"])
def test_withhold_a_rank_without_a_consistent_match(missing):
    rec = pick()
    pool = {"ZX0002.US": -0.20, "ZX0003.US": -0.10, **missing}
    try:
        result = pr.universe_rank([rec], {F: pool})
    except pr.Stop:
        return
    assert (result["closed_ranked"], result["closed_unranked"]) == (0, 1)
    assert rec.get("universe_percentile") is None and not result.get("top_quartile")


def test_capture_completeness_does_not_depend_on_later_weeks():
    t = CAL.close_at(F) + timedelta(hours=1)
    page = "Global_Markets"
    at_cut = {t: 100}
    later = {t + timedelta(days=d): 120 for d in (7, 14, 21)}
    def row(counts):
        return pr.memberships([(F, E)], CAL, {page: counts}, {(page, t): [S]}, CAL.close_at(X))[0]
    expected, actual = row(at_cut), row({**at_cut, **later})
    assert expected["status"] == "final"
    assert actual["status"] == expected["status"] and actual["names"] == expected["names"]


