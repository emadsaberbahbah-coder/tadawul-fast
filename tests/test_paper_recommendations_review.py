"""Synthetic P1 lifecycle checks. Place in tests/ and run with pytest.

All archive reads and writes use an in-memory double. The two-run test's
double should evolve with the query interface if persistence is introduced.
"""
import datetime as dt
import json
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import archive_symbol_deep as archive  # noqa: E402
import capture_safety as safety  # noqa: E402
import paper_recommendations as paper  # noqa: E402
import portfolio_evidence as portfolio  # noqa: E402

CAL = portfolio.Calendar.from_config(portfolio.load_config()[0])
DATES = CAL.sessions("2026-10-30", "2026-12-17")
FORMS = portfolio.formations(DATES, paper.FIRST_FORMATION)
PAGE = "Global_Markets"
LABEL = "PAPER.US"
FIRST = CAL.close_at(FORMS[0][0]) + dt.timedelta(hours=2)
SECOND = CAL.close_at(FORMS[1][0]) + dt.timedelta(hours=2)
DAY = "2026-12-18T07:37:00+00:00"


def bars(symbol, *, start=DATES[0], skip=None):
    return [{"symbol": symbol, "date": d, "volume": 0 if d == skip else 100,
             "open": 100, "close": 100, "adj_close": 100} for d in DATES if d >= start]


@pytest.fixture
def replay(monkeypatch, tmp_path):
    monkeypatch.setenv("TFB_PAPER_RECS", "on")
    monkeypatch.setattr(archive, "ensure_table", lambda *args, **kwargs: None)
    stored = {paper.TABLE_EPISODES: [], paper.TABLE_RUNS: []}

    def simulate(deep, *, research=(), lose_episodes=False, now=DAY, captures=(FIRST,), labels=(FIRST,)):
        out = tmp_path / "report.json"
        episodes = []
        clock = dt.datetime.fromisoformat(now)
        completed = safety.last_completed_session(clock)

        def fake_query(session, project, location, sql, label):
            if "SELECT DISTINCT source_page" in sql:
                return [{"source_page": PAGE, "captured_at": t} for t in captures]
            if "INVESTABLE" in sql:
                return [{"source_page": PAGE, "captured_at": t, "symbol": LABEL} for t in labels]
            if "symbol_bars_daily" in sql:
                return [r for r in deep if r["date"] <= completed]
            if "research_" in sql:
                return [r for r in research if r["date"] <= completed]
            for table in (paper.TABLE_EPISODES, paper.TABLE_RUNS):
                if table in sql:
                    return [r.copy() for r in stored[table]]
            raise AssertionError(sql)

        def fake_load(session, project, dataset, location, table, day, rows, *args, **kwargs):
            if lose_episodes and table == paper.TABLE_EPISODES:
                return 0
            stored[table].extend(r.copy() for r in rows)
            if table == paper.TABLE_EPISODES:
                episodes.extend(rows)
            return len(rows)

        monkeypatch.setattr(safety, "query_all", fake_query)
        monkeypatch.setattr(archive, "load", fake_load)
        code = paper.main(["--write", "--out", str(out)], session=object(), now_fn=lambda: clock)
        if lose_episodes:
            return code, stored
        assert code == 0
        return episodes, json.loads(out.read_text())

    return simulate


def test_unfilled_does_not_reserve_a_holding(replay):
    deep = bars(LABEL, skip="2026-11-02") + bars("SPY.US") + bars("RSP.US")
    rows, rep = replay(deep, captures=(FIRST, SECOND), labels=(FIRST, SECOND))
    assert [(r["entry"], r["state"]) for r in rows] == [("2026-11-02", "unfilled"), ("2026-11-09", "closed")]
    assert rep["reselected"] == 0


def test_closed_holding_duration_stops_at_exit(replay):
    rows, _ = replay(bars(LABEL) + bars("SPY.US") + bars("RSP.US"))
    assert rows[0]["exit"] == "2026-11-30"
    assert rows[0]["weeks_held"] == 4


def test_benchmark_need_only_cover_matched_endpoints(replay):
    rows, _ = replay(bars(LABEL) + bars("SPY.US", start="2026-11-02") + bars("RSP.US"))
    assert rows[0]["spy"] == pytest.approx(0.0)


def test_paired_win_rate_discloses_its_denominator_or_is_withheld():
    # Only the winner is matched. No unqualified 100% win rate for two observations.
    recs = [{"state": "closed", "net": .12, "spy": .01, "excess_spy": .11},
            {"state": "closed", "net": -.50}]
    report = paper.report([], recs, DATES[-1])
    assert report["closed"]["n"] == 2
    assert report["closed"]["mean_net"] == pytest.approx(-.19)
    summary = " ".join(paper.summary(report))
    if "100%" in summary:
        assert re.search(r"(?i)(?:1\s*/\s*2|1 of 2|n\s*=\s*1|1 paired|1 matched|paired\D{0,4}1)", summary), summary


def test_closed_outcome_survives_rotation_out_of_deep_table(replay):
    bench = bars("SPY.US") + bars("RSP.US")
    prior, first = replay(bars(LABEL) + bench, now="2026-12-17T07:37:00+00:00")
    assert prior[0]["state"] == "closed" and first["closed"]["n"] == 1
    current, second = replay(bench)
    assert current[0]["state"] == "closed"
    assert current[0]["net"] == pytest.approx(prior[0]["net"])
    assert second["closed"]["n"] == 1


def test_overdue_recommendation_is_not_pending_if_all_prices_are_missing(replay):
    rows, _ = replay([])
    assert rows[0]["state"] == "no_bars"


def test_preopen_provisional_candidate_is_not_yet_counted(replay):
    # The latest pre-open capture can change before Monday's open.
    deep = bars(LABEL) + bars("SPY.US") + bars("RSP.US")
    _, saturday = replay(deep, now="2026-10-31T07:37:00+00:00")
    sunday = FIRST + dt.timedelta(days=2)
    _, tuesday = replay(deep, now="2026-11-03T07:37:00+00:00", captures=(FIRST, sunday))
    assert saturday["recommendations"] == tuesday["recommendations"] == 0


def test_usable_close_does_not_require_an_open():
    raw = bars(LABEL)
    raw[-1].update(open=None, close=123, adj_close=123)
    series = paper.Bars(raw)
    assert series.open_at(DATES[-1]) is None
    assert series.last_close(DATES[-1]) == (DATES[-1], 123)


def test_exact_entry_and_exit_available_in_one_alternative_series(replay):
    # Neither source explicitly reports a zero-volume day. The deep source is truncated.
    # Proposed fallback for replay, chosen by coverage, with no cross-source price ratio.
    deep = [r for r in bars(LABEL) if r["date"] < "2026-11-30"]
    deep += bars("SPY.US") + bars("RSP.US")
    full = bars(LABEL)
    for r in full:
        r.update(open=50, close=50, adj_close=50)
    rows, _ = replay(deep, research=full)
    assert rows[0]["state"] == "closed"
    assert rows[0]["source"] == "research"
    assert rows[0]["gross"] == pytest.approx(0)


def test_no_completed_run_for_missing_episode_write(replay):
    deep = bars(LABEL) + bars("SPY.US") + bars("RSP.US")
    code, saved = replay(deep, lose_episodes=True)
    assert code != 0 and not saved[paper.TABLE_RUNS]


def test_complete_control_reselection_keeps_original_expiry(replay):
    deep = bars(LABEL) + bars("SPY.US") + bars("RSP.US")
    rows, rep = replay(deep, captures=(FIRST, SECOND), labels=(FIRST, SECOND))
    assert len(rows) == 1 and rows[0]["state"] == "closed"
    assert rows[0]["exit"] == "2026-11-30" and rep["reselected"] == 1
    assert rows[0]["net"] == pytest.approx(0.997 / 1.003 - 1.0)
