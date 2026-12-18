"""Synthetic data only. Run from project root with python -m pytest."""
import hashlib
import json
from datetime import datetime, timedelta

import pytest
from openpyxl import Workbook

from scripts.selection_outcome_check import (
    AuditError, HEADER, MARKER, analyze, audit, main,
)


def row(i, roi=5.0, *, yes=True, source="group-a", offset=0, **changes):
    day = datetime(2024, 1, 1, 10) + timedelta(days=offset)
    due = day + timedelta(days=30)
    end = due + timedelta(days=max(0, 7 - due.weekday()) if due.weekday() >= 5 else 0)
    close = end.date().isoformat() + "T21:00:00+00:00"
    witness = {
        "schema": "tfb.outcome-price.v1", "requested_horizon": "1M",
        "calendar": "XNYS", "intended_horizon_days": 30, "state": "MATURED",
        "quote_kind": "source_quote", "target_session": end.date().isoformat(),
        "quote_session": end.date().isoformat(), "quote_asof": close,
        "target_session_close": close, "target_at": due.isoformat() + "+03:00",
        "price": 100 + roi, "realized_roi_pp": roi, "roi_basis": "ok",
        "target_schema": {"horizon": "1M", "roi_unit": "percent_points"},
        "target_achieved_at_horizon": roi >= 4,
    }
    witness.update(changes)
    return {
        "Record ID": f"private-id-{i}", "Symbol": f"ZZTEST{i}.US", "Horizon": "1M",
        "Date Recorded (Riyadh)": day, "Entry Price": 100, "Origin Tab": source,
        "Target ROI %": 4, "Status": "matured", "Realized ROI %": roi,
        "Notes": "prefix | " + MARKER + " " + json.dumps(witness),
        "Entry Final Action": "INVEST", "Entry Selected": "YES" if yes else "NO",
    }


def run(*rows):
    return analyze(enumerate(rows, 2))


def export(tmp_path, *rows):
    path = tmp_path / "private-data.xlsx"
    book = Workbook()
    ws = book.active
    ws.title = "Performance_Log"
    ws.append(["Example"])
    fields = list(reversed(HEADER))
    ws.append(fields)
    for r in rows:
        ws.append([r[k] for k in fields])
    book.save(path)
    book.close()
    return path


def test_peer_rows_counted_once_and_dates_weighted_separately():
    p = run(row(1, 8), row(2, 2), row(3, 4, yes=False), row(4, 6, yes=False),
            row(5, -5, offset=1), row(6, 1, yes=False, offset=1))["matched"]
    assert p["selected_matched"] == p["other_rows_matched"] == 3
    assert p["matched_groups"] == 2
    assert p["above_peer_mean"] == 1
    assert p["groups_with_best_including_ties"] == 1
    assert p["other_pct"] == pytest.approx(11 / 3)
    assert p["gap_pp"] == -2 and p["equal_day_gap_pp"] == -3


def test_source_mix_reversal_same_selected_observations():
    a = run(row(1, -2), row(2, -4, yes=False), row(3, 10, yes=False, source="b"),
            row(4, -10, source="c"), row(5, -10, source=""))
    assert a["matched"]["selected_matched"] == 3
    assert a["same_origin"]["selected_matched"] == 1
    assert a["same_origin"]["gap_pp"] == 2
    assert a["all_origins_same_selected_subset"]["gap_pp"] == -5
    assert a["all_origins_same_selected_subset"]["selected_pct"] == -2


def test_no_pseudo_matches_from_unknown_sources_or_distinct_dates():
    r = run(row(1, source=""), row(2, source="", yes=False), row(3, offset=1))
    assert r["matched"]["selected_unmatched"] == 1
    assert r["same_origin"]["selected_matched"] == 0
    assert r["same_origin"]["gap_pp"] is None


def test_match_actual_end_not_later_processing_day():
    end = "2024-02-01"
    stamp = end + "T21:00:00+00:00"
    delayed = row(2, yes=False, quote_session=end, target_session=end,
                  target_session_close=stamp, quote_asof=stamp)
    result = run(row(1), delayed)
    assert result["unselected"]["calls"] == 1
    assert result["matched"]["selected_matched"] == 0


@pytest.mark.parametrize("changes", [
    {"quote_session": "2024-02-01"}, {"quote_asof": "2024-01-31T20:00:00Z"},
    {"target_at": "2024-01-10T16:00:00Z"}, {"price": 90},
    {"requested_horizon": "3M"}, {"realized_roi_pp": "NaN"},
    {"quote_kind": "historical_daily_close", "hist_bar_date": "2024-01-17"},
    {"quote_kind": "historical_daily_close"},
    {"quote_asof": "2024-01-31T04:30:00Z", "target_session_close": "2024-01-31T04:30:00Z"},
    {"quote_session": "2024-07-19", "target_session": "2024-07-19",
     "target_session_close": "2024-07-19T20:00:00Z", "quote_asof": "2024-07-19T20:00:00Z"},
    {"realized_roi_pp": True}, {"state": "OPEN"}, {"roi_basis": "unknown"},
])
def test_bad_control_cannot_supply_a_match(changes):
    result = run(row(1), row(2, yes=False, **changes))
    assert result["matched"]["gap_pp"] is None
    assert sum(result["exclusions"]["NO"].values()) == 1
    assert result["status"] == "insufficient_matched_data"


def test_unknown_flags_pending_and_noninvest_are_separate():
    r = run(row(1), {**row(2), "Entry Selected": None},
            {**row(3), "Status": "active"}, {**row(4), "Entry Final Action": "WATCH"},
            {**row(5), "Horizon": "1W"}, {**row(6), "Symbol": "ZZ.EXAMPLE"})
    counts = r["us_1m"]
    assert counts["matured"] == 3 and counts["invest"] == 2
    assert counts["not_matured_invest_yes"] == counts["outside_invest_yes"] == 1
    assert counts["invest_flag_unknown"] == 1
    assert r["unselected"]["calls"] == 0


def test_invalid_selected_count_visible_missing_controls_never_imputed():
    r = run(row(1), row(2, yes=False), {**row(3), "Notes": ""},
            {**row(4), "Notes": MARKER + " {"}, {**row(5), "Notes": MARKER * 2})
    assert r["status"] == "partial_selected_coverage"
    assert r["us_1m"]["invest_yes"] == 4 and r["selected"]["calls"] == 1
    assert sum(r["exclusions"]["YES"].values()) == 3


def test_duplicate_mature_symbol_day_even_under_different_id_stops():
    with pytest.raises(AuditError, match="symbol-day"):
        run(row(1), {**row(2, yes=False), "Symbol": "zztest1.us"})
    with pytest.raises(AuditError, match="record ID"):
        run(row(1), row(1))


def test_adjusted_returns_and_target_denominators():
    result = run(row(1, -3, roi_basis="adjust", price=200),
                 row(2, 5, target_schema=None), row(3, 6, target_achieved_at_horizon=False),
                 row(4, 4), row(5, 4, yes=False))
    s = result["selected"]
    assert s["calls"] == 4 and s["adjusted_rows"] == 1
    assert s["target_known"] == 2 and s["target_met_at_end"] == 1
    assert s["actual_same_target_rows_pct"] == .5
    assert s["positive"] == 3


def test_empty_inputs_null_not_zero():
    result = run()
    assert result["status"] == "insufficient_matched_data"
    assert result["selected"]["mean_pct"] is None
    assert result["selected"]["target_met_at_end"] is None


def test_export_read_only_private_aggregate_output(tmp_path, capsys):
    path = export(tmp_path, row(1), row(2, yes=False))
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    assert main([str(path)]) == 0
    output = capsys.readouterr().out
    assert "private-id" not in output and "ZZTEST" not in output and str(path) not in output
    assert json.loads(output)["matched"]["gap_pp"] == 0
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
    assert list(tmp_path.iterdir()) == [path]


def test_formula_ambiguity_and_error_redaction(tmp_path, capsys):
    path = export(tmp_path, {**row(1), "Entry Price": "=100"})
    with pytest.raises(AuditError, match="Formula"):
        audit(path)
    assert main([str(path)]) == 2
    output = capsys.readouterr()
    assert not output.out and str(path) not in output.err and "ZZTEST" not in output.err


def test_regular_market_quote_at_the_exact_close_is_kept_and_after_close_is_not():
    kept = run(row(1, 5, quote_kind="regular_market"), row(2, 1, yes=False))
    assert kept["selected"]["calls"] == 1 and kept["selected"]["quote_types"] == {"regular_market": 1}
    late = row(3, 5, quote_kind="regular_market")
    w = json.loads(late["Notes"].split(MARKER)[1])
    w["quote_asof"] = w["quote_asof"].replace("T21:00:00", "T21:10:00")    # inside the tracker's slack, not the close
    late["Notes"] = "prefix | " + MARKER + " " + json.dumps(w)
    result = run(late, row(4, 1, yes=False))
    assert result["selected"]["calls"] == 0 and result["exclusions"]["YES"]["wrong_session"] == 1


def test_confirmed_ledger_return_counts_as_adjusted_without_the_raw_price_check():
    result = run(row(1, -3, roi_basis="ledger", price=200), row(2, 1, yes=False))
    assert result["selected"]["calls"] == 1 and result["selected"]["adjusted_rows"] == 1
    other = run(row(3, -3, roi_basis="restated", price=200), row(4, 1, yes=False))
    assert other["selected"]["calls"] == 0 and other["exclusions"]["YES"]["unknown_return_basis"] == 1


@pytest.mark.parametrize("kind", ["source_quote", "regular_market", "historical_daily_close"])
def test_summer_close_cannot_precede_the_target_instant(kind):
    # 20:00 UTC is 23:00 in Riyadh. A later same-day target needs a later session.
    end = "2024-07-15"
    stamp = end + "T20:00:00Z"
    common = dict(offset=166, quote_kind=kind, target_session=end, quote_session=end,
                  target_session_close=stamp, quote_asof=stamp, hist_bar_date=end)
    pick = row(1, target_at=end + "T23:00:00+03:00", **common)
    early = row(2, yes=False, target_at=end + "T23:00:01+03:00", **common)
    result = run(pick, early)
    assert result["selected"]["calls"] == 1
    assert result["exclusions"]["NO"]["wrong_session"] == 1
    assert result["matched"]["selected_matched"] == 0


@pytest.mark.parametrize("target,roi,hit,known,met", [
    (-4, -5, True, 1, 1), (-4, -4, True, 1, 1), (-4, -3, False, 1, 0),
    (-4, -5, False, 0, None), (-4, -3, True, 0, None),
    (4, 4, True, 1, 1), (4, 2, False, 1, 0),
    (0, 1, None, 0, None), (0, 1, True, 0, None), (0, -1, False, 0, None),
])
def test_directional_terminal_target_matches_tracker(target, roi, hit, known, met):
    # See track_performance.canonical_performance_report. A downside hit is still a loss.
    pick = row(1, roi, target_achieved_at_horizon=hit,
               target_schema={"version": 2, "horizon": "1M",
                              "roi_unit": "percent_points", "basis": "forecast_price"})
    pick["Target ROI %"] = target
    result = run(pick, row(2, 1, yes=False))
    assert result["matched"]["selected_matched"] == 1
    assert result["selected"]["positive"] == int(roi > 0)
    assert result["selected"]["target_known"] == known
    assert result["selected"]["target_met_at_end"] == met
