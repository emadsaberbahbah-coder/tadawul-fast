"""Private, read-only descriptive audit of US one-month INVEST decisions.

Usage (Python 3.10+, openpyxl 3.1+):
    python scripts/selection_outcome_check.py export.xlsx

Writes aggregate JSON to stdout. Reads the Performance_Log sheet only. No
orders, updates, network requests, forecasts, or performance gates. The file
must be a local Excel export with literal log fields and v1 outcome witnesses.
"""
from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import fmean, median

from zoneinfo import ZoneInfo

from openpyxl import load_workbook

NEW_YORK = ZoneInfo("America/New_York")

HEADER = (
    "Record ID", "Symbol", "Horizon", "Date Recorded (Riyadh)", "Entry Price",
    "Origin Tab", "Target ROI %", "Status", "Realized ROI %", "Notes",
    "Entry Final Action", "Entry Selected",
)
MARKER = "[OUTCOME-WITNESS v1]"
RIYADH = timezone(timedelta(hours=3))
TOLERANCE_PP = 1e-6


class AuditError(ValueError):
    """Stop rather than infer identity, schema, or the denominator."""


@dataclass(frozen=True)
class Call:
    symbol: str
    day: date
    end: date
    origin: str
    selected: bool
    entry: float
    roi: float
    quote_kind: str
    adjusted: bool
    target: float | None


def text(value):
    return "" if value is None else str(value).strip()


def number(value):
    if isinstance(value, bool):
        raise ValueError
    x = float(value)
    if not math.isfinite(x):
        raise ValueError
    return x


def day_of(value):
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    dt = datetime.fromisoformat(text(value))
    return dt.astimezone(RIYADH).date() if dt.tzinfo else dt.date()


def timestamp(value):
    dt = datetime.fromisoformat(text(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError
    return dt.astimezone(timezone.utc)


def unique_object(pairs):
    result = {}
    for k, v in pairs:
        if k in result:
            raise ValueError
        result[k] = v
    return result


def target_hit(roi: float, target: float) -> bool | None:
    """Match track_performance.canonical_performance_report for nonzero targets."""
    if target == 0:
        return None
    return roi >= target if target > 0 else roi <= target


def check_target(row, witness, roi):
    # Legacy targets may be fractions. Never infer their units from magnitude.
    meta = witness.get("target_schema")
    if not isinstance(meta, dict) or meta.get("roi_unit") != "percent_points":
        return None
    if meta.get("horizon") != "1M":
        return None
    try:
        target = number(row["Target ROI %"])
    except (ValueError, TypeError, OverflowError):
        return None
    hit = witness.get("target_achieved_at_horizon")
    return target if type(hit) is bool and hit == target_hit(roi, target) else None


def read_call(row, sym, day, yes):
    """Return a verified observation or an explicit exclusion reason."""
    notes = text(row["Notes"])
    if MARKER not in notes:
        return "missing_witness"
    if notes.count(MARKER) != 1:
        return "ambiguous_witness"
    try:
        w = json.loads(notes.split(MARKER)[1].strip(), object_pairs_hook=unique_object)
        if not isinstance(w, dict) or w.get("schema") != "tfb.outcome-price.v1":
            return "unknown_schema"
        if (w.get("state") != "MATURED" or w.get("requested_horizon") != "1M"
                or w.get("calendar") != "XNYS" or number(w["intended_horizon_days"]) != 30):
            return "wrong_window"
        kind = w["quote_kind"]
        # The tracker writes regular_market for a provider quote stamped with
        # its regularMarketTime. It is accepted only at the exact target close
        # (checked below), never in the tracker's after-close slack.
        if kind not in ("historical_daily_close", "source_quote", "regular_market"):
            return "unknown_quote_kind"
        # Processing date may lag. Only the quote tied to the intended close
        # belongs in this comparison. Never substitute the latest quote.
        end = date.fromisoformat(w["quote_session"])
        close = timestamp(w["target_session_close"])
        target_at = timestamp(w["target_at"])
        due = target_at.astimezone(RIYADH).date()
        if (due != day + timedelta(days=30) or end < due or end.weekday() >= 5
                or end != date.fromisoformat(w["target_session"])
                or end != close.date() or close < target_at or timestamp(w["quote_asof"]) != close):
            return "wrong_session"
        # Plausibility checks, not a substitute for a historical exchange calendar.
        # Set unusually long closures aside for independent verification.
        local_close = close.astimezone(NEW_YORK)
        if ((end - due).days > 4 or local_close.date() != end or local_close.hour not in (13, 16)
                or local_close.minute or local_close.second or local_close.microsecond):
            return "unverified_close"
        if kind == "historical_daily_close" and w.get("hist_bar_date") != end.isoformat():
            return "wrong_historical_bar"
        entry = number(row["Entry Price"])
        roi = number(row["Realized ROI %"])
        price = number(w["price"])
        if entry <= 0 or price < 0 or roi < -100:
            return "invalid_price_or_return"
        if abs(number(w["realized_roi_pp"]) - roi) > TOLERANCE_PP:
            return "inconsistent_return"
        basis = w["roi_basis"]
        # ledger: a confirmed corporate-action ledger re-based the return.
        if basis not in ("ok", "adjust", "ledger"):
            return "unknown_return_basis"
        # Corporate-action adjustments can legitimately differ from prints.
        if basis == "ok" and abs(100 * (price / entry - 1) - roi) > TOLERANCE_PP:
            return "inconsistent_price"
        return Call(sym, day, end, text(row["Origin Tab"]).casefold(), yes,
                    entry, roi, kind, basis in ("adjust", "ledger"), check_target(row, w, roi))
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return "invalid_witness_or_value"


def sheet_rows(sheet):
    """Resolve named columns once and reject changes to the input layout."""
    sheet.reset_dimensions()  # Some third-party exports report only A1.
    records = sheet.iter_rows(max_col=96)
    for n, cells in enumerate(records, 1):
        names = [text(c.value) for c in cells]
        if all(k in names for k in HEADER):
            if any(names.count(k) != 1 for k in HEADER):
                raise AuditError("Ambiguous header.")
            index = {k: names.index(k) for k in HEADER}
            break
        if n >= 30:
            raise AuditError("Required log header missing from first 30 rows.")
    else:
        raise AuditError("Required log header missing.")
    for i, cells in enumerate(records, n + 1):
        if any(cells[j].data_type in ("f", "e") for j in index.values()):
            raise AuditError(f"Formula or cell error in a log field at row {i}.")
        row = {k: cells[j].value for k, j in index.items()}
        if any(text(v) for v in row.values()):
            yield i, row


def summarize(rows):
    targets = [c for c in rows if c.target is not None]
    return {
        "calls": len(rows), "symbols": len({c.symbol for c in rows}),
        "recording_days": len({c.day for c in rows}),
        "positive": sum(c.roi > 0 for c in rows),
        "mean_pct": fmean(c.roi for c in rows) if rows else None,
        "median_pct": median(c.roi for c in rows) if rows else None,
        "adjusted_rows": sum(c.adjusted for c in rows),
        "quote_types": dict(Counter(c.quote_kind for c in rows)),
        "target_known": len(targets), "target_unverified": len(rows) - len(targets),
        "target_mean_pct": fmean(c.target for c in targets) if targets else None,
        "actual_same_target_rows_pct": fmean(c.roi for c in targets) if targets else None,
        "target_met_at_end": sum(target_hit(c.roi, c.target) is True for c in targets) if targets else None,
    }


def compare(rows, *, extra="", eligible=None):
    groups = defaultdict(list)
    for c in rows:
        k = getattr(c, extra) if extra else None
        if extra and not k:  # Unknown sources cannot match one another.
            continue
        if c.selected and eligible is not None and c not in eligible:
            continue
        groups[c.day, c.end, k].append(c)

    picks, controls = [], []
    gaps = defaultdict(list)
    n_groups = n_best = n_other = above = 0
    for group in groups.values():
        yes = [c for c in group if c.selected]
        no = [c.roi for c in group if not c.selected]
        if not yes or not no:
            continue
        n_groups += 1
        n_best += max(c.roi for c in yes) >= max(no)
        n_other += len(no)  # A control row counts once, even with multiple YES.
        peer = fmean(no)
        for c in yes:
            picks.append(c)
            controls.append(peer)
            gaps[c.day].append(c.roi - peer)
            above += c.roi > peer
    n = len(picks)
    total = sum(c.selected and (eligible is None or c in eligible) for c in rows)
    return {
        "selected_eligible": total, "selected_matched": n, "selected_unmatched": total - n,
        "symbols_matched": len({c.symbol for c in picks}), "recording_days": len(gaps),
        "other_rows_matched": n_other, "matched_groups": n_groups,
        "selected_pct": fmean(c.roi for c in picks) if n else None,
        "other_pct": fmean(controls) if n else None,
        "gap_pp": fmean(c.roi - b for c, b in zip(picks, controls)) if n else None,
        "equal_day_gap_pp": fmean(fmean(v) for v in gaps.values()) if n else None,
        "above_peer_mean": above, "groups_with_best_including_ties": n_best,
    }, set(picks)


def analyze(records):
    ids, days = set(), set()
    counts, excluded = Counter(), {"YES": Counter(), "NO": Counter()}
    rows = []
    for i, r in records:
        rid, sym = text(r["Record ID"]), text(r["Symbol"]).upper()
        horizon, status = text(r["Horizon"]).upper(), text(r["Status"]).lower()
        if not all((rid, sym, horizon, status)):
            raise AuditError(f"Missing identity, horizon, or status at row {i}.")
        if not sym.endswith(".US") or horizon != "1M":
            continue
        if rid in ids:
            raise AuditError(f"Duplicate US 1M record ID at row {i}.")
        ids.add(rid)
        selected = text(r["Entry Selected"]).upper()
        invest = text(r["Entry Final Action"]).upper() == "INVEST"
        if status != "matured":
            counts["not_matured"] += 1
            if selected == "YES" and invest:
                counts["not_matured_invest_yes"] += 1
            continue
        try:
            day = day_of(r["Date Recorded (Riyadh)"])
        except (ValueError, OverflowError):
            raise AuditError(f"Invalid recording day at row {i}.") from None
        if (sym, day) in days:
            raise AuditError(f"Duplicate mature US 1M symbol-day at row {i}.")
        days.add((sym, day))
        counts["matured"] += 1
        if not invest:
            counts["outside_invest"] += 1
            if selected == "YES":
                counts["outside_invest_yes"] += 1
            continue
        counts["invest"] += 1
        if selected not in ("YES", "NO"):
            counts["invest_flag_unknown"] += 1
            continue
        counts["invest_" + selected.lower()] += 1
        result = read_call(r, sym, day, selected == "YES")
        if isinstance(result, str):
            excluded[selected][result] += 1
        else:
            rows.append(result)
    primary, _ = compare(rows)
    origin, common = compare(rows, extra="origin")
    return {
        "audit_version": "1.0.2",
        "scope": "Performance_Log / .US / 1M / matured / Entry Final Action INVEST",
        "status": ("insufficient_matched_data" if not primary["selected_matched"] else
                   "partial_selected_coverage" if excluded["YES"] else "descriptive_only"),
        "us_1m": {k: counts[k] for k in (
            "not_matured", "not_matured_invest_yes", "matured", "outside_invest",
            "outside_invest_yes", "invest", "invest_flag_unknown", "invest_yes", "invest_no")},
        "exclusions": excluded,
        "selected": summarize([r for r in rows if r.selected]),
        "unselected": summarize([r for r in rows if not r.selected]),
        "matched": primary,
        "same_origin": origin,
        "all_origins_same_selected_subset": compare(rows, eligible=common)[0],
        "same_quote_kind": compare(rows, extra="quote_kind")[0],
        "both_prices_at_least_5": compare([r for r in rows if r.entry >= 5])[0],
        "method": [
            "Units are % and percentage points. Each verified YES receives the mean of all verified NO calls on its Riyadh recording day and actual target quote session.",
            "Same-origin adds Origin Tab. The fixed-subset comparison uses those identical selected rows against all origins. Equal-day means first average gaps within each day.",
            "Unknown flags, insufficient witnesses and off-session prices are excluded and counted. Targets require explicit percentage-point units and a consistent end flag.",
            "A positive target is met at or above it, a negative target at or below it. Zero targets have no directional verdict. Profitability is counted separately.",
        ],
        "limits": [
            "Logged calls overlap and symbols repeat. The recorded entry price may be stale or unavailable to trade. A selection flag is not a fill.",
            "The log omits parts of the market. Source mix, missing records and timing can change comparisons. No market-wide ranking, causal conclusion or significance claim.",
            "Stored returns are used without new fees or dividend adjustments. Corporate-action adjustments and calendar evidence come from the export. Sessions over four days late or outside 13:00/16:00 New York closes are excluded for review. No live authorization.",
        ],
    }


def audit(path):
    with closing(load_workbook(path, read_only=True, data_only=False, keep_links=False)) as book:
        if "Performance_Log" not in book.sheetnames:
            raise AuditError("Performance_Log is missing.")
        return analyze(sheet_rows(book["Performance_Log"]))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workbook", type=Path)
    args = parser.parse_args(argv)
    try:
        output = json.dumps(audit(args.workbook), allow_nan=False, indent=2)
    except AuditError as exc:
        print(f"Audit stopped. {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        # Avoid logging paths, names, and parser details from a private export.
        print(f"Unable to read or validate export ({type(exc).__name__}).", file=sys.stderr)
        return 2
    print(output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
