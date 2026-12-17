#!/usr/bin/env python3
"""scripts/research_reconcile.py - the reconciliation the research registry asks for before any return.

WHY
The research registry (config/research_registry_v1.json, before_the_run) says the stock history is
reconciled with the names list before any return is measured: by tier and by listed or delisted, the
names on the list, those with bars, those with no data, and the unreadable and failed ones; duplicate
identities (one ISIN under several codes) and reused codes (one code for more than one issuer, or on
both lists). Each item is recorded with its date. ChatGPT's ruling of 17 Dec 2026 adds: reconcile
every accepted fetch with its recorded bar count and unique dates, and look for orphaned or duplicated
archive writes. This script does that, and nothing else.

READ ONLY. It reads research_symbols, research_fetches, research_stock_bars and research_fund_bars
(written by research_history.py). It ranks nothing, measures no return and tests no rule, and nothing
live reads what it writes.

WHAT IT REPORTS (counts only - never a symbol, in the log, the summary or the report)
  coverage    stocks of the latest stored names list, by tier and listed or delisted: names; with
              bars; 'ok' with no bars; no data; unreadable; failed; not yet read. Funds of the
              config the same way. Names fetched that are not on the list.
              A name's state is 'ok' when it has an 'ok' fetch, else 'no_data' when it has one,
              else the status of its latest fetch, else 'not yet read' - the collector's own rule.
  integrity   for each name's latest 'ok' fetch: bars stored against bars recorded, one bar a
              date, first and last date as recorded, an 'ok' fetch with recorded bars and none
              stored. Bars of a fetch that is not 'ok', bars whose fetch has no row (a run that
              stopped between its two loads), bars of an earlier 'ok' fetch of the same name.
              Readers count only the latest 'ok' fetch, so the last three are reported, not
              blocking.
  dropped     rows the collector dropped (no date, no close above zero, before 'from', a date
              given twice), by tier and listed or delisted and by their share of the answer.
  bars        on the bars that count: high below low, a close or open outside low to high, no
              adjusted close, no volume, zero volume, a flat bar with zero volume (open = high =
              low = close), a Saturday or Sunday, a date after the list was captured.
  identity    ISINs carried by more than one code (groups, codes, groups on both lists, groups
              across tiers); codes with no ISIN; codes the provider renamed for an earlier issuer
              (a code with an _old suffix) and how many of those codes are held again today;
              codes on both lists.
  splits      sessions where the close as traded moves by a split-like ratio (above 1.8 or below
              0.55 against the session before) while the adjusted close moves less than 15%:
              candidates for the split-event reconciliation, by tier.

OPEN ITEMS (the report's 'blocks'): not yet read; unreadable or failed; integrity; unlinked ISIN
groups. A block is a finding, not an error: the exit code is 0 when the report was made, 1 when the
archive could not be read, 2 for a bad argument. The other registry items (bills, split factors,
dollar volume, linking) are recorded by their own scripts.

WHAT IT WRITES (only with --write): one row to research_reconciliations - when, the list id, the
report as JSON with its SHA-256, the open blocks, the registry's SHA-256, the script version, the
commit and the run. Append only; no code path truncates, replaces or deletes it.
Always: the report as JSON at --out (default research_reconcile.json) for the run's artifact.

SWITCH: repository Variable TFB_RESEARCH_RECONCILE=off reads nothing (default on).

ENV: GOOGLE_SHEETS_CREDENTIALS (the archive's service account), TFB_BQ_PROJECT, TFB_BQ_DATASET,
TFB_BQ_LOCATION, TFB_RESEARCH_RECONCILE, GITHUB_RUN_ID, GITHUB_SHA.

v1.0.0 (2026-12-17)  new.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: the collector's tables and config

__version__ = "1.0.0"

ROOT = Path(__file__).resolve().parents[1]
REGISTRY_PATH = ROOT / "config" / "research_registry_v1.json"
TABLE_RECON = "research_reconciliations"
QUERY_LABEL = "research-reconcile"
UTC = _dt.timezone.utc
SPLIT_UP, SPLIT_DOWN, ADJ_STILL = 1.8, 0.55, 0.15
STATES = ("ok", "ok_empty", "no_data", "unreadable", "failed", "other", "not_read")
BLOCKS = ("not_yet_read", "unreadable_or_failed", "integrity", "isin_groups_unlinked")

_S, _I = "STRING", "INTEGER"
SCHEMA_RECON = [
    rh._f("reconciled_at", "TIMESTAMP", "REQUIRED", "when the report was made (UTC)"),
    rh._f("list_id", _S, "NULLABLE", "the stored names list the report is about"),
    rh._f("blocks", _S, "REQUIRED", "the open items, comma separated; empty when none"),
    rh._f("report", _S, "REQUIRED", "the report as JSON: counts only"),
    rh._f("report_sha256", _S, "REQUIRED", "SHA-256 of the report as stored"),
    rh._f("registry_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1.json"),
    rh._f("config_sha256", _S, "REQUIRED", "SHA-256 of config/research_history_v1.json"),
    rh._f("script_version", _S, "REQUIRED", "version of this script"),
    rh._f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    rh._f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPEC_RECON = (SCHEMA_RECON, None, ["list_id"],
              "Research reconciliation: one dated report a run, counts only (research_reconcile.py); append-only")


def _out(msg: str) -> None:
    sys.stderr.write(f"[research_reconcile v{__version__}] {msg}\n")


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_RECONCILE", "on").lower() not in ("off", "0", "false", "no")


def sha_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# --------------------------------------------------------------------- the queries
class Tables:
    def __init__(self, project: str, dataset: str):
        rh._ident(project, dataset)
        self.symbols = f"`{project}.{dataset}.{rh.TABLE_SYMBOLS}`"
        self.fetches = f"`{project}.{dataset}.{rh.TABLE_FETCHES}`"
        self.stock_bars = f"`{project}.{dataset}.{rh.TABLE_STOCK_BARS}`"
        self.fund_bars = f"`{project}.{dataset}.{rh.TABLE_FUND_BARS}`"


def _list_where(t: Tables, list_id: str) -> str:
    if not rh._LIST_ID.fullmatch(list_id or ""):
        raise RuntimeError("the stored names list has an id this script cannot read")
    return f"{t.symbols} WHERE track = 'stock' AND list_id = '{list_id}'"


def _state_cte(t: Tables) -> str:
    """One row a fetched (track, symbol): its state by the collector's rule, and its latest 'ok' fetch."""
    return f"""state AS (
  SELECT track, symbol,
    CASE WHEN LOGICAL_OR(status = 'ok') THEN 'ok' WHEN LOGICAL_OR(status = 'no_data') THEN 'no_data'
         ELSE ARRAY_AGG(status ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] END AS state,
    ARRAY_AGG(IF(status = 'ok', STRUCT(fetch_id, bars, first_date, last_date), NULL) IGNORE NULLS
              ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[SAFE_OFFSET(0)] AS ok
  FROM {t.fetches} GROUP BY track, symbol)"""


def sql_list_head(t: Tables) -> str:
    return (f"SELECT list_id, CAST(MAX(captured_at) AS STRING) AS captured FROM {t.symbols} "
            "WHERE track = 'stock' GROUP BY list_id ORDER BY MAX(captured_at) DESC, list_id DESC LIMIT 1")


def _states_select(alias: str) -> str:
    return (f"COUNT(*) AS names, "
            f"COUNTIF({alias}.state = 'ok' AND {alias}.ok.bars > 0) AS ok, "
            f"COUNTIF({alias}.state = 'ok' AND NOT {alias}.ok.bars > 0) AS ok_empty, "
            f"COUNTIF({alias}.state = 'no_data') AS no_data, "
            f"COUNTIF({alias}.state = 'unreadable') AS unreadable, "
            f"COUNTIF({alias}.state = 'failed') AS failed, "
            f"COUNTIF({alias}.state NOT IN ('ok', 'no_data', 'unreadable', 'failed')) AS other, "
            f"COUNTIF({alias}.state IS NULL) AS not_read")


def sql_coverage(t: Tables, list_id: str) -> str:
    return f"""WITH {_state_cte(t)},
lst AS (SELECT symbol, tier, delisted FROM {_list_where(t, list_id)})
SELECT CAST(lst.tier AS STRING) AS tier, CAST(lst.delisted AS STRING) AS delisted, {_states_select('s')}
FROM lst LEFT JOIN (SELECT * FROM state WHERE track = 'stock') s USING (symbol)
GROUP BY 1, 2 ORDER BY 1, 2"""


def sql_funds(t: Tables, codes: Sequence[str]) -> str:
    for c in codes:
        if not rh._CODE.fullmatch(c):
            raise ValueError("a fund code is not plain")
    vals = ", ".join(f"'{c}.US'" for c in codes)
    return f"""WITH {_state_cte(t)}
SELECT {_states_select('s')}
FROM UNNEST([{vals}]) AS symbol LEFT JOIN (SELECT * FROM state WHERE track = 'fund') s USING (symbol)"""


def sql_off_list(t: Tables, list_id: str) -> str:
    return f"""SELECT COUNT(*) AS n FROM (SELECT DISTINCT symbol FROM {t.fetches} WHERE track = 'stock')
WHERE symbol NOT IN (SELECT symbol FROM {_list_where(t, list_id)})"""


def _bars_by_fetch(t: Tables) -> str:
    return f"""b AS (
  SELECT 'stock' AS track, fetch_id, COUNT(*) AS n, COUNT(DISTINCT date) AS nd, MIN(date) AS d0, MAX(date) AS d1
  FROM {t.stock_bars} GROUP BY fetch_id
  UNION ALL
  SELECT 'fund', fetch_id, COUNT(*), COUNT(DISTINCT date), MIN(date), MAX(date) FROM {t.fund_bars} GROUP BY fetch_id)"""


def sql_integrity(t: Tables) -> str:
    return f"""WITH {_state_cte(t)}, {_bars_by_fetch(t)},
counted AS (SELECT track, ok.fetch_id, ok.bars, ok.first_date, ok.last_date FROM state WHERE ok IS NOT NULL),
f AS (SELECT fetch_id, ANY_VALUE(track) AS track, ANY_VALUE(status) AS status FROM {t.fetches} GROUP BY fetch_id),
c1 AS (
  SELECT c.track, COUNT(*) AS ok_fetches,
    COUNTIF(b.fetch_id IS NULL AND c.bars > 0) AS recorded_not_stored,
    COUNTIF(b.n != c.bars) AS count_mismatch,
    COUNTIF(b.nd != b.n) AS duplicate_dates,
    COUNTIF(b.d0 != c.first_date OR b.d1 != c.last_date) AS span_mismatch,
    IFNULL(SUM(b.n), 0) AS bars_counted
  FROM counted c LEFT JOIN b ON b.fetch_id = c.fetch_id AND b.track = c.track GROUP BY c.track),
c2 AS (
  SELECT b.track,
    IFNULL(SUM(IF(f.fetch_id IS NULL, b.n, 0)), 0) AS orphan_bars,
    IFNULL(SUM(IF(f.status != 'ok', b.n, 0)), 0) AS bars_on_not_ok,
    IFNULL(SUM(IF(f.status = 'ok' AND c.fetch_id IS NULL, b.n, 0)), 0) AS superseded_bars,
    COUNTIF(f.track != b.track) AS wrong_table_fetches
  FROM b LEFT JOIN f ON f.fetch_id = b.fetch_id LEFT JOIN counted c ON c.fetch_id = b.fetch_id AND c.track = b.track
  GROUP BY b.track)
SELECT x.track, IFNULL(c1.ok_fetches, 0) AS ok_fetches, IFNULL(c1.recorded_not_stored, 0) AS recorded_not_stored,
  IFNULL(c1.count_mismatch, 0) AS count_mismatch, IFNULL(c1.duplicate_dates, 0) AS duplicate_dates,
  IFNULL(c1.span_mismatch, 0) AS span_mismatch, IFNULL(c1.bars_counted, 0) AS bars_counted,
  IFNULL(c2.orphan_bars, 0) AS orphan_bars, IFNULL(c2.bars_on_not_ok, 0) AS bars_on_not_ok,
  IFNULL(c2.superseded_bars, 0) AS superseded_bars, IFNULL(c2.wrong_table_fetches, 0) AS wrong_table_fetches
FROM (SELECT 'fund' AS track UNION ALL SELECT 'stock') x LEFT JOIN c1 USING (track) LEFT JOIN c2 USING (track)
ORDER BY x.track"""


def sql_dropped(t: Tables, list_id: str) -> str:
    return f"""WITH f AS (SELECT symbol, status, bars, bad_rows FROM {t.fetches} WHERE track = 'stock'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY fetched_at DESC, fetch_id DESC) = 1),
lst AS (SELECT symbol, tier, delisted FROM {_list_where(t, list_id)})
SELECT CAST(lst.tier AS STRING) AS tier, CAST(lst.delisted AS STRING) AS delisted,
  CASE WHEN f.bad_rows * 1.0 / (f.bad_rows + f.bars) < 0.01 THEN 'under_1pct'
       WHEN f.bad_rows * 1.0 / (f.bad_rows + f.bars) < 0.1 THEN '1_to_10pct'
       WHEN f.bad_rows * 1.0 / (f.bad_rows + f.bars) < 0.5 THEN '10_to_50pct' ELSE '50pct_or_more' END AS band,
  COUNT(*) AS names, SUM(f.bad_rows) AS dropped, SUM(f.bars) AS kept
FROM f JOIN lst USING (symbol) WHERE f.bad_rows > 0
GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"""


def sql_bars(t: Tables, captured_day: str) -> str:
    if not rh._DAY.fullmatch(captured_day or ""):
        raise ValueError("the capture day is not a date")
    def one(track: str, table: str) -> str:
        return f"""SELECT '{track}' AS track, COUNT(*) AS bars,
    COUNTIF(high < low) AS high_below_low,
    COUNTIF(low IS NOT NULL AND high IS NOT NULL AND (close < low * (1 - 1e-6) OR close > high * (1 + 1e-6))) AS close_outside,
    COUNTIF(low IS NOT NULL AND high IS NOT NULL AND open IS NOT NULL AND (open < low * (1 - 1e-6) OR open > high * (1 + 1e-6))) AS open_outside,
    COUNTIF(adj_close IS NULL) AS no_adj_close, COUNTIF(volume IS NULL) AS no_volume, COUNTIF(volume = 0) AS zero_volume,
    COUNTIF(volume = 0 AND open = close AND high = close AND low = close) AS flat_zero_volume,
    COUNTIF(EXTRACT(DAYOFWEEK FROM date) IN (1, 7)) AS weekend, COUNTIF(date > DATE '{captured_day}') AS after_capture,
    COUNT(DISTINCT x.fetch_id) AS names_with_bars
  FROM {table} x JOIN (SELECT ok.fetch_id FROM state WHERE track = '{track}' AND ok IS NOT NULL) c USING (fetch_id)"""
    return f"""WITH {_state_cte(t)}
{one('fund', t.fund_bars)}
UNION ALL
{one('stock', t.stock_bars)}
ORDER BY track"""


def sql_identity(t: Tables, list_id: str) -> str:
    return f"""WITH s AS (SELECT * FROM {_list_where(t, list_id)}),
g AS (SELECT isin, COUNT(*) AS c, LOGICAL_OR(delisted) AND LOGICAL_OR(NOT delisted) AS both_lists,
             COUNT(DISTINCT tier) AS tiers
      FROM s WHERE isin IS NOT NULL AND TRIM(isin) != '' GROUP BY isin HAVING COUNT(*) > 1),
old AS (SELECT code, REGEXP_EXTRACT(code, r'^(.*?)_(?:[Oo][Ll][Dd])[0-9]*$') AS base FROM s
        WHERE REGEXP_CONTAINS(code, r'_(?:[Oo][Ll][Dd])[0-9]*$'))
SELECT
  (SELECT COUNT(*) FROM s) AS names,
  (SELECT COUNTIF(isin IS NULL OR TRIM(isin) = '') FROM s) AS no_isin,
  (SELECT COUNT(*) FROM g) AS isin_groups,
  (SELECT IFNULL(SUM(c), 0) FROM g) AS isin_group_codes,
  (SELECT COUNTIF(both_lists) FROM g) AS isin_groups_both_lists,
  (SELECT COUNTIF(tiers > 1) FROM g) AS isin_groups_across_tiers,
  (SELECT COUNT(*) FROM old) AS renamed_codes,
  (SELECT COUNT(DISTINCT base) FROM old) AS renamed_bases,
  (SELECT COUNT(DISTINCT old.base) FROM old JOIN s ON s.code = old.base) AS renamed_bases_held_again,
  (SELECT COUNTIF(in_both) FROM s) AS codes_on_both_lists"""


def sql_splits(t: Tables, list_id: str) -> str:
    return f"""WITH {_state_cte(t)},
x AS (
  SELECT bars.symbol, bars.close / LAG(bars.close) OVER w AS r, bars.adj_close / LAG(bars.adj_close) OVER w AS ra
  FROM {t.stock_bars} bars JOIN (SELECT ok.fetch_id FROM state WHERE track = 'stock' AND ok IS NOT NULL) c USING (fetch_id)
  WINDOW w AS (PARTITION BY bars.symbol ORDER BY bars.date)),
e AS (SELECT symbol, r > 1 AS reverse FROM x
      WHERE (r > {SPLIT_UP} OR r < {SPLIT_DOWN}) AND ra IS NOT NULL AND ABS(ra - 1) < {ADJ_STILL}),
lst AS (SELECT symbol, tier FROM {_list_where(t, list_id)})
SELECT CAST(lst.tier AS STRING) AS tier, COUNT(*) AS events, COUNT(DISTINCT e.symbol) AS names,
       COUNTIF(e.reverse) AS reverse_events
FROM e JOIN lst USING (symbol) GROUP BY 1 ORDER BY 1"""


# --------------------------------------------------------------------- the report
def _int(v: Any) -> int:
    if v is None or v == "":
        return 0
    return int(float(v))


def _rows_to_cells(rows: List[Dict[str, Any]], keys: Sequence[str], fields: Sequence[str]) -> List[Dict[str, Any]]:
    out = []
    for r in rows:
        cell = {k: str(r.get(k)) for k in keys}
        cell.update({f: _int(r.get(f)) for f in fields})
        out.append(cell)
    return out


COVERAGE_FIELDS = ("names",) + STATES
INTEGRITY_FIELDS = ("ok_fetches", "recorded_not_stored", "count_mismatch", "duplicate_dates", "span_mismatch",
                    "bars_counted", "orphan_bars", "bars_on_not_ok", "superseded_bars", "wrong_table_fetches")
BARS_FIELDS = ("bars", "high_below_low", "close_outside", "open_outside", "no_adj_close", "no_volume",
               "zero_volume", "flat_zero_volume", "weekend", "after_capture", "names_with_bars")
IDENTITY_FIELDS = ("names", "no_isin", "isin_groups", "isin_group_codes", "isin_groups_both_lists",
                   "isin_groups_across_tiers", "renamed_codes", "renamed_bases", "renamed_bases_held_again",
                   "codes_on_both_lists")


def blocks_of(report: Dict[str, Any]) -> List[str]:
    """The registry's open items, in a fixed order."""
    cov = report["coverage"]["stocks"] + [report["coverage"]["funds"]]
    out = []
    if any(c["not_read"] for c in cov):
        out.append("not_yet_read")
    if any(c["unreadable"] or c["failed"] or c["other"] for c in cov):
        out.append("unreadable_or_failed")
    integ = report["integrity"]
    if any(r[k] for r in integ for k in ("recorded_not_stored", "count_mismatch", "duplicate_dates", "span_mismatch",
                                          "wrong_table_fetches")) or any(c["ok_empty"] for c in cov):
        out.append("integrity")
    if report["identity"]["isin_groups"]:      # no link is recorded yet: every group is open
        out.append("isin_groups_unlinked")
    return out


def build_report(query: Callable[[str], List[Dict[str, Any]]], t: Tables, cfg: Dict[str, Any],
                 now: _dt.datetime) -> Dict[str, Any]:
    head = query(sql_list_head(t))
    if len(head) != 1:
        raise RuntimeError("the archive holds no stored names list")
    list_id = str(head[0]["list_id"])
    captured_day = str(head[0]["captured"])[:10]
    one = lambda sql, what: _single(query(sql), what)  # noqa: E731
    report: Dict[str, Any] = {
        "made_at": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "list_id": list_id,
        "list_captured_day": captured_day,
        "coverage": {
            "stocks": _rows_to_cells(query(sql_coverage(t, list_id)), ("tier", "delisted"), COVERAGE_FIELDS),
            "funds": _counts(one(sql_funds(t, rh.fund_codes(cfg)), "funds"), COVERAGE_FIELDS),
            "fetched_not_on_list": _int(one(sql_off_list(t, list_id), "off the list").get("n")),
        },
        "integrity": _rows_to_cells(query(sql_integrity(t)), ("track",), INTEGRITY_FIELDS),
        "dropped": _rows_to_cells(query(sql_dropped(t, list_id)), ("tier", "delisted", "band"),
                                  ("names", "dropped", "kept")),
        "bars": _rows_to_cells(query(sql_bars(t, captured_day)), ("track",), BARS_FIELDS),
        "identity": _counts(one(sql_identity(t, list_id), "identity"), IDENTITY_FIELDS),
        "splits": _rows_to_cells(query(sql_splits(t, list_id)), ("tier",), ("events", "names", "reverse_events")),
        "thresholds": {"split_up": SPLIT_UP, "split_down": SPLIT_DOWN, "adjusted_still": ADJ_STILL},
    }
    if sorted(r["track"] for r in report["integrity"]) != ["fund", "stock"]:
        raise RuntimeError("the integrity answer does not hold both tracks")
    report["blocks"] = blocks_of(report)
    return report


def _counts(row: Dict[str, Any], fields: Sequence[str]) -> Dict[str, int]:
    missing = [f for f in fields if f not in row]
    if missing:
        raise RuntimeError("the archive's answer lacks " + ", ".join(missing))
    return {f: _int(row[f]) for f in fields}


def _single(rows: List[Dict[str, Any]], what: str) -> Dict[str, Any]:
    if len(rows) != 1:
        raise RuntimeError(f"the archive did not answer one row for {what}")
    return rows[0]


def summary(report: Dict[str, Any]) -> List[str]:
    """The lines for the log and the step summary: counts only."""
    lines = [f"names list captured {report['list_captured_day']}"]
    for c in report["coverage"]["stocks"]:
        side = "delisted" if c["delisted"] == "true" else "listed"
        lines.append(f"tier {c['tier']} {side}: {c['names']} names - {c['ok']} with bars, {c['no_data']} no data, "
                     f"{c['unreadable']} unreadable, {c['failed']} failed, {c['other']} other, "
                     f"{c['not_read']} not yet read, {c['ok_empty']} ok without bars")
    f = report["coverage"]["funds"]
    lines.append(f"funds: {f['names']} - {f['ok']} with bars, {f['not_read']} not yet read, "
                 f"{f['unreadable'] + f['failed'] + f['no_data'] + f['other']} other")
    for r in report["integrity"]:
        lines.append(f"integrity {r['track']}: {r['ok_fetches']} counted fetches, {r['bars_counted']} bars; "
                     f"mismatches {r['count_mismatch']} count, {r['duplicate_dates']} dates, {r['span_mismatch']} span, "
                     f"{r['recorded_not_stored']} missing; {r['orphan_bars']} orphan bars, "
                     f"{r['superseded_bars']} superseded, {r['bars_on_not_ok']} on a failed fetch")
    for r in report["bars"]:
        lines.append(f"bars {r['track']}: {r['zero_volume']} zero volume ({r['flat_zero_volume']} flat), "
                     f"{r['close_outside']} close outside low-high, {r['high_below_low']} high below low, "
                     f"{r['weekend']} weekend, {r['after_capture']} after capture")
    i = report["identity"]
    lines.append(f"identity: {i['isin_groups']} ISINs under several codes ({i['isin_group_codes']} codes, "
                 f"{i['isin_groups_both_lists']} on both lists, {i['isin_groups_across_tiers']} across tiers); "
                 f"{i['no_isin']} of {i['names']} without ISIN; {i['renamed_codes']} renamed codes, "
                 f"{i['renamed_bases_held_again']} held again; {i['codes_on_both_lists']} on both lists")
    for s in report["splits"]:
        lines.append(f"split candidates tier {s['tier']}: {s['events']} sessions on {s['names']} names "
                     f"({s['reverse_events']} reverse)")
    dropped = sum(d["dropped"] for d in report["dropped"])
    lines.append(f"rows dropped by the collector: {dropped} on {sum(d['names'] for d in report['dropped'])} names")
    lines.append("open items: " + (", ".join(report["blocks"]) or "none"))
    return lines


def record_row(report_json: str, report: Dict[str, Any], registry_sha: str, config_sha: str,
               run_id: str, commit: str) -> Dict[str, Any]:
    return {"reconciled_at": report["made_at"], "list_id": report["list_id"], "blocks": ",".join(report["blocks"]),
            "report": report_json, "report_sha256": hashlib.sha256(report_json.encode("utf-8")).hexdigest(),
            "registry_sha256": registry_sha, "config_sha256": config_sha, "script_version": __version__,
            "code_commit": commit or None, "run_id": run_id or None}


# --------------------------------------------------------------------- main
_SYMBOL = re.compile(r"[A-Za-z0-9^][A-Za-z0-9._\-]*\.US\b")


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Reconcile the research history with its names list. Read only.")
    ap.add_argument("--write", action="store_true", help="append the dated record to research_reconciliations")
    ap.add_argument("--out", default="research_reconcile.json", help="where the report is written")
    ap.add_argument("--config", default=str(rh.CONFIG_PATH))
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_RECONCILE is off: nothing was read")
        return 0
    cfg, cfg_sha = rh.load_config(Path(args.config))
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        session = session if session is not None else ams.make_session()
        t = Tables(project, dataset)
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        report = build_report(query, t, cfg, now_fn())
        report["registry_sha256"] = sha_file(REGISTRY_PATH)
        report["config_sha256"] = cfg_sha
        report["script_version"] = __version__
        text = json.dumps(report, sort_keys=True, separators=(",", ":"))
        Path(args.out).write_text(text + "\n", encoding="utf-8")
        for line in summary(report):
            _out(line)
        if args.write:
            asd.ensure_table(session, project, dataset, TABLE_RECON, spec=SPEC_RECON)
            row = record_row(text, report, report["registry_sha256"], cfg_sha,
                             rh._env("GITHUB_RUN_ID"), rh._env("GITHUB_SHA"))
            asd.load(session, project, dataset, location, TABLE_RECON, None, [row], rh._env("GITHUB_RUN_ID"),
                     schema=SCHEMA_RECON, disposition="WRITE_APPEND")
            _out(f"recorded: report {row['report_sha256'][:12]}")
        else:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
