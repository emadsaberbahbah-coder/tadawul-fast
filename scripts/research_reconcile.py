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

READ ONLY on the research tables, AT ONE INSTANT. The run's first query takes a snapshot time and every
other query reads the four tables as they were at that instant (BigQuery's time travel), so a collector
writing meanwhile changes nothing the report sees. The parts must then agree - the bars counted by the
integrity check and by the bar check, the accepted fetches and the coverage, the names by identity and by
coverage, the funds and the config - or nothing is published (exit 1). It ranks nothing, measures no
return and tests no rule, and nothing live reads what it writes.

WHAT IT REPORTS (counts only - never a symbol, in the log, the summary or the report)
  coverage    stocks of the latest stored names list, by tier and listed or delisted: names; with
              bars; 'ok' with no bars; no data; unreadable; failed; not yet read. Funds of the
              config the same way. Names fetched that are not on the list.
              A name's state is 'ok' when it has an 'ok' fetch, else 'no_data' when it has one,
              else the status of its latest fetch, else 'not yet read' - the collector's own rule.
              Its accepted fetch is its latest 'ok' fetch.
  integrity   for each accepted fetch, matched on track, symbol and fetch id: bars stored against
              bars recorded, one bar a date, first and last date as recorded (a missing date is a
              mismatch), recorded bars none of which is stored. Bars filed under a fetch of another
              name or track, and a fetch id written more than once. Then, reported and not
              blocking because readers count the accepted fetch only: bars whose fetch has no row,
              bars of an earlier 'ok' fetch, bars of a failed fetch.
  dropped     rows the collector dropped from each accepted fetch (no date, no close above zero,
              before 'from', a date given twice), by tier and listed or delisted and by share.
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
archive could not be read or its parts disagree, 2 for a bad argument. The other registry items (bills,
split factors, dollar volume, linking) are recorded by their own scripts.

WHAT IT WRITES (only with --write; append only, no code path truncates, replaces or deletes)
  research_reconcile_exceptions  the private list behind the public counts: every ISIN group with
                                 its codes, every renamed code, every unreadable or failed name. It
                                 must hold exactly what the counts say, and it is written before the
                                 report row, so a report row never lacks its list. BigQuery only:
                                 never the log, the summary or the artifact.
  research_reconciliations       one row a run - when, the snapshot, the list id, the report as JSON
                                 with its SHA-256, the open blocks, the registry's SHA-256, the
                                 script version, the commit and the run.
Always: the report as JSON at --out (default research_reconcile.json) for the run's artifact.

SWITCH: repository Variable TFB_RESEARCH_RECONCILE=off reads nothing (default on).

ENV: GOOGLE_SHEETS_CREDENTIALS (the archive's service account), TFB_BQ_PROJECT, TFB_BQ_DATASET,
TFB_BQ_LOCATION, TFB_RESEARCH_RECONCILE, GITHUB_RUN_ID, GITHUB_SHA.

v1.0.0 (2026-12-17)  new. Before its first merge, three corrections from ChatGPT's review: bars are matched
                     to their fetch on track, symbol and fetch id, a repeated fetch id is an integrity
                     item and date checks are null-safe; every query reads one snapshot and the parts
                     must agree; the private exception list, dropped rows from the accepted fetch, and
                     a final reconciliation on 1 Jan 2027 after the last December collection.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: the collector's tables and config

__version__ = "1.0.1"

ROOT = Path(__file__).resolve().parents[1]
REGISTRY_PATH = ROOT / "config" / "research_registry_v1.json"
TABLE_RECON = "research_reconciliations"
QUERY_LABEL = "research-reconcile"
UTC = _dt.timezone.utc
SPLIT_UP, SPLIT_DOWN, ADJ_STILL = 1.8, 0.55, 0.15
_RENAMED = r"_(?:[Oo][Ll][Dd])[0-9]*"           # the provider's suffix for a code given up by an earlier issuer
STATES = ("ok", "ok_empty", "no_data", "unreadable", "failed", "other", "not_read")
BLOCKS = ("not_yet_read", "unreadable_or_failed", "integrity", "isin_groups_unlinked")

_S, _I = "STRING", "INTEGER"
SCHEMA_RECON = [
    rh._f("reconciled_at", "TIMESTAMP", "REQUIRED", "when the report was made (UTC)"),
    rh._f("snapshot_at", "TIMESTAMP", "REQUIRED", "the instant every query read the archive at"),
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
TABLE_EXC = "research_reconcile_exceptions"
SCHEMA_EXC = [
    rh._f("reconciled_at", "TIMESTAMP", "REQUIRED", "when the report was made (UTC)"),
    rh._f("snapshot_at", "TIMESTAMP", "REQUIRED", "the instant every query read the archive at"),
    rh._f("list_id", _S, "NULLABLE", "the stored names list"),
    rh._f("report_sha256", _S, "REQUIRED", "the report these rows stand behind (research_reconciliations)"),
    rh._f("kind", _S, "REQUIRED", "isin_group, renamed_code, unreadable or failed"),
    rh._f("key", _S, "REQUIRED", "the ISIN, the code before its _old suffix, or the provider's code with .US"),
    rh._f("detail", _S, "NULLABLE", "JSON: the codes of the group, the renamed codes, or tier and list"),
    rh._f("script_version", _S, "REQUIRED", "version of this script"),
    rh._f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPEC_EXC = (SCHEMA_EXC, None, ["kind", "key"],
            "Research reconciliation: the private list behind the public counts - ISIN groups, renamed codes, "
            "unreadable and failed names (research_reconcile.py); append-only")
SPEC_RECON = (SCHEMA_RECON, None, ["list_id"],
              "Research reconciliation: one dated report a run, counts only (research_reconcile.py); append-only")


def _out(msg: str) -> None:
    sys.stderr.write(f"[research_reconcile v{__version__}] {msg}\n")


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_RECONCILE", "on").lower() not in ("off", "0", "false", "no")


def sha_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# --------------------------------------------------------------------- the queries
_AT = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?\+00")


class Tables:
    """Every read of one run is at one instant: BigQuery's time travel (FOR SYSTEM_TIME AS OF) on the
    snapshot taken by the run's first query, so a collector writing meanwhile changes nothing seen."""

    def __init__(self, project: str, dataset: str, at: str):
        rh._ident(project, dataset)
        if not _AT.fullmatch(at or ""):
            raise ValueError("the snapshot time is not a UTC timestamp")
        self.project, self.dataset, self.at = project, dataset, at

    def ref(self, table: str, alias: str) -> str:
        rh._ident(table, alias)
        return (f"`{self.project}.{self.dataset}.{table}` AS {alias} "
                f"FOR SYSTEM_TIME AS OF TIMESTAMP '{self.at}'")


def sql_snapshot() -> str:
    return "SELECT FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S+00', CURRENT_TIMESTAMP(), 'UTC') AS `at`"


def _lst(t: Tables, list_id: str, cols: str = "ls.symbol, ls.tier, ls.delisted") -> str:
    if not rh._LIST_ID.fullmatch(list_id or ""):
        raise RuntimeError("the stored names list has an id this script cannot read")
    return (f"lst AS (SELECT {cols} FROM {t.ref(rh.TABLE_SYMBOLS, 'ls')} "
            f"WHERE ls.track = 'stock' AND ls.list_id = '{list_id}')")


def _state_cte(t: Tables) -> str:
    """One row a fetched (track, symbol): its state by the collector's rule, and its accepted fetch - the
    latest 'ok' one."""
    return f"""state AS (
  SELECT fe.track, fe.symbol,
    CASE WHEN LOGICAL_OR(fe.status = 'ok') THEN 'ok' WHEN LOGICAL_OR(fe.status = 'no_data') THEN 'no_data'
         ELSE ARRAY_AGG(fe.status ORDER BY fe.fetched_at DESC, fe.fetch_id DESC LIMIT 1)[OFFSET(0)] END AS state,
    ARRAY_AGG(IF(fe.status = 'ok', STRUCT(fe.fetch_id, fe.bars, fe.bad_rows, fe.first_date, fe.last_date), NULL)
              IGNORE NULLS ORDER BY fe.fetched_at DESC, fe.fetch_id DESC LIMIT 1)[SAFE_OFFSET(0)] AS ok
  FROM {t.ref(rh.TABLE_FETCHES, 'fe')} GROUP BY fe.track, fe.symbol)"""


def sql_list_head(t: Tables) -> str:
    return (f"SELECT ls.list_id, CAST(MAX(ls.captured_at) AS STRING) AS captured "
            f"FROM {t.ref(rh.TABLE_SYMBOLS, 'ls')} WHERE ls.track = 'stock' "
            "GROUP BY ls.list_id ORDER BY MAX(ls.captured_at) DESC, ls.list_id DESC LIMIT 1")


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
    return f"""WITH {_state_cte(t)}, {_lst(t, list_id)}
SELECT CAST(lst.tier AS STRING) AS tier, CAST(lst.delisted AS STRING) AS delisted, {_states_select('s')}
FROM lst LEFT JOIN (SELECT * FROM state WHERE track = 'stock') s USING (symbol)
GROUP BY 1, 2 ORDER BY 1, 2"""


def _fund_array(codes: Sequence[str]) -> str:
    for c in codes:
        if not rh._CODE.fullmatch(c):
            raise ValueError("a fund code is not plain")
    if not codes:
        raise ValueError("the config names no fund")
    return "[" + ", ".join(f"'{c}.US'" for c in codes) + "]"


def sql_funds(t: Tables, codes: Sequence[str]) -> str:
    return f"""WITH {_state_cte(t)}
SELECT {_states_select('s')}
FROM UNNEST({_fund_array(codes)}) AS symbol LEFT JOIN (SELECT * FROM state WHERE track = 'fund') s USING (symbol)"""


def sql_off_list(t: Tables, list_id: str, codes: Sequence[str]) -> str:
    return f"""WITH {_state_cte(t)}, {_lst(t, list_id, 'ls.symbol')}
SELECT COUNTIF(s.track = 'stock' AND l.symbol IS NULL) AS stock_off,
  COUNTIF(s.track = 'stock' AND l.symbol IS NULL AND s.ok IS NOT NULL) AS stock_off_ok,
  COUNTIF(s.track = 'stock' AND l.symbol IS NULL AND s.ok.bars > 0) AS stock_off_nonempty,
  COUNTIF(s.track = 'fund' AND s.ok IS NOT NULL AND s.symbol NOT IN UNNEST({_fund_array(codes)})) AS fund_off_ok,
  COUNTIF(s.track = 'fund' AND s.ok.bars > 0 AND s.symbol NOT IN UNNEST({_fund_array(codes)})) AS fund_off_nonempty
FROM state s LEFT JOIN lst l ON s.track = 'stock' AND l.symbol = s.symbol"""


def sql_integrity(t: Tables) -> str:
    return f"""WITH {_state_cte(t)},
b AS (
  SELECT 'stock' AS track, x.symbol, x.fetch_id, COUNT(*) AS n, COUNT(DISTINCT x.date) AS nd,
         MIN(x.date) AS d0, MAX(x.date) AS d1
  FROM {t.ref(rh.TABLE_STOCK_BARS, 'x')} GROUP BY x.symbol, x.fetch_id
  UNION ALL
  SELECT 'fund', y.symbol, y.fetch_id, COUNT(*), COUNT(DISTINCT y.date), MIN(y.date), MAX(y.date)
  FROM {t.ref(rh.TABLE_FUND_BARS, 'y')} GROUP BY y.symbol, y.fetch_id),
counted AS (SELECT track, symbol, ok.fetch_id, ok.bars, ok.first_date, ok.last_date FROM state WHERE ok IS NOT NULL),
f AS (SELECT fe.fetch_id, COUNT(*) AS fetch_rows, ANY_VALUE(fe.track) AS track, ANY_VALUE(fe.symbol) AS symbol,
             ANY_VALUE(fe.status) AS status
      FROM {t.ref(rh.TABLE_FETCHES, 'fe')} GROUP BY fe.fetch_id),
c1 AS (
  SELECT c.track, COUNT(*) AS ok_fetches, COUNTIF(c.bars > 0) AS ok_nonempty,
    COUNTIF(b.fetch_id IS NULL AND c.bars > 0) AS recorded_not_stored,
    COUNTIF(b.fetch_id IS NOT NULL AND b.n IS DISTINCT FROM c.bars) AS count_mismatch,
    COUNTIF(b.fetch_id IS NOT NULL AND b.nd IS DISTINCT FROM b.n) AS duplicate_dates,
    COUNTIF(b.fetch_id IS NOT NULL AND (b.d0 IS DISTINCT FROM c.first_date OR b.d1 IS DISTINCT FROM c.last_date))
      AS span_mismatch,
    IFNULL(SUM(b.n), 0) AS bars_counted
  FROM counted c LEFT JOIN b ON b.track = c.track AND b.symbol = c.symbol AND b.fetch_id = c.fetch_id
  GROUP BY c.track),
c2 AS (
  SELECT b.track,
    IFNULL(SUM(IF(f.fetch_id IS NULL, b.n, 0)), 0) AS orphan_bars,
    IFNULL(SUM(IF(f.fetch_id IS NOT NULL AND (f.track != b.track OR f.symbol != b.symbol), b.n, 0)), 0)
      AS foreign_bars,
    IFNULL(SUM(IF(f.track = b.track AND f.symbol = b.symbol AND f.status != 'ok', b.n, 0)), 0) AS bars_on_not_ok,
    IFNULL(SUM(IF(f.track = b.track AND f.symbol = b.symbol AND f.status = 'ok' AND c.fetch_id IS NULL, b.n, 0)), 0)
      AS superseded_bars
  FROM b LEFT JOIN f ON f.fetch_id = b.fetch_id
         LEFT JOIN counted c ON c.track = b.track AND c.symbol = b.symbol AND c.fetch_id = b.fetch_id
  GROUP BY b.track),
c3 AS (SELECT track, COUNTIF(fetch_rows > 1) AS duplicate_fetch_ids FROM f GROUP BY track)
SELECT x.track, IFNULL(c1.ok_fetches, 0) AS ok_fetches, IFNULL(c1.ok_nonempty, 0) AS ok_nonempty,
  IFNULL(c1.recorded_not_stored, 0) AS recorded_not_stored,
  IFNULL(c1.count_mismatch, 0) AS count_mismatch, IFNULL(c1.duplicate_dates, 0) AS duplicate_dates,
  IFNULL(c1.span_mismatch, 0) AS span_mismatch, IFNULL(c1.bars_counted, 0) AS bars_counted,
  IFNULL(c2.orphan_bars, 0) AS orphan_bars, IFNULL(c2.foreign_bars, 0) AS foreign_bars,
  IFNULL(c2.bars_on_not_ok, 0) AS bars_on_not_ok, IFNULL(c2.superseded_bars, 0) AS superseded_bars,
  IFNULL(c3.duplicate_fetch_ids, 0) AS duplicate_fetch_ids
FROM (SELECT 'fund' AS track UNION ALL SELECT 'stock') x
  LEFT JOIN c1 USING (track) LEFT JOIN c2 USING (track) LEFT JOIN c3 USING (track)
ORDER BY x.track"""


def sql_dropped(t: Tables, list_id: str) -> str:
    """Rows the collector dropped from each name's accepted fetch."""
    return f"""WITH {_state_cte(t)}, {_lst(t, list_id)}
SELECT CAST(lst.tier AS STRING) AS tier, CAST(lst.delisted AS STRING) AS delisted,
  CASE WHEN s.ok.bad_rows * 1.0 / (s.ok.bad_rows + s.ok.bars) < 0.01 THEN 'under_1pct'
       WHEN s.ok.bad_rows * 1.0 / (s.ok.bad_rows + s.ok.bars) < 0.1 THEN '1_to_10pct'
       WHEN s.ok.bad_rows * 1.0 / (s.ok.bad_rows + s.ok.bars) < 0.5 THEN '10_to_50pct' ELSE '50pct_or_more' END AS band,
  COUNT(*) AS names, SUM(s.ok.bad_rows) AS dropped, SUM(s.ok.bars) AS kept
FROM lst JOIN state s ON s.track = 'stock' AND s.symbol = lst.symbol
WHERE s.ok IS NOT NULL AND s.ok.bad_rows > 0
GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"""


def sql_bars(t: Tables, captured_day: str) -> str:
    if not rh._DAY.fullmatch(captured_day or ""):
        raise ValueError("the capture day is not a date")

    def one(track: str, table: str) -> str:
        return f"""SELECT '{track}' AS track, COUNT(*) AS bars,
    COUNTIF(x.high < x.low) AS high_below_low,
    COUNTIF(x.low IS NOT NULL AND x.high IS NOT NULL
            AND (x.close < x.low * (1 - 1e-6) OR x.close > x.high * (1 + 1e-6))) AS close_outside,
    COUNTIF(x.low IS NOT NULL AND x.high IS NOT NULL AND x.open IS NOT NULL
            AND (x.open < x.low * (1 - 1e-6) OR x.open > x.high * (1 + 1e-6))) AS open_outside,
    COUNTIF(x.adj_close IS NULL) AS no_adj_close, COUNTIF(x.volume IS NULL) AS no_volume,
    COUNTIF(x.volume = 0) AS zero_volume,
    COUNTIF(x.volume = 0 AND x.open = x.close AND x.high = x.close AND x.low = x.close) AS flat_zero_volume,
    COUNTIF(EXTRACT(DAYOFWEEK FROM x.date) IN (1, 7)) AS weekend,
    COUNTIF(x.date > DATE '{captured_day}') AS after_capture,
    COUNT(DISTINCT x.fetch_id) AS names_with_bars
  FROM {t.ref(table, 'x')}
  JOIN (SELECT symbol, ok.fetch_id FROM state WHERE track = '{track}' AND ok IS NOT NULL) c
    ON c.symbol = x.symbol AND c.fetch_id = x.fetch_id"""
    return f"""WITH {_state_cte(t)}
{one('fund', rh.TABLE_FUND_BARS)}
UNION ALL
{one('stock', rh.TABLE_STOCK_BARS)}
ORDER BY track"""


def _identity_ctes(t: Tables, list_id: str) -> str:
    return f"""{_lst(t, list_id, 'ls.symbol, ls.code, ls.tier, ls.delisted, ls.isin, ls.in_both')},
g AS (SELECT isin, COUNT(*) AS c, LOGICAL_OR(delisted) AND LOGICAL_OR(NOT delisted) AS both_lists,
             COUNT(DISTINCT tier) AS tiers,
             ARRAY_AGG(STRUCT(symbol, tier, delisted) ORDER BY symbol) AS codes
      FROM lst WHERE isin IS NOT NULL AND TRIM(isin) != '' GROUP BY isin HAVING COUNT(*) > 1),
old AS (SELECT code, REGEXP_EXTRACT(code, r'^(.*?){_RENAMED}$') AS base FROM lst
        WHERE REGEXP_CONTAINS(code, r'{_RENAMED}$')),
held AS (SELECT DISTINCT code FROM lst),
r AS (SELECT o.base, ARRAY_AGG(o.code ORDER BY o.code) AS renamed, LOGICAL_OR(h.code IS NOT NULL) AS held_again
      FROM old o LEFT JOIN held h ON h.code = o.base GROUP BY o.base)"""


def sql_identity(t: Tables, list_id: str) -> str:
    return f"""WITH {_identity_ctes(t, list_id)}
SELECT
  (SELECT COUNT(*) FROM lst) AS names,
  (SELECT COUNTIF(isin IS NULL OR TRIM(isin) = '') FROM lst) AS no_isin,
  (SELECT COUNT(*) FROM g) AS isin_groups,
  (SELECT IFNULL(SUM(c), 0) FROM g) AS isin_group_codes,
  (SELECT COUNTIF(both_lists) FROM g) AS isin_groups_both_lists,
  (SELECT COUNTIF(tiers > 1) FROM g) AS isin_groups_across_tiers,
  (SELECT COUNT(*) FROM old) AS renamed_codes,
  (SELECT COUNT(*) FROM r) AS renamed_bases,
  (SELECT COUNTIF(held_again) FROM r) AS renamed_bases_held_again,
  (SELECT COUNTIF(in_both) FROM lst) AS codes_on_both_lists"""


def sql_exceptions(t: Tables, list_id: str) -> str:
    """The private list behind the public counts: every ISIN group, every renamed code, every name whose
    state is unreadable or failed. It goes to BigQuery only, never to the log or the report."""
    return f"""WITH {_state_cte(t)}, {_identity_ctes(t, list_id)}
SELECT 'isin_group' AS kind, isin AS key, TO_JSON_STRING(codes) AS detail FROM g
UNION ALL
SELECT 'renamed_code', base, TO_JSON_STRING(STRUCT(renamed, held_again)) FROM r
UNION ALL
SELECT s.state, s.symbol, TO_JSON_STRING(STRUCT(lst.tier, lst.delisted))
FROM state s JOIN lst ON s.track = 'stock' AND s.symbol = lst.symbol WHERE s.state IN ('unreadable', 'failed')
ORDER BY kind, key"""


def sql_splits(t: Tables, list_id: str) -> str:
    return f"""WITH {_state_cte(t)},
x AS (
  SELECT bars.symbol, bars.close / LAG(bars.close) OVER w AS r, bars.adj_close / LAG(bars.adj_close) OVER w AS ra
  FROM {t.ref(rh.TABLE_STOCK_BARS, 'bars')}
  JOIN (SELECT symbol, ok.fetch_id FROM state WHERE track = 'stock' AND ok IS NOT NULL) c
    ON c.symbol = bars.symbol AND c.fetch_id = bars.fetch_id
  WINDOW w AS (PARTITION BY bars.symbol ORDER BY bars.date)),
e AS (SELECT symbol, r > 1 AS reverse FROM x
      WHERE (r > {SPLIT_UP} OR r < {SPLIT_DOWN}) AND ra IS NOT NULL AND ABS(ra - 1) < {ADJ_STILL}),
{_lst(t, list_id, 'ls.symbol, ls.tier')}
SELECT CAST(lst.tier AS STRING) AS tier, COUNT(*) AS events, COUNT(DISTINCT e.symbol) AS names,
       COUNTIF(e.reverse) AS reverse_events
FROM e JOIN lst USING (symbol) GROUP BY 1 ORDER BY 1"""


# --------------------------------------------------------------------- the report
def _int(v: Any) -> int:
    if v is None or v == "":
        return 0
    return int(float(v))


def _counts(row: Dict[str, Any], fields: Sequence[str]) -> Dict[str, int]:
    """The named counts of an answer row. A missing or null count is refused: every count the queries return is
    a COUNT or wrapped in IFNULL, so a null means the answer is not what was asked (ChatGPT, 17 Dec 2026)."""
    missing = [f for f in fields if row.get(f) is None or row.get(f) == ""]
    if missing:
        raise RuntimeError("the archive's answer lacks " + ", ".join(missing))
    out = {}
    for f in fields:
        try:
            v = float(row[f])
        except (TypeError, ValueError):
            raise RuntimeError(f"the archive's answer holds a count that is not a number: {f}") from None
        if v < 0 or v != int(v):
            raise RuntimeError(f"the archive's answer holds a count that is not a whole number: {f}")
        out[f] = int(v)
    return out


def _rows_to_cells(rows: List[Dict[str, Any]], keys: Sequence[str], fields: Sequence[str]) -> List[Dict[str, Any]]:
    out = []
    for r in rows:
        if any(k not in r or r[k] is None for k in keys):
            raise RuntimeError("the archive's answer lacks " + ", ".join(k for k in keys if k not in r or r[k] is None))
        out.append({**{k: str(r[k]) for k in keys}, **_counts(r, fields)})
    return out


def _single(rows: List[Dict[str, Any]], what: str) -> Dict[str, Any]:
    if len(rows) != 1:
        raise RuntimeError(f"the archive did not answer one row for {what}")
    return rows[0]


COVERAGE_FIELDS = ("names",) + STATES
INTEGRITY_FIELDS = ("ok_fetches", "ok_nonempty", "recorded_not_stored", "count_mismatch", "duplicate_dates", "span_mismatch",
                    "bars_counted", "orphan_bars", "foreign_bars", "bars_on_not_ok", "superseded_bars",
                    "duplicate_fetch_ids")
INTEGRITY_BLOCKING = ("recorded_not_stored", "count_mismatch", "duplicate_dates", "span_mismatch", "foreign_bars",
                      "duplicate_fetch_ids")
OFF_FIELDS = ("stock_off", "stock_off_ok", "stock_off_nonempty", "fund_off_ok", "fund_off_nonempty")
BARS_FIELDS = ("bars", "high_below_low", "close_outside", "open_outside", "no_adj_close", "no_volume",
               "zero_volume", "flat_zero_volume", "weekend", "after_capture", "names_with_bars")
IDENTITY_FIELDS = ("names", "no_isin", "isin_groups", "isin_group_codes", "isin_groups_both_lists",
                   "isin_groups_across_tiers", "renamed_codes", "renamed_bases", "renamed_bases_held_again",
                   "codes_on_both_lists")
EXCEPTION_KINDS = ("isin_group", "renamed_code", "unreadable", "failed")


def blocks_of(report: Dict[str, Any]) -> List[str]:
    """The registry's open items, in a fixed order."""
    cov = report["coverage"]["stocks"] + [report["coverage"]["funds"]]
    out = []
    if any(c["not_read"] for c in cov):
        out.append("not_yet_read")
    if any(c["unreadable"] or c["failed"] or c["other"] for c in cov):
        out.append("unreadable_or_failed")
    if any(r[k] for r in report["integrity"] for k in INTEGRITY_BLOCKING) or any(c["ok_empty"] for c in cov) \
            or any(r["ok_nonempty"] != r["ok_fetches"] for r in report["integrity"]):
        out.append("integrity")                  # an accepted fetch with no bars, on the list or off it, is one
    if report["identity"]["isin_groups"]:      # no link is recorded yet: every group is open
        out.append("isin_groups_unlinked")
    return out


def _by_track(rows: List[Dict[str, Any]], what: str) -> Dict[str, Dict[str, Any]]:
    tracks = sorted(r["track"] for r in rows)
    if tracks != ["fund", "stock"]:
        raise RuntimeError(f"the {what} answer does not hold both tracks once")
    return {r["track"]: r for r in rows}


def check_totals(report: Dict[str, Any], n_funds: int) -> None:
    """Every part is read at one snapshot, so the parts must agree; a report whose totals disagree is not
    published (ChatGPT, 17 Dec 2026)."""
    integ, bars = _by_track(report["integrity"], "integrity"), _by_track(report["bars"], "bars")
    cov, funds, off = report["coverage"]["stocks"], report["coverage"]["funds"], report["coverage"]["off_list"]
    for c in cov + [funds]:
        if sum(c[s] for s in STATES) != c["names"]:
            raise RuntimeError("a coverage cell's states do not add up to its names")
    problems = []
    for tr in ("fund", "stock"):
        if integ[tr]["bars_counted"] != bars[tr]["bars"]:
            problems.append(f"{tr} bars: {integ[tr]['bars_counted']} counted, {bars[tr]['bars']} checked")
        if integ[tr]["ok_nonempty"] != bars[tr]["names_with_bars"]:
            problems.append(f"{tr} names with bars: {bars[tr]['names_with_bars']} checked, "
                            f"{integ[tr]['ok_nonempty']} accepted fetches with bars")
        if integ[tr]["ok_nonempty"] > integ[tr]["ok_fetches"]:
            problems.append(f"{tr}: more accepted fetches with bars than accepted fetches")
    nonempty = sum(c["ok"] for c in cov) + off["stock_off_nonempty"]
    if integ["stock"]["ok_nonempty"] != nonempty:
        problems.append(f"stock accepted fetches with bars: {integ['stock']['ok_nonempty']} against {nonempty} by coverage")
    if integ["fund"]["ok_nonempty"] != funds["ok"] + off["fund_off_nonempty"]:
        problems.append("fund accepted fetches with bars differ from the fund coverage")
    accepted = sum(c["ok"] + c["ok_empty"] for c in cov) + off["stock_off_ok"]
    if integ["stock"]["ok_fetches"] != accepted:
        problems.append(f"stock accepted fetches: {integ['stock']['ok_fetches']} against {accepted} by coverage")
    if integ["fund"]["ok_fetches"] != funds["ok"] + funds["ok_empty"] + off["fund_off_ok"]:
        problems.append("fund accepted fetches differ from the fund coverage")
    if funds["names"] != n_funds:
        problems.append(f"funds: {funds['names']} covered of {n_funds} in the config")
    if report["identity"]["names"] != sum(c["names"] for c in cov):
        problems.append(f"names: {report['identity']['names']} by identity, {sum(c['names'] for c in cov)} by coverage")
    tiers = {c["tier"] for c in cov}
    if any(s["tier"] not in tiers for s in report["splits"]) or any(d["tier"] not in tiers for d in report["dropped"]):
        problems.append("a split or dropped-row tier is not on the list")
    if problems:
        raise RuntimeError("the parts of the report disagree: " + "; ".join(problems))


_ISIN = re.compile(r"[A-Z]{2}[A-Z0-9]{9}[0-9]")


def _member(m: Any) -> bool:
    return (isinstance(m, dict) and isinstance(m.get("symbol"), str) and m["symbol"].endswith(".US")
            and m.get("tier") in (1, 2) and isinstance(m.get("delisted"), bool))


def check_exceptions(report: Dict[str, Any], rows: List[Dict[str, Any]]) -> None:
    """The private list must hold exactly what the public counts say: one row a (kind, key), every row's detail
    of the shape its kind needs, and the members it lists adding up to the counts (ChatGPT, 17 Dec 2026)."""
    n = {k: 0 for k in EXCEPTION_KINDS}
    seen = set()
    members = renamed = held = 0
    grouped: set = set()
    for r in rows:
        kind, key = r.get("kind"), r.get("key")
        if kind not in n or not key or (kind, key) in seen:
            raise RuntimeError("the exception list holds a row it should not, or a key twice")
        seen.add((kind, key))
        n[kind] += 1
        try:
            detail = json.loads(r.get("detail") or "")
        except ValueError:
            raise RuntimeError("an exception row's detail is not JSON") from None
        if kind == "isin_group":
            if not _ISIN.fullmatch(key) or not isinstance(detail, list) or len(detail) < 2 \
                    or not all(_member(m) for m in detail) or len({m["symbol"] for m in detail}) != len(detail):
                raise RuntimeError("an ISIN group's row is not a group of two or more codes")
            if grouped & {m["symbol"] for m in detail}:
                raise RuntimeError("a code is in more than one ISIN group")
            grouped |= {m["symbol"] for m in detail}
            members += len(detail)
        elif kind == "renamed_code":
            codes = detail.get("renamed") if isinstance(detail, dict) else None
            pattern = re.compile(re.escape(key) + _RENAMED)
            if not isinstance(codes, list) or not codes or len(set(map(str, codes))) != len(codes) \
                    or not all(isinstance(c, str) and pattern.fullmatch(c) for c in codes) \
                    or not isinstance(detail.get("held_again"), bool):
                raise RuntimeError("a renamed code's row does not list its distinct renamed codes")
            renamed += len(codes)
            held += int(detail["held_again"])
        else:
            if not key.endswith(".US") or not isinstance(detail, dict) or detail.get("tier") not in (1, 2) \
                    or not isinstance(detail.get("delisted"), bool):
                raise RuntimeError("an unreadable or failed name's row lacks its tier and list")
    cov, ident = report["coverage"]["stocks"], report["identity"]
    want = {"isin_group": ident["isin_groups"], "renamed_code": ident["renamed_bases"],
            "unreadable": sum(c["unreadable"] for c in cov), "failed": sum(c["failed"] for c in cov)}
    if n != want or members != ident["isin_group_codes"] or renamed != ident["renamed_codes"] \
            or held != ident["renamed_bases_held_again"]:
        raise RuntimeError("the exception list does not match the report's counts")


def build_report(query: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str, cfg: Dict[str, Any],
                 now: _dt.datetime, with_exceptions: bool = False) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    at = str(_single(query(sql_snapshot()), "the snapshot").get("at") or "")
    t = Tables(project, dataset, at)
    head = _single(query(sql_list_head(t)), "the stored names list")
    list_id = str(head.get("list_id") or "")
    captured_day = str(head.get("captured") or "")[:10]
    codes = rh.fund_codes(cfg)
    one = lambda sql, what: _single(query(sql), what)  # noqa: E731
    report: Dict[str, Any] = {
        "made_at": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "snapshot_at": at,
        "list_id": list_id,
        "list_captured_day": captured_day,
        "coverage": {
            "stocks": _rows_to_cells(query(sql_coverage(t, list_id)), ("tier", "delisted"), COVERAGE_FIELDS),
            "funds": _counts(one(sql_funds(t, codes), "funds"), COVERAGE_FIELDS),
            "off_list": _counts(one(sql_off_list(t, list_id, codes), "names off the list"), OFF_FIELDS),
        },
        "integrity": _rows_to_cells(query(sql_integrity(t)), ("track",), INTEGRITY_FIELDS),
        "dropped": _rows_to_cells(query(sql_dropped(t, list_id)), ("tier", "delisted", "band"),
                                  ("names", "dropped", "kept")),
        "bars": _rows_to_cells(query(sql_bars(t, captured_day)), ("track",), BARS_FIELDS),
        "identity": _counts(one(sql_identity(t, list_id), "identity"), IDENTITY_FIELDS),
        "splits": _rows_to_cells(query(sql_splits(t, list_id)), ("tier",), ("events", "names", "reverse_events")),
        "thresholds": {"split_up": SPLIT_UP, "split_down": SPLIT_DOWN, "adjusted_still": ADJ_STILL},
    }
    check_totals(report, len(codes))
    report["blocks"] = blocks_of(report)
    exceptions: List[Dict[str, Any]] = []
    if with_exceptions:
        exceptions = [{"kind": str(r.get("kind") or ""), "key": str(r.get("key") or ""),
                       "detail": None if r.get("detail") is None else str(r["detail"])}
                      for r in query(sql_exceptions(t, list_id))]
        check_exceptions(report, exceptions)
    return report, exceptions


def summary(report: Dict[str, Any]) -> List[str]:
    """The lines for the log and the step summary: counts only."""
    lines = [f"snapshot {report['snapshot_at']}; names list captured {report['list_captured_day']}"]
    for c in report["coverage"]["stocks"]:
        side = "delisted" if c["delisted"] == "true" else "listed"
        lines.append(f"tier {c['tier']} {side}: {c['names']} names - {c['ok']} with bars, {c['no_data']} no data, "
                     f"{c['unreadable']} unreadable, {c['failed']} failed, {c['other']} other, "
                     f"{c['not_read']} not yet read, {c['ok_empty']} ok without bars")
    f = report["coverage"]["funds"]
    lines.append(f"funds: {f['names']} - {f['ok']} with bars, {f['not_read']} not yet read, "
                 f"{f['unreadable'] + f['failed'] + f['no_data'] + f['other']} other")
    o = report["coverage"]["off_list"]
    lines.append(f"fetched but not on the list: {o['stock_off']} stocks ({o['stock_off_ok']} with an accepted fetch), "
                 f"{o['fund_off_ok']} funds")
    for r in report["integrity"]:
        lines.append(f"integrity {r['track']}: {r['ok_fetches']} counted fetches, {r['bars_counted']} bars; "
                     f"mismatches {r['count_mismatch']} count, {r['duplicate_dates']} dates, {r['span_mismatch']} span, "
                     f"{r['recorded_not_stored']} missing, {r['foreign_bars']} under another name, "
                     f"{r['duplicate_fetch_ids']} repeated fetch ids; {r['orphan_bars']} orphan bars, "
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
    lines.append(f"rows dropped from accepted fetches: {dropped} on {sum(d['names'] for d in report['dropped'])} names")
    lines.append("open items: " + (", ".join(report["blocks"]) or "none"))
    return lines


def _ts(at: str) -> str:
    """The snapshot as BigQuery loads a TIMESTAMP: 2026-12-17T12:16:46.585015Z."""
    return at.replace(" ", "T").replace("+00", "Z")


def exception_rows(exceptions: List[Dict[str, Any]], report: Dict[str, Any], report_sha: str,
                   run_id: str) -> List[Dict[str, Any]]:
    return [{"reconciled_at": report["made_at"], "snapshot_at": _ts(report["snapshot_at"]),
             "list_id": report["list_id"], "report_sha256": report_sha, "kind": e["kind"], "key": e["key"],
             "detail": e["detail"], "script_version": __version__, "run_id": run_id or None} for e in exceptions]


def record_row(report_json: str, report: Dict[str, Any], registry_sha: str, config_sha: str,
               run_id: str, commit: str) -> Dict[str, Any]:
    return {"reconciled_at": report["made_at"], "snapshot_at": _ts(report["snapshot_at"]), "list_id": report["list_id"], "blocks": ",".join(report["blocks"]),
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
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        report, exceptions = build_report(query, project, dataset, cfg, now_fn(), with_exceptions=args.write)
        report["registry_sha256"] = sha_file(REGISTRY_PATH)
        report["config_sha256"] = cfg_sha
        report["script_version"] = __version__
        text = json.dumps(report, sort_keys=True, separators=(",", ":"))
        Path(args.out).write_text(text + "\n", encoding="utf-8")
        for line in summary(report):
            _out(line)
        if args.write:
            run_id = rh._env("GITHUB_RUN_ID")
            row = record_row(text, report, report["registry_sha256"], cfg_sha, run_id, rh._env("GITHUB_SHA"))
            for table, spec in ((TABLE_EXC, SPEC_EXC), (TABLE_RECON, SPEC_RECON)):
                asd.ensure_table(session, project, dataset, table, spec=spec)
            if exceptions:                        # the private list first: a report row never lacks its list
                asd.load(session, project, dataset, location, TABLE_EXC, None,
                         exception_rows(exceptions, report, row["report_sha256"], run_id), run_id,
                         schema=SCHEMA_EXC, disposition="WRITE_APPEND")
            asd.load(session, project, dataset, location, TABLE_RECON, None, [row], run_id,
                     schema=SCHEMA_RECON, disposition="WRITE_APPEND")
            _out(f"recorded: report {row['report_sha256'][:12]} and {len(exceptions)} exception rows")
        else:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
