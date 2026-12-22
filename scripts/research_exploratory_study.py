#!/usr/bin/env python3
"""scripts/research_exploratory_study.py - study X: the check, its acceptance and the single run (stage D of the build).

VERSION 0.1.0 (2026-12-22)

check   Reads everything the study needs at one instant, decides the volume publication again, builds the 44 scenarios'
        memberships and the price paths, and publishes counts and digests only: no return, no symbol. The report has a
        'core' - what was counted and the digests of the content it rests on - and beside it what changes from day to
        day without changing the content: the instant, the run ids, the time and the memory it took.
accept  A person or the outside review reads the report; its SHA-256 goes into
        config/research_exploratory_acceptance_v1.json by a dated commit. Null until then: the run refuses. A session
        on which fewer than half as many members trade as in the ten before may be a feed outage: the report lists each,
        and the run refuses until the same commit classifies it as benign, with what it was and the evidence. A
        confirmed outage or suspension blocks the study: its treatment is not built (registry, observations.safeguard).
run     Once. It prepares the same inputs again; its core must equal the accepted one byte for byte, code included. It
        reserves the run before any rule is ranked, measures (scripts/research_exploratory_run.py), writes every row in one
        load, reads them back and closes the reservation with their digest. A complete run is a no-op; anything between
        is reconciled by a person and never measured again. Reserving closes the claim of registry 1.0.4's joint run on
        this history (config/research_exploratory_v1.json).

WRITES (append only) research_exploratory_checks, research_exploratory_reservations, research_exploratory_results. Nothing
live reads them. The result can only name rules for a forward paper trial.
SWITCH  repository Variable TFB_RESEARCH_EXPLORATORY=off reads nothing.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import resource
import sys
import time
import traceback
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import research_exploratory as rx            # noqa: E402  same folder: the memberships
import research_exploratory_run as xr        # noqa: E402  same folder: the measurement
import research_joint as rj                  # noqa: E402  same folder: the arithmetic
import research_track_a as ta                # noqa: E402  same folder: the funds, the bills and their checks
import research_volume as rv                 # noqa: E402  same folder: the volume publication

__version__ = "0.1.0"

UTC = _dt.timezone.utc
Stop = rx.Stop
ACCEPT_PATH = ROOT / "config" / "research_exploratory_acceptance_v1.json"
TABLE_CHECKS, TABLE_RESERVATIONS, TABLE_RESULTS = (
    "research_exploratory_checks", "research_exploratory_reservations", "research_exploratory_results")
CODE = ("scripts/research_exploratory.py", "scripts/research_exploratory_run.py", "scripts/research_exploratory_study.py",
        "scripts/research_joint.py", "scripts/research_track_a.py", "scripts/research_volume.py", "scripts/research_identity.py",
        "scripts/research_reconcile.py", "scripts/research_history.py", "tests/test_research_exploratory.py",
        "tests/test_research_exploratory_run.py", "tests/test_research_exploratory_study.py", "tests/test_research_joint.py")
# What names a day's publication and not its content: it is reported beside the core.
DATED = ("snapshot_at", "volume_run", "volume_report_sha256", "volume_bound_sha256", "volume_snapshot_at", "identity_run", "identity_report_sha256", "identity_bound_sha256", "reconcile")
RESULT_ROWS = ("SPY", "BILLS", "EW_UNIVERSE", *sorted((*rj.RETURN_RULES, "B4", "B7")), "OBSERVATIONS", "CHOICE")


def _out(line: str) -> None:
    print(f"[study-x v{__version__}] {line}", flush=True)


def _text(x: Any) -> str:
    return json.dumps(x, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def code_digests() -> Dict[str, str]:
    return {n: hashlib.sha256((ROOT / n).read_bytes()).hexdigest() for n in CODE}


def masked(exc: BaseException) -> str:
    """A stop's own words without a symbol: X7 publishes none, the funds' included."""
    reg = json.loads((ROOT / "config" / "research_registry_v1_0_4.json").read_text(encoding="utf-8"))["track_a"]
    codes = "|".join(sorted({*reg["sector_funds"], *reg["asset_funds"]} - {"SPY"}, key=len, reverse=True))
    text = re.sub(r"[A-Za-z0-9^][A-Za-z0-9._\-]*\.US\b", "<symbol>", str(exc))
    return re.sub(rf"\b(?:{codes})\b", "<fund>", text)[:300]


# --------------------------------------------------------------------- the funds and the bills at the snapshot
def sql_funds(t: Any, codes: Sequence[str]) -> str:
    """Track A's reading of the accepted fund bars with their receipts, at the snapshot."""
    if any(not re.fullmatch(r"[A-Z]{2,5}", c) for c in codes):
        raise Stop("a fund code is not plain")
    arr = ", ".join(f"'{c}.US'" for c in codes)
    return f"""WITH ok AS (SELECT fe.symbol, ARRAY_AGG(fe.fetch_id ORDER BY fe.fetched_at DESC, fe.fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM {t.ref('research_fetches', 'fe')} WHERE fe.track = 'fund' AND fe.status = 'ok' AND fe.symbol IN ({arr}) GROUP BY fe.symbol)
SELECT b.symbol, CAST(b.date AS STRING) AS date, b.close, b.adj_close, b.volume,
  rc.bars AS receipt_bars, CAST(rc.first_date AS STRING) AS receipt_first, CAST(rc.last_date AS STRING) AS receipt_last
FROM {t.ref('research_fund_bars', 'b')} JOIN ok ON ok.symbol = b.symbol AND ok.fetch_id = b.fetch_id
JOIN {t.ref('research_fetches', 'rc')} ON rc.symbol = b.symbol AND rc.fetch_id = b.fetch_id
ORDER BY b.symbol, b.date"""


def sql_bills(t: Any, part: str, source: str) -> str:
    if (part, source) not in (("bills_treasury", "treasury"), ("bills_provider", "provider")):
        raise Stop("unknown bill part")
    return f"""WITH ok AS (SELECT rf.key, ARRAY_AGG(rf.fetch_id ORDER BY rf.fetched_at DESC, rf.fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM {t.ref('research_reference_fetches', 'rf')} WHERE rf.part = '{part}' AND rf.status = 'ok' GROUP BY rf.key)
SELECT CAST(r.date AS STRING) AS date, r.coupon FROM {t.ref('research_bill_rates', 'r')} JOIN ok ON r.fetch_id = ok.fetch_id
WHERE r.source = '{source}' AND r.tenor = '4WK' AND r.coupon IS NOT NULL ORDER BY r.date"""


def sql_track_a(t: Any, accepted: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{64}", accepted or ""):
        raise Stop("track A has no accepted check report")
    return f"SELECT c.* FROM {t.ref(ta.TABLE_CHECKS, 'c')} WHERE c.report_sha256 = '{accepted}'"


# --------------------------------------------------------------------- the inputs, prepared the same way twice
def prepare(query: Callable[[str], List[Dict[str, Any]]], present: Callable[[str], bool], project: str, dataset: str,
            now: _dt.datetime, forms_override: Optional[Sequence[str]] = None, reg: Optional[Dict[str, Any]] = None,
            seats: int = rx.SEATS) -> Tuple[Dict[str, Any], Dict[str, Any], xr.Inputs, Dict[str, Any], Tuple[xr.Reading, Any]]:
    """(the core, what is dated, the inputs, the registry, the other reading and its market). It ranks no rule: A4 and
    every stock signal stay sealed until the reservation. forms_override, reg and seats are for tests on short markets."""
    official, reg_sha, next_sha = ta.load_registries()
    reg = reg or official
    t, bound = rv.bind_inputs(query, project, dataset, present)
    w = rx.gather(t, bound, query, present, forms_override=forms_override, second=True)
    chosen: Dict[Tuple[str, str, str], List[str]] = {}
    count = rx.count_report(w, seats=seats, keep=chosen)
    held = count.pop("bound")

    codes = sorted({*reg["track_a"]["sector_funds"], *reg["track_a"]["asset_funds"], "SPY"})
    rows = query(sql_funds(t, codes))
    funds = ta.funds_from(rows, codes)
    bills = ta.bills_from(query(sql_bills(t, "bills_treasury", "treasury")))
    provider = ta.bills_from(query(sql_bills(t, "bills_provider", "provider")))
    checked = ta.check_report(funds, bills, provider, reg, True, now, ta.receipts_from(rows))
    if checked["status"] != "pass":
        raise Stop(f"the fund and bill checks of track A do not pass: {len(checked['blocks'])} blocks")
    track_a = str(ta.accepted_check(ta.load_json(ta.ACCEPT_PATH)[0]) or "")
    own = ta.code_digests()                                                     # track A's own verification, in full
    ta.verify_accepted(query(sql_track_a(t, track_a)), track_a, {
        "registry": reg_sha, "registry_1_0_4": next_sha, **{k: checked["digests"][k] for k in ("funds", "bills", "provider")},
        "script": own["script_sha256"], "tests": own["tests_sha256"], "review_tests": own["review_tests_sha256"]})

    sids = sorted({s for got in chosen.values() for s in got})
    cal = ta.Calendar(funds["SPY"].rows)
    y, m = (int(v) for v in reg["calendar"]["months"]["last"].split("-"))
    n, first, run = cal.index[cal.end_of(y, m)] + 1, cal.index[ta.parse_date(w.forms[0])] - 252, held["identity_run"]
    paths = xr.read_paths(query(xr.sql_paths(t, run, sids)), sids, n, xr.bridges(w.episodes), first)
    venue = {str(r["symbol"]): r["exchange"] for r in query(xr.sql_venues(t, held["list_id"]))}
    x = xr.build(w, chosen, paths, venue, funds, bills, reg)
    reading = xr.other_reading(w, chosen, seats)
    asked = sorted({s for got in reading.chosen.values() for s in got})
    every = xr.read_paths(query(xr.sql_paths(t, run, asked, stored=True)), asked, n, xr.bridges(w.episodes), first)
    other = xr.other_market(x, reading, every)
    core = {"study": "X", "config_sha256": rx.CONFIG_SHA256, "registry_sha256": reg_sha, "registry_1_0_4_sha256": next_sha,
            "bootstrap": bootstrap(len(x.per.months))[1], "count": count,
            "observation_definition": dict(reading.counts, paths_sha256=every.digest, paths=every.counts), "track_a_report_sha256": track_a, "content": {k: v for k, v in held.items() if k not in DATED},
            "inputs": x.counts, "digests": checked["digests"], "months": len(x.per.months), "securities": len(sids), "code": code_digests()}
    return json.loads(_text(core)), {k: held[k] for k in DATED}, x, reg, (reading, other)


BENIGN = "benign"


def unresolved_sessions(thin: Sequence[Dict[str, Any]], classed: Dict[str, Any]) -> List[str]:
    """The dates that no reviewed benign classification covers: each needs its class, what it was and the evidence."""
    def fine(c: Any) -> bool:
        return isinstance(c, dict) and c.get("class") == BENIGN and all(isinstance(c.get(k), str) and len(c[k].strip()) >= 10 for k in ("what", "evidence"))
    return [d["date"] for d in thin if not fine(classed.get(d["date"]))]


def bootstrap(months: int) -> Tuple[Any, Dict[str, Any]]:
    """The registered matrix of months, and what binds it: its shape and its digest."""
    index = rj.block_index(months)
    sha = hashlib.sha256(index.astype("<i4").tobytes()).hexdigest()
    if index.shape != (rj.DRAWS, months) or sha != rj.INDEX_SHA256:
        raise Stop("the bootstrap index is not the registered one")
    return index, {"draws": index.shape[0], "months": index.shape[1], "sha256": sha}


def verify_accepted(rows: Sequence[Dict[str, Any]], acc: str, core_sha: str) -> None:
    """Exactly one stored report with the accepted SHA-256; its bytes hash to it; it is a pass; its core hashes to its
    own digest and to today's."""
    if len(rows) != 1:
        raise Stop(f"{len(rows)} stored reports carry the accepted SHA-256; exactly one is required")
    row, text = rows[0], str(rows[0].get("report") or "")
    if _sha(text) != acc or row.get("report_sha256") != acc:
        raise Stop("the stored report's bytes do not hash to the accepted SHA-256")
    rep = json.loads(text)
    if rep.get("status") != "pass" or row.get("status") != "pass":
        raise Stop("the accepted report is not a pass")
    if not _sha(_text(rep["core"])) == rep.get("core_sha256") == row.get("core_sha256"):
        raise Stop("the accepted report's core does not hash to its digest")
    if core_sha != rep["core_sha256"]:
        raise Stop("today's core is not the accepted one: the data or the code changed; a new check is needed")


# --------------------------------------------------------------------- the tables
def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _T = "STRING", "TIMESTAMP"
_TAIL = [_f("script_version", _S, "REQUIRED", "version of this script"), _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
         _f("run_id", _S, "NULLABLE", "the workflow run")]
SCHEMA_CHECKS = [_f("checked_at", _T, "REQUIRED", "when the report was made (UTC)"), _f("status", _S, "REQUIRED", "pass"),
                 _f("report", _S, "REQUIRED", "the report as JSON: counts and digests; no return, no symbol"),
                 _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report as stored"),
                 _f("core_sha256", _S, "REQUIRED", "SHA-256 of its core: content and code, without dates and run ids"),
                 _f("code_sha256", _S, "REQUIRED", "digest of the code's own digests"),
                 _f("volume_run", _S, "REQUIRED", "the volume publication read"), *_TAIL]
SCHEMA_RESERVATIONS = [_f("reserved_at", _T, "REQUIRED", "when the row was written (UTC); a reserve row precedes any measurement"),
                       _f("kind", _S, "REQUIRED", "reserve, or complete after the rows read back"),
                       _f("reservation", _S, "REQUIRED", "the reservation; the result rows carry it"),
                       _f("results_sha256", _S, "NULLABLE", "complete rows: SHA-256 of the stored result rows"),
                       _f("check_report_sha256", _S, "REQUIRED", "the accepted check report"),
                       _f("config_sha256", _S, "REQUIRED", "SHA-256 of config/research_exploratory_v1.json"),
                       _f("provenance", _S, "REQUIRED", "JSON: the publications the run read that day, their instants and digests, and its own check"), *_TAIL]
SCHEMA_RESULTS = [_f("run_at", _T, "REQUIRED", "when the one run was made (UTC)"), _f("reservation", _S, "REQUIRED", "its reservation"),
                  _f("rule", _S, "REQUIRED", "a rule, a comparator, or CHOICE"), _f("verdict", _S, "NULLABLE", "the verdict; the chosen rules for CHOICE"),
                  _f("reason", _S, "NULLABLE", "why"), _f("figures", _S, "REQUIRED", "JSON: every figure"),
                  _f("check_report_sha256", _S, "REQUIRED", "the accepted check report"), _f("core_sha256", _S, "REQUIRED", "its core"),
                  _f("config_sha256", _S, "REQUIRED", "SHA-256 of config/research_exploratory_v1.json"), *_TAIL]
SPECS = {TABLE_CHECKS: (SCHEMA_CHECKS, None, ["status"], "Study X: counts and digests before any return; append-only"),
         TABLE_RESERVATIONS: (SCHEMA_RESERVATIONS, None, ["reservation"], "Study X: the reservation of the one run; append-only"),
         TABLE_RESULTS: (SCHEMA_RESULTS, None, ["rule"], "Study X: the one run; append-only")}
RESULT_FIELDS = tuple(f["name"] for f in SCHEMA_RESULTS)
SHARED = ("reservation", "check_report_sha256", "config_sha256", "script_version", "code_commit", "run_id")


def _canon(row: Dict[str, Any], fields: Sequence[str]) -> str:
    keep = {k: (None if row.get(k) in (None, "") else row.get(k)) for k in fields}
    for k in ("run_at", "reserved_at"):
        if k in keep:
            keep[k] = ta._instant(keep[k])
    return json.dumps(keep, sort_keys=True)


def results_digest(rows: Sequence[Dict[str, Any]]) -> str:
    return _sha("\n".join(sorted(_canon(r, RESULT_FIELDS) for r in rows)))


def state_of(res: Sequence[Dict[str, Any]], out: Sequence[Dict[str, Any]], acc: str) -> str:
    """'empty', 'complete', or what a person must reconcile."""
    if not res and not out:
        return "empty"
    claims = [r for r in res if r.get("kind") == "reserve"]
    done = [r for r in res if r.get("kind") == "complete"]
    if len(claims) != 1 or len(done) > 1 or len(claims) + len(done) != len(res) or claims[0].get("check_report_sha256") != acc:
        return "contested"
    if claims[0].get("results_sha256") not in (None, ""):                       # a reservation precedes every result
        return "corrupted"
    if not out:
        return "reserved without results"
    if sorted(str(r.get("rule")) for r in out) != sorted(RESULT_ROWS):
        return "partial"
    if not done:
        return "results without a completion"
    same = {_canon(r, SHARED) for r in (*claims, *done, *out)}
    try:
        core = json.loads(str(claims[0].get("provenance")))["core_sha256"]
    except (ValueError, TypeError, KeyError):
        core = None
    if len(same) != 1 or done[0].get("results_sha256") != results_digest(out) or done[0].get("provenance") != claims[0].get("provenance") \
            or core is None or {r.get("core_sha256") for r in out} != {core}:
        return "corrupted"
    return "complete"


# --------------------------------------------------------------------- main
def result_rows(res: Dict[str, Any], common: Dict[str, Any]) -> List[Dict[str, Any]]:
    chosen = res["chosen_for_the_paper_trial"]
    rows = [dict(common, rule=k, verdict=None, reason=None, figures=_text(res[k])) for k in ("SPY", "BILLS", "EW_UNIVERSE")]
    rows += [dict(common, rule=k, verdict=r["verdict"], reason=r["reason"], figures=_text(r)) for k, r in sorted(res["rules"].items())]
    rows.append(dict(common, rule="OBSERVATIONS", verdict=None, reason="what the definition of a valid observation changes (registry, observations.report)",
                     figures=_text(res["OBSERVATIONS"])))
    rows.append(dict(common, rule="CHOICE", verdict=",".join(chosen) or "none", figures=_text({"chosen": chosen, "alternatives": res["alternatives"]}),
                     reason="X6: rules that may be registered for a forward paper trial; no purchase rests on this"))
    if sorted(r["rule"] for r in rows) != sorted(RESULT_ROWS):
        raise Stop("the measurement did not give every row once")
    return rows


def summary(res: Dict[str, Any]) -> List[str]:
    lines = [f"SPY {res['SPY']['cagr']:.2%} a year, largest fall {res['SPY']['max_drawdown']:.1%}; bills {res['BILLS']['cagr']:.2%}"]
    for k, r in sorted(res["rules"].items()):
        b = r["base"]
        extra = f"; draws {r['draws_good']} of {len(r['draws'])}, qualifies {r['qualifies']}" if "qualifies" in r else ""
        test = f"; excess {r['test']['excess']:.3%} a month, t {r['test']['t']:.2f}, p {r['p']:.3f}" if "test" in r else ""
        lines.append(f"{k}: {r['verdict'].upper()} ({r['reason']}); growth {b['cagr']:.2%}, largest fall {b['max_drawdown']:.1%}{test}{extra}")
    lines.append("for a forward paper trial: " + (", ".join(res["chosen_for_the_paper_trial"]) or "none"))
    return lines


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Study X: the check, then the single accepted run.")
    ap.add_argument("mode", choices=("check", "run"))
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--once", action="store_true", help="check: nothing is read when this code's check is already recorded as a pass")
    ap.add_argument("--out", default="research_exploratory.json")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_RESEARCH_EXPLORATORY", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_RESEARCH_EXPLORATORY is off: nothing was read")
        return 0
    if args.mode == "run" and not args.write:
        _out("stopped: a run without --write measures nothing; use check")
        return 1
    import archive_market_series as ams    # same folder: the BigQuery session
    import archive_symbol_deep as asd      # same folder: table and load helpers
    import capture_safety as cs            # same folder: a query read in full
    project = os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = os.environ.get("TFB_BQ_DATASET", "tfb_archive")
    location = os.environ.get("TFB_BQ_LOCATION", "US")
    run_id, commit = os.environ.get("GITHUB_RUN_ID") or None, os.environ.get("GITHUB_SHA") or None
    tail = {"script_version": __version__, "code_commit": commit, "run_id": run_id}
    started = time.monotonic()
    reservation = ""
    try:
        if os.environ.get("TFB_STUDY_X_TESTS", "").strip().lower() != "passed":
            raise Stop("the tests did not pass before this step: nothing is read")
        rx.load_config()
        session = session if session is not None else ams.make_session()

        def query(sql: str) -> List[Dict[str, Any]]:
            return cs.query_all(session, project, location, sql, label="study-x")

        def present(table: str) -> bool:
            return bool(cs.table_present(session, project, dataset, table))

        def stored(table: str, where: str) -> List[Dict[str, Any]]:
            return query(f"SELECT * FROM `{project}.{dataset}.{table}` WHERE {where}") if present(table) else []

        def append(table: str, rows: List[Dict[str, Any]]) -> None:
            asd.ensure_table(session, project, dataset, table, spec=SPECS[table])
            asd.load(session, project, dataset, location, table, None, rows, run_id, schema=SPECS[table][0], disposition="WRITE_APPEND")

        code_sha = _sha(_text(code_digests()))
        ours = f"config_sha256 = '{rx.CONFIG_SHA256}'"
        acc = ""
        if args.mode == "check":
            if args.once and stored(TABLE_CHECKS, f"status = 'pass' AND code_sha256 = '{code_sha}'"):
                _out("this code's check is already recorded as a pass: nothing to do")
                return 0
        else:
            accepted = json.loads(ACCEPT_PATH.read_text(encoding="utf-8"))
            acc, resolved = str(accepted.get("accepted") or ""), dict(accepted.get("resolved_sessions") or {})
            if not re.fullmatch(r"[0-9a-f]{64}", acc):
                raise Stop("no check report is accepted: nothing is measured")
            state = state_of(stored(TABLE_RESERVATIONS, ours), stored(TABLE_RESULTS, ours), acc)
            if state == "complete":
                _out("study X has already run and its rows verify: nothing to do")
                return 0
            if state != "empty":
                raise Stop(f"study X is {state}: reconcile it; nothing is measured again")
        now = now_fn()
        stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        core, dated, x, reg, other = prepare(query, present, project, dataset, now)
        core_sha = _sha(_text(core))
        if args.mode == "check":
            rep = {"study": "X", "made_at": stamp, "status": "pass", "dated": dated, "core": core, "core_sha256": core_sha,
                   "seconds": round(time.monotonic() - started), "peak_memory_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024}
            text = _text(rep)
            Path(args.out).write_bytes(text.encode("utf-8"))                    # the file is the hashed bytes, exactly
            c = core["count"]
            _out(f"check pass: {c['formations']} formations, {len(c['rows'])} rows, {c['scenarios']} scenarios, {core['securities']} securities, "
                 f"{core['inputs']['observations']} observations, {rep['seconds']} s, {rep['peak_memory_mb']} MB")
            for d in core["inputs"]["thin_sessions"]:
                _out(f"to classify before the run: {d['date']}, {d['members_trading']} members trade, {d['mean_of_ten']} on average around it")
            _out(f"core sha256 {core_sha}")
            _out(f"report sha256 {_sha(text)}")
            if args.write:
                append(TABLE_CHECKS, [dict(tail, checked_at=stamp, status="pass", report=text, report_sha256=_sha(text), core_sha256=core_sha,
                                           code_sha256=code_sha, volume_run=dated["volume_run"])])
                _out("recorded in " + TABLE_CHECKS)
            return 0

        # ---- run: once, bound to the accepted report, reserved before any measurement
        verify_accepted(stored(TABLE_CHECKS, f"report_sha256 = '{acc}'"), acc, core_sha)
        open_days = unresolved_sessions(core["inputs"]["thin_sessions"], resolved)
        if open_days:
            raise Stop("these sessions may be feed outages and have no reviewed benign classification: " + ", ".join(open_days))
        index = bootstrap(len(x.per.months))[0]
        reservation = "rx-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + hashlib.sha256(os.urandom(16)).hexdigest()[:8]
        claim = dict(tail, reserved_at=stamp, kind="reserve", reservation=reservation, results_sha256=None, check_report_sha256=acc,
                     config_sha256=rx.CONFIG_SHA256, provenance=_text({"dated": dated, "core_sha256": core_sha}))
        append(TABLE_RESERVATIONS, [claim])
        fields = tuple(claim)

        def exclusive() -> bool:
            """Exactly one row under this study, ours, as written."""
            held = stored(TABLE_RESERVATIONS, ours)
            return len(held) == 1 and _canon(held[0], fields) == _canon(claim, fields)

        if not exclusive():
            raise Stop("the reservation is not ours alone or does not read back as written: nothing is measured; reconcile " + reservation)
        res = xr.measure(x, reg, index, _out)
        res["OBSERVATIONS"] = xr.impact(x, *other, float(reg["costs"]["base_per_side"]))
        res = json.loads(_text(res))
        rows = result_rows(res, dict(tail, run_at=stamp, reservation=reservation, check_report_sha256=acc, core_sha256=core_sha,
                                     config_sha256=rx.CONFIG_SHA256))
        if not exclusive():
            raise Stop("another reservation appeared during the measurement: nothing is published; reconcile " + reservation)
        append(TABLE_RESULTS, rows)
        back = stored(TABLE_RESULTS, ours)
        if results_digest(back) != results_digest(rows) or not exclusive():
            raise Stop("the stored rows are not what was measured, or the reservation is contested; reconcile " + reservation)
        append(TABLE_RESERVATIONS, [dict(claim, kind="complete", results_sha256=results_digest(back),
                                         reserved_at=now_fn().strftime("%Y-%m-%dT%H:%M:%SZ"))])
        done = state_of(stored(TABLE_RESERVATIONS, ours), stored(TABLE_RESULTS, ours), acc)
        if done != "complete":
            raise Stop(f"after the completion record the run reads as '{done}'; reconcile " + reservation)
        Path(args.out).write_bytes(_text(res).encode("utf-8"))
        for line in summary(res):
            _out(line)
        _out(f"recorded in {TABLE_RESULTS} under reservation {reservation}")
        return 0
    except (Stop, ta.Stop, rv.Stop, rv.ri.Stop, rj.Stop) as exc:
        _out("stopped: " + masked(exc))
        return 1
    except Exception as exc:  # noqa: BLE001      the message can carry a symbol: the log gets the type and the place
        place = [f"{Path(f.filename).name}:{f.lineno}" for f in traceback.extract_tb(exc.__traceback__) if "scripts" in f.filename]
        _out(f"stopped: {type(exc).__name__} at {' < '.join(place[::-1][:4])}")
        _out(f"reconcile {reservation}: it is never run again by itself" if reservation else "nothing was reserved")
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
