#!/usr/bin/env python3
"""Read-only, full-row audit for the GitHub automatic refresh pipeline.

VERSION 1.4.0 (2026-12-23) - until when a passed report stays passed. run(ahead_s=N) judges what it read a second time
as of N seconds later, with the same rules; when that fails it finds the last second that passes (deadline()). The report
carries it as good_through (ISO, UTC) - only for a report that passed clean, and only when it was asked for. The release of
the decision feed checks it at its last look (ChatGPT's review of 84fa5a21: evidence can pass its age between the audit
and the write). No further read; no rule, floor, verdict or exit code changes; without ahead_s nothing is added.

VERSION 1.3.6 (2026-12-11) - the public form covers a holding that stands twice, and is safe to apply twice.
public_payload() left one portfolio list as it was: "duplicates" and its failure line
"duplicate symbols: <symbols>". On My_Portfolio a symbol that stands twice is a holding
(the case of 10-11 Dec: an in-place write of a shorter block left an old row under it).
For that page the list is now a count and the line reads like the four others; a market
page's duplicates are printed as before. public_payload() and public_line() applied to
a report that is already public change nothing (a second pass used to count the words
of the public sentence). Report.payload(), every rule, floor, verdict and exit code are
UNTOUCHED. finalize_decision_publication 1.2.2 now stores this public form in the
verdict it writes and uploads.

VERSION 1.3.5 (2026-12-09) — a read the busy workbook did not answer is waited out too.
The page reads asked scripts/sheets_quota.py wait_for_transient: a quota answer and a
passing 5xx were waited out, a read that timed out and the busy workbook's HTTP 404
"Requested entity was not found" (sheets_quota 1.2.0, the sync of 9 Dec 07:14 Riyadh)
were raised at once. _transient_wait now asks wait_for_read, the rule for a READ: the
same waits for a quota answer (65 s, 65 s) and a passing 5xx (15 s, 30 s), and 30 s
then 60 s for a time-out or that 404. Still at most twice, still reads only, and every
other error is raised at once. The decision-surface audit 1.3.3 reads through the same
function (_read_with_retry), so the two audits of one final verdict wait on the same
faults. Rules, floors, coverage math, exit codes: UNTOUCHED.

VERSION 1.3.4 (2026-12-05) — no holding symbol in the public run log or artifact.
This repository is public, so its Actions logs and artifacts are public. The audit
printed its whole report (and uploaded it as full_refresh_coverage.json) with the
ledger's active_holdings list and the portfolio checks' symbol lists (run
47566066056, 5 Dec). The printed and written report is now public_payload(): the
holdings list becomes {count, sha256}, the four portfolio symbol lists become counts,
and their failure/warning lines keep their wording with a count in place of the
symbols. Report.payload(), every rule, floor, verdict and exit code are UNTOUCHED, so
the callers that read the audit in-process (the final publication guard, the coherent
archive) see exactly what they saw before.

VERSION 1.3.3 (2026-11-20) — a passing Sheets fault is waited out, not scored.
Run 44812767456 (20 Nov 20:36 UTC) went red in the same quota minute in which
Release Decision Feed met HTTP 429 "Read requests per minute per user"; a page
whose read raised was recorded "audit failed: <error>" and the run exited 2.
Each page read (bounded grid and complete A:A column) now waits out a quota
answer (65 s, 65 s) or a passing 5xx (15 s, 30 s) and tries again, at most
twice (scripts/sheets_quota.py 1.1.0 wait_for_transient). Every other error is
raised at once, unchanged. Rules, floors, coverage math, exit codes: UNTOUCHED.

VERSION 1.3.2 — Insights audits accept exactly the same current/legacy report
contracts and physical column order supported by the writer. Its non-symbol
row-count policy remains unchanged; no new report freshness rule is added.

VERSION 1.3.1 — exact scoped membership requires an independent complete A:A
read crossbound to the quality scan. Sparse tails beyond the audit bound fail
closed instead of certifying a partial window as the full approved membership.

VERSION 1.3.0 — standalone live audits require the approved current universe
policy. Market Leaders and Mutual Funds use its exact physical-symbol
membership, with explicit receipts for superseded historical/configured row
floors. Other coverage, acquisition and portfolio gates remain mandatory.

VERSION 1.2.2 — callers may supply explicit audited rules. The final publication
guard uses this to prevent environment settings weakening its acceptance floor.
Default standalone rules and exit-code behavior are unchanged.

VERSION 1.2.1 — fundamentals-only margin quarantine does not invalidate a
successful price acquisition. Its flag and fundamentals controls remain intact.

VERSION 1.2.0 — successful acquisitions and timestamp freshness are separate.
Valid price/provider, bounded retrieval time and unusable provenance are
checked per unique identity. Generated timestamps cannot green failed rows.
Physical row floors remain unchanged. Quote-asof is never inferred from the
retrieval stamp; legacy valid rows retain the established acquisition basis.

VERSION 1.1.0 (2026-09-08) — TIMEZONE TRUTH IN parse_dt (P-104)
WHY v1.1.0: parse_dt emitted THREE inconsistent bases: naive strings/serials
passed through as Riyadh wall time; "+HH:MM" ISO stamps were converted to
naive UTC (every downstream naive-Riyadh subtraction inflated their age by
exactly +3h — reproduced against the live _Status stamp); and "Z"-suffixed
stamps had the suffix blanket-stripped, so a UTC instant was silently read
as Riyadh (-3h). audit_grid additionally switched its `now0` basis on the
STAMP column header, which only ever accidentally matched. FIX: (1) new PURE
parse_dt_precision(v) -> (naive-Riyadh datetime | None, precision in
{"datetime","date","none"}) — aware inputs convert via astimezone(RIYADH);
"Z" is normalized to "+00:00", never stripped; naive inputs remain Riyadh
wall time; integer sheet serials and date-only formats report precision
"date" instead of fabricating midnight-as-instant. (2) parse_dt(v) is now a
thin wrapper returning only the datetime — same signature, uniform basis.
(3) audit_grid's now0 is unconditionally Riyadh-naive to match. Rules,
floors, coverage math, exit codes: UNTOUCHED.
"""
from __future__ import annotations
import argparse, asyncio, copy, hashlib, importlib, inspect, json, math, os, sys
from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

VERSION = "1.4.0"
END_COL, DEFAULT_MAX_ROWS = "EZ", 20000
SYMBOL = ("Symbol", "Ticker")
NAME = ("Name", "Company Name", "Instrument Name")
PRICE = ("Current Price", "Price", "Last Price")
STAMP = ("Last Updated (Riyadh)", "Last Updated (UTC)", "Last Updated")
QTY = ("Position Qty", "Quantity", "Shares")
COST = ("Avg Cost", "Average Cost", "Buy Price")

for p in (Path(__file__).resolve().parent, Path(__file__).resolve().parent.parent):
    if str(p) not in sys.path: sys.path.insert(0, str(p))

from core.data_validity import (  # noqa: E402
    acquisition_census, coverage_validity, retrieval_timestamp, row_acquisition,
    timestamp_freshness,
)
from core.sheets.insights_contract import (  # noqa: E402
    INSIGHTS_PAGE, aligned_keys as insights_keys, header_token as insights_header_token,
    find_header_row as insights_header_row, trim_headers as insights_trim_headers,
)
from scripts.critical_symbol_identity import canonicalize_symbol  # noqa: E402
from scripts.approved_universe_scope import (  # noqa: E402
    ScopePolicy, approved_floors, load_scope, validate_symbols,
)

@dataclass(frozen=True)
class Rule:
    page: str; min_rows: int; max_age_h: Optional[float]; min_fresh: float
    min_name: float; min_price: float; symbols: bool = True; portfolio: bool = False

@dataclass
class Result:
    page: str; status: str = "PENDING"; header_row: int = 0
    expected_cols: int = 0; actual_cols: int = 0; rows: int = 0; unique: int = 0
    min_rows: int = 0; fresh: int = 0; stale: int = 0; bad_stamps: int = 0
    fresh_pct: Optional[float] = None; name_pct: Optional[float] = None
    timestamp_fresh: int = 0; timestamp_fresh_pct: Optional[float] = None
    unknown_acquisitions: int = 0; invalid_acquisitions: int = 0
    acquisition_reasons: dict[str, int] = field(default_factory=dict)
    quote_asof_known: int = 0
    price_pct: Optional[float] = None; newest_age_h: Optional[float] = None
    oldest_age_h: Optional[float] = None; duplicates: list[str] = field(default_factory=list)
    blank_symbols: int = 0; missing_portfolio: list[str] = field(default_factory=list)
    extra_portfolio: list[str] = field(default_factory=list)
    missing_qty: list[str] = field(default_factory=list); missing_cost: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list); warnings: list[str] = field(default_factory=list)
    approved_scope: dict = field(default_factory=dict)
    def finish(self):
        self.status = "FAIL" if self.failures else ("WARN" if self.warnings else "PASS"); return self

@dataclass
class Report:
    generated_at_utc: str; sheet: str; schema_version: str; active_holdings: list[str]
    pages: list[Result] = field(default_factory=list); fatal: str = ""
    approved_scope: dict = field(default_factory=dict)
    good_through: str | None = None
    @property
    def code(self): return 3 if self.fatal else (2 if any(p.failures for p in self.pages) else (1 if any(p.warnings for p in self.pages) else 0))
    def payload(self):
        return {"script_version": VERSION, "generated_at_utc": self.generated_at_utc,
                "sheet": self.sheet, "schema_version": self.schema_version,
                "summary": {"pages": len(self.pages), "failures": sum(bool(p.failures) for p in self.pages),
                            "warnings": sum(bool(p.warnings) for p in self.pages), "exit_code": self.code, "fatal": self.fatal},
                "active_holdings": self.active_holdings, "approved_scope": self.approved_scope,
                "pages": [asdict(p) for p in self.pages],
                **({"good_through": self.good_through} if self.good_through else {})}

# 1.3.4: the public form of the report (run log and uploaded artifact of a public repository).
PRIVATE_SYMBOL_LISTS = ("missing_portfolio", "extra_portfolio", "missing_qty", "missing_cost")
PRIVATE_LINE_PREFIXES = ("active ledger symbols missing: ", "portfolio symbols not active in ledger: ",
                         "missing/non-positive quantity: ", "missing/non-positive cost: ")

# 1.3.6: on the portfolio page a symbol that stands twice is a holding too.
PORTFOLIO_PAGE = "My_Portfolio"
PORTFOLIO_SYMBOL_LISTS = ("duplicates",)
PORTFOLIO_LINE_PREFIXES = ("duplicate symbols: ",)
PUBLIC_LINE_END = " symbol(s), not printed (public log)"

def public_line(line, portfolio=False):
    """A failure/warning line with any portfolio symbol list replaced by its count. `portfolio`: the line belongs
    to the portfolio page, where a duplicate is a holding. A line that is already public is returned as it is."""
    if isinstance(line, str) and not line.endswith(PUBLIC_LINE_END):
        for prefix in PRIVATE_LINE_PREFIXES + (PORTFOLIO_LINE_PREFIXES if portfolio else ()):
            if line.startswith(prefix):
                count = len([x for x in line[len(prefix):].split(",") if x.strip()])
                return f"{prefix}{count}{PUBLIC_LINE_END}"
    return line

def public_payload(payload):
    """payload() without a holding symbol: active_holdings -> {count, sha256}; portfolio lists -> counts."""
    out = copy.deepcopy(payload)
    already = out.get("active_holdings")
    if not (isinstance(already, dict) and set(already) == {"count", "sha256"}):     # 1.3.6: a second pass changes nothing
        held = [str(x) for x in (already or [])] if isinstance(already, (list, tuple)) else []
        out["active_holdings"] = {"count": len(held), "sha256": hashlib.sha256("\n".join(sorted(held)).encode("utf-8")).hexdigest()}
    for page in out.get("pages") or []:
        if not isinstance(page, dict):
            continue
        portfolio = page.get("page") == PORTFOLIO_PAGE
        for key in PRIVATE_SYMBOL_LISTS + (PORTFOLIO_SYMBOL_LISTS if portfolio else ()):
            if isinstance(page.get(key), list):
                page[key] = len(page[key])
        for key in ("failures", "warnings"):
            if isinstance(page.get(key), list):
                page[key] = [public_line(x, portfolio) for x in page[key]]
    return out

def s(v):
    try: return "" if v is None else str(v).strip()
    except Exception: return ""

def f(v):
    if v is None or isinstance(v, bool): return None
    try:
        x = float(v) if isinstance(v, (int,float)) else float(s(v).replace(",","").replace("%",""))
        return None if math.isnan(x) or math.isinf(x) else x
    except Exception: return None

def env_i(n,d):
    try: return int(float(os.getenv(n, "") or d))
    except Exception: return d

def env_f(n,d):
    try: return float(os.getenv(n, "") or d)
    except Exception: return d

def pct(a,b): return None if b <= 0 else round(100*a/b, 4)
def trim(row):
    out=[s(x) for x in row]
    while out and not out[-1]: out.pop()
    return out

def idx(headers, names):
    m={s(h).casefold():i for i,h in enumerate(headers)}
    return next((m[n.casefold()] for n in names if n.casefold() in m), -1)
def has(row): return any(s(x) for x in row)

RIYADH_TZ = timezone(timedelta(hours=3))          # v1.1.0 (P-104)
_DATE_ONLY_FMTS = {"%Y-%m-%d", "%m/%d/%Y"}

def parse_dt_precision(v):
    """v1.1.0 PURE (P-104): (naive-RIYADH datetime | None, precision).

    precision: "datetime" | "date" | "none". One output basis for every
    input basis: aware -> astimezone(RIYADH) then strip tzinfo; "Z" is
    normalized to "+00:00" (never stripped); naive strings and sheet
    serials are Riyadh wall time as stored. An integer serial or a
    date-only format is a DATE, reported as such — midnight is never
    invented as an instant."""
    if isinstance(v, datetime):
        d = v.astimezone(RIYADH_TZ).replace(tzinfo=None) if v.tzinfo else v
        return d, "datetime"
    if isinstance(v,(int,float)) and not isinstance(v,bool) and 20000 < float(v) < 80000:
        x=float(v)
        return datetime(1899,12,30)+timedelta(days=x), ("date" if x==int(x) else "datetime")
    t=s(v).replace("T"," ")
    if not t: return None, "none"
    if t.endswith("Z"): t=t[:-1]+"+00:00"
    for fmt in ("%Y-%m-%d %H:%M:%S.%f","%Y-%m-%d %H:%M:%S","%Y-%m-%d %H:%M","%Y-%m-%d","%m/%d/%Y %H:%M:%S","%m/%d/%Y"):
        try: return datetime.strptime(t,fmt), ("date" if fmt in _DATE_ONLY_FMTS else "datetime")
        except Exception: pass
    try:
        d=datetime.fromisoformat(t)
        if d.tzinfo: d=d.astimezone(RIYADH_TZ).replace(tzinfo=None)
        return d, ("datetime" if ":" in t else "date")
    except Exception: return None, "none"

def parse_dt(v):
    return parse_dt_precision(v)[0]

def resolve_reader():
    # Presentation formatting may hide a real intraday timestamp in _Status.
    # Only audit readers change; the normal production Sheets reader is untouched.
    from scripts.workflow_audit_support import resolve_audit_reader
    return resolve_audit_reader()


def resolve_registry():
    for mod in ("core.sheets.schema_registry","schema_registry","core.schema_registry","sheets.schema_registry"):
        try:
            m=importlib.import_module(mod)
            if callable(getattr(m,"get_sheet_headers",None)): return m
        except Exception: pass
    return None

READ_RETRIES = 2

def _transient_wait(exc, attempt):
    """1.3.3: seconds to wait before another try of a READ, else None. 1.3.5: the read rule of sheets_quota 1.2.0 -
    a quota answer, a passing 5xx, a time-out or the busy workbook's 404; only ever used around a read."""
    try:
        from scripts.sheets_quota import wait_for_read
    except Exception:  # noqa: BLE001 - without the helper nothing is retried (1.3.2 behaviour)
        return None
    return wait_for_read(exc, attempt)

async def _read_with_retry(reader, sid, rng, sleep=None):
    """1.3.3: one range read; a transient Sheets fault is waited out at most READ_RETRIES times."""
    loop=asyncio.get_running_loop(); n=0
    while True:
        try:
            val=await loop.run_in_executor(None,lambda:reader(sid,rng))
            if inspect.isawaitable(val): val=await val
            return val
        except Exception as exc:
            wait=_transient_wait(exc,n+1)
            if wait is None or n>=READ_RETRIES: raise
            n+=1
            print(f"Sheets transient fault reading {rng}: {type(exc).__name__}; waiting {wait:.0f} s, then try {n} of {READ_RETRIES}",file=sys.stderr)
            await (sleep or asyncio.sleep)(wait)

async def read(reader, sid, page, limit):
    val=await _read_with_retry(reader,sid,f"{page}!A1:{END_COL}{limit+50}")
    if not isinstance(val,list): raise TypeError("read_range did not return a list")
    return [list(r) if isinstance(r,(list,tuple)) else [r] for r in val]

async def read_symbol_column(reader, sid, page):
    """A complete A:A read proves that no sparse tail symbol escaped the window."""
    val=await _read_with_retry(reader,sid,f"{page}!A:A")
    if not isinstance(val,list): raise TypeError("complete Symbol column did not return a list")
    return val

def header_row(grid, expected, normalizer=None):
    token=normalizer or (lambda value:s(value).casefold())
    exp={token(x) for x in expected if token(x)}; best=(-1,0)
    for i,row in enumerate(grid[:45]):
        score=len({token(x) for x in row if token(x)} & exp)
        if score>best[1]: best=(i,score)
    return best[0] if best[1] >= (3 if len(exp)>=3 else 1) else -1

def ledger_symbols(grid):
    hr=-1; headers=[]
    for i,row in enumerate(grid[:45]):
        h=trim(row); low={x.casefold() for x in h}
        if "symbol" in low and ("status" in low or "shares" in low or "quantity" in low): hr,headers=i,h; break
    if hr<0: return [], ["_Portfolio_CostBasis header not found"]
    si,sti,qi=idx(headers,("Symbol",)),idx(headers,("Status",)),idx(headers,("Shares","Quantity","Position Qty"))
    active=[]
    for row in grid[hr+1:]:
        if not has(row): continue
        sym=s(row[si] if si<len(row) else "").upper(); status=s(row[sti] if 0<=sti<len(row) else "Active").casefold(); q=f(row[qi] if 0<=qi<len(row) else 1)
        if sym and status not in {"inactive","closed","sold"} and (q is None or q>0): active.append(sym)
    return sorted(set(active)), []

def _strict_setting(name, default, *, minimum=None, maximum=None):
    value=env_f(name,default)
    if not math.isfinite(value) or value<=0: value=default
    if minimum is not None: value=max(minimum,value)
    if maximum is not None: value=min(maximum,value)
    return value

def rules(*, approved_scope: ScopePolicy | None=None):
    scope=approved_scope if approved_scope is not None else load_scope()
    current=approved_floors(policy=scope)
    def R(page,count,price=95,name=99):
        key=page.upper()
        floor=current[page] if page in current else math.ceil(_strict_setting(f"TFB_EXPECTED_MIN_ROWS_{key}",count,minimum=count))
        return Rule(page,floor,_strict_setting(f"TFB_REFRESH_MAX_AGE_H_{key}",30,maximum=30),_strict_setting(f"TFB_REFRESH_MIN_FRESH_PCT_{key}",95,minimum=95,maximum=100),name,price)
    return [R("Market_Leaders",current["Market_Leaders"]),R("Global_Markets",6512),R("Commodities_FX",453,95,95),R("Mutual_Funds",current["Mutual_Funds"],90,99),
            Rule("My_Portfolio",1,_strict_setting("TFB_REFRESH_MAX_AGE_H_MY_PORTFOLIO",8,maximum=8),100,100,100,True,True),
            Rule("Insights_Analysis",1,None,0,0,0,False),Rule("Data_Dictionary",1,None,0,0,0,False)]

def audit_grid(grid, rule, expected, now, active=(), *, approved_scope: ScopePolicy | None=None, source_column=None, counted=None):
    if approved_scope is not None and rule.page in approved_scope.pages:
        rule=replace(rule,min_rows=approved_scope.pages[rule.page].approved_count)
    normalizer=insights_header_token if rule.page==INSIGHTS_PAGE else None
    hr=insights_header_row(grid,45) if rule.page==INSIGHTS_PAGE else -1
    if hr<0: hr=header_row(grid,expected,normalizer)
    r=Result(rule.page,min_rows=rule.min_rows,expected_cols=len(expected),header_row=hr+1 if hr>=0 else 0)
    if hr<0: r.failures.append("header row not found"); return r.finish()
    headers=trim(grid[hr]); r.actual_cols=len(headers)
    matched=(insights_keys(insights_trim_headers(grid[hr])) is not None) if rule.page==INSIGHTS_PAGE else headers==[s(x) for x in expected]
    if not matched: r.failures.append(f"header mismatch: expected {len(expected)}, found {len(headers)}")
    rows=[list(x) for x in grid[hr+1:] if has(x)]; r.rows=len(rows)
    if r.rows<rule.min_rows: r.failures.append(f"row count {r.rows} below minimum {rule.min_rows}")
    if not rule.symbols: return r.finish()
    si,ni,pi,ti,qi,ci=idx(headers,SYMBOL),idx(headers,NAME),idx(headers,PRICE),idx(headers,STAMP),idx(headers,QTY),idx(headers,COST)
    if si<0: r.failures.append("Symbol column missing"); return r.finish()
    if approved_scope is not None and rule.page in approved_scope.pages:
        wide_validation=validate_symbols(rule.page,[row[si] if si<len(row) else None for row in rows],policy=approved_scope)
        wide_receipt=wide_validation.to_dict()
        r.approved_scope=wide_receipt.copy()
        proof={"range":f"{rule.page}!A:A","bound":DEFAULT_MAX_ROWS+50,"valid":False,"crossbound":False,
               "returned_rows":len(source_column) if isinstance(source_column,list) else None,
               "header_row":hr+1,"symbol_column":1}
        try:
            if si!=0 or sum(s(h).casefold()=="symbol" for h in headers)!=1:
                raise ValueError("approved universe requires exactly one physical Symbol column in A")
            if not isinstance(source_column,list):
                raise ValueError("complete Symbol column was not supplied")
            if len(source_column)>DEFAULT_MAX_ROWS+50 or len(grid)>DEFAULT_MAX_ROWS+50:
                raise ValueError("complete Symbol column exceeds the 20,050-row audit bound")
            if any(not isinstance(row,(list,tuple)) or len(row)>1 for row in source_column):
                raise ValueError("complete Symbol column has malformed or extra-column rows")
            column_headers=[i for i,row in enumerate(source_column[:45]) if row and s(row[0]).casefold()=="symbol"]
            if column_headers!=[hr]:
                raise ValueError("complete and bounded Symbol headers are ambiguous or do not match")
            column_symbols=[row[0] for row in source_column[hr+1:] if row and s(row[0])]
            full_validation=validate_symbols(rule.page,column_symbols,policy=approved_scope)
            r.approved_scope=full_validation.to_dict()
            proof["observed_symbol_set_sha256"]=r.approved_scope["observed_symbol_set_sha256"]
            proof["actual_membership_sha256"]=r.approved_scope["actual_membership_sha256"]
            proof["bounded_symbol_set_sha256"]=wide_receipt["observed_symbol_set_sha256"]
            proof["bounded_membership_sha256"]=wide_receipt["actual_membership_sha256"]
            if not full_validation.valid or not wide_validation.valid:
                raise ValueError("complete and bounded memberships must both match the approved scope")
            extent=max(len(grid),len(source_column))
            for position in range(hr+1,extent):
                wide=s(grid[position][0] if position<len(grid) and grid[position] else None).upper()
                full=s(source_column[position][0] if position<len(source_column) and source_column[position] else None).upper()
                if wide!=full:
                    raise ValueError("complete and bounded Symbol columns changed between reads")
            proof.update(valid=True,crossbound=True)
        except Exception as exc:
            proof["error"]=f"{type(exc).__name__}: {exc}"
            r.failures.append("complete approved universe membership unproven: "+proof["error"])
        r.approved_scope["complete_column_proof"]=proof
        r.approved_scope["valid"]=r.approved_scope["valid"] is True and proof["valid"] is True
        setting="TFB_EXPECTED_MIN_ROWS_"+rule.page.upper()
        r.approved_scope["superseded_configured_floor"]={"environment":setting,"value":os.getenv(setting),
            "legacy_effective_min_rows":env_i(setting,approved_scope.pages[rule.page].supersedes_min_rows)}
        r.approved_scope["applied_min_rows"]=rule.min_rows
        if not wide_validation.valid:
            r.failures.append("approved universe membership failed: "
                f"missing={wide_receipt['missing_count']}, unexpected={wide_receipt['unexpected_count']}, "
                f"duplicates={wide_receipt['duplicate_count']}, invalid={wide_receipt['bad_symbol_count']}")
    symbols=[]; names=prices=0; ages=[]; qmap={}; cmap={}
    timestamp_symbols=set(); bad_symbols=set(); quote_symbols=set()
    for row in rows:
        sym=canonicalize_symbol(s(row[si] if si<len(row) else "").upper())
        if not sym: r.blank_symbols+=1; continue
        symbols.append(sym); names+=int(ni>=0 and ni<len(row) and bool(s(row[ni]))); prices+=int(pi>=0 and pi<len(row) and (f(row[pi]) or 0)>0)
        if qi>=0: qmap[sym]=f(row[qi] if qi<len(row) else None)
        if ci>=0: cmap[sym]=f(row[ci] if ci<len(row) else None)
        if rule.max_age_h is not None:
            mapped={name: row[i] if i<len(row) else None for i,name in enumerate(headers)}
            stamp,precision=retrieval_timestamp(mapped)
            timely,age,_reason=timestamp_freshness(stamp,now,max_age_seconds=rule.max_age_h*3600,precision=precision)
            if timely: timestamp_symbols.add(sym)
            if stamp is None or precision!="datetime": bad_symbols.add(sym)
            if age is not None: ages.append(age/3600)
            if row_acquisition(mapped,now,rule.max_age_h*3600).quote_asof is not None: quote_symbols.add(sym)
    c=Counter(symbols); r.unique=len(c); r.duplicates=sorted(k for k,v in c.items() if v>1)
    if r.blank_symbols: r.failures.append(f"{r.blank_symbols} blank-symbol row(s)")
    if r.duplicates: r.failures.append("duplicate symbols: "+", ".join(r.duplicates[:20]))
    r.name_pct=pct(names,len(symbols)) if ni>=0 else None; r.price_pct=pct(prices,len(symbols)) if pi>=0 else None
    if ni<0 and rule.min_name: r.failures.append("Name column missing")
    elif r.name_pct is not None and r.name_pct<rule.min_name: r.failures.append(f"name coverage {r.name_pct:.2f}% below {rule.min_name:.2f}%")
    if pi<0 and rule.min_price: r.failures.append("Current Price column missing")
    elif r.price_pct is not None and r.price_pct<rule.min_price: r.failures.append(f"price coverage {r.price_pct:.2f}% below {rule.min_price:.2f}%")
    if rule.max_age_h is not None:
        census=acquisition_census(headers,rows,now=now,max_age_seconds=rule.max_age_h*3600,symbol_key=canonicalize_symbol)
        if counted is not None:                          # 1.4.0: a later moment counts only what counted at the first one (deadline())
            census.successful &= counted.setdefault(rule.page,set(census.successful))
        r.fresh=len(census.successful); r.stale=r.unique-r.fresh; r.bad_stamps=len(bad_symbols)
        r.fresh_pct=pct(r.fresh,r.unique); r.timestamp_fresh=len(census.timestamp_fresh); r.timestamp_fresh_pct=pct(r.timestamp_fresh,r.unique)
        r.unknown_acquisitions=len(census.unknown); r.invalid_acquisitions=len(census.invalid); r.acquisition_reasons=census.reason_counts
        r.quote_asof_known=len(census.quote_asof_known)
        r.newest_age_h=min(ages) if ages else None; r.oldest_age_h=max(ages) if ages else None
        if ti<0: r.failures.append("Last Updated column missing")
        if not coverage_validity(r.unique,r.fresh,rule.min_fresh).valid: r.failures.append(f"successful acquisition coverage {r.fresh_pct} below {rule.min_fresh}% within {rule.max_age_h}h")
        if r.bad_stamps: r.warnings.append(f"{r.bad_stamps} blank/unparseable/date-only timestamp(s)")
    if rule.portfolio:
        a,p=set(active),set(symbols); r.missing_portfolio=sorted(a-p); r.extra_portfolio=sorted(p-a); r.min_rows=len(a) or 1
        if r.missing_portfolio: r.failures.append("active ledger symbols missing: "+", ".join(r.missing_portfolio))
        if r.extra_portfolio: r.warnings.append("portfolio symbols not active in ledger: "+", ".join(r.extra_portfolio[:20]))
        r.missing_qty=sorted(x for x in a if (qmap.get(x) or 0)<=0); r.missing_cost=sorted(x for x in a if (cmap.get(x) or 0)<=0)
        if qi<0: r.failures.append("Position Qty column missing")
        elif r.missing_qty: r.failures.append("missing/non-positive quantity: "+", ".join(r.missing_qty))
        if ci<0: r.failures.append("Avg Cost column missing")
        elif r.missing_cost: r.failures.append("missing/non-positive cost: "+", ".join(r.missing_cost))
    return r.finish()

def deadline(passes, now, ahead_s):
    """1.4.0 PURE: the last second from `now` to `ahead_s` later up to which passes(moment) holds without a break. It is found
    by halving, so passes() must not come back once it has failed. What ages stays aged; a name that is stamped too far ahead
    now would count later, so a caller leaves out what did not count at `now` (audit_grid(counted=...)). The surfaces' own
    audit fails on any stamp too far ahead, so there nothing comes back."""
    good, bad = 0, int(ahead_s)
    if bad <= 0 or passes(now + timedelta(seconds=bad)): return now + timedelta(seconds=max(0, bad))
    while bad - good > 1:
        half = (good + bad) // 2
        good, bad = (half, bad) if passes(now + timedelta(seconds=half)) else (good, half)
    return now + timedelta(seconds=good)

async def run(sid, limit=DEFAULT_MAX_ROWS, reader=None, registry=None, now=None, *, policy_rules=None, approved_scope: ScopePolicy | None=None, ahead_s=0):
    now=now or datetime.now(timezone.utc)
    rep=Report(now.isoformat(),sid[:5]+"..."+sid[-5:] if len(sid)>10 else "***","unknown",[])
    try:
        scope=approved_scope if approved_scope is not None else (load_scope() if policy_rules is None else None)
        selected=rules(approved_scope=scope) if policy_rules is None else policy_rules
        if scope is not None: rep.approved_scope=scope.receipt()
    except Exception as e:
        rep.fatal=f"approved universe policy unavailable: {e}"; return rep
    reader,registry=reader or resolve_reader(),registry or resolve_registry()
    rep.schema_version=s(getattr(registry,"SCHEMA_VERSION",getattr(registry,"__version__","unknown"))) if registry else "unknown"
    if not sid: rep.fatal="spreadsheet ID missing"; return rep
    if not reader: rep.fatal="read_range unavailable"; return rep
    if not registry: rep.fatal="schema_registry unavailable"; return rep
    try: rep.active_holdings,warn=ledger_symbols(await read(reader,sid,"_Portfolio_CostBasis",limit))
    except Exception as e: warn=[f"ledger unreadable: {e}"]
    seen=[]; counted={} if ahead_s else None
    for rule in selected:
        try:
            grid=await read(reader,sid,rule.page,limit)
            column=await read_symbol_column(reader,sid,rule.page) if scope is not None and rule.page in scope.pages else None
            out=audit_grid(grid,rule,list(registry.get_sheet_headers(rule.page)),now,rep.active_holdings,approved_scope=scope,source_column=column,counted=counted)
            if rule.portfolio and warn: out.warnings+=warn; out.failures+=(["active ledger universe not proven"] if not rep.active_holdings else []); out.finish()
            rep.pages.append(out); seen.append((grid,rule,list(registry.get_sheet_headers(rule.page)),column))
        except Exception as e: rep.pages.append(Result(rule.page,status="FAIL",min_rows=rule.min_rows,failures=[f"audit failed: {e}"]))
    if ahead_s and rep.code==0:
        def passes(at):
            pages=[audit_grid(g,r,h,at,rep.active_holdings,approved_scope=scope,source_column=c,counted=counted) for g,r,h,c in seen]
            return not any(p.failures or p.warnings for p in pages)
        rep.good_through=deadline(passes,now,ahead_s).isoformat()
    return rep

def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__); ap.add_argument("--sheet-id",default=os.getenv("DEFAULT_SPREADSHEET_ID", "")); ap.add_argument("--max-rows",type=int,default=env_i("TFB_REFRESH_AUDIT_MAX_ROWS",DEFAULT_MAX_ROWS)); ap.add_argument("--json-out",default=""); a=ap.parse_args(argv)
    rep=asyncio.run(run(a.sheet_id,max(100,a.max_rows))); text=json.dumps(public_payload(rep.payload()),ensure_ascii=False,indent=2); print(text)   # 1.3.4: public form
    for p in rep.pages: print(f"::{'error' if p.failures else ('warning' if p.warnings else 'notice')}::{p.page}: {p.status}, rows={p.rows}, unique={p.unique}, fresh_pct={p.fresh_pct}, failures={'; '.join(public_line(x) for x in p.failures[:3]) or 'none'}")
    if rep.fatal: print(f"::error::FULL_REFRESH_AUDIT_FATAL: {rep.fatal}")
    if a.json_out: Path(a.json_out).write_text(text+"\n",encoding="utf-8")
    return rep.code

if __name__ == "__main__": raise SystemExit(main())
