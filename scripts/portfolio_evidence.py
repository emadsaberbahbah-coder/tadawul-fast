#!/usr/bin/env python3
"""scripts/portfolio_evidence.py - F1 portfolio evidence and F2 trial C-3: do the recommendations choose better
securities when they are held as a portfolio?

WHY (owner, 17 Dec 2026 19:19 Riyadh: "make the full review ... and determine the reason of why not able to
select the best investment ... and start working to improve system"; agreed with ChatGPT the same evening)
Every trial so far scores recommendations call by call: a name the list keeps for forty days counts forty times.
This script holds each recommendation arm as a real portfolio - four staggered weekly cohorts of at most two
names, 10% a slot, sector caps, whole shares, costs, net dividends - against its own exposure-matched SPY book,
so that selection is separated from market exposure, repetition, costs and constraints. It also registers trial
C-3 (C-2 plus persistence on the list), the sole confirmatory definition frozen in
config/portfolio_evidence_v1.json.

READ ONLY on the archive; research only. Nothing live reads what it writes, and no page, pick, gate or order
depends on it. Promotion of any arm is the owner's decision alone, on the forward record (104 weeks and the
thresholds in the config).

WHAT IT READS
  v_c2_calls (US, 1M: each record's eligibility and analyst target upside - never its day-level rank),
  performance_log (when each record was first captured, and the snapshot times), symbol_bars_daily,
  v_symbol_sector, v_market_regime, research_symbols (venues) and research_security_episodes (issuers) when
  present, and its own frozen tables.

WHAT IT WRITES (only with --write; append only)
  portfolio_evidence_membership, then _sessions (each session row binds its run, member count and digest)
  portfolio_evidence_bars and _events            the forward period's bars and dividend/corporate-action events,
                                                 frozen at first sight
  portfolio_evidence_daily / _trades / _weekly   the history replay (in-sample, diagnostic) and the forward record
  portfolio_evidence_runs                        one row a run, written last
Always: the report (counts and statistics only) as JSON at --out. Symbols never reach the log.

SWITCH: repository Variable TFB_PORTFOLIO_EVIDENCE=off reads nothing (default on).

v1.0.5 (2026-12-31)  A report is unreadable when it is not JSON, not when BigQuery's default number mode refuses one
                     of its numbers. The check of a committed run's report read it with SAFE.PARSE_JSON(report), whose
                     default mode, exact, is an error on a number it cannot keep without loss of precision. The report
                     of 29 Dec carries one number that it refuses, a return of -4.132965 (read on the archive on
                     31 Dec: exact refuses it, round reads it as -4.1329650000000004), so the runs of 30 and 31 Dec
                     stopped with "a committed run's report is unreadable" before anything was computed or written,
                     and every later run would have. The check now reads with wide_number_mode => 'round'. Nothing
                     else changes: the decision claim is taken from the stored text as before (JSON_QUERY), text that
                     is not JSON is refused in either mode and still stops, a claim without a readable clock still
                     stops, and no stored row, report or digest is written again.
v1.0.4 (2026-12-19)  The registered vetoes, as ChatGPT ruled on 19 Dec and the config's dated 1.0.2 amendment records:
                     the scenario matrix (optimistic D0/D0, pessimistic D2/D2 and the adverse veto C-3 D2 against C-2
                     D0, each an independent replay against C-3's own matched book under its C-3 scenario, each held to
                     the primary thresholds; the doubled-cost tests stay D1-only; the adverse comparison is never shown
                     as a return) and the corporate-action veto (any unresolved corporate action on a holding or on the
                     matched benchmark of either primary arm, in any cost path or scenario, through the cutoff,
                     withholds). Review of 573aa119 (ChatGPT): every veto replay and every action record is required
                     (a missing one withholds); discrepancies with frozen evidence (a restated frozen price, each session
                     on its own, or a frozen event reported as another kind or amount) are frozen apart from the economic
                     events and mark every registered exposure they touch; only evidence on record by the open after the
                     terminal cutoff decides the locked window (later discoveries go to the audit record); only C-3 and
                     C-2 holdings at base, stress and the four replays, and C-3's matched benchmark, count. Review of
                     86899234: the first run that sees the window complete makes a decision record, and every later run
                     decides the window from the lists, prices and venues on record by then (absences included);
                     corporate-action evidence counts only by the terminal formation close; a withdrawn event on a
                     complete price pair is disputed; a dispute marks only what it can affect - an execution at a
                     disputed open (an unfunded pick and a whole-share change included), a valuation at a disputed
                     close, an event carried into its session, the matched units bought, sold, queued or held. Review
                     of 25c90b1f: evidence about sessions before the terminal one must be on record by the terminal
                     formation close (the terminal session's own prices by the decision record); the decision record
                     is bound to the counts and digests of the lists, prices, events and discrepancies it used, sealed,
                     verified on every later run and read back when written; a holding is haircut at its own
                     formation's frozen venue; a withdrawal needs the actual predecessor session; every distinct minor
                     open revision is kept; open validity decides restoration on any session. Review of a1859e8b: a
                     decided window reads ownership as it was on record by the terminal formation close (a later owner
                     row never decides it; each code keeps its last owner on record), and those owners, with their
                     clocks, are bound to the decision record; the decision record and its originating committed run
                     must agree before anything is computed (a lost record is never replaced, an orphan stops); open
                     validity is checked before an execution open restores a holding; an event's revision, like its
                     withdrawal, needs the actual predecessor pair; an unexecutable pick is disputed only where an
                     executable open could have filled it (its issuer unchanged, nothing else excluding it). Review
                     of 4006fb6b: every member of a list that decides the window about a session before the terminal
                     one needs its owner on record by the terminal formation close (else the run stops); duplicate
                     committed run rows with different contents, a blank or non-string reported decision clock, and an
                     unparseable report all stop, in any row order, and the claims query reads every run row with the
                     reported value as JSON and a parse flag; an event is frozen only from a calendar-adjacent price
                     pair, so a missing adjusted close never re-dates and pays a frozen dividend again. Review of
                     55420bee: those pairs are built from exchange-session rows only (a row dated off the calendar,
                     such as a holiday copy, is ignored), and the same session-pair reading decides both freezing and
                     the dispute checks. Review of 11520c98: the forward record reads prices on exchange sessions
                     only - a row dated off the calendar is never frozen, never compared with a frozen price
                     (restatements included) and, if an older archive holds one, never evidence for the decision. A
                     zero-volume bar on a real exchange session is still frozen for audit; it never executes a trade
                     or values a holding. The forward record stays held.
v1.0.3 (2026-12-19)  Before any forward activation (the scope ChatGPT approved on 19 Dec; the record stays held):
                     (1) at a complete window the matched queue must be on record AT the terminal cutoff - a missing
                     record withholds qualification instead of falling back to the end-of-run state; (2) one C-2
                     place and one selection slot per verified issuer; (3) in the pre-open vintage a target decides
                     only if the archive held it (its capture time) before the open; (4) every formation chooses and
                     fills on its own frozen sector and issuer maps, never a later session's; (6) the forward record
                     cannot be switched on while the config's exchange calendar ends before the last day it can need
                     (2029-02-02; NYSE has published only 2026-2028). Review of 1570df7b: R1 each verified issuer
                     is what its latest capture says, before eligibility and ranking; R2 every target candidate comes
                     back with its capture time and availability is applied before the choice; R3 formation maps
                     throughout (the empty-book diagnostic too) and a code already held under any identity is never
                     bought again; R4 the history keeps its first-appearance vintage; R5 the doubled-cost matched
                     path is verified on its own and a nonpositive matched wealth has no return; R6 a provisional
                     holding keeps its mark until an executable open. Review of 98d98010: R1 a holding whose code
                     changes hands is withheld at its last mark (state "identity": no price, dividend, event,
                     restoration or exit of the new owner) and no fill crosses a change; R2 no cap truncates the
                     candidate lists; R3 the champion and equal-weight lists use one representative per verified
                     issuer; R4 the window is the fixed formation calendar (105 closes for 104 returns) and each cost
                     level must hold every mark and a complete, finite, positive matched wealth, C-2 every mark, or
                     the dependent comparisons are withheld. Review of ed5ef6d9 and e28b567d: R1 every code's owner on
                     every forward session is frozen at first sight in its own append-only table
                     (portfolio_evidence_ownership), priced session or not, and continuity reads that session's frozen
                     owner before any current episode - a later bar never decides an earlier owner, and an owner row
                     without an issuer stops the run. Review of 4616d91d: owners are verified before anything else
                     (each batch against its run's receipt in portfolio_evidence_ownership_runs: count, digest,
                     coverage; the complete rectangle of codes over the frozen sessions; every frozen member agreeing
                     with its session's owner), published with their receipt before any dependent frozen record, and a
                     session frozen now takes its issuers from the frozen owners. Review of 6740c651: the owners cover
                     the union of the member codes (the benchmark included) and every code already owned; a calendar
                     that ends before the frozen coverage stops; each receipt's distinct-code count is checked; and
                     this run's batch and receipt are read back by run and verified before anything dependent;
                     R2 the membership digest authenticates recorded_at and known_at (UTC microseconds); R3 each period
                     records its session calendar and the window needs exactly those daily dates at both cost levels;
                     R4 the C-2 shadow selection has no side effects; an unavailable stress result is reported as
                     unavailable. The registered vetoes (item 5, ruled on 19 Dec)
                     follow in 1.0.4 with their dated amendment. The C-3 definition, arms, portfolio rules and
                     thresholds are unchanged.
v1.0.2 (2026-12-19)  ChatGPT's full-project review (19 Dec), P0 before any forward activation:
                     R1/R2 C-3 persistence counts the session's verified, effective-dated issuer (a renamed code keeps
                     it; a reassigned code never inherits another issuer's appearances); R3 once the fixed 104-week
                     window is complete every qualification input (drawdowns, the matched minimum, matched trades
                     still queued) stops at its terminal cutoff, so a later week cannot change the reading. The
                     report shows ew_universe as EW_RECOMMENDED_CALLS (stored identifier kept). The C-3 definition,
                     the arms, the portfolio rules and the promotion thresholds are unchanged.
v1.0.1 (2026-12-17)  ChatGPT's ten corrections before the first forward week: the exchange calendar with early
                     closes; C-2 ranked per session from that session's own records; all five C-3 sessions frozen
                     with sector, issuer and regime; the registry's exit lifecycle in place of the vanished-name
                     rule; selections frozen at the simulated pre-open cutoff; matched-book financing; the equal-weight
                     divisor; history books stopped at the terminal open; the full promotion rule; verified
                     publication with frozen bars and events; dividends on overnight holdings and unresolved
                     corporate actions.
v1.0.0 (2026-12-17)  new (never merged).
"""
from __future__ import annotations

import argparse
import bisect
from collections import ChainMap
from types import MappingProxyType
import datetime as _dt
import hashlib
import json
import math
import random
import re
import sys
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: schema helper, env, where()

__version__ = "1.0.5"

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "config" / "portfolio_evidence_v1.json"
CONFIG_SHA256 = "d7341cf1836d50e43cbcd743196e475f4a82498ac5ace1ed8e71b99cad2b2596"  # config/portfolio_evidence_v1.json 1.0.2, literal
QUERY_LABEL = "portfolio-evidence"
UTC = _dt.timezone.utc
NY = ZoneInfo("America/New_York")

T_MEMBERS = "portfolio_evidence_membership"
T_SESSIONS = "portfolio_evidence_sessions"
T_BARS = "portfolio_evidence_bars"
T_EVENTS = "portfolio_evidence_events"
T_OWNERS = "portfolio_evidence_ownership"
T_OWNER_RUNS = "portfolio_evidence_ownership_runs"
T_DISPUTES = "portfolio_evidence_discrepancies"
T_DECISIONS = "portfolio_evidence_decisions"
T_DAILY = "portfolio_evidence_daily"
T_TRADES = "portfolio_evidence_trades"
T_WEEKLY = "portfolio_evidence_weekly"
T_RUNS = "portfolio_evidence_runs"

# the frozen numbers (config/portfolio_evidence_v1.json; checked against the file at start)
CAPITAL = 25000.0
SLOT = 0.10
NEW_PER_FORMATION = 2
MAX_HOLDINGS = 8
HOLD_FORMATIONS = 4
# 1.0.4 (the config's 1.0.2 amendment): the sensitivities and the adverse veto, (C-3 scenario, C-2 scenario); each
# against C-3's own matched book under its C-3 scenario. The primary reading is D1 against D1.
SCENARIO_VETOES = {"optimistic_sensitivity": ("D0", "D0"), "pessimistic_sensitivity": ("D2", "D2"),
                   "adverse_veto": ("D2", "D0")}
SECTOR_CAP = 2
C3_SESSIONS, C3_MIN = 5, 3
WITHHOLDING = 0.30
DIV_EPS = 1e-6
CA_FACTOR = 0.25            # an implied close/adjusted factor beyond this is a corporate action, never a dividend
READJUST_TOL = 0.02         # the provider restating frozen closes by more than this marks a corporate action
MISSING_PROVISIONAL, MISSING_FINAL = 10, 63
HAIRCUT = {"NYSE": 0.30, "AMEX": 0.30, "NYSE MKT": 0.30, "NYSE AMERICAN": 0.30, "NASDAQ": 0.55}
HAIRCUT_UNKNOWN = 0.55
FEE_MULT = {"base": 1.0, "stress": 2.0, "gross": 0.0}
HISTORY = ("2026-09-04", "2026-12-11")
FREEZE_FROM = "2027-01-04"
HISTORY_VINTAGE = "first_appearance"      # 1.0.3 (R4): the history's session lists, whatever the forward vintage
FORWARD_FROM = "2027-01-08"
SINCE = "2026-08-20"
REC_ARMS = ("champion", "c2", "c3", "c2_calm", "c3_calm", "ew_universe")
# 1.0.2 (ChatGPT, 19 Dec): what the report shows for an arm whose stored identifier would mislead. "ew_universe" is
# equal weight over the unheld US one-month BUY / STRONG BUY / ACCUMULATE calls (the recommendation engine's list,
# whole shares and minimum fees), not the eligible universe; the stored identifier is kept.
ARM_DISPLAY = {"ew_universe": "EW_RECOMMENDED_CALLS"}
ARMS = REC_ARMS + ("spy_bh",)
SPY = "SPY.US"
DRAWS = 49999
BLOCKS = (8, 13)
PROMOTION = {"forward_weeks": 104, "interim_review_weeks": 52, "min_c3_investments": 30,
             "min_weeks_c2_c3_differ": 26, "newey_west_t": 2.0, "max_drawdown_worse_than_matched_pp": 2.0}
VINTAGES = ("first_appearance", "pre_open_snapshot")

_S, _I, _B, _F, _D, _T = "STRING", "INTEGER", "BOOLEAN", "FLOAT", "DATE", "TIMESTAMP"
_f = rh._f
SCHEMA_MEMBERS = [_f("session_date", _D, "REQUIRED", "the US session"), _f("symbol", _S, "REQUIRED", "the listed code"),
                  _f("issuer", _S, "REQUIRED", "the issuer key: the identity work's security id, or the code"),
                  _f("issuer_basis", _S, "REQUIRED", "security_id or code-level"),
                  _f("eligible", _B, "REQUIRED", "eligible under C-2's rule"), _f("c2_keep", _B, "REQUIRED", "C-2 keeps it this session"),
                  _f("c2_rank", _I, "NULLABLE", "its rank among the session's eligible calls"),
                  _f("target_upside_pp", _F, "NULLABLE", "analyst target upside at the call, points"),
                  _f("sector", _S, "REQUIRED", "its sector at freezing"), _f("record_id", _S, "REQUIRED", "the record used"),
                  _f("recorded_at", _T, "REQUIRED", "when the record was made"),
                  _f("known_at", _T, "NULLABLE", "when the archive first captured it"),
                  _f("venue", _S, "NULLABLE", "its listing venue at freezing (the provisional haircut's key)"),
                  _f("recorded_run", _S, "REQUIRED", "the run"), _f("recorded_on", _T, "REQUIRED", "when frozen")]
SCHEMA_SESSIONS = [_f("session_date", _D, "REQUIRED", "the US session"), _f("captures", _I, "REQUIRED", "distinct record times in its window"),
                   _f("names", _I, "REQUIRED", "codes listed"), _f("members_sha256", _S, "REQUIRED", "SHA-256 of its member rows"),
                   _f("window_from", _T, "REQUIRED", "its close"), _f("window_to", _T, "REQUIRED", "the next open"),
                   _f("regime", _S, "NULLABLE", "the market regime at its close"),
                   _f("late_records", _I, "REQUIRED", "records first captured by the archive after the window"),
                   _f("vintage", _S, "REQUIRED", "the capture-vintage rule applied"),
                   _f("recorded_run", _S, "REQUIRED", "the run"), _f("recorded_on", _T, "REQUIRED", "when frozen")]
SCHEMA_BARS = [_f("symbol", _S, "REQUIRED", "the code"), _f("date", _D, "REQUIRED", "the session"),
               _f("open", _F, "NULLABLE", "open"), _f("close", _F, "NULLABLE", "close"), _f("volume", _F, "NULLABLE", "volume"),
               _f("recorded_run", _S, "REQUIRED", "the run"), _f("recorded_on", _T, "REQUIRED", "when frozen")]
# 1.0.3 (R1 of the reviews of ed5ef6d9 and e28b567d): who owned each code on each forward session, frozen at first
# sight for every session, whether or not the session has a price - a later bar never decides an earlier owner
SCHEMA_OWNERS = [_f("symbol", _S, "REQUIRED", "the code"), _f("date", _D, "REQUIRED", "the session"),
                 _f("issuer", _S, "REQUIRED", "the issuer the code belonged to on that session"),
                 _f("issuer_basis", _S, "REQUIRED", "security_id or code-level"),
                 _f("recorded_run", _S, "REQUIRED", "the run"), _f("recorded_on", _T, "REQUIRED", "when frozen")]
# 1.0.3 (R2 of the review of 4616d91d): one receipt a run that froze owners, written after its owner rows and before
# any membership, session, bar or event row; a reader verifies every batch against its receipt
SCHEMA_OWNER_RUNS = [_f("recorded_run", _S, "REQUIRED", "the run that froze the owners"),
                     _f("owners", _I, "REQUIRED", "owner rows of that run"),
                     _f("owners_sha256", _S, "REQUIRED", "SHA-256 of those rows"),
                     _f("coverage_from", _D, "REQUIRED", "the first session covered"),
                     _f("coverage_to", _D, "REQUIRED", "the last session covered"),
                     _f("codes", _I, "REQUIRED", "codes covered"),
                     _f("recorded_on", _T, "REQUIRED", "when frozen")]
SCHEMA_EVENTS = [_f("symbol", _S, "REQUIRED", "the code"), _f("date", _D, "REQUIRED", "the ex-date or event date"),
                 _f("kind", _S, "REQUIRED", "dividend or corporate_action"), _f("gross", _F, "NULLABLE", "gross dividend a share"),
                 _f("factor", _F, "NULLABLE", "the implied factor that marked a corporate action"),
                 _f("recorded_run", _S, "REQUIRED", "the run"), _f("recorded_on", _T, "REQUIRED", "when frozen")]
# 1.0.4 (R2 of the review of 573aa119): a disagreement between the provider's later view and frozen evidence - a
# restated frozen price or a frozen event the provider now reports differently - kept apart from the economic events
# and frozen at first sight; it never changes cash or prices, it marks every registered exposure it touches
SCHEMA_DISPUTES = [_f("symbol", _S, "REQUIRED", "the code"), _f("date", _D, "REQUIRED", "the session in dispute"),
                   _f("kind", _S, "REQUIRED", "bar (a frozen price or its validity) or event (a frozen event)"),
                   _f("field", _S, "NULLABLE", "for a bar: open, close, or open_minor (an open changed within the noise tolerance)"),
                   _f("detail", _S, "REQUIRED", "what disagrees, in words"),
                   _f("value", _F, "NULLABLE", "the provider's restated open, for open_minor"),
                   _f("recorded_run", _S, "REQUIRED", "the run that first saw it"), _f("recorded_on", _T, "REQUIRED", "when frozen")]
# 1.0.4 (R1 of the review of 86899234): the first run that saw the fixed window complete records when; every later
# run decides that window from the evidence on record by then, absences included
SCHEMA_DECISIONS = [_f("cutoff", _D, "REQUIRED", "the terminal formation close of the window"),
                    _f("evidence_cutoff", _T, "REQUIRED", "evidence about earlier sessions after this never decides it"),
                    _f("lists", _I, "REQUIRED", "frozen lists the decision used"),
                    _f("lists_sha256", _S, "REQUIRED", "SHA-256 of their member lines"),
                    _f("bars", _I, "REQUIRED", "frozen prices the decision used"),
                    _f("bars_sha256", _S, "REQUIRED", "SHA-256 of those prices"),
                    _f("events", _I, "REQUIRED", "corporate-action events the decision used"),
                    _f("events_sha256", _S, "REQUIRED", "SHA-256 of those events"),
                    _f("discrepancies", _I, "REQUIRED", "discrepancies the decision used"),
                    _f("discrepancies_sha256", _S, "REQUIRED", "SHA-256 of those discrepancies"),
                    _f("owners", _I, "REQUIRED", "frozen owners on record by the evidence cutoff (R1 of a1859e8b)"),
                    _f("owners_sha256", _S, "REQUIRED", "SHA-256 of those owners, each with its clock"),
                    _f("recorded_run", _S, "REQUIRED", "the run that first saw the window complete"),
                    _f("recorded_on", _T, "REQUIRED", "when frozen: the decision record's clock"),
                    _f("record_sha256", _S, "REQUIRED", "SHA-256 of every field above")]
SCHEMA_DAILY = [_f("run", _S, "REQUIRED", "the run"), _f("period", _S, "REQUIRED", "history or forward"),
                _f("arm", _S, "REQUIRED", "the arm"), _f("cost_level", _S, "REQUIRED", "base, stress or gross"),
                _f("date", _D, "REQUIRED", "the session"), _f("wealth", _F, "REQUIRED", "cash plus holdings"),
                _f("cash", _F, "REQUIRED", "cash"), _f("invested", _F, "REQUIRED", "holdings"),
                _f("locked", _F, "REQUIRED", "holdings that cannot be sold"), _f("holdings", _I, "REQUIRED", "names held"),
                _f("matched_wealth", _F, "NULLABLE", "its matched SPY book"),
                _f("matched_cash", _F, "NULLABLE", "the matched book's cash (negative: financing)"),
                _f("at_open", _B, "REQUIRED", "valued at the open (the history's terminal day)")]
SCHEMA_TRADES = [_f("run", _S, "REQUIRED", "the run"), _f("period", _S, "REQUIRED", "history or forward"),
                 _f("arm", _S, "REQUIRED", "the arm"), _f("symbol", _S, "REQUIRED", "the holding"),
                 _f("issuer", _S, "REQUIRED", "its issuer key"), _f("sector", _S, "REQUIRED", "its sector"),
                 _f("formation", _D, "REQUIRED", "the formation session"), _f("entry_date", _D, "REQUIRED", "the execution session"),
                 _f("entry_price", _F, "REQUIRED", "the open paid"), _f("shares", _I, "REQUIRED", "whole shares"),
                 _f("entry_fee", _F, "REQUIRED", "fee paid"), _f("exit_date", _D, "NULLABLE", "when it left"),
                 _f("exit_price", _F, "NULLABLE", "the price received"), _f("exit_fee", _F, "NULLABLE", "fee paid"),
                 _f("dividends", _F, "REQUIRED", "net dividends received"),
                 _f("result", _F, "NULLABLE", "net result in dollars (open: valued at the end)"),
                 _f("status", _S, "REQUIRED", "closed, open, locked, provisional or corporate_action"),
                 _f("exit_rule", _S, "NULLABLE", "scheduled, late or final")]
SCHEMA_WEEKLY = [_f("run", _S, "REQUIRED", "the run"), _f("period", _S, "REQUIRED", "history or forward"),
                 _f("arm", _S, "REQUIRED", "the arm"), _f("formation", _D, "REQUIRED", "the formation that ends the week"),
                 _f("ret_base", _F, "NULLABLE", "weekly return, base costs"), _f("ret_stress", _F, "NULLABLE", "stress costs"),
                 _f("ret_gross", _F, "NULLABLE", "no costs"), _f("matched_ret", _F, "NULLABLE", "its matched SPY book (base)"),
                 _f("matched_ret_stress", _F, "NULLABLE", "its matched SPY book (stress)"),
                 _f("spy_ret", _F, "NULLABLE", "SPY held"), _f("opened_by", _D, "REQUIRED", "the formation whose execution opened the week"),
                 _f("inconclusive", _B, "REQUIRED", "that formation could not be formed"),
                 _f("matched_inconclusive", _B, "REQUIRED", "SPY had no open at that execution"),
                 _f("new_entries", _I, "REQUIRED", "holdings opened at that execution")]
SCHEMA_RUNS = [_f("run", _S, "REQUIRED", "the run"), _f("decided_at", _T, "REQUIRED", "when the run computed"),
               _f("report", _S, "REQUIRED", "the report as JSON: counts and statistics only"),
               _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report"), _f("inputs", _S, "REQUIRED", "input digests as JSON"),
               _f("config_sha256", _S, "REQUIRED", "SHA-256 of config/portfolio_evidence_v1.json"),
               _f("script_version", _S, "REQUIRED", "version of this script"), _f("code_commit", _S, "NULLABLE", "commit"),
               _f("run_id", _S, "NULLABLE", "the workflow run")]
SPECS = {
    T_MEMBERS: (SCHEMA_MEMBERS, None, ["session_date", "symbol"], "Portfolio evidence: the frozen list by session; append-only"),
    T_SESSIONS: (SCHEMA_SESSIONS, None, ["session_date"], "Portfolio evidence: frozen sessions, each binding its members; append-only"),
    T_BARS: (SCHEMA_BARS, None, ["symbol", "date"], "Portfolio evidence: forward bars frozen at first sight; append-only"),
    T_EVENTS: (SCHEMA_EVENTS, None, ["symbol", "date"], "Portfolio evidence: dividend and corporate-action events frozen at first sight; append-only"),
    T_OWNERS: (SCHEMA_OWNERS, None, ["symbol", "date"], "Portfolio evidence: each code's owner on each forward session, frozen at first sight; append-only"),
    T_OWNER_RUNS: (SCHEMA_OWNER_RUNS, None, ["recorded_run"], "Portfolio evidence: one receipt a run that froze owners (count, digest, coverage); append-only"),
    T_DISPUTES: (SCHEMA_DISPUTES, None, ["symbol", "date"], "Portfolio evidence: discrepancies between the provider and frozen evidence, frozen at first sight; append-only"),
    T_DECISIONS: (SCHEMA_DECISIONS, None, ["cutoff"], "Portfolio evidence: when each fixed window was first seen complete; append-only"),
    T_DAILY: (SCHEMA_DAILY, None, ["run", "arm"], "Portfolio evidence: daily wealth by run, period, arm and cost level; append-only"),
    T_TRADES: (SCHEMA_TRADES, None, ["run", "arm"], "Portfolio evidence: holdings by run, period and arm; append-only"),
    T_WEEKLY: (SCHEMA_WEEKLY, None, ["run", "arm"], "Portfolio evidence: weekly returns by run, period and arm; append-only"),
    T_RUNS: (SCHEMA_RUNS, None, ["run"], "Portfolio evidence: one row a run, written last; append-only"),
}


class Stop(RuntimeError):
    """A stop whose message this script wrote: never data from the archive."""


def _out(msg: str) -> None:
    print(f"[portfolio_evidence v{__version__}] {msg}", file=sys.stderr, flush=True)


def enabled() -> bool:
    return (rh._env("TFB_PORTFOLIO_EVIDENCE", "on") or "on").strip().lower() not in ("off", "0", "false", "no")


def sha_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------- config
def load_config(path: Path = CONFIG_PATH) -> Tuple[Dict[str, Any], str]:
    raw = path.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if sha != CONFIG_SHA256:
        raise Stop("the evidence config is not the frozen version this script applies")
    cfg = json.loads(raw.decode("utf-8"))
    check_config(cfg)
    return cfg, sha


def check_config(cfg: Dict[str, Any]) -> None:
    p, pr = cfg.get("portfolio") or {}, (cfg.get("statistics") or {}).get("promotion") or {}
    if int(p.get("capital_usd", -1)) != int(CAPITAL) or "10%" not in str(p.get("slot")) or "two holdings a sector" not in str(p.get("sector_cap")):
        raise Stop("the config's portfolio rules are not the ones this script applies")
    if "three of the five, including the latest" not in str((cfg.get("arms") or {}).get("c3")):
        raise Stop("the config's C-3 definition is not the one this script applies")
    for k, v in PROMOTION.items():
        if float(pr.get(k, -1)) != float(v):
            raise Stop("the config's promotion rule is not the one this script applies")
    matrix = pr.get("scenario_matrix") or {}
    want = {"primary": ("D1", "D1"), **SCENARIO_VETOES}
    if any(((matrix.get(k) or {}).get("c3"), (matrix.get(k) or {}).get("c2")) != v for k, v in want.items()) \
            or not pr.get("corporate_action_veto"):
        raise Stop("the config's scenario matrix or corporate-action veto is not the one this script applies")
    if str((cfg.get("periods") or {}).get("forward", "")).split(" ")[2:3] != [FORWARD_FROM]:
        raise Stop("the config's forward start is not the one this script applies")
    cap = cfg.get("captures") or {}
    if cap.get("freeze_from") != FREEZE_FROM or cap.get("vintage_rule") not in VINTAGES:
        raise Stop("the config's freezing rules are not ones this script applies")
    if int((cfg.get("statistics") or {}).get("bootstrap_draws", -1)) != DRAWS:
        raise Stop("the config's bootstrap draw count is not the one this script applies")


# --------------------------------------------------------------------- the exchange calendar
class Calendar:
    """The NYSE calendar of the config: weekdays less holidays; 16:00 close, 13:00 on an early close."""

    def __init__(self, holidays: Iterable[str], early: Iterable[str], first: str, last: str):
        self.holidays, self.early, self.first, self.last = set(holidays), set(early), first, last

    @classmethod
    def from_config(cls, cfg: Dict[str, Any]) -> "Calendar":
        c = cfg["calendar"]
        return cls(c["holidays"], c["early_closes"], c["covers"][0], c["covers"][1])

    def sessions(self, a: str, b: str) -> List[str]:
        if a < self.first or b > self.last:
            raise Stop("the exchange calendar in the config does not cover the period read")
        d, end, out = _dt.date.fromisoformat(a), _dt.date.fromisoformat(b), []
        while d <= end:
            if d.weekday() < 5 and d.isoformat() not in self.holidays:
                out.append(d.isoformat())
            d += _dt.timedelta(days=1)
        return out

    def open_at(self, day: str) -> _dt.datetime:
        d = _dt.date.fromisoformat(day)
        return _dt.datetime(d.year, d.month, d.day, 9, 30, tzinfo=NY).astimezone(UTC)

    def close_at(self, day: str) -> _dt.datetime:
        d = _dt.date.fromisoformat(day)
        return _dt.datetime(d.year, d.month, d.day, 13 if day in self.early else 16, 0, tzinfo=NY).astimezone(UTC)


def forward_calendar_need() -> str:
    """1.0.3 (plan item 6): the last day the forward record can need: the Friday of its 104th formation week, plus
    HOLD_FORMATIONS weeks for the last entries to be held to their exit, plus one week for that exit's opening
    session. No date is inferred past the config's calendar."""
    last_entry = _dt.date.fromisoformat(FORWARD_FROM) + _dt.timedelta(weeks=PROMOTION["forward_weeks"] - 1)
    return (last_entry + _dt.timedelta(weeks=HOLD_FORMATIONS + 1)).isoformat()


def check_forward_calendar(cal: Calendar, forward_enabled: bool) -> None:
    """The forward record is never switched on with a calendar that ends before the day it can need (NYSE publishes
    its calendar a few years ahead; on 19 Dec 2026 it covered 2026-2028). Activation stays held until it does."""
    if forward_enabled and cal.last < forward_calendar_need():
        raise Stop(f"the forward record needs the exchange calendar through {forward_calendar_need()}; "
                   f"the config covers only to {cal.last}")


def check_spy_calendar(spy_dates: Iterable[str], cal: Calendar, first: str) -> List[str]:
    """The sessions: SPY's bar dates, which must equal the exchange calendar from first to SPY's last bar."""
    have = sorted(d for d in set(spy_dates) if d >= first)
    if len(have) < 20:
        raise Stop("the exchange calendar (SPY's bars) is missing or too short")
    if have != cal.sessions(first, have[-1]):
        raise Stop("SPY's bar dates do not match the exchange calendar")
    return have


def windows(sessions: Sequence[str], cal: Calendar) -> Dict[str, Tuple[_dt.datetime, _dt.datetime]]:
    """Each session with a known next session: [its close, the next open)."""
    return {a: (cal.close_at(a), cal.open_at(b)) for a, b in zip(sessions, sessions[1:])}


def _ts(v: Any) -> _dt.datetime:
    if isinstance(v, _dt.datetime):
        return v.astimezone(UTC)
    s = str(v).strip()
    if re.fullmatch(r"-?\d+(\.\d+)?(E\d+)?", s):                   # BigQuery REST: seconds since the epoch
        return _dt.datetime.fromtimestamp(float(s), tz=UTC)
    s = s.replace(" UTC", "+00:00").replace("Z", "+00:00")
    t = _dt.datetime.fromisoformat(s)
    return (t if t.tzinfo else t.replace(tzinfo=UTC)).astimezone(UTC)


def _bool(v: Any) -> bool:
    return v is True or str(v).strip().lower() == "true"


def _num(v: Any) -> Optional[float]:
    if v is None or v == "":
        return None
    f = float(v)
    return f if math.isfinite(f) else None


def _iso(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# --------------------------------------------------------------------- the list of each session
def assign(records: Iterable[Dict[str, Any]], sessions: Sequence[str], cal: Calendar, snapshots: Sequence[_dt.datetime],
           vintage: str) -> Tuple[Dict[str, Dict[str, Any]], int]:
    """(lists by session, records outside every window). A session's list counts each code once (its latest record
    in the window) and is ranked by C-2 from its own records only. Only sessions whose capture is established are
    returned (the config's capture vintage); any other session is a missing capture."""
    win = windows(sessions, cal)
    keys = sorted(win)
    starts = [win[k][0] for k in keys]
    snaps = sorted(snapshots)
    raw: Dict[str, Dict[str, Dict[str, Any]]] = {}
    caps: Dict[str, Set[str]] = {}
    late: Dict[str, int] = {}
    unused = 0
    for r in records:
        t = _ts(r["recorded_at"])
        i = bisect.bisect_right(starts, t) - 1
        if i < 0 or not (win[keys[i]][0] <= t < win[keys[i]][1]):
            unused += 1
            continue
        s = keys[i]
        known = _ts(r["known_at"]) if r.get("known_at") not in (None, "") else None
        is_late = known is None or known >= win[s][1]
        if vintage == "pre_open_snapshot" and is_late:
            continue
        late[s] = late.get(s, 0) + (1 if is_late else 0)
        caps.setdefault(s, set()).add(t.isoformat())
        sym, rid = str(r["symbol"]).strip().upper(), str(r.get("record_id") or "")
        up = record_upside(r, win[s][1], captured=vintage == "pre_open_snapshot")
        el = up is not None and str(r.get("conf") or "").upper() != "HIGH" and (_num(r.get("rel")) or 0.0) < 80.0
        cur = raw.setdefault(s, {}).get(sym)
        if cur is None or (t, rid) >= (cur["recorded_at"], cur["record_id"]):
            raw[s][sym] = {"eligible": el, "upside": up, "record_id": rid, "recorded_at": t, "known_at": known}
    out: Dict[str, Dict[str, Any]] = {}
    for s, names in raw.items():
        w0, w1 = win[s]
        if vintage == "first_appearance":
            established = any(x >= w1 for x in snaps)                  # a later snapshot shows the window whole
        else:
            established = any(w0 <= x < w1 for x in snaps)             # a snapshot taken inside the window
        if established:
            rank_c2(names)
            out[s] = {"captures": len(caps[s]), "names": names, "late": late.get(s, 0)}
    return out, unused


def target_candidates(r: Dict[str, Any], side: str) -> List[Dict[str, Any]]:
    """A side's candidates in the query's order (after: nearest first; before: latest first): the JSON list
    sql_records returns, or the one flat candidate (side_at, side_known_at, side_upside) an older caller gives."""
    raw = r.get(side + "_candidates")
    if raw not in (None, ""):
        xs = json.loads(raw) if isinstance(raw, str) else raw
        return [x for x in xs if isinstance(x, dict)]
    if r.get(side + "_at") in (None, ""):
        return []
    return [{"t": r[side + "_at"], "k": r.get(side + "_known_at"), "u": r.get(side + "_upside")}]


def record_upside(r: Dict[str, Any], cutoff: _dt.datetime, captured: bool = False) -> Optional[float]:
    """C-2's analyst-target join, cut at the execution open: the first signal at or within 60 seconds after the record,
    unless it is stamped at or after the cutoff; otherwise the latest signal in the three days before the record.
    captured (1.0.3 plan item 3, the pre-open vintage of the forward record): only candidates the archive held
    (capture time) strictly before the cutoff are considered, and among them the side's own order decides (R2 of
    the review of 1570df7b: availability is applied BEFORE the choice, so a post-open backfill cannot displace a
    target that was available)."""
    def held(x: Dict[str, Any]) -> bool:
        return not captured or (x.get("k") not in (None, "") and _ts(x["k"]) < cutoff)
    after = [x for x in target_candidates(r, "after") if held(x)]
    before = [x for x in target_candidates(r, "before") if held(x)]
    if after and after[0].get("t") not in (None, "") and _ts(after[0]["t"]) < cutoff and _num(after[0].get("u")) is not None:
        return _num(after[0]["u"])
    if before and _num(before[0].get("u")) is not None:
        return _num(before[0]["u"])
    return None


def latest_per_issuer(names: Dict[str, Dict[str, Any]]) -> None:
    """1.0.3 (R1 of the review of 1570df7b, the frozen membership rule): where several codes of a session carry one
    verified issuer, the issuer is what its LATEST capture says - before eligibility and ranking. Simultaneous
    captures are resolved by target upside (highest), then code. Every other code of that issuer is marked
    not eligible (an older, higher-upside alias never revives an issuer whose latest capture is ineligible)."""
    for c, keep in issuer_aliases(names).items():
        names[c]["eligible"] = False
        names[c]["alias_of"] = keep


def issuer_aliases(names: Dict[str, Dict[str, Any]]) -> Dict[str, str]:
    """{superseded code: the code that represents its verified issuer} for one session's names: the latest capture,
    then the higher upside, then the code. Pure; frozen names carry everything it reads (R3 of the review of
    98d98010: every arm, the champion and the equal-weight calls included, uses one representative per issuer)."""
    groups: Dict[Tuple[str, str], List[str]] = {}
    for sym, v in names.items():
        key = issuer_key(sym, v)
        if key[0] == "security_id":
            groups.setdefault(key, []).append(sym)
    out: Dict[str, str] = {}
    for codes in groups.values():
        if len(codes) < 2:
            continue
        def order(c: str) -> Tuple[float, float, str]:
            t = names[c].get("recorded_at")
            ts = t.timestamp() if isinstance(t, _dt.datetime) else (_ts(t).timestamp() if t else float("-inf"))
            up = names[c].get("upside")
            return (-ts, -(up if up is not None else float("-inf")), c)
        keep = min(codes, key=order)
        out.update({c: keep for c in codes if c != keep})
    return out


def rank_c2(names: Dict[str, Dict[str, Any]]) -> None:
    """C-2 on one session's list: the eligible calls by target upside (highest first, then code); keep the first
    ceil(n/2). 1.0.3 (plan item 2): one place per identity - where two codes carry one verified issuer, only the
    first of them in that order is eligible, so a dual-listed issuer neither takes two places nor widens n. Without
    a verified issuer (the history, and assign()'s first pass) every code is its own identity, as before."""
    el, seen = [], set()
    for s in sorted((s for s, v in names.items() if v["eligible"] and v["upside"] is not None),
                    key=lambda s: (-names[s]["upside"], s)):
        key = issuer_key(s, names[s])
        if key not in seen:
            seen.add(key)
            el.append(s)
    keep = math.ceil(len(el) / 2)
    for v in names.values():
        v["c2_rank"], v["c2_keep"] = None, False
    for i, s in enumerate(el, 1):
        names[s]["c2_rank"], names[s]["c2_keep"] = i, i <= keep


def formations(sessions: Sequence[str], first: str) -> List[Tuple[str, Optional[str]]]:
    """(formation session, execution session) for every calendar week from first: its last session and the next
    session (None when not yet known)."""
    out = []
    for i, s in enumerate(sessions):
        nxt = sessions[i + 1] if i + 1 < len(sessions) else None
        if nxt is not None and _dt.date.fromisoformat(nxt).isocalendar()[:2] == _dt.date.fromisoformat(s).isocalendar()[:2]:
            continue
        if s >= first:
            out.append((s, nxt))
    return out


def _present(mem: Dict[str, Dict[str, Any]], s: str) -> bool:
    return int((mem.get(s) or {}).get("captures") or 0) > 0


def issuer_key(sym: str, v: Dict[str, Any]) -> Tuple[str, str]:
    """The identity C-3 persistence counts (1.0.2, R1/R2 of ChatGPT's 19 Dec review): the session's verified,
    effective-dated issuer, or the code itself where only a code-level identity exists (the history, or a forward
    name without a verified episode). A verified issuer keeps its persistence across a renamed code; a reassigned
    code never inherits another issuer's appearances; a code-level name never matches a verified one."""
    basis = str(v.get("issuer_basis") or "code-level")
    if basis == "security_id" and v.get("issuer"):
        return ("security_id", str(v["issuer"]))
    return ("code-level", str(sym).upper())


def candidates(arm: str, f: str, sessions: Sequence[str], mem: Dict[str, Dict[str, Any]],
               regime: Dict[str, str]) -> Optional[List[str]]:
    """The arm's ordered list at formation f, or None when the formation is inconclusive."""
    if not _present(mem, f):
        return None
    names = mem[f]["names"]
    if arm in ("champion", "ew_universe"):
        alias = issuer_aliases(names)                      # 1.0.3 (R3): one representative per verified issuer
        return sorted((s for s in names if s not in alias),
                      key=lambda s: (names[s]["upside"] is None, -(names[s]["upside"] or 0.0), s))
    if arm.endswith("_calm"):
        if f not in regime:
            return None
        if regime[f] != "calm":
            return []
    c2 = sorted((s for s, v in names.items() if v["c2_keep"]), key=lambda s: (names[s]["c2_rank"], s))
    if arm in ("c2", "c2_calm"):
        return c2
    if arm in ("c3", "c3_calm"):
        i = list(sessions).index(f)
        five = list(sessions)[max(0, i - C3_SESSIONS + 1): i + 1]
        if len(five) < C3_SESSIONS or not all(_present(mem, s) for s in five):
            return None
        seen = [{issuer_key(sym, v) for sym, v in mem[d]["names"].items()} for d in five]
        return [s for s in c2 if sum(1 for keys in seen if issuer_key(s, names[s]) in keys) >= C3_MIN]
    raise ValueError(arm)


def fresh_picks(cand: Sequence[str], sectors: Dict[str, str]) -> List[str]:
    """The path-independent picks of a list: its first two names on an empty book, one new name a sector."""
    out, seen = [], set()
    for s in cand:
        sec = sectors.get(s, "Unknown")
        if sec not in seen:
            out.append(s)
            seen.add(sec)
        if len(out) == NEW_PER_FORMATION:
            break
    return out


# --------------------------------------------------------------------- prices, dividends and corporate actions
def fee(shares: float, price: float, mult: float) -> float:
    """The v6 cost of one order: 1.15 x max(1.99, 0.0199 x shares) + 0.003 x traded dollars, times mult."""
    if mult == 0 or shares <= 0:
        return 0.0
    return mult * (1.15 * max(1.99, 0.0199 * shares) + 0.003 * shares * price)


def whole_shares(budget: float, price: float, mult: float) -> int:
    """The most whole shares that budget buys with its fee."""
    if price <= 0 or budget <= 0:
        return 0
    n = int(budget // price)
    while n > 0 and n * price + fee(n, price, mult) > budget + 1e-9:
        n -= 1
    return n


class Bars:
    """Valid sessions by symbol and date, with dividend and corporate-action events. A session is valid for
    valuation when its bar has a positive close and positive volume (the registry: a bar without traded volume, or
    none at all, is a missing session); it is valid for execution when it also has a positive open."""

    def __init__(self, rows: Iterable[Dict[str, Any]], events: Optional[Dict[str, Dict[str, Tuple[str, float]]]] = None,
                 disputes: Optional[Mapping[str, Mapping[str, Any]]] = None):
        self.by: Dict[str, Dict[str, Tuple[Optional[float], float]]] = {}
        for r in rows:
            o, c, v = _num(r.get("open")), _num(r.get("close")), _num(r.get("volume"))
            if c and c > 0 and v is not None and v > 0:
                self.by.setdefault(str(r["symbol"]).upper(), {})[str(r["date"])[:10]] = (o if o and o > 0 else None, c)
        self.events = events or {}
        self.disputes: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for sym, ds in (disputes or {}).items():
            for d, v in ds.items():
                at = v if isinstance(v, dict) else {"aspects": ASPECTS.get(v, frozenset({v})) if isinstance(v, str) else frozenset(v)}
                opens = tuple(at.get("opens") or ()) + ((at["open"],) if at.get("open") else ())
                self.disputes.setdefault(str(sym).upper(), {})[str(d)[:10]] = {"aspects": frozenset(at.get("aspects") or ()),
                                                                               "opens": opens}

    def open(self, sym: str, d: str) -> Optional[float]:
        v = (self.by.get(sym) or {}).get(d)
        return v[0] if v else None

    def close(self, sym: str, d: str) -> Optional[float]:
        v = (self.by.get(sym) or {}).get(d)
        return v[1] if v else None

    def event(self, sym: str, d: str) -> Optional[Tuple[str, float]]:
        return (self.events.get(sym) or {}).get(d)

    def dispute(self, sym: str, d: str) -> frozenset:
        """1.0.4: what is in dispute on the session - open, close, open_valid, close_valid, event, open_minor."""
        return ((self.disputes.get(sym) or {}).get(d) or {}).get("aspects") or frozenset()

    def minor_opens(self, sym: str, d: str) -> Tuple[float, ...]:
        """1.0.4: every restated open the provider gave within the noise tolerance."""
        return tuple(((self.disputes.get(sym) or {}).get(d) or {}).get("opens") or ())


def detect_events(live_rows: Iterable[Dict[str, Any]], first: str,
                  sessions: Optional[Sequence[str]] = None) -> Dict[str, Dict[str, Tuple[str, float]]]:
    """Dividend and corporate-action events from one vintage of bars (each pair of consecutive bars of a code):
    the implied factor f = (close1/close0) / (adj1/adj0). |f - 1| beyond CA_FACTOR is a corporate action; otherwise
    close0 x (1 - f) above DIV_EPS is a gross dividend on the ex-date. With the exchange sessions given (R4 of the
    review of 4006fb6b), only calendar-adjacent pairs count: a bar missing its adjusted close, or missing altogether,
    never lets an older bar bridge to a later session and re-date an event; and (R4 of the review of 55420bee) a row on
    a date that is not an exchange session (such as a holiday copy, often with zero volume) is never part of a pair."""
    prev = {b: a for a, b in zip(sessions, sessions[1:])} if sessions is not None else None
    sess = set(sessions) if sessions is not None else None
    by: Dict[str, List[Tuple[str, float, float]]] = {}
    for r in live_rows:
        c, a = _num(r.get("close")), _num(r.get("adj_close"))
        if sess is not None and str(r["date"])[:10] not in sess:
            continue
        if c and a and c > 0 and a > 0:
            by.setdefault(str(r["symbol"]).upper(), []).append((str(r["date"])[:10], c, a))
    out: Dict[str, Dict[str, Tuple[str, float]]] = {}
    for sym, xs in by.items():
        xs.sort()
        for (d0, c0, a0), (d1, c1, a1) in zip(xs, xs[1:]):
            if d1 < first or (prev is not None and prev.get(d1) != d0):
                continue
            f = (c1 / c0) / (a1 / a0)
            if abs(f - 1.0) > CA_FACTOR:
                out.setdefault(sym, {})[d1] = ("corporate_action", f)
            elif c0 * (1.0 - f) > DIV_EPS:
                out.setdefault(sym, {})[d1] = ("dividend", c0 * (1.0 - f))
    return out


DISPUTE_TOL = 1e-6          # relative: the registered veto has no monetary de minimis; this only absorbs float noise


def _differs(a: Any, b: Any) -> bool:
    x, y = _num(a), _num(b)
    if x is None or y is None:
        return (x is None) != (y is None)
    return abs(x - y) > DISPUTE_TOL * max(abs(x), abs(y), DIV_EPS)


def find_disputes(frozen_bars: Mapping[Tuple[str, str], Dict[str, Any]], frozen_events: Mapping[Tuple[str, str], Dict[str, Any]],
                  live_bars: Iterable[Dict[str, Any]], live_events: Mapping[str, Mapping[str, Tuple[str, float]]],
                  sessions: Sequence[str] = ()) -> List[Dict[str, Any]]:
    """1.0.4 (R2 of the review of 573aa119, R3/R4 of 86899234, R4/R5/R6 of 25c90b1f): every disagreement between the
    provider's current view and frozen evidence, one row per (code, session, kind), each restated session on its own:
    - bar (field open / close): a frozen open or close the provider now reports differently beyond float noise;
    - bar (field open_valid / close_valid): a bar whose validity changed - an open that became or stopped being
      executable (open_valid), or a valuation bar that lost or gained its close or volume (both fields);
    - bar (field open_minor): an open changed within the noise tolerance, with the restated open, so a replay can test whether it
      crosses a whole-share boundary;
    - event: a frozen dividend or corporate action the provider now reports with another kind or amount, or withdraws
      on a complete price pair - the event session and its actual predecessor session, each with a close and an
      adjusted close (a frozen dividend never hides a later split, nor survives its own withdrawal).
    A session the provider no longer reports is unavailable evidence, never a dispute. Nothing here changes a price or
    a cash flow."""
    live: Dict[Tuple[str, str], Dict[str, Any]] = {}
    pairs: Dict[str, List[str]] = {}
    for r in live_bars:
        key = (str(r["symbol"]).upper(), str(r["date"])[:10])
        live[key] = r
        c, a = _num(r.get("close")), _num(r.get("adj_close"))
        if c and a and c > 0 and a > 0:
            pairs.setdefault(key[0], []).append(key[1])
    for v in pairs.values():
        v.sort()
    out: List[Dict[str, Any]] = []

    def add(key: Tuple[str, str], kind: str, detail: str, value: Optional[float] = None) -> None:
        bar = kind != "event"
        out.append({"symbol": key[0], "date": key[1], "kind": "bar" if bar else "event", "field": kind if bar else None,
                    "detail": detail, "value": value})

    def valid(r: Dict[str, Any]) -> Tuple[bool, bool]:
        o, c, v = _num(r.get("open")), _num(r.get("close")), _num(r.get("volume"))
        value = bool(c and c > 0 and v is not None and v > 0)
        return value, value and bool(o and o > 0)
    for key in sorted(frozen_bars):
        r, lv = frozen_bars[key], live.get(key)
        if lv is None:
            continue                                         # unavailable, never a dispute
        (fv, fx), (lv_, lx) = valid(r), valid(lv)
        if fv != lv_:
            add(key, "open_valid", "valuation validity changed")
            add(key, "close_valid", "valuation validity changed")
            continue
        if not fv:
            continue
        if fx != lx:
            add(key, "open_valid", "execution validity changed")
        elif fx and _differs(r.get("open"), lv.get("open")):
            add(key, "open", "frozen open restated")
        elif fx and _num(r.get("open")) != _num(lv.get("open")):
            add(key, "open_minor", "frozen open changed within the noise tolerance", _num(lv.get("open")))
        if _differs(r.get("close"), lv.get("close")):
            add(key, "close", "frozen close restated")
    for key in sorted(frozen_events):
        e = frozen_events[key]
        kind = str(e.get("kind"))
        now_ = (live_events.get(key[0]) or {}).get(key[1])
        ds = set(pairs.get(key[0], []))
        if sessions:
            before = [x for x in sessions if x < key[1]]
            pred = before[-1] if before else None
        else:                                                # no calendar given: the provider's own previous bar
            earlier = sorted(x for x in ds if x < key[1])
            pred = earlier[-1] if earlier else None
        if key[1] not in ds or pred not in ds:
            continue        # R4 (a1859e8b): no actual aligned pair - unavailable evidence, never a withdrawal or a revision
        if now_ is None:                                     # a complete pair now implies no event: withdrawn
            add(key, "event", f"frozen {kind} withdrawn on a complete price pair")
            continue
        amount = e.get("gross") if kind == "dividend" else e.get("factor")
        if now_[0] != kind or (amount is not None and _differs(amount, now_[1])):
            add(key, "event", f"frozen {kind}, now reported as {now_[0]}")
    return out


ASPECTS = {"bar": frozenset({"open", "close", "open_valid", "close_valid"}), "event": frozenset({"event"})}


def dispute_map(rows: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """code -> session -> {"aspects": what is in dispute, "opens": every restated open of an open_minor (R5 of the
    review of 25c90b1f: each revision is kept)}; rows merge in any order (a bar without a field is every bar aspect)."""
    out: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for x in rows:
        at = out.setdefault(str(x["symbol"]).upper(), {}).setdefault(str(x["date"])[:10], {"aspects": frozenset(), "opens": ()})
        kind, field = str(x["kind"]), x.get("field")
        at["aspects"] = at["aspects"] | (frozenset({str(field)}) if kind == "bar" and field else ASPECTS.get(kind, frozenset({kind})))
        if field == "open_minor" and _num(x.get("value")):
            at["opens"] = tuple(sorted(set(at["opens"]) | {_num(x.get("value"))}))
    return out


def dispute_key(r: Mapping[str, Any]) -> Tuple[str, str, str, str, str]:
    """One frozen row per distinct dispute; every distinct open_minor revision is its own (R5 of the review of
    25c90b1f), so a later correction that crosses a boundary is never hidden by an earlier one."""
    field = str(r.get("field") or "")
    value = repr(_num(r.get("value"))) if field == "open_minor" else ""
    return (str(r["symbol"]).upper(), str(r["date"])[:10], str(r["kind"]), field, value)


def _f6(v: Any) -> str:
    x = _num(v)
    return "" if x is None else repr(float(x))


def decision_inputs(lists: Sequence[Tuple[str, Dict[str, Any]]], bars: Sequence[Dict[str, Any]],
                    events: Sequence[Dict[str, Any]], disputes: Sequence[Dict[str, Any]],
                    owners: Sequence[Dict[str, Any]] = ()) -> Dict[str, Any]:
    """1.0.4 (R2 of the review of 25c90b1f): counts and SHA-256 digests of the evidence a decision used - its lists
    (every member line, venue included), its frozen prices, its corporate-action events and its discrepancies; and
    (R1 of the review of a1859e8b) the frozen owners on record by the terminal formation close, each with its clock."""
    lines = sorted(member_line(dict(v, session_date=s, symbol=sym, target_upside_pp=v.get("upside")))
                   for s, m in lists for sym, v in m["names"].items())
    lines += sorted(f"{s}|captures={int(m.get('captures') or 0)}|names={len(m['names'])}" for s, m in lists)
    px = sorted("|".join([str(r["symbol"]).upper(), str(r["date"])[:10], _f6(r.get("open")), _f6(r.get("close")),
                          _f6(r.get("volume"))]) for r in bars)
    ev = sorted("|".join([str(e["symbol"]).upper(), str(e["date"])[:10], str(e.get("kind")), _f6(e.get("gross")),
                          _f6(e.get("factor"))]) for e in events)
    ds = sorted("|".join(dispute_key(x)) for x in disputes)
    ow = sorted("|".join([str(r["symbol"]).upper(), str(r["date"])[:10], str(r.get("issuer")), str(r.get("issuer_basis")),
                          _clock(r.get("recorded_on")) or ""]) for r in owners)
    return {"lists": len(lists), "lists_sha256": sha_text("\n".join(lines)), "bars": len(px), "bars_sha256": sha_text("\n".join(px)),
            "events": len(ev), "events_sha256": sha_text("\n".join(ev)), "discrepancies": len(ds),
            "discrepancies_sha256": sha_text("\n".join(ds)), "owners": len(ow), "owners_sha256": sha_text("\n".join(ow))}


DECISION_FIELDS = ("cutoff", "evidence_cutoff", "lists", "lists_sha256", "bars", "bars_sha256", "events", "events_sha256",
                   "discrepancies", "discrepancies_sha256", "owners", "owners_sha256", "recorded_run", "recorded_on")


def decision_seal(row: Mapping[str, Any]) -> str:
    """The record's own digest over every field, clocks as UTC microseconds."""
    vals = []
    for k in DECISION_FIELDS:
        v = row.get(k)
        if k in ("evidence_cutoff", "recorded_on"):
            v = _clock(v) or ""
        elif k == "cutoff":
            v = str(v)[:10]
        vals.append(f"{k}={'' if v is None else v}")
    return sha_text("|".join(vals))


def check_decision_record(rows: Sequence[Dict[str, Any]], cutoff: Optional[str], lock: Optional[_dt.datetime],
                          now: _dt.datetime) -> Optional[Dict[str, Any]]:
    """1.0.4 (R2 of the review of 25c90b1f): the decision record, verified - one row, for the window this calendar
    completes, made by a well-formed run whose clock it carries, after the window closed and not after now, its
    evidence cutoff the registered one, its own seal intact. Any discrepancy stops; None when none exists yet."""
    if not rows:
        return None
    if cutoff is None or any(str(r.get("cutoff"))[:10] != cutoff for r in rows):
        raise Stop("a decision record names a window this calendar does not complete")
    if len(rows) != 1:
        raise Stop("the decision was recorded twice")
    r = rows[0]
    run, clock, ev = str(r.get("recorded_run") or ""), _clock(r.get("recorded_on")), _clock(r.get("evidence_cutoff"))
    if clock is None:
        raise Stop("the decision record has no readable clock")
    if lock is None or ev != _iso(lock):
        raise Stop("the decision record's evidence cutoff is not the terminal formation close")
    t = _ts(clock)
    m = re.fullmatch(r"pe-([0-9]{8}T[0-9]{6}Z)-[0-9a-f]{8}", run)
    if not m or m.group(1) != t.strftime("%Y%m%dT%H%M%SZ") or not (lock < t <= now):
        raise Stop("the decision record's run or clock is not credible")
    if str(r.get("record_sha256") or "") != decision_seal(r):
        raise Stop("the decision record does not match its own seal")
    return dict(r, recorded_on=clock)


CLAIM_PATH = "$.periods.forward.audit.decision_recorded_at"


def _claimed(run_row: Mapping[str, Any]) -> Optional[str]:
    """The decision clock a committed run reported, as UTC microseconds, or None when it reported none (JSON null or
    no forward audit). The archive query projects the reported value as JSON text and flags an unparseable report; a
    row carrying the whole report is read the same way. An unreadable report, or a reported value that is blank, not
    a string or not a clock, stops (R2 of the review of 4006fb6b)."""
    try:
        if "report" in run_row:
            audit = (((json.loads(str(run_row.get("report"))).get("periods") or {}).get("forward") or {}).get("audit") or {})
            v = audit.get("decision_recorded_at")
        elif run_row.get("report_unreadable") in (False, None, "false", "False", 0):
            raw = run_row.get("decision_claim_json")
            v = None if raw is None else json.loads(str(raw))
        else:
            raise ValueError("unreadable")
    except (ValueError, AttributeError):
        raise Stop("a committed run's report is unreadable") from None
    if v is None:
        return None
    clock = _clock(v) if isinstance(v, str) and v.strip() else None
    if clock is None:
        raise Stop("a committed run reported a decision without a readable clock")
    return clock


def check_decision_origin(decisions: Sequence[Dict[str, Any]], runs: Sequence[Dict[str, Any]]) -> None:
    """1.0.4 (R2 of the review of a1859e8b): a decision record and the committed run that made it must agree. A run
    row that reported a decision needs that record - a lost row or table never lets a later run decide again - and a
    record needs its originating run row, made at the record's clock and reporting it; an orphan or a disagreement
    stops before anything is computed."""
    claims: Dict[str, Tuple[str, Optional[str]]] = {}
    seen_: Dict[str, Tuple[Optional[str], Optional[str]]] = {}
    for r in runs:
        run_, at = str(r.get("run") or ""), _claimed(r)
        entry = (at, _clock(r.get("decided_at")))
        if seen_.setdefault(run_, entry) != entry:   # R2 (4006fb6b): checked before any row is kept, in any order
            raise Stop("a committed run was recorded twice with different contents")
        if at is not None:
            claims[run_] = (at, entry[1])
    if not decisions:
        if claims:
            raise Stop("a committed run reported a decision whose record is missing (a lost decision is never replaced)")
        return
    clocks = set()
    for d in decisions:
        clock = _clock(d.get("recorded_on"))
        if clock is None or claims.get(str(d.get("recorded_run") or "")) != (clock, clock):
            raise Stop("the decision record has no agreeing committed run (an orphan or altered decision)")
        clocks.add(clock)
    if any(at not in clocks for at, _ in claims.values()):
        raise Stop("a committed run reported a decision other than the one on record")


def sql_decision_claims(p: str, d: str) -> str:
    """Every committed run with the decision value its report carries, as JSON text so a blank or non-string value is
    seen as such, and whether the report itself parses (R2 of the reviews of a1859e8b and 4006fb6b). Every row, so a
    duplicate run of any content is seen. 1.0.5: the parse is in round mode, for this check only - the default, exact,
    refuses a report that is JSON when it cannot keep one of its numbers without loss of precision (-4.132965 is one
    it refused). The claim is read from the stored text, not from the parsed value, so nothing of it is rounded."""
    return (f"SELECT run, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', decided_at, 'UTC') AS decided_at, "
            f"JSON_QUERY(report, '{CLAIM_PATH}') AS decision_claim_json, "
            f"SAFE.PARSE_JSON(report, wide_number_mode => 'round') IS NULL AS report_unreadable "
            f"FROM `{p}.{d}.{T_RUNS}`")


def decision_lock(forms: Sequence[Tuple[str, Optional[str]]], cal: "Calendar") -> Optional[_dt.datetime]:
    """1.0.4 (R3 of the review of 573aa119, R2 of the review of 86899234): once the fixed window is complete, the
    corporate-action evidence that can decide it is what was on record by the terminal formation close (the
    registered cutoff). Later discoveries go to the audit record only. None while the window is incomplete."""
    need = PROMOTION["forward_weeks"]
    done = [(f, e) for f, e in forms if e is not None]
    return cal.close_at(done[need][0]) if len(done) > need else None


def readjusted(frozen: Iterable[Dict[str, Any]], live: Iterable[Dict[str, Any]]) -> Dict[str, str]:
    """Codes whose provider history now restates frozen closes by more than READJUST_TOL (a split or similar after
    the freeze): code -> the first frozen date after the latest restated one (the event's session)."""
    lv: Dict[Tuple[str, str], float] = {}
    for r in live:
        c = _num(r.get("close"))
        if c and c > 0:
            lv[(str(r["symbol"]).upper(), str(r["date"])[:10])] = c
    by: Dict[str, List[Tuple[str, float]]] = {}
    for r in frozen:
        c = _num(r.get("close"))
        k = (str(r["symbol"]).upper(), str(r["date"])[:10])
        if c and c > 0 and k in lv:
            by.setdefault(k[0], []).append((k[1], lv[k] / c))
    out = {}
    for sym, xs in by.items():
        xs.sort()
        after = None
        for d, ratio in reversed(xs):
            if abs(ratio - 1.0) > READJUST_TOL:
                out[sym] = after or d
                break
            after = d
    return out


# --------------------------------------------------------------------- the portfolio
EXECUTION = frozenset({"open", "open_valid"})     # 1.0.4: what decides a trade at an open
VALUATION = frozenset({"close", "close_valid"})  # 1.0.4: what decides a valuation at a close
_HIDDEN = ("venue", "exit_exec", "missing", "mark", "last_px", "state", "m_units", "units", "val_px", "withheld", "documented", "ca_px")


def simulate(arm: str, forms: Sequence[Tuple[str, Optional[str]]], sessions: Sequence[str], mem: Dict[str, Dict[str, Any]],
             bars: Bars, sectors: Dict[str, str], issuers: Dict[str, str], regime: Dict[str, str], venues: Dict[str, str],
             level: str, end: str, entry_forms: Optional[Set[str]] = None, terminal: bool = False,
             scenario: str = "D1", episodes: Sequence[Dict[str, Any]] = (),
             identity: Mapping[Tuple[str, str], str] = MappingProxyType({})) -> Dict[str, Any]:
    """One arm at one cost level, from the first formation's close to end: valued at every session close, or at
    the open of end when terminal. Picks are frozen at each formation close; only formations in entry_forms pick.
    A provisional exit is marked under the scenario: D1 (the venue haircut), D0 (the last valid close) or D2 (zero).
    For C-3 each formation also records whether its funded selection differs from the one C-2's list would make
    on the same book (a genuine difference). Returns {daily, trades, at_formation, meta, flags, end}."""
    mult = FEE_MULT[level]
    order = [f for f, _ in forms]
    entry_forms = set(order) if entry_forms is None else entry_forms
    exec_of = {e: f for f, e in forms if e}
    res: Dict[str, Any] = {"daily": [], "trades": [], "at_formation": {}, "queued_at": {}, "ca_events": [], "meta": {f: {"inconclusive": False, "new": 0,
                                                                                    "matched_inconclusive": False} for f in order},
                           "flags": {"failed_exits": 0, "unfilled": 0, "dropped": 0, "provisional": 0, "restored": 0,
                                     "identity_withheld": 0, "identity_unfilled": 0,
                                     "final": 0, "final_withheld": 0, "corporate_actions": 0, "matched_inconclusive": 0, "max_financing": 0.0,
                                     "max_matched_exposure_ratio": 0.0}, "end": end}
    if not forms:
        return res
    fl, meta = res["flags"], res["meta"]
    days = [d for d in sessions if forms[0][0] <= d <= end]
    cash, m_cash = CAPITAL, CAPITAL
    pos: Dict[str, Dict[str, Any]] = {}          # by issuer
    pending: Dict[str, Dict[str, Any]] = {}
    spy_last: Optional[float] = None
    bh: Optional[Dict[str, Any]] = None

    m_queue: List[Tuple[str, Optional[str], float, float]] = []    # matched trades waiting for an SPY open: (kind, issuer, amount, fee)

    def mark(p: Dict[str, Any]) -> float:
        if p["state"] == "corporate_action":
            return p["ca_px"]                                                      # the effective mark when the action began
        return p["mark"] if p["state"] == "provisional" else p["last_px"]

    def queued() -> float:
        """Matched units sold but not yet executed: still held until an SPY open."""
        return sum(amount for kind, _iss, amount, _ef in m_queue if kind == "sell")

    def disputed(sym: str, d: str, kind: str) -> None:
        """1.0.4: a registered decision touched a session in dispute (the index book is never one)."""
        if arm != "spy_bh":
            res["ca_events"].append({"date": d, "symbol": sym, "kind": kind, "basis": "discrepancy"})

    def closed(p: Dict[str, Any], d: str, px: float, ef: float, rule: str) -> None:
        res["trades"].append({k: v for k, v in p.items() if k not in _HIDDEN}
                             | {"exit_date": d, "exit_price": px, "exit_fee": ef, "status": "closed", "exit_rule": rule,
                                "result": p["shares"] * px - ef - p["shares"] * p["entry_price"] - p["entry_fee"] + p["dividends"]})

    def m_sell(iss: str, units: float, ef: float, spy_open: Optional[float], f: str) -> None:
        nonlocal m_cash
        if spy_open:
            m_cash += units * spy_open - ef
        else:                                                                      # never zero, never a later close
            m_queue.append(("sell", iss, units, ef))
            meta[f]["matched_inconclusive"] = True

    def maps_at(s: str) -> Tuple[Mapping[str, str], Mapping[str, str]]:
        return session_maps(mem, s, sectors, issuers)

    def continuous(sym: str, iss: str, d: str) -> bool:
        """1.0.3 (R1 of the reviews of 98d98010, ed5ef6d9 and e28b567d): the code still belongs to this issuer on d -
        by that session's frozen owner where it exists (every forward session is frozen, priced or not), else by
        the effective-dated episodes. Without either (the history) a code is its own issuer throughout."""
        if (sym, d) in identity:
            return identity[(sym, d)] == iss
        return not episodes or issuer_of(sym, d, episodes)[0] == iss

    def blocked(sym: str, iss: str, sec: str, held: Set[str], codes: Set[str], secs: List[str]) -> bool:
        """What excludes a pick whatever its open: its issuer or its code already held, or the book or its sector full."""
        return iss in held or sym in codes or (arm != "ew_universe" and (len(held) >= MAX_HOLDINGS or secs.count(sec) >= SECTOR_CAP))

    def fund(picks: Sequence[Tuple[str, float]], d: str, cash_now: float, sec_m: Mapping[str, str],
             iss_m: Mapping[str, str], count: bool = True) -> List[Tuple[str, str, float, int, float]]:
        """The picks that fill at this open, under the open's constraints: (code, issuer, price, shares, fee), with
        the sector and issuer of the formation that chose them."""
        out, held, cash_left = [], set(pos), cash_now
        codes = {q["symbol"] for q in pos.values()}
        secs = [q["sector"] for q in pos.values()]
        for sym, budget in picks:
            iss, sec, px = iss_m.get(sym, sym), sec_m.get(sym, "Unknown"), bars.open(sym, d)
            if px is None:
                # 1.0.4: its executability is in dispute - recorded only where an executable open could have filled
                # it (R5 of the review of a1859e8b): the code still the formation's issuer, and nothing that does
                # not depend on the open (an issuer or code already held, the book or its sector full) excludes it
                if "open_valid" in bars.dispute(sym, d) and continuous(sym, iss, d) and not blocked(sym, iss, sec, held, codes, secs):
                    disputed(sym, d, "holding")
                continue
            if not continuous(sym, iss, d):                 # the code changed hands since the formation chose it
                if count:                                   # R4 (ed5ef6d9): the C-2 shadow never counts here
                    fl["identity_unfilled"] += 1
                continue
            if blocked(sym, iss, sec, held, codes, secs):
                continue
            n = whole_shares(min(budget, cash_left), px, mult)
            # 1.0.4: affordability and whole shares under every restated open, whatever the tolerance
            if EXECUTION & bars.dispute(sym, d) or any(whole_shares(min(budget, cash_left), alt, mult) != n
                                                       for alt in bars.minor_opens(sym, d)):
                disputed(sym, d, "holding")
            if n < 1:
                continue
            ef = fee(n, px, mult)
            cash_left -= n * px + ef
            held.add(iss)
            codes.add(sym)
            secs.append(sec)
            out.append((sym, iss, px, n, ef))
        return out

    for d in days:
        spy_open, spy_close = bars.open(SPY, d), bars.close(SPY, d)
        # 0) 1.0.3 (R1 of the review of 98d98010): a holding whose code now belongs to another issuer is withheld at
        #    its last mark - no price, dividend, event, restoration or exit of the new owner ever reaches it
        for p in pos.values():
            if p["state"] != "identity" and not continuous(p["symbol"], p["issuer"], d):
                p["state"] = "identity"
                fl["identity_withheld"] += 1
        # 1.0.4 (R2 of 573aa119, R4 of 86899234): a discrepancy marks only the decisions it can affect, and moves no
        # price or cash flow. An event in dispute reaches what is carried into the session: holdings and matched units
        # held overnight or awaiting sale; a queued purchase is still cash
        for p in pos.values():
            if p["entry_date"] < d and p["state"] != "identity" and "event" in bars.dispute(p["symbol"], d):
                disputed(p["symbol"], d, "holding")
        if "event" in bars.dispute(SPY, d) and (any(p["m_units"] > 0 for p in pos.values() if p["entry_date"] < d)
                                                or queued() > 0):
            disputed(SPY, d, "benchmark")
        # 1) dividends and corporate actions on overnight holdings (held at the previous close), before anything trades
        for p in pos.values():
            ev = bars.event(p["symbol"], d)
            if not ev or p["entry_date"] >= d or p["state"] in ("corporate_action", "identity"):
                continue
            if ev[0] == "corporate_action":                                       # provisional holdings included
                p["ca_px"] = mark(p)
                p["state"] = "corporate_action"
                fl["corporate_actions"] += 1
                res["ca_events"].append({"date": d, "symbol": p["symbol"], "kind": "holding", "basis": "event"})
            elif p["state"] in ("normal", "locked"):
                net = ev[1] * p["shares"] * (1.0 - WITHHOLDING)
                p["dividends"] += net
                cash += net
        sev = bars.event(SPY, d)
        if sev and sev[0] == "corporate_action" and arm != "spy_bh" and (
                any(p["m_units"] > 0 for p in pos.values() if p["entry_date"] < d) or queued() > 0):
            res["ca_events"].append({"date": d, "symbol": SPY, "kind": "benchmark", "basis": "event"})  # held or queued
        if sev and sev[0] == "dividend":                                          # units held overnight, queued sales included
            m_cash += (sum(p["m_units"] for p in pos.values() if p["entry_date"] < d) + queued()) * sev[1] * (1.0 - WITHHOLDING)
            if bh is not None and bh["entry_date"] < d:
                net = bh["units"] * sev[1] * (1.0 - WITHHOLDING)
                cash += net
                bh["dividends"] += net
        # 2) matched trades that waited for an SPY open
        if spy_open and m_queue:
            if EXECUTION & bars.dispute(SPY, d):                                 # 1.0.4: deferred fills at a disputed open
                disputed(SPY, d, "benchmark")
            for kind, iss, amount, ef in m_queue:
                if kind == "sell":
                    m_cash += amount * spy_open - ef
                else:
                    m_cash -= amount + ef
                    if iss in pos:
                        pos[iss]["m_units"] += amount / spy_open
                    else:
                        m_cash += (amount / spy_open) * spy_open      # its stock already left: the units leave at once
            m_queue = []
        # 3) an execution open: restorations, then exits (scheduled or late), then the picks frozen at the cutoff
        if d in exec_of:
            f = exec_of[d]
            if spy_open is None:
                meta[f]["matched_inconclusive"] = True
                fl["matched_inconclusive"] += 1
            for p in pos.values():                                                 # an executable open restores first
                if p["state"] in ("locked", "provisional") and bars.open(p["symbol"], d) is not None:
                    if "open_valid" in bars.dispute(p["symbol"], d):              # R3 (a1859e8b): before it resets
                        disputed(p["symbol"], d, "holding")
                    if p["state"] == "provisional":
                        fl["restored"] += 1
                    p["state"], p["missing"] = "normal", 0
            for iss in sorted(pos):
                p = pos[iss]
                if p["state"] == "identity":                                       # unresolved: never exits here
                    continue
                if p["state"] == "provisional" and p["missing"] >= MISSING_FINAL and not p.get("documented"):
                    if not p.get("withheld"):                                     # an outage or a suspension cannot be told
                        p["withheld"] = True                                      # apart: the mark stays, no exit cash
                        fl["final_withheld"] += 1
                elif p["state"] == "provisional" and p["missing"] >= MISSING_FINAL:
                    cash += p["shares"] * p["mark"]
                    m_sell(iss, p["m_units"], 0.0, spy_open, f)
                    closed(p, d, p["mark"], 0.0, "final")
                    fl["final"] += 1
                    del pos[iss]
                    continue
                if p["exit_exec"] is None or p["exit_exec"] > d:
                    continue
                px = bars.open(p["symbol"], d)
                if px is None or p["state"] != "normal":
                    fl["failed_exits"] += 1                                       # locked: retried at the next execution
                    continue
                ef = fee(p["shares"], px, mult)
                cash += p["shares"] * px - ef
                if EXECUTION & bars.dispute(p["symbol"], d):                      # 1.0.4: sold at a disputed open
                    disputed(p["symbol"], d, "holding")
                if spy_open and p["m_units"] > 0 and EXECUTION & bars.dispute(SPY, d):
                    disputed(SPY, d, "benchmark")
                m_sell(iss, p["m_units"], ef, spy_open, f)
                closed(p, d, px, ef, "scheduled" if p["exit_exec"] == d else "late")
                del pos[iss]
            if arm == "spy_bh":
                if bh is None and spy_open:
                    units = whole_shares(cash, spy_open, mult)
                    ef = fee(units, spy_open, mult)
                    cash -= units * spy_open + ef
                    bh = {"arm": arm, "symbol": SPY, "issuer": SPY, "sector": "Index", "formation": f, "entry_date": d,
                          "entry_price": spy_open, "shares": units, "units": units, "entry_fee": ef, "dividends": 0.0,
                          "val_px": spy_open}
                    meta[f]["new"] = 1
            else:
                plan = pending.pop(d, {"picks": [], "shadow": None})
                sec_f, iss_f = maps_at(f)                                          # the choosing formation's maps
                fills = fund(plan["picks"], d, cash, sec_f, iss_f)
                if plan["shadow"] is not None:                                     # C-3: the same book, C-2's list
                    meta[f]["differs"] = {x[1] for x in fills} != {x[1] for x in fund(plan["shadow"], d, cash, sec_f, iss_f, count=False)}
                fl["unfilled"] += sum(1 for sym, _ in plan["picks"] if bars.open(sym, d) is None)
                fl["dropped"] += len(plan["picks"]) - len(fills) - sum(1 for sym, _ in plan["picks"] if bars.open(sym, d) is None)
                k = order.index(f)
                exit_exec = forms[k + HOLD_FORMATIONS][1] if k + HOLD_FORMATIONS < len(forms) else None
                for sym, iss, px, n, ef in fills:
                    cash -= n * px + ef
                    units = 0.0
                    if spy_open:
                        units = (n * px) / spy_open
                        m_cash -= n * px + ef
                    else:
                        m_queue.append(("buy", iss, n * px, ef))
                    # 1.0.4 (R3 of the review of 25c90b1f): the venue its own formation's frozen list recorded
                    venue = ((mem.get(f) or {}).get("names") or {}).get(sym, {}).get("venue")
                    pos[iss] = {"arm": arm, "symbol": sym, "issuer": iss, "sector": sec_f.get(sym, "Unknown"), "formation": f,
                                "entry_date": d, "entry_price": px, "shares": n, "entry_fee": ef, "dividends": 0.0,
                                "exit_exec": exit_exec, "missing": 0, "state": "normal", "last_px": px, "mark": None,
                                "m_units": units, "val_px": px, "venue": venue}
                    if spy_open and EXECUTION & bars.dispute(SPY, d):                  # 1.0.4: matched at a disputed open
                        disputed(SPY, d, "benchmark")
                    meta[f]["new"] += 1
        # 1.0.4: what is still held at this close is valued at it; a held position whose open validity is in dispute
        # depended on it - a provisional or locked holding restores only at an executable open, on any session (R6 of
        # the review of 25c90b1f), and an exit due at this open did not execute
        for p in pos.values():
            if p["state"] == "identity":
                continue
            asp = bars.dispute(p["symbol"], d)
            due = d in exec_of and p["exit_exec"] is not None and p["exit_exec"] <= d
            restores = p["state"] == "provisional" or (p["state"] == "locked" and d in exec_of)
            if VALUATION & asp or ("open_valid" in asp and (restores or due)):
                disputed(p["symbol"], d, "holding")
        if VALUATION & bars.dispute(SPY, d) and (any(p["m_units"] > 0 for p in pos.values()) or queued() > 0):
            disputed(SPY, d, "benchmark")
        if terminal and d == end:
            # the history's terminal execution open: everything valued at this open (marks where there is none)
            for p in pos.values():
                p["val_px"] = bars.open(p["symbol"], d) if p["state"] == "normal" and bars.open(p["symbol"], d) else mark(p)
            sp = spy_open or spy_last or 0.0
            if bh is not None:
                bh["val_px"] = sp
            inv = sum(p["shares"] * p["val_px"] for p in pos.values()) + (bh["units"] * sp if bh else 0.0)
            mw = None if arm == "spy_bh" else m_cash + (sum(p["m_units"] for p in pos.values()) + queued()) * sp
            res["daily"].append({"date": d, "wealth": cash + inv, "cash": cash, "invested": inv,
                                 "locked": sum(p["shares"] * p["val_px"] for p in pos.values() if p["state"] != "normal"),
                                 "holdings": len(pos) + (1 if bh else 0), "matched_wealth": mw,
                                 "matched_cash": None if arm == "spy_bh" else m_cash, "at_open": True})
            break
        # 4) the close: the missing-session lifecycle, then valuation
        for p in pos.values():
            if p["state"] == "corporate_action":
                p["val_px"] = p["ca_px"]
                continue
            if p["state"] == "identity":                                           # the last mark of its own issuer
                continue
            c = bars.close(p["symbol"], d)
            if c is not None and p["state"] == "provisional" and bars.open(p["symbol"], d) is None:
                p["val_px"] = mark(p)                       # 1.0.3 (R6): no executable open, so the mark stays
                continue
            if c is not None:
                if p["state"] == "provisional":
                    fl["restored"] += 1
                p["state"], p["missing"], p["last_px"] = "normal", 0, c
            else:
                p["missing"] += 1
                if p["missing"] == MISSING_PROVISIONAL:
                    p["state"] = "provisional"
                    where = p["venue"] if p.get("venue") is not None else venues.get(p["symbol"], "")
                    cut = {"D0": 0.0, "D2": 1.0}.get(scenario, HAIRCUT.get(str(where).upper(), HAIRCUT_UNKNOWN))
                    p["mark"] = p["last_px"] * (1.0 - cut)
                    fl["provisional"] += 1
                elif p["state"] != "provisional":
                    p["state"] = "locked"
            p["val_px"] = mark(p)
        spy_last = spy_close or spy_last
        if bh is not None:
            bh["val_px"] = spy_last or bh["val_px"]
        inv = sum(p["shares"] * p["val_px"] for p in pos.values()) + (bh["units"] * bh["val_px"] if bh else 0.0)
        w, mw = cash + inv, None
        if arm != "spy_bh":
            exposure = (sum(p["m_units"] for p in pos.values()) + queued()) * (spy_last or 0.0)
            mw = m_cash + exposure
            fl["max_financing"] = max(fl["max_financing"], -m_cash)
            if mw > 0:
                fl["max_matched_exposure_ratio"] = max(fl["max_matched_exposure_ratio"], exposure / mw)
            fl["matched_min_wealth"] = min(fl.get("matched_min_wealth", mw), mw)
        res["daily"].append({"date": d, "wealth": w, "cash": cash, "invested": inv,
                             "locked": sum(p["shares"] * p["val_px"] for p in pos.values() if p["state"] != "normal"),
                             "holdings": len(pos) + (1 if bh else 0), "matched_wealth": mw,
                             "matched_cash": None if arm == "spy_bh" else m_cash, "at_open": False})
        # 5) a formation close: record the wealth and freeze the next execution's picks (the simulated pre-open cutoff)
        if d in meta:
            res["at_formation"][d] = (w, mw if mw is not None else w)
            res["queued_at"][d] = len(m_queue)                                 # matched trades still waiting (R3)
            ex = forms[order.index(d)][1]
            if ex is None or arm == "spy_bh":
                continue
            if d not in entry_forms:
                pending[ex] = {"picks": [], "shadow": None}
                continue
            cand = candidates(arm, d, sessions, mem, regime)
            if cand is None:
                meta[d]["inconclusive"] = True
                pending[ex] = {"picks": [], "shadow": None}
                continue
            held = set(pos)                                                      # held at the formation: never re-bought
            held_codes = {p["symbol"] for p in pos.values()}
            sec_d, iss_d = maps_at(d)
            if arm == "ew_universe":
                picks = [s for s in cand if iss_d.get(s, s) not in held and s not in held_codes]
                pending[ex] = {"picks": [(s, w * SLOT * NEW_PER_FORMATION / len(picks)) for s in picks], "shadow": None}
                continue
            staying = [p for p in pos.values() if p["exit_exec"] is None or p["exit_exec"] > ex]
            shadow = None
            if arm == "c3":
                c2 = candidates("c2", d, sessions, mem, regime)
                if c2 is not None:
                    shadow = [(s, w * SLOT) for s in choose(c2, held, staying, sec_d, iss_d, held_codes)]
            pending[ex] = {"picks": [(s, w * SLOT) for s in choose(cand, held, staying, sec_d, iss_d, held_codes)],
                           "shadow": shadow}
    for p in pos.values():
        res["trades"].append({k: v for k, v in p.items() if k not in _HIDDEN}
                             | {"exit_date": None, "exit_price": None, "exit_fee": None,
                                "status": "open" if p["state"] == "normal" else p["state"], "exit_rule": None,
                                "result": p["shares"] * p["val_px"] - p["shares"] * p["entry_price"] - p["entry_fee"] + p["dividends"]})
    if bh is not None:
        res["trades"].append({k: v for k, v in bh.items() if k not in _HIDDEN}
                             | {"exit_date": None, "exit_price": None, "exit_fee": None, "status": "open", "exit_rule": None,
                                "result": bh["units"] * bh["val_px"] - bh["units"] * bh["entry_price"] - bh["entry_fee"] + bh["dividends"]})
    fl["matched_unresolved_at_end"] = len(m_queue)
    if res["daily"]:                                                             # trade results reconcile to the wealth
        res["reconciliation_error"] = abs(sum(t["result"] for t in res["trades"]) - (res["daily"][-1]["wealth"] - CAPITAL))
    return res


def session_maps(mem: Dict[str, Dict[str, Any]], s: str, sectors: Mapping[str, str],
                 issuers: Mapping[str, str]) -> Tuple[Mapping[str, str], Mapping[str, str]]:
    """1.0.3 (plan item 4): the sector and issuer maps as the session s recorded them (its frozen names carry both),
    over the period's fallback; never a later session's. The history's names carry neither, so it is unchanged."""
    names = (mem.get(s) or {}).get("names") or {}
    return (ChainMap({c: v["sector"] for c, v in names.items() if v.get("sector")}, sectors),   # type: ignore[arg-type]
            ChainMap({c: v["issuer"] for c, v in names.items() if v.get("issuer")}, issuers))   # type: ignore[arg-type]


def choose(cand: Sequence[str], held: Set[str], staying: Sequence[Dict[str, Any]], sectors: Mapping[str, str],
           issuers: Mapping[str, str], held_codes: Set[str] = frozenset()) -> List[str]:
    """The funded picks of a list at a formation close: in its order, skipping issuers held at the formation, an
    issuer already chosen at this formation (1.0.3: two codes of one issuer never take two slots), a code already
    held under any identity (R3 of the review of 1570df7b: a reassigned code never opens a second position on one
    price series - the transition stays unresolved), a second new name in one sector and a sector at its cap of
    two; at most two new names and eight holdings."""
    chosen: List[str] = []
    new_secs: Set[str] = set()
    new_iss: Set[str] = set()
    for s in cand:
        if len(chosen) == NEW_PER_FORMATION or len(staying) + len(chosen) >= MAX_HOLDINGS:
            break
        sec, iss = sectors.get(s, "Unknown"), issuers.get(s, s)
        if iss in held or s in held_codes or iss in new_iss or sec in new_secs \
                or sum(1 for p in staying if p["sector"] == sec) >= SECTOR_CAP:
            continue
        chosen.append(s)
        new_secs.add(sec)
        new_iss.add(iss)
    return chosen


def weekly(sim: Dict[str, Any], forms: Sequence[Tuple[str, Optional[str]]]) -> List[Dict[str, Any]]:
    """Returns between consecutive formation closes. Each week carries the formation whose execution opened it,
    with that execution's entries and flags."""
    out, prev = [], None
    for f, _ in forms:
        if f not in sim["at_formation"]:
            continue
        w, mw = sim["at_formation"][f]
        if prev is not None:
            pf, pw, pmw = prev
            m = sim["meta"].get(pf, {})
            # 1.0.3 (R5 of the review of 1570df7b): a matched wealth that is missing or not positive has no return;
            # the week is a matched failure, never a division
            bad_m = mw is None or pmw is None or pmw <= 0 or mw <= 0
            out.append({"formation": f, "ret": w / pw - 1.0, "matched_ret": None if bad_m else mw / pmw - 1.0,
                        "opened_by": pf, "inconclusive": bool(m.get("inconclusive")),
                        "matched_inconclusive": bool(m.get("matched_inconclusive")) or bad_m,
                        "new": int(m.get("new") or 0)})
        prev = (f, w, mw)
    return out


# --------------------------------------------------------------------- statistics and the promotion reading
def newey_west_t(x: Sequence[float], lags: int = 4) -> Optional[float]:
    n = len(x)
    if n < lags + 2:
        return None
    m = sum(x) / n
    e = [v - m for v in x]
    var = sum(v * v for v in e) / n
    for L in range(1, lags + 1):
        var += 2.0 * (1.0 - L / (lags + 1.0)) * sum(e[i] * e[i - L] for i in range(L, n)) / n
    if var <= 0:
        return None
    return m / math.sqrt(var / n)


def stationary_bootstrap_lower(x: Sequence[float], block: float, draws: int = DRAWS, seed: int = 20261217,
                               q: float = 0.05) -> Optional[float]:
    """The q quantile of the stationary-bootstrap distribution of the mean (Politis-Romano)."""
    n = len(x)
    if n < 2:
        return None
    rng = random.Random(seed)
    p = 1.0 / block
    means = []
    for _ in range(draws):
        i, tot = rng.randrange(n), 0.0
        for _k in range(n):
            tot += x[i]
            i = rng.randrange(n) if rng.random() < p else (i + 1) % n
        means.append(tot / n)
    means.sort()
    return means[int(q * len(means))]


def max_drawdown(ws: Sequence[float]) -> float:
    """The largest fall from a peak, the starting capital being the first peak."""
    peak, mdd = CAPITAL, 0.0
    for w in ws:
        peak = max(peak, w)
        mdd = min(mdd, w / peak - 1.0)
    return mdd


def compounded(rs: Iterable[float]) -> float:
    g = 1.0
    for r in rs:
        g *= 1.0 + r
    return g - 1.0


def reading(c3: Dict[str, List[Dict[str, Any]]], c2: Dict[str, List[Dict[str, Any]]], c3_completed: int, differ: int,
            dd3: float, dd3m: float, bootstrap: bool = True, matched_min: float = CAPITAL,
            unresolved_at_end: Optional[int] = 0, stress_unresolved_at_end: Optional[int] = 0,
            stress_matched_min: float = CAPITAL, evidence: Optional[Dict[str, bool]] = None,
            stress_tests: bool = True, corporate_actions: int = 0) -> Dict[str, Any]:
    """The primary comparisons on exactly the first forward_weeks weeks: C-3 against C-2 and against its matched
    book. c3 and c2 hold the weekly rows by cost level ('base', 'stress'). Unrounded throughout. unresolved_at_end
    None (1.0.3): the matched queue at the terminal cutoff is not on record, so nothing matched can qualify. The
    doubled-cost matched path is verified on its own (R5 of the review of 1570df7b): its queue at the cutoff, its
    unresolved weeks and its minimum matched wealth. evidence (R4 of the review of 98d98010): whether each cost
    level of C-3 holds every formation mark of the window and a complete, finite, positive matched wealth, and
    whether C-2 holds every mark at both levels; an incomplete path withholds what leans on it. 1.0.4 (the config's
    1.0.2 amendment): stress_tests False for a sensitivity scenario (the doubled-cost tests apply to D1 only);
    corporate_actions counts unresolved material corporate-action discrepancies through the cutoff - any withholds."""
    ev = {"base": True, "stress": True, "c2": True, **(evidence or {})}
    need = PROMOTION["forward_weeks"]
    b3, s3 = c3["base"][:need], c3["stress"][:need]
    b2 = {w["formation"]: w for w in c2["base"]}
    s2 = {w["formation"]: w for w in c2["stress"]}
    d_c2 = [w["ret"] - b2[w["formation"]]["ret"] for w in b3 if w["formation"] in b2]
    d_m = [w["ret"] - w["matched_ret"] for w in b3 if w["matched_ret"] is not None]   # incomplete -> withheld below
    out: Dict[str, Any] = {
        "weeks": len(b3), "c3_completed_issuers": c3_completed, "genuine_differences": differ,
        "matched_unresolved_weeks": sum(1 for w in b3 if w.get("matched_inconclusive")),
        "matched_queued_at_end": unresolved_at_end, "matched_min_wealth": matched_min,
        "mean_vs_c2": (sum(d_c2) / len(d_c2)) if d_c2 else None, "mean_vs_matched": (sum(d_m) / len(d_m)) if d_m else None,
        "nw_t_vs_c2": newey_west_t(d_c2), "nw_t_vs_matched": newey_west_t(d_m),
        "stress_advantage_vs_c2": compounded(w["ret"] for w in s3) - compounded(s2[w["formation"]]["ret"] for w in s3 if w["formation"] in s2),
        "stress_advantage_vs_matched": None,
        "max_drawdown": dd3, "matched_max_drawdown": dd3m}
    matched_ok = out["matched_unresolved_weeks"] == 0 and unresolved_at_end == 0 and ev["base"]   # None: unknown
    stress_ok = (not any(w.get("matched_inconclusive") or w.get("matched_ret") is None for w in s3)
                 and stress_unresolved_at_end == 0 and stress_matched_min > 0 and ev["stress"])
    if stress_ok:
        out["stress_advantage_vs_matched"] = compounded(w["ret"] for w in s3) - compounded(w["matched_ret"] for w in s3)
    if not matched_ok:                                                             # nothing that leans on an unresolved SPY leg
        for k in ("mean_vs_matched", "nw_t_vs_matched", "stress_advantage_vs_matched", "matched_max_drawdown"):
            out[k] = None
    if len(b3) < need:
        stage = "interim review (diagnostic)" if len(b3) >= PROMOTION["interim_review_weeks"] else "collecting"
        out["reading"] = f"{stage}: {len(b3)} of {need} forward weeks; no promotion before then (owner decides)"
        return out
    if bootstrap:
        for b in BLOCKS:
            out[f"boot_lower_vs_c2_b{b}"] = stationary_bootstrap_lower(d_c2, b)
            out[f"boot_lower_vs_matched_b{b}"] = stationary_bootstrap_lower(d_m, b) if matched_ok else None
    t = PROMOTION["newey_west_t"]
    checks = {
        "t_vs_c2": out["nw_t_vs_c2"] is not None and out["nw_t_vs_c2"] >= t,
        "t_vs_matched": out["nw_t_vs_matched"] is not None and out["nw_t_vs_matched"] >= t,
        "bootstrap": all((out.get(f"boot_lower_vs_{k}_b{b}") or 0.0) > 0 for k in ("c2", "matched") for b in BLOCKS),
        "stress_vs_c2": out["stress_advantage_vs_c2"] > 0,
        "stress_vs_matched": matched_ok and stress_ok and out["stress_advantage_vs_matched"] > 0,
        "drawdown": matched_ok and dd3 >= dd3m - PROMOTION["max_drawdown_worse_than_matched_pp"] / 100.0,
        "investments": c3_completed >= PROMOTION["min_c3_investments"],
        "matched_resolved": matched_ok and matched_min > 0,
        "differences": differ >= PROMOTION["min_weeks_c2_c3_differ"],
        "evidence_complete": ev["base"] and ev["stress"] and ev["c2"],
        "corporate_actions_resolved": corporate_actions == 0}
    if not stress_tests:                                       # 1.0.4: a sensitivity keeps the primary thresholds only
        for k in ("stress_vs_c2", "stress_vs_matched"):
            checks.pop(k)
        out["stress_advantage_vs_c2"] = out["stress_advantage_vs_matched"] = None
    out["checks"] = checks
    out["reading"] = "all thresholds met: for the owner's review" if all(checks.values()) else "not met"
    return out


def with_vetoes(primary: Dict[str, Any], vetoes: Dict[str, Any], required: bool = False) -> Dict[str, Any]:
    """1.0.4: the final reading needs the primary checks AND every registered scenario veto; a veto without checks
    (an incomplete replay) or with any failed check withholds, and so does a missing one when the vetoes are required
    (the forward record: R1 of the review of 573aa119). Only checks are carried, never a scenario's return."""
    if not vetoes and not required:
        return primary
    primary["scenario_vetoes"] = {k: {"c3": v["c3"], "c2": v["c2"], "reading": v["reading"], "checks": v.get("checks")}
                                  for k, v in vetoes.items()}
    if "checks" in primary:
        primary["checks"]["scenario_vetoes"] = set(vetoes) == set(SCENARIO_VETOES) and all(
            bool(v.get("checks")) and all(v["checks"].values()) for v in vetoes.values())
        primary["reading"] = "all thresholds met: for the owner's review" if all(primary["checks"].values()) else "not met"
    return primary


# --------------------------------------------------------------------- SQL
def _sym_ok(col: str) -> str:
    return f"ENDS_WITH({col}, '.US') AND NOT REGEXP_CONTAINS({col}, r'[=^]')"


def sql_records(p: str, d: str, since: str) -> str:
    """Each US one-month buy record at its first appearance in the archive (its fields as first captured), with the
    analyst targets C-2 joins to it: the first signal within 60 seconds after it and the latest in the 3 days before,
    each signal read from raw signal_history at its earliest version (before a missing target is filtered). 1.0.3
    (plan item 3; R2 of the review of 1570df7b): every candidate of each side comes back, in the side's order, with
    the instant the archive first held it (JSON: t, k, u), so the choice can respect availability BEFORE it ranks:
    record_upside() picks the nearest candidate the archive held before the open (pre-open vintage), or the nearest
    one as before (the history). No cap truncates the lists (R2 of the review of 98d98010): a cap would act before
    the availability filter."""
    return f"""WITH snaps AS (SELECT snapshot_date, captured_at, row_num, cells FROM `{p}.{d}.performance_log`
                WHERE snapshot_date >= DATE_SUB(DATE '{since}', INTERVAL 7 DAY)),
hdr AS (SELECT snapshot_date, row_num AS hrow, cells AS h FROM snaps WHERE 'Record ID' IN UNNEST(cells) AND 'Symbol' IN UNNEST(cells)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY snapshot_date ORDER BY row_num) = 1),
x AS (SELECT s.captured_at, s.row_num, `{p}.{d}.f_cell`(hdr.h, s.cells, 'Record ID') AS record_id,
             UPPER(TRIM(`{p}.{d}.f_cell`(hdr.h, s.cells, 'Symbol'))) AS symbol, `{p}.{d}.f_cell`(hdr.h, s.cells, 'Horizon') AS horizon,
             `{p}.{d}.f_ts`(`{p}.{d}.f_cell`(hdr.h, s.cells, 'Date Recorded (Riyadh)')) AS recorded_at,
             UPPER(IFNULL(`{p}.{d}.f_cell`(hdr.h, s.cells, 'Entry Recommendation'), '')) AS rec,
             UPPER(IFNULL(`{p}.{d}.f_cell`(hdr.h, s.cells, 'Confidence'), '')) AS conf,
             `{p}.{d}.f_num`(`{p}.{d}.f_cell`(hdr.h, s.cells, 'Entry Forecast Reliability')) AS rel
      FROM snaps AS s JOIN hdr USING (snapshot_date) WHERE s.row_num > hdr.hrow),
first AS (SELECT * FROM x WHERE record_id IS NOT NULL QUALIFY ROW_NUMBER() OVER (PARTITION BY record_id ORDER BY captured_at, row_num) = 1),
rec AS (SELECT * FROM first WHERE horizon = '1M' AND recorded_at >= TIMESTAMP('{since}') AND ENDS_WITH(symbol, '.US')
        AND NOT REGEXP_CONTAINS(symbol, r'[=^]') AND rec IN ('BUY', 'STRONG BUY', 'ACCUMULATE')),
sig_raw AS (SELECT snapshot_date, captured_at, row_num, cells FROM `{p}.{d}.signal_history`
            WHERE snapshot_date >= DATE_SUB(DATE '{since}', INTERVAL 7 DAY)),
sig_hdr AS (SELECT snapshot_date, cells AS h FROM sig_raw WHERE row_num = 1),
sig_x AS (SELECT r.captured_at, r.row_num, `{p}.{d}.f_cell`(h, r.cells, 'Snapshot ID') AS sid, `{p}.{d}.f_cell`(h, r.cells, 'Key') AS skey,
                 `{p}.{d}.f_ts`(`{p}.{d}.f_cell`(h, r.cells, 'Recorded At (Riyadh)')) AS recorded_at,
                 UPPER(TRIM(`{p}.{d}.f_cell`(h, r.cells, 'Symbol'))) AS symbol,
                 `{p}.{d}.f_num`(`{p}.{d}.f_cell`(h, r.cells, 'Price')) AS price, `{p}.{d}.f_num`(`{p}.{d}.f_cell`(h, r.cells, 'Target Price')) AS target
          FROM sig_raw AS r JOIN sig_hdr USING (snapshot_date) WHERE r.row_num > 1),
sig AS (SELECT symbol, recorded_at, captured_at, target_upside_pp FROM (
          SELECT symbol, recorded_at, captured_at, ROUND((SAFE_DIVIDE(target, price) - 1) * 100, 4) AS target_upside_pp FROM sig_x
          WHERE symbol IS NOT NULL AND recorded_at >= TIMESTAMP_SUB(TIMESTAMP('{since}'), INTERVAL 4 DAY)
          QUALIFY ROW_NUMBER() OVER (PARTITION BY IFNULL(sid, CONCAT(symbol, '|', IFNULL(skey, ''), '|', IFNULL(CAST(recorded_at AS STRING), '')))
                                     ORDER BY captured_at, row_num) = 1)
        WHERE target_upside_pp IS NOT NULL),
after AS (SELECT r.record_id, TO_JSON_STRING(ARRAY_AGG(STRUCT(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', s.recorded_at, 'UTC') AS t,
                 FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', s.captured_at, 'UTC') AS k, s.target_upside_pp AS u)
                 ORDER BY s.recorded_at, s.captured_at)) AS c FROM rec AS r JOIN sig AS s
          ON s.symbol = r.symbol AND s.recorded_at >= r.recorded_at AND s.recorded_at <= TIMESTAMP_ADD(r.recorded_at, INTERVAL 60 SECOND)
          GROUP BY r.record_id),
before AS (SELECT r.record_id, TO_JSON_STRING(ARRAY_AGG(STRUCT(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', s.recorded_at, 'UTC') AS t,
                  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', s.captured_at, 'UTC') AS k, s.target_upside_pp AS u)
                  ORDER BY s.recorded_at DESC, s.captured_at)) AS c FROM rec AS r JOIN sig AS s
           ON s.symbol = r.symbol AND s.recorded_at < r.recorded_at AND s.recorded_at >= TIMESTAMP_SUB(r.recorded_at, INTERVAL 3 DAY)
           GROUP BY r.record_id)
SELECT r.record_id, r.symbol, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.recorded_at, 'UTC') AS recorded_at,
       FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.captured_at, 'UTC') AS known_at, r.conf, r.rel,
       a.c AS after_candidates, b.c AS before_candidates
FROM rec AS r LEFT JOIN after AS a USING (record_id) LEFT JOIN before AS b USING (record_id)"""


def sql_snapshots(p: str, d: str, since: str) -> str:
    return (f"SELECT DISTINCT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', captured_at, 'UTC') AS captured_at "
            f"FROM `{p}.{d}.performance_log` WHERE snapshot_date >= DATE_SUB(DATE '{since}', INTERVAL 7 DAY)")


def sql_bars(p: str, d: str, since: str, symbols: Sequence[str]) -> str:
    quoted = ", ".join("'" + s.replace("'", "") + "'" for s in sorted(set(symbols) | {SPY}))
    return f"""SELECT symbol, CAST(date AS STRING) AS date, open, close, adj_close, volume
FROM `{p}.{d}.symbol_bars_daily`
WHERE date >= '{since}' AND symbol IN ({quoted})
QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, date ORDER BY captured_at DESC) = 1
ORDER BY symbol, date"""


def sql_sectors(p: str, d: str) -> str:
    return f"SELECT UPPER(symbol) AS symbol, ANY_VALUE(sector) AS sector FROM `{p}.{d}.v_symbol_sector` GROUP BY 1"


def sql_regime(p: str, d: str, since: str) -> str:
    return f"SELECT CAST(date AS STRING) AS date, regime FROM `{p}.{d}.v_market_regime` WHERE date >= '{since}'"


def sql_venues(p: str, d: str) -> str:
    return (f"SELECT UPPER(symbol) AS symbol, ANY_VALUE(exchange) AS exchange FROM `{p}.{d}.research_symbols` "
            f"WHERE list_id = (SELECT list_id FROM `{p}.{d}.research_symbols` ORDER BY captured_at DESC LIMIT 1) GROUP BY 1")


def sql_issuers(p: str, d: str) -> str:
    return (f"SELECT UPPER(symbol) AS symbol, security_id, status, CAST(valid_from AS STRING) AS valid_from, "
            f"CAST(valid_to AS STRING) AS valid_to FROM `{p}.{d}.research_security_episodes` "
            f"WHERE identity_run = (SELECT identity_run FROM `{p}.{d}.research_security_episodes` ORDER BY decided_at DESC LIMIT 1)")


FROZEN_COLS = {
    T_SESSIONS: ("CAST(session_date AS STRING) AS session_date, captures, names, members_sha256, regime, late_records, recorded_run, "
                 "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_on, 'UTC') AS recorded_on"),
    T_MEMBERS: ("CAST(session_date AS STRING) AS session_date, symbol, issuer, issuer_basis, eligible, c2_keep, c2_rank, "
                "target_upside_pp, sector, record_id, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_at, 'UTC') AS recorded_at, "
                "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', known_at, 'UTC') AS known_at, venue, recorded_run"),
    T_BARS: "symbol, CAST(date AS STRING) AS date, open, close, volume, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_on, 'UTC') AS recorded_on",
    T_OWNERS: "symbol, CAST(date AS STRING) AS date, issuer, issuer_basis, recorded_run, "
              "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_on, 'UTC') AS recorded_on",
    T_OWNER_RUNS: "recorded_run, owners, owners_sha256, CAST(coverage_from AS STRING) AS coverage_from, "
                  "CAST(coverage_to AS STRING) AS coverage_to, codes, "
                  "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_on, 'UTC') AS recorded_on",
    T_EVENTS: "symbol, CAST(date AS STRING) AS date, kind, gross, factor, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_on, 'UTC') AS recorded_on",
    T_DISPUTES: "symbol, CAST(date AS STRING) AS date, kind, field, detail, value, recorded_run, "
                "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_on, 'UTC') AS recorded_on",
    T_DECISIONS: "CAST(cutoff AS STRING) AS cutoff, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', evidence_cutoff, 'UTC') AS evidence_cutoff, "
                 "lists, lists_sha256, bars, bars_sha256, events, events_sha256, discrepancies, discrepancies_sha256, "
                 "owners, owners_sha256, recorded_run, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', recorded_on, 'UTC') AS recorded_on, record_sha256"}


def sql_frozen(p: str, d: str, table: str) -> str:
    return f"SELECT {FROZEN_COLS[table]} FROM `{p}.{d}.{table}`"


# --------------------------------------------------------------------- frozen inputs: verified reading
def member_line(m: Dict[str, Any]) -> str:
    up = "" if m.get("target_upside_pp") in (None, "") else f"{float(m['target_upside_pp']):.6f}"
    rank = "" if m.get("c2_rank") in (None, "") else str(int(m["c2_rank"]))
    clocks = [_iso(_ts(m[k])) if m.get(k) not in (None, "") else "" for k in ("recorded_at", "known_at")]
    return "|".join([str(m["session_date"])[:10], str(m["symbol"]).upper(), str(m["issuer"]), str(m["issuer_basis"]),
                     str(_bool(m["eligible"])), str(_bool(m["c2_keep"])), rank, up, str(m["sector"]), str(m["record_id"]),
                     *clocks,                        # 1.0.3 (R2 of the review of ed5ef6d9): both clocks, UTC microseconds
                     str(m.get("venue") or "")])     # 1.0.4 (R1 of the review of 86899234): the venue frozen with it


def members_digest(rows: Iterable[Dict[str, Any]]) -> str:
    return sha_text("\n".join(sorted(member_line(r) for r in rows)))


def owners_digest(rows: Iterable[Dict[str, Any]]) -> str:
    return sha_text("\n".join(sorted("|".join([str(r["symbol"]).upper(), str(r["date"])[:10], str(r.get("issuer")),
                                               str(r.get("issuer_basis"))]) for r in rows)))


def owner_receipt(rows: Sequence[Dict[str, Any]], run: str, stamp: str) -> Dict[str, Any]:
    days = sorted(str(r["date"])[:10] for r in rows)
    return {"recorded_run": run, "owners": len(rows), "owners_sha256": owners_digest(rows), "coverage_from": days[0],
            "coverage_to": days[-1], "codes": len({str(r["symbol"]).upper() for r in rows}), "recorded_on": stamp}


def _clock(v: Any) -> Optional[str]:
    """A frozen clock as UTC microseconds, or None when it is missing or unreadable."""
    try:
        return _iso(_ts(v)) if v not in (None, "") else None
    except (TypeError, ValueError, OverflowError):
        return None


def verify_owners(rows: Sequence[Dict[str, Any]], receipts: Sequence[Dict[str, Any]], sessions: Sequence[str],
                  frozen: Dict[str, Dict[str, Any]]) -> Dict[Tuple[str, str], Dict[str, Any]]:
    """1.0.3 (R2 of the review of 4616d91d): the frozen owners, verified - every batch matches its run's receipt
    (count, digest, coverage), no batch lacks one, no (code, session) is frozen twice, the owners form the complete
    rectangle of their codes over every forward session up to the last one covered (a missing, altered or
    interrupted publication stops), and every frozen member's issuer agrees with that session's owner."""
    by_run: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        if r.get("issuer") in (None, "") or r.get("issuer_basis") in (None, ""):
            raise Stop("the frozen ownership evidence is incomplete (an owner without an issuer)")
        by_run.setdefault(str(r.get("recorded_run")), []).append(r)
    seen_runs: Set[str] = set()
    for rc in receipts:
        run = str(rc["recorded_run"])
        if run in seen_runs:
            raise Stop("an ownership receipt was written twice")
        seen_runs.add(run)
        got = by_run.get(run, [])
        if len(got) != int(rc["owners"]) or owners_digest(got) != str(rc["owners_sha256"]) \
                or len({str(r["symbol"]).upper() for r in got}) != int(rc["codes"]) or (got and (
                min(str(r["date"])[:10] for r in got) != str(rc["coverage_from"])[:10]
                or max(str(r["date"])[:10] for r in got) != str(rc["coverage_to"])[:10])):
            raise Stop("a frozen ownership batch does not match its receipt (interrupted or altered publication)")
        stamp = _clock(rc.get("recorded_on"))                # 1.0.4: every owner row carries its receipt's clock
        if stamp is None or any(_clock(r.get("recorded_on")) != stamp for r in got):
            raise Stop("a frozen ownership batch does not match its receipt's clock (interrupted or altered publication)")
    if set(by_run) - seen_runs:
        raise Stop("frozen ownership rows without a receipt (interrupted publication)")
    out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for r in rows:
        key = (str(r["symbol"]).upper(), str(r["date"])[:10])
        if key in out:
            raise Stop("a code's owner was frozen twice for one session")
        out[key] = r
    if out:
        last = max(d for _c, d in out)
        if not sessions or sessions[-1] < last:              # R2.1 (6740c651): a calendar may never retreat
            raise Stop("the exchange calendar read ends before the frozen ownership coverage")
        days = [d for d in sessions if FREEZE_FROM <= d <= last]
        codes = {c for c, _d in out}
        if any((c, d) not in out for c in codes for d in days):
            raise Stop("the frozen ownership evidence is missing for a frozen interval")
    for s_, m in frozen.items():
        for sym, v in m["names"].items():
            o = out.get((sym, s_))
            if o is None or (str(o["issuer"]), str(o["issuer_basis"])) != (str(v.get("issuer")), str(v.get("issuer_basis"))):
                raise Stop("a frozen member's issuer conflicts with, or lacks, that session's frozen owner")
    return out


def read_frozen(sess_rows: Sequence[Dict[str, Any]], mem_rows: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """The frozen lists, verified: one session row a date, whose own run's member rows match its count and digest."""
    out: Dict[str, Dict[str, Any]] = {}
    by_run: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for r in mem_rows:
        by_run.setdefault((str(r["session_date"])[:10], str(r["recorded_run"])), []).append(r)
    for r in sess_rows:
        s = str(r["session_date"])[:10]
        if s in out:
            raise Stop("a session was frozen twice")
        ms = by_run.get((s, str(r["recorded_run"])), [])
        if len(ms) != int(r["names"]) or members_digest(ms) != str(r["members_sha256"]):
            raise Stop("a frozen session does not match its member rows (interrupted or altered publication)")
        names = {}
        for m in ms:
            names[str(m["symbol"]).upper()] = {"eligible": _bool(m["eligible"]), "c2_keep": _bool(m["c2_keep"]),
                                              "c2_rank": int(m["c2_rank"]) if m.get("c2_rank") not in (None, "") else None,
                                              "upside": _num(m.get("target_upside_pp")), "sector": str(m["sector"]),
                                              "issuer": str(m["issuer"]), "issuer_basis": str(m["issuer_basis"]),
                                              "record_id": str(m["record_id"]), "recorded_at": _ts(m["recorded_at"]),
                                              "known_at": _ts(m["known_at"]) if m.get("known_at") not in (None, "") else None,
                                              "venue": str(m.get("venue") or "")}
        out[s] = {"captures": int(r["captures"]), "names": names, "regime": r.get("regime") or None,
                  "late": int(r.get("late_records") or 0), "recorded_on": r.get("recorded_on")}
    return out


def first_seen(rows: Iterable[Dict[str, Any]]) -> Dict[Tuple[str, str], Dict[str, Any]]:
    """The first recorded row of each (code, date): frozen tables are append-only and a later row never replaces it."""
    out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for r in sorted(rows, key=lambda r: str(r.get("recorded_on") or "")):
        out.setdefault((str(r["symbol"]).upper(), str(r["date"])[:10]), r)
    return out


def issuer_of(sym: str, day: str, episodes: Sequence[Dict[str, Any]]) -> Tuple[str, str]:
    for e in episodes:
        if str(e["symbol"]).upper() != sym or str(e.get("status")) == "quarantined":
            continue
        if (not e.get("valid_from") or str(e["valid_from"]) <= day) and (not e.get("valid_to") or day <= str(e["valid_to"])):
            return str(e["security_id"]), "security_id"
    return sym, "code-level"


# --------------------------------------------------------------------- one run, pure
def compute(records: Sequence[Dict[str, Any]], snapshots: Sequence[str], live_bars: Sequence[Dict[str, Any]],
            sectors: Dict[str, str], regime_live: Dict[str, str], venues: Dict[str, str], episodes: Sequence[Dict[str, Any]],
            frozen: Dict[str, Dict[str, Any]], frozen_bars: Sequence[Dict[str, Any]], frozen_events: Sequence[Dict[str, Any]],
            cal: Calendar, vintage: str, now: _dt.datetime, forward_enabled: bool = False,
            frozen_owners: Sequence[Dict[str, Any]] = (), owner_receipts: Sequence[Dict[str, Any]] = (),
            frozen_disputes: Sequence[Dict[str, Any]] = (), frozen_decisions: Sequence[Dict[str, Any]] = ()) -> Dict[str, Any]:
    """Everything one run decides, from its inputs. Pure: no I/O. With the forward record switched off (the config;
    it needs the pre-open research capture and the event archive) nothing is frozen and only the history is kept."""
    spy_dates = [str(r["date"])[:10] for r in live_bars if str(r["symbol"]).upper() == SPY and (_num(r.get("close")) or 0) > 0]
    sessions = check_spy_calendar(spy_dates, cal, SINCE)
    win = windows(sessions, cal)
    snaps_ts = [_ts(x) for x in snapshots]
    live, unused = assign(records, sessions, cal, snaps_ts, vintage)
    if vintage != HISTORY_VINTAGE:                       # 1.0.3 (R4): the history is never re-read under the forward rule
        hist, _ = assign(records, sessions, cal, snaps_ts, HISTORY_VINTAGE)
        live = {s: v for s, v in live.items() if s >= FREEZE_FROM} | {s: v for s, v in hist.items() if s < FREEZE_FROM}
    # 1.0.3 (R1/R2 of the review of 4616d91d): the frozen owners are verified first, and a session frozen now takes
    # each code's issuer from that session's frozen owner where one exists - ownership before membership and ranking
    fz_own = verify_owners(frozen_owners, owner_receipts, sessions, {s: m for s, m in frozen.items() if s >= FREEZE_FROM})
    # the lists: live before FREEZE_FROM (the history); frozen rows from it, frozen now once a window has closed
    new_frozen: Dict[str, Dict[str, Any]] = {}
    for s in sessions:
        if forward_enabled and s >= FREEZE_FROM and s in win and win[s][1] <= now and s not in frozen and s in live:
            names = {}
            for sym, v in live[s]["names"].items():
                o = fz_own.get((sym, s))
                iss, basis = (str(o["issuer"]), str(o["issuer_basis"])) if o else issuer_of(sym, s, episodes)
                names[sym] = dict(v, sector=sectors.get(sym) or "Unknown", issuer=iss, issuer_basis=basis,
                                  venue=str(venues.get(sym) or ""))            # 1.0.4: the venue frozen with the list
            latest_per_issuer(names)                           # 1.0.3 (R1): each issuer as its latest capture says
            rank_c2(names)                                     # 1.0.3: C-2 again, now one place per verified issuer
            new_frozen[s] = {"captures": live[s]["captures"], "names": names, "regime": regime_live.get(s), "late": live[s]["late"]}
    mem: Dict[str, Dict[str, Any]] = {s: live[s] for s in sessions if s < FREEZE_FROM and s in live}
    mem.update({s: v for s, v in list(frozen.items()) + list(new_frozen.items()) if s in set(sessions)})
    mem_all = mem                                              # every list on record: evidence keeps accruing for audit
    # 1.0.4 (R1 of the review of 86899234): the fixed window is decided from the evidence on record when it was first
    # seen complete - lists, prices and their absences - and a later backfill never rewrites it
    lock = decision_lock(formations(sessions, FORWARD_FROM), cal) if forward_enabled else None
    done_ = [f for f, e in formations(sessions, FORWARD_FROM) if e is not None] if forward_enabled else []
    cutoff_ = done_[PROMOTION["forward_weeks"]] if len(done_) > PROMOTION["forward_weeks"] else None
    record = check_decision_record(frozen_decisions, cutoff_, lock, now)   # R2 of the review of 25c90b1f
    new_decision = None
    decision_at: Optional[_dt.datetime] = None
    if record is not None:
        decision_at = _ts(record["recorded_on"])
    elif cutoff_:
        decision_at, new_decision = now, {"cutoff": cutoff_, "evidence_cutoff": _iso(lock) if lock else None}
    late = {"sessions": 0, "bars": 0, "events": 0, "discrepancies": 0, "owners": 0}

    def decided(row: Optional[Dict[str, Any]], clock: Any, day: str) -> bool:
        """On record in time to decide the window (R1 of the review of 25c90b1f): evidence about a session before the
        terminal one by the terminal formation close; the terminal session and after (its delayed closing price
        included) by the decision record's clock. A row of this run counts only in the run that makes the record."""
        if decision_at is None:
            return True
        when = now if row is None else _clock(clock)
        if when is None:
            raise Stop("frozen decision evidence without a readable clock")
        bound = lock if lock is not None and str(day)[:10] < str(cutoff_) else decision_at
        return (when if isinstance(when, _dt.datetime) else _ts(when)) <= bound
    if decision_at is not None:
        kept_ = {}
        for s, m in mem.items():
            if s < FREEZE_FROM or decided(None if s in new_frozen else m, m.get("recorded_on"), s):
                kept_[s] = m
            else:
                late["sessions"] += 1
        mem = kept_
    sec_hist, sec_fwd, iss_fwd = dict(sectors), dict(sectors), {}
    reg_hist = dict(regime_live)
    reg_fwd = {s: r for s, r in regime_live.items() if s < FREEZE_FROM}
    for s, m in mem.items():
        if s >= FREEZE_FROM:
            if m.get("regime"):
                reg_fwd[s] = m["regime"]
            for sym, v in m["names"].items():
                sec_fwd[sym] = v.get("sector") or "Unknown"
                iss_fwd[sym] = v.get("issuer") or sym
    # bars: live for the history; frozen at first sight for the forward period
    # R4 (review of 11520c98): the forward record reads prices on exchange sessions only - a row dated off the calendar
    # (such as a holiday copy) is never frozen, never compared with a frozen price and never read back from the
    # archive. A zero-volume bar on a real session is still frozen for audit; it never executes or values a holding
    on_calendar = set(sessions)
    fwd_live = [r for r in live_bars if str(r["date"])[:10] in on_calendar]
    fz_bars = first_seen(r for r in frozen_bars if str(r["date"])[:10] in on_calendar)
    universe = {sym for s, m in mem_all.items() if s >= FREEZE_FROM for sym in m["names"]} | {SPY}
    new_bars = [r for r in fwd_live if forward_enabled and str(r["symbol"]).upper() in universe
                and FREEZE_FROM <= str(r["date"])[:10] <= sessions[-1] and (str(r["symbol"]).upper(), str(r["date"])[:10]) not in fz_bars]
    # 1.0.3 (R1 of the reviews of ed5ef6d9 and e28b567d): every code's owner on every forward session is frozen at
    # first sight, independently of prices; a replay reads that evidence and never re-derives it from a later mapping
    # R2.1 (6740c651): the owners cover the union of the actual member codes (the benchmark too, when it is a call)
    # and every code already owned, so a retry or a code no longer listed can never open a gap
    owner_codes = {sym for s, m in mem_all.items() if s >= FREEZE_FROM for sym in m["names"]} | {c for c, _d in fz_own}
    new_owners = [{"symbol": sym, "date": d, **dict(zip(("issuer", "issuer_basis"), issuer_of(sym, d, episodes)))}
                  for d in sessions if forward_enabled and d >= FREEZE_FROM
                  for sym in sorted(owner_codes) if (sym, d) not in fz_own]
    identity = {(str(r["symbol"]).upper(), str(r["date"])[:10]): str(r["issuer"]) for r in list(fz_own.values()) + new_owners}
    # 1.0.4 (R1 of the review of a1859e8b): a decided window reads ownership as it was on record by the terminal
    # formation close. An owner first frozen later - an episode view read after the lock, for any session up to and
    # including the terminal ones - never decides it: each code keeps its last owner on record, and a later change
    # goes to the audit record. The owners on record are bound to the decision record.
    owners_on_record: List[Dict[str, Any]] = []
    if decision_at is not None and lock is not None:
        timely: Dict[Tuple[str, str], str] = {}
        for key_, r in fz_own.items():                 # verify_owners: each row carries its receipt's readable clock
            if _ts(str(_clock(r.get("recorded_on")))) <= lock:
                timely[key_] = str(r["issuer"])
                owners_on_record.append(r)
        # R1 (4006fb6b): every member of a list that decides the window about a session before the terminal one was
        # published with its owner, so that owner must be on record by the close too - otherwise the archive is
        # inconsistent and nothing is decided
        if any((sym, s) not in timely for s, m in mem.items() if FREEZE_FROM <= s < str(cutoff_) for sym in m["names"]):
            raise Stop("a list on record by the terminal formation close lacks its owner on record by then")
        by_code: Dict[str, List[str]] = {}
        for c_, d_ in identity:
            by_code.setdefault(c_, []).append(d_)
        # a code first owned after the lock keeps its own frozen rows: it is first listed at the terminal formation,
        # whose purchases execute after the window, and never reads the current episodes
        view = dict(identity)
        for c_, days_ in by_code.items():
            last_: Optional[str] = None
            for d_ in sorted(days_):
                last_ = timely.get((c_, d_), last_)
                if last_ is not None:
                    view[(c_, d_)] = last_
                    if identity[(c_, d_)] != last_ and cutoff_ is not None and d_ <= cutoff_:
                        late["owners"] += 1
        identity = view
    fwd_rows = [r for r in live_bars if str(r["date"])[:10] < FREEZE_FROM]
    used_bars: List[Dict[str, Any]] = []
    for r, row in [(r, r) for r in fz_bars.values()] + [(r, None) for r in new_bars]:
        if decided(row, None if row is None else row.get("recorded_on"), str(r["date"])[:10]):
            fwd_rows.append(r)
            used_bars.append(r)
        else:
            late["bars"] += 1

    live_events = detect_events(live_bars, SINCE)
    # R4 (4006fb6b, 55420bee): the forward record reads events from exchange-session pairs only - for freezing and for
    # the dispute checks alike - so a missing adjusted close, a missing row or a holiday row never moves one
    session_events = detect_events(live_bars, SINCE, sessions)
    fz_ev = first_seen(frozen_events)
    new_events: List[Dict[str, Any]] = []
    for sym, ds in session_events.items():
        for d, (kind, v) in ds.items():
            if forward_enabled and sym in universe and d >= FREEZE_FROM and (sym, d) not in fz_ev:
                new_events.append({"symbol": sym, "date": d, "kind": kind, "gross": v if kind == "dividend" else None,
                                   "factor": v if kind == "corporate_action" else None})
    for sym, d in (readjusted(fz_bars.values(), fwd_live) if forward_enabled else {}).items():
        if (sym, d) not in fz_ev and not any(e["symbol"] == sym and e["date"] == d for e in new_events):
            new_events.append({"symbol": sym, "date": d, "kind": "corporate_action", "gross": None, "factor": None})
    # 1.0.4 (R2 of the review of 573aa119): disagreements with frozen evidence, kept apart from the economic events
    fz_disp: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for r in sorted(frozen_disputes, key=lambda r: str(r.get("recorded_on") or "")):
        fz_disp.setdefault(dispute_key(r), r)
    new_disputes = [x for x in (find_disputes(fz_bars, fz_ev, fwd_live, session_events, sessions) if forward_enabled else [])
                    if x["symbol"] in universe and x["date"] >= FREEZE_FROM and dispute_key(x) not in fz_disp]
    # 1.0.4 (R3 of 573aa119, R2 of 86899234): corporate-action evidence decides the window only when on record by the
    # terminal formation close; a later discovery is counted in the audit record and never changes the verdict

    def on_record(row: Optional[Dict[str, Any]]) -> bool:
        if lock is None:
            return True
        when = now if row is None else _clock(row.get("recorded_on"))
        if when is None:
            raise Stop("frozen corporate-action evidence without a readable clock")
        return (when if isinstance(when, _dt.datetime) else _ts(when)) <= lock
    fwd_ev: Dict[str, Dict[str, Tuple[str, float]]] = {sym: {d: v for d, v in ds.items() if d < FREEZE_FROM}
                                                        for sym, ds in live_events.items()}
    used_events: List[Dict[str, Any]] = []
    for e, row in [(e, e) for e in fz_ev.values()] + [(e, None) for e in new_events]:
        if not on_record(row):
            late["events"] += 1
            continue
        if str(e["date"])[:10] >= FREEZE_FROM:
            used_events.append(e)
        fwd_ev.setdefault(str(e["symbol"]).upper(), {})[str(e["date"])[:10]] = (
            str(e["kind"]), float((e.get("gross") if e["kind"] == "dividend" else e.get("factor")) or 0.0))
    kept = []
    for x, row in [(x, x) for x in fz_disp.values()] + [(x, None) for x in new_disputes]:
        if not on_record(row):
            late["discrepancies"] += 1
            continue
        kept.append(x)
    disputes = dispute_map(kept)
    # 1.0.4 (R2 of the review of 25c90b1f): the decision is bound to the evidence it used - counts and digests that
    # any later run must reproduce exactly, or stop
    inputs_ = decision_inputs([(s, m) for s, m in mem.items() if s >= FREEZE_FROM],
                              [r for r in used_bars if str(r["date"])[:10] >= FREEZE_FROM], used_events, kept,
                              owners_on_record) if cutoff_ else None
    if record is not None and any(str(record.get(k)) != str(v) for k, v in inputs_.items()):
        raise Stop("the evidence on record no longer matches the decision record (lost, altered or late rows)")
    if new_decision is not None:
        new_decision.update(inputs_)
    bars_by = {"history": Bars(live_bars, live_events), "forward": Bars(fwd_rows, fwd_ev, disputes)}
    result: Dict[str, Any] = {
        "sessions": len(sessions), "records_outside_windows": unused, "new_frozen": new_frozen,
        "windows": {s: win[s] for s in new_frozen}, "new_bars": new_bars, "new_events": new_events, "new_owners": new_owners,
        "new_disputes": new_disputes, "decision_lock": _iso(lock) if lock else None, "late_discoveries": late,
        "new_decision": new_decision, "decision_recorded_at": _iso(decision_at) if decision_at else None,
        "late_records": sum(m.get("late", 0) for s, m in mem.items() if s >= FORWARD_FROM),
        "history_late_records": sum(m.get("late", 0) for s, m in live.items() if s < FREEZE_FROM),
        "code_level_issuers": sum(1 for s, m in mem.items() if s >= FREEZE_FROM for v in m["names"].values()
                                  if v.get("issuer_basis") == "code-level"),
        "periods": {}}
    periods = [("history", HISTORY[0], HISTORY[1])] + ([("forward", FORWARD_FROM, None)] if forward_enabled else [])
    for period, first, last in periods:
        forms = [(f, e) for f, e in formations(sessions, first) if e is not None]
        entry = {f for f, _ in forms if last is None or f <= last}
        p_end, terminal = sessions[-1], False
        if last is not None and entry:
            k = max(i for i, (f, _) in enumerate(forms) if f in entry)
            if k + HOLD_FORMATIONS < len(forms):
                forms = forms[: k + HOLD_FORMATIONS + 1]
                p_end, terminal = forms[-1][1], True
        sec = sec_hist if period == "history" else sec_fwd
        iss = {} if period == "history" else iss_fwd
        reg = reg_hist if period == "history" else reg_fwd
        ven = venues if period == "history" else {}   # 1.0.4: forward holdings carry their formation's frozen venue
        eps = list(episodes) if period == "forward" else []
        ident = identity if period == "forward" else {}
        sims = {arm: {lv: simulate(arm, forms, sessions, mem, bars_by[period], sec, iss, reg, ven, lv, p_end, entry, terminal,
                                   episodes=eps, identity=ident)
                      for lv in FEE_MULT} for arm in ARMS}
        empty_book = 0
        for f, _ in forms:
            if f in entry:
                c2, c3 = candidates("c2", f, sessions, mem, reg), candidates("c3", f, sessions, mem, reg)
                sec_f = session_maps(mem, f, sec, iss)[0]               # 1.0.3 (R3): the formation's own sectors
                if c2 is not None and c3 is not None and set(fresh_picks(c2, sec_f)) != set(fresh_picks(c3, sec_f)):
                    empty_book += 1
        scen = {arm: {sc: simulate(arm, forms, sessions, mem, bars_by[period], sec, iss, reg, ven, "base", p_end, entry,
                                   terminal, scenario=sc, episodes=eps, identity=ident) for sc in ("D0", "D2")}
                for arm in ARMS if sims[arm]["base"]["flags"]["provisional"] > 0}
        veto_sims = {arm: {sc: simulate(arm, forms, sessions, mem, bars_by[period], sec, iss, reg, ven, "base", p_end, entry,
                                        terminal, scenario=sc, episodes=eps, identity=ident) for sc in ("D0", "D2")}
                     for arm in ("c3", "c2")} if period == "forward" else {}
        result["periods"][period] = {"forms": forms, "sims": sims, "entry": entry, "empty_book_differences": empty_book,
                                     "veto_sims": veto_sims,
                                     # 1.0.3 (R3 of the review of ed5ef6d9): the exchange sessions every book must
                                     # value, from the first formation close to the period's end
                                     "session_dates": [d for d in sessions if forms and forms[0][0] <= d <= p_end],
                                     "scenarios": scen, "terminal": terminal, "terminal_open": forms[k + HOLD_FORMATIONS][1]
                                     if last is not None and entry and k + HOLD_FORMATIONS < len(forms) else None}
    return result


def _rounded(o: Any) -> Any:
    if isinstance(o, float):
        return round(o, 6)
    if isinstance(o, dict):
        return {k: _rounded(v) for k, v in o.items()}
    if isinstance(o, list):
        return [_rounded(v) for v in o]
    return o


def report_of(res: Dict[str, Any], bootstrap: bool = True) -> Dict[str, Any]:
    """The report: counts and statistics only. Decisions use unrounded values; the report rounds what it prints."""
    rep: Dict[str, Any] = {"sessions": res["sessions"], "records_outside_windows": res["records_outside_windows"],
                           "sessions_frozen_now": len(res["new_frozen"]), "bars_frozen_now": len(res["new_bars"]),
                           "events_frozen_now": len(res["new_events"]), "forward_late_records": res["late_records"],
                           "history_late_records": res["history_late_records"],
                           "code_level_issuers": res["code_level_issuers"], "periods": {}}
    for period, pr in res["periods"].items():
        forms, sims = pr["forms"], pr["sims"]
        wk = {arm: {lv: weekly(sims[arm][lv], forms) for lv in FEE_MULT} for arm in ARMS}
        spy_end = sims["spy_bh"]["base"]["daily"][-1]["wealth"] if sims["spy_bh"]["base"]["daily"] else None
        arms: Dict[str, Any] = {}
        for arm in ARMS:
            base = sims[arm]["base"]
            if not base["daily"]:
                arms[arm] = {"weeks": 0}
                continue
            last, t = base["daily"][-1], base["trades"]
            a = {"weeks": len(wk[arm]["base"]), "return_pct": 100 * (last["wealth"] / CAPITAL - 1),
                 "return_stress_pct": 100 * (sims[arm]["stress"]["daily"][-1]["wealth"] / CAPITAL - 1)
                 if sims[arm]["stress"]["daily"] else None,                    # R3 (ed5ef6d9): an empty path, no crash
                 "return_gross_pct": 100 * (sims[arm]["gross"]["daily"][-1]["wealth"] / CAPITAL - 1)
                 if sims[arm]["gross"]["daily"] else None,
                 "max_drawdown_pct": 100 * max_drawdown([d["wealth"] for d in base["daily"]]),
                 "holdings_opened": len(t), "completed": sum(1 for x in t if x["status"] == "closed"),
                 "winners": sum(1 for x in t if (x.get("result") or 0) > 0),
                 "fees_pct_of_capital": 100 * sum((x.get("entry_fee") or 0) + (x.get("exit_fee") or 0) for x in t) / CAPITAL,
                 "net_dividends_pct_of_capital": 100 * sum(x.get("dividends") or 0 for x in t) / CAPITAL,
                 # the mean share of WEALTH invested across sessions, not the share of sessions with money invested
                 "average_invested_pct": 100 * sum(d["invested"] / d["wealth"] for d in base["daily"] if d["wealth"] > 0) / len(base["daily"]),
                 "inconclusive_formations": sum(1 for f, _ in forms if base["meta"].get(f, {}).get("inconclusive")),
                 "ended_at_open": bool(last["at_open"]), "flags": dict(base["flags"]),
                 "reconciliation_error": max(sims[arm][lv].get("reconciliation_error", 0.0) for lv in FEE_MULT)}
            unresolved = sum(1 for f, _ in forms if base["meta"].get(f, {}).get("matched_inconclusive")) + \
                base["flags"].get("matched_unresolved_at_end", 0)
            a["matched_unresolved"] = unresolved
            whole = all(d["matched_wealth"] is not None for d in base["daily"])     # 1.0.3 (R4): a gap is no crash
            if last["matched_wealth"] is not None and unresolved == 0 and whole:
                a["matched_spy_pct"] = 100 * (last["matched_wealth"] / CAPITAL - 1)
                a["selection_pp"] = 100 * (last["wealth"] - last["matched_wealth"]) / CAPITAL
                a["matched_max_drawdown_pct"] = 100 * max_drawdown([d["matched_wealth"] for d in base["daily"]])
                if spy_end is not None:
                    a["exposure_timing_pp"] = 100 * (last["matched_wealth"] - spy_end) / CAPITAL
            if arm in ARM_DISPLAY:
                a["display_name"] = ARM_DISPLAY[arm]
            arms[arm] = a
        b3 = sims["c3"]["base"]
        p: Dict[str, Any] = {"formations": len(forms), "arms": arms}
        need = PROMOTION["forward_weeks"]
        cal = [f for f, _ in forms]
        # R3 (1.0.2): once the fixed window is complete, EVERY qualification input stops at its terminal cutoff, the
        # formation close that ends the last window week; nothing observed later can change the reading. 1.0.3 (R4 of
        # the review of 98d98010): the window is the fixed formation calendar - 105 formation closes for the 104
        # returns - never the marks that happen to be present, so a missing mark cannot slide the cutoff.
        cutoff = cal[need] if len(cal) > need else None
        upto = {arm: {lv: [w for w in wk[arm][lv] if cutoff is None or w["formation"] <= cutoff] for lv in ("base", "stress")}
                for arm in ("c3", "c2")}
        weeks = upto["c3"]["base"][:need]
        last_day = cutoff or (weeks[-1]["formation"] if weeks else "")
        window = cal[: need + 1]

        def marks(sim: Dict[str, Any]) -> bool:
            return cutoff is None or all(f in sim["at_formation"] for f in window)

        def matched_whole(sim: Dict[str, Any]) -> bool:
            return cutoff is None or all(
                d["matched_wealth"] is not None and math.isfinite(d["matched_wealth"]) and d["matched_wealth"] > 0
                for d in sim["daily"] if str(d["date"]) <= cutoff)

        expected_days = [d for d in (pr.get("session_dates") or [f for f, _ in forms]) if cal and cal[0] <= d <= (cutoff or "")]

        def every_day(sim: Dict[str, Any]) -> bool:
            """R3 (ed5ef6d9): exactly the exchange sessions of the window, in order, once each - no gap, no stand-in."""
            return cutoff is None or [str(d["date"]) for d in sim["daily"] if str(d["date"]) <= cutoff] == expected_days

        def c3_whole(sim: Dict[str, Any]) -> bool:
            return marks(sim) and matched_whole(sim) and every_day(sim)

        def tallies(sim: Dict[str, Any], wks: Sequence[Dict[str, Any]]) -> Tuple[int, int, List[Dict[str, Any]]]:
            inside = {w["opened_by"] for w in wks}
            done = {x["issuer"] for x in sim["trades"] if x["status"] == "closed" and x["formation"] in inside
                    and str(x.get("exit_date") or "") <= last_day}
            diff = sum(1 for f in inside if sim["meta"].get(f, {}).get("differs") and not sim["meta"][f].get("inconclusive"))
            return len(done), diff, [d for d in sim["daily"] if cutoff is None or str(d["date"]) <= cutoff]

        veto = pr.get("veto_sims") or {}

        def required_books() -> Optional[List[Tuple[str, Dict[str, Any]]]]:
            """1.0.4 (R1/R4 of the review of 573aa119): the registered exposures - C-3 and C-2 at base and stress and,
            in the forward record, all four veto replays; None when a required replay is missing."""
            books = [(a, sims[a][lv]) for a in ("c3", "c2") for lv in ("base", "stress")]
            if period == "forward":
                for a in ("c3", "c2"):
                    for sc in ("D0", "D2"):
                        b = (veto.get(a) or {}).get(sc)
                        if b is None:
                            return None
                        books.append((a, b))
            return books

        def unresolved_actions(books: Optional[List[Tuple[str, Dict[str, Any]]]]) -> Optional[int]:
            """1.0.4 (the config's corporate-action veto): every unresolved action or discrepancy through the cutoff on a
            registered exposure - a C-3 or C-2 holding, or C-3's matched benchmark (gross books and C-2's matched book
            are diagnostic). None (never clean) when a required book or its action record is missing."""
            if books is None or any("ca_events" not in b for _a, b in books):
                return None
            return sum(1 for a, b in books for e in b["ca_events"] if (cutoff is None or str(e["date"]) <= cutoff)
                       and (e.get("kind") != "benchmark" or a == "c3"))
        ev = {"base": c3_whole(sims["c3"]["base"]), "stress": c3_whole(sims["c3"]["stress"]),
              "c2": marks(sims["c2"]["base"]) and marks(sims["c2"]["stress"])}
        n_completed, differ, days3 = tallies(b3, weeks)
        matched = [d["matched_wealth"] for d in days3 if d["matched_wealth"] is not None]
        books = required_books()
        ca = unresolved_actions(books)
        # 1.0.3 (plan item 1): at a complete window the queue must be known AT the cutoff; a missing record of it
        # withholds qualification instead of falling back to the end-of-run state
        queued = b3["flags"].get("matched_unresolved_at_end", 0) if cutoff is None else \
            b3.get("queued_at", {}).get(cutoff)
        s3_ = sims["c3"]["stress"]
        s_queued = s3_["flags"].get("matched_unresolved_at_end", 0) if cutoff is None else s3_.get("queued_at", {}).get(cutoff)
        s_matched = [d["matched_wealth"] for d in s3_["daily"] if (cutoff is None or str(d["date"]) <= cutoff)
                     and d["matched_wealth"] is not None]
        p["c3_vs_c2"] = reading({"base": upto["c3"]["base"], "stress": upto["c3"]["stress"]},
                                {"base": upto["c2"]["base"], "stress": upto["c2"]["stress"]}, n_completed, differ,
                                max_drawdown([d["wealth"] for d in days3]), max_drawdown(matched),
                                bootstrap=bootstrap and period == "forward", matched_min=min(matched) if matched else CAPITAL,
                                unresolved_at_end=queued, stress_unresolved_at_end=s_queued,
                                stress_matched_min=min(s_matched) if s_matched else CAPITAL,
                                evidence=ev, corporate_actions=ca)
        # 1.0.4 (the config's 1.0.2 amendment, ChatGPT's ruling B(i)): each sensitivity is an independent replay that
        # must meet the primary thresholds (not the doubled-cost tests); any failure withholds. The adverse comparison
        # is never reported as a return - only its checks are shown.
        vetoes: Dict[str, Any] = {}
        for name, (sc3, sc2) in SCENARIO_VETOES.items():
            if period != "forward" or books is None:
                break                                          # a missing replay withholds below; it is never skipped
            c3s, c2s = veto["c3"][sc3], veto["c2"][sc2]
            w3 = [w for w in weekly(c3s, forms) if cutoff is None or w["formation"] <= cutoff]
            w2 = [w for w in weekly(c2s, forms) if cutoff is None or w["formation"] <= cutoff]
            n_s, diff_s, days_s = tallies(c3s, w3[:need])
            matched_s = [d["matched_wealth"] for d in days_s if d["matched_wealth"] is not None]
            queued_s = c3s["flags"].get("matched_unresolved_at_end", 0) if cutoff is None else c3s.get("queued_at", {}).get(cutoff)
            r_s = reading({"base": w3, "stress": w3}, {"base": w2, "stress": w2}, n_s, diff_s,
                          max_drawdown([d["wealth"] for d in days_s]), max_drawdown(matched_s),
                          bootstrap=bootstrap and period == "forward", matched_min=min(matched_s) if matched_s else CAPITAL,
                          unresolved_at_end=queued_s, evidence={"base": c3_whole(c3s), "stress": True, "c2": marks(c2s)},
                          stress_tests=False, corporate_actions=ca)
            vetoes[name] = {"c3": sc3, "c2": sc2, "reading": r_s["reading"], "checks": r_s.get("checks")}
        with_vetoes(p["c3_vs_c2"], vetoes, required=period == "forward")
        p["c3_vs_c2"]["terminal_cutoff"] = cutoff
        p["c3_vs_c2"]["unresolved_corporate_actions"] = ca
        if period == "forward":                               # 1.0.4 (R3): the separate audit record
            p["audit"] = {"decision_lock": res.get("decision_lock"), "decision_recorded_at": res.get("decision_recorded_at"),
                          "late_discoveries": res.get("late_discoveries")}
        p["c3_vs_c2"]["empty_book_differences"] = pr["empty_book_differences"]
        p["scenarios"] = {arm: {sc: 100 * (v["daily"][-1]["wealth"] / CAPITAL - 1) for sc, v in sc_.items() if v["daily"]}
                          for arm, sc_ in pr["scenarios"].items()}
        if period == "history":
            p["label"] = ("in-sample replay: diagnostic only, never evidence; session lists under the first-appearance vintage and "
                          "dividends credited at the ex-date (payment dates are not in the bars), both historical approximations")
            p["issuer_identity"] = "code-level: the history identifies issuers by code"
            p["status"] = "final: ended at the terminal execution open" if pr["terminal"] else \
                "interim: the terminal execution open (four formations after 11 Dec) has not occurred yet"
            p["c3_vs_c2"].pop("checks", None)
            p["c3_vs_c2"]["reading"] = "in-sample replay: diagnostic only, never a qualification verdict"
        rep["periods"][period] = p
    if "forward" not in res["periods"]:
        rep["periods"]["forward"] = {"held": "forward record held: needs the pre-open research capture and the event archive"}
    return _rounded(rep)


# --------------------------------------------------------------------- rows
def rows_for(res: Dict[str, Any], run: str) -> Dict[str, List[Dict[str, Any]]]:
    daily, trades, weekly_rows = [], [], []
    for period, pr in res["periods"].items():
        forms, sims = pr["forms"], pr["sims"]
        spy = {w["formation"]: w["ret"] for w in weekly(sims["spy_bh"]["base"], forms)}
        for arm in ARMS:
            for level, sim in sims[arm].items():
                daily += [{"run": run, "period": period, "arm": arm, "cost_level": level, **d} for d in sim["daily"]]
            for t in sims[arm]["base"]["trades"]:
                trades.append({"run": run, "period": period, "arm": arm, "symbol": t["symbol"], "issuer": t["issuer"],
                               "sector": t["sector"], "formation": t["formation"], "entry_date": t["entry_date"],
                               "entry_price": t["entry_price"], "shares": int(t["shares"]), "entry_fee": t["entry_fee"],
                               "exit_date": t.get("exit_date"), "exit_price": t.get("exit_price"), "exit_fee": t.get("exit_fee"),
                               "dividends": t["dividends"], "result": t.get("result"), "status": t["status"],
                               "exit_rule": t.get("exit_rule")})
            wb = weekly(sims[arm]["base"], forms)
            ws = {w["formation"]: w for w in weekly(sims[arm]["stress"], forms)}
            wg = {w["formation"]: w for w in weekly(sims[arm]["gross"], forms)}
            for w in wb:
                f = w["formation"]
                weekly_rows.append({"run": run, "period": period, "arm": arm, "formation": f, "ret_base": w["ret"],
                                    "ret_stress": ws[f]["ret"] if f in ws else None, "ret_gross": wg[f]["ret"] if f in wg else None,
                                    "matched_ret": None if arm == "spy_bh" or w["matched_inconclusive"] else w["matched_ret"],
                                    "matched_ret_stress": None if arm == "spy_bh" or f not in ws or w["matched_inconclusive"] else ws[f]["matched_ret"],
                                    "spy_ret": spy.get(f), "opened_by": w["opened_by"], "inconclusive": w["inconclusive"],
                                    "matched_inconclusive": w["matched_inconclusive"], "new_entries": w["new"]})
    return {"daily": daily, "trades": trades, "weekly": weekly_rows}


def freeze_rows(res: Dict[str, Any], run: str, stamp: str, vintage: str) -> Dict[str, List[Dict[str, Any]]]:
    members, sessions = [], []
    for s in sorted(res["new_frozen"]):
        m = res["new_frozen"][s]
        rows = [{"session_date": s, "symbol": sym, "issuer": v["issuer"], "issuer_basis": v["issuer_basis"],
                 "eligible": bool(v["eligible"]), "c2_keep": bool(v["c2_keep"]), "c2_rank": v["c2_rank"],
                 "target_upside_pp": v["upside"], "sector": v["sector"], "record_id": v["record_id"],
                 "recorded_at": _iso(v["recorded_at"]), "known_at": _iso(v["known_at"]) if v.get("known_at") else None,
                 "venue": v.get("venue") or None,
                 "recorded_run": run, "recorded_on": stamp} for sym, v in sorted(m["names"].items())]
        members += rows
        w0, w1 = res["windows"][s]
        sessions.append({"session_date": s, "captures": int(m["captures"]), "names": len(rows), "members_sha256": members_digest(rows),
                         "window_from": _iso(w0), "window_to": _iso(w1), "regime": m.get("regime"),
                         "late_records": int(m.get("late") or 0), "vintage": vintage, "recorded_run": run, "recorded_on": stamp})
    bars = [{"symbol": str(r["symbol"]).upper(), "date": str(r["date"])[:10], "open": _num(r.get("open")),
             "close": _num(r.get("close")), "volume": _num(r.get("volume")), "recorded_run": run, "recorded_on": stamp}
            for r in res["new_bars"]]
    owners = [dict(o, recorded_run=run, recorded_on=stamp) for o in res.get("new_owners", [])]
    receipts = [owner_receipt(owners, run, stamp)] if owners else []
    events = [dict(e, recorded_run=run, recorded_on=stamp) for e in res["new_events"]]
    disputes = [dict(x, recorded_run=run, recorded_on=stamp) for x in res.get("new_disputes", [])]
    decisions = []
    if res.get("new_decision"):
        row = dict(res["new_decision"], recorded_run=run, recorded_on=stamp)
        decisions = [dict(row, record_sha256=decision_seal(row))]
    return {"members": members, "sessions": sessions, "bars": bars, "events": events, "owners": owners,
            "owner_receipts": receipts, "discrepancies": disputes, "decisions": decisions}


# --------------------------------------------------------------------- the run
_SYMBOL = re.compile(r"\b[A-Za-z0-9^][A-Za-z0-9._\-]*\.US\b")


def safe_error(exc: BaseException) -> str:
    if isinstance(exc, Stop):
        return "Stop: " + _SYMBOL.sub("<symbol>", str(exc))
    return f"{type(exc).__name__} (its text is not printed: it may quote archive data)"


def summary(rep: Dict[str, Any]) -> List[str]:
    lines = [f"sessions {rep['sessions']}; records outside the capture windows {rep['records_outside_windows']}; frozen now: "
             f"{rep['sessions_frozen_now']} sessions, {rep['bars_frozen_now']} bars, {rep['events_frozen_now']} events; "
             f"forward late records {rep['forward_late_records']}; code-level issuers {rep['code_level_issuers']}"]
    for period, p in rep["periods"].items():
        if "held" in p:
            lines.append(f"{period}: {p['held']}")
            continue
        lines.append(f"{period}: {p['formations']} formations" + (f" ({p['label']})" if p.get("label") else ""))
        for arm in ARMS:
            a = p["arms"].get(arm) or {}
            if not a.get("weeks"):
                lines.append(f"  {arm}: no week yet")
                continue
            extra = "" if a.get("matched_spy_pct") is None else f", matched SPY {a['matched_spy_pct']:+.2f}%, selection {a['selection_pp']:+.2f} pt"
            stress = "unavailable" if a.get("return_stress_pct") is None else f"{a['return_stress_pct']:+.2f}%"   # R2 (e28b567d)
            lines.append(f"  {arm}: {a['return_pct']:+.2f}% (stress {stress}){extra}; "
                         f"{a['holdings_opened']} holdings, {a['inconclusive_formations']} inconclusive")
        lines.append(f"  C-3 vs C-2: {p['c3_vs_c2'].get('reading')}")
    return lines


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Hold the recommendations as portfolios and measure them. Research only.")
    ap.add_argument("--write", action="store_true", help="append the frozen inputs, the books and the run row")
    ap.add_argument("--out", default="portfolio_evidence.json")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_PORTFOLIO_EVIDENCE is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        cfg, cfg_sha = load_config()
        cal = Calendar.from_config(cfg)
        vintage = cfg["captures"]["vintage_rule"]
        forward_enabled = bool((cfg.get("periods") or {}).get("forward_enabled"))
        check_forward_calendar(cal, forward_enabled)
        session = session if session is not None else ams.make_session()
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        present = lambda t: cs.table_present(session, project, dataset, t)  # noqa: E731
        records = query(sql_records(project, dataset, SINCE))
        snapshots = [str(r["captured_at"]) for r in query(sql_snapshots(project, dataset, SINCE))]
        frozen = {}
        if present(T_SESSIONS) and present(T_MEMBERS):
            frozen = read_frozen(query(sql_frozen(project, dataset, T_SESSIONS)), query(sql_frozen(project, dataset, T_MEMBERS)))
        frozen_bars = query(sql_frozen(project, dataset, T_BARS)) if present(T_BARS) else []
        frozen_owners = query(sql_frozen(project, dataset, T_OWNERS)) if present(T_OWNERS) else []
        owner_receipts = query(sql_frozen(project, dataset, T_OWNER_RUNS)) if present(T_OWNER_RUNS) else []
        frozen_events = query(sql_frozen(project, dataset, T_EVENTS)) if present(T_EVENTS) else []
        frozen_disputes = query(sql_frozen(project, dataset, T_DISPUTES)) if present(T_DISPUTES) else []
        frozen_decisions = query(sql_frozen(project, dataset, T_DECISIONS)) if present(T_DECISIONS) else []
        check_decision_origin(frozen_decisions,                   # R2 (a1859e8b): the record and its run agree
                              query(sql_decision_claims(project, dataset)) if present(T_RUNS) else [])
        symbols = sorted({str(r["symbol"]).upper() for r in records} | {s for m in frozen.values() for s in m["names"]})
        live_bars = query(sql_bars(project, dataset, "2026-07-01", symbols))
        sectors = {str(r["symbol"]).upper(): str(r["sector"] or "") for r in query(sql_sectors(project, dataset))}
        regime = {str(r["date"]): str(r["regime"]) for r in query(sql_regime(project, dataset, SINCE))}
        venues = {str(r["symbol"]).upper(): str(r["exchange"] or "") for r in query(sql_venues(project, dataset))} \
            if present("research_symbols") else {}
        episodes = query(sql_issuers(project, dataset)) if present("research_security_episodes") else []
        now = now_fn().astimezone(UTC)
        res = compute(records, snapshots, live_bars, sectors, regime, venues, episodes, frozen, frozen_bars,
                      frozen_events, cal, vintage, now, forward_enabled, frozen_owners=frozen_owners,
                      owner_receipts=owner_receipts, frozen_disputes=frozen_disputes, frozen_decisions=frozen_decisions)
        rep = report_of(res)
        rep.update({"decided_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "config_sha256": cfg_sha, "script_version": __version__,
                    "vintage": vintage})
        text = json.dumps(rep, sort_keys=True, separators=(",", ":"))
        Path(args.out).write_text(text + "\n", encoding="utf-8")
        for line in summary(rep):
            _out(line)
        inputs = {"records": {"n": len(records), "digest": sha_text("\n".join(sorted(
                      "|".join(str(r.get(k)) for k in ("record_id", "symbol", "recorded_at", "known_at", "conf", "rel", "after_at",
                                                       "after_upside", "before_at", "before_upside", "after_known_at",
                                                       "before_known_at", "after_candidates", "before_candidates"))
                      for r in records)))},
                  "snapshots": len(snapshots), "bars": len(live_bars), "frozen_sessions": len(frozen),
                  "frozen_bars": len(frozen_bars), "frozen_events": len(frozen_events),
                  "frozen_discrepancies": len(frozen_disputes), "frozen_decisions": len(frozen_decisions), "sectors": len(sectors),
                  "regime_days": len(regime), "venues": len(venues), "episodes": len(episodes)}
        if args.write:
            write(session, project, dataset, location, res, text, inputs, now, cfg_sha, vintage)
        else:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a symbol
        _out("stopped: " + safe_error(exc))
        _out("at " + rh.where(exc))
        return 1


def verify_published_owners(session: Any, project: str, dataset: str, location: str, run: str,
                            rows: Sequence[Dict[str, Any]], receipt: Dict[str, Any]) -> None:
    """R2.2 of the review of 6740c651: this run's ownership batch and receipt, read back from the archive by run,
    must equal what was written - exact count, digest, every receipt field and the run - before any membership,
    session, bar or event row is published. A failed read stops the run."""
    if not re.fullmatch(r"pe-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}", run):
        raise Stop("an ownership publication needs a well-formed run id")
    try:
        back = cs.query_all(session, project, location, sql_frozen(project, dataset, T_OWNERS) + f" WHERE recorded_run = '{run}'",
                            label=QUERY_LABEL)
        back_rc = cs.query_all(session, project, location,
                               sql_frozen(project, dataset, T_OWNER_RUNS) + f" WHERE recorded_run = '{run}'", label=QUERY_LABEL)
    except Exception as exc:  # noqa: BLE001 - the type only; its text is not printed
        raise Stop(f"the ownership publication could not be read back ({type(exc).__name__})") from None
    if len(back) != len(rows) or owners_digest(back) != owners_digest(rows) \
            or any(str(r.get("recorded_run")) != run for r in back):
        raise Stop("the ownership batch read back differs from the one written (publication not verified)")
    if len(back_rc) != 1:
        raise Stop("the ownership receipt read back is missing or doubled (publication not verified)")
    rc_ = back_rc[0]
    if (str(rc_.get("recorded_run")), int(rc_.get("owners")), str(rc_.get("owners_sha256")), str(rc_.get("coverage_from"))[:10],
            str(rc_.get("coverage_to"))[:10], int(rc_.get("codes"))) != (
            run, int(receipt["owners"]), str(receipt["owners_sha256"]), str(receipt["coverage_from"])[:10],
            str(receipt["coverage_to"])[:10], int(receipt["codes"])):
        raise Stop("the ownership receipt read back differs from the one written (publication not verified)")
    stamp = _clock(receipt.get("recorded_on"))                # 1.0.4: the clock read back is the one written
    if stamp is None or _clock(rc_.get("recorded_on")) != stamp or any(_clock(r.get("recorded_on")) != stamp for r in back):
        raise Stop("the ownership clock read back differs from the one written (publication not verified)")


def verify_published_decision(session: Any, project: str, dataset: str, location: str, run: str,
                              row: Dict[str, Any]) -> None:
    """1.0.4 (R2 of the review of 25c90b1f): this run's decision record, read back by run, must be exactly the one
    written - one row, every field and its seal - or the run stops before anything depends on it."""
    if not re.fullmatch(r"pe-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}", run):
        raise Stop("a decision record needs a well-formed run id")
    try:
        back = cs.query_all(session, project, location, sql_frozen(project, dataset, T_DECISIONS) + f" WHERE recorded_run = '{run}'",
                            label=QUERY_LABEL)
    except Exception as exc:  # noqa: BLE001 - the type only; its text is not printed
        raise Stop(f"the decision record could not be read back ({type(exc).__name__})") from None
    if len(back) != 1 or decision_seal(back[0]) != row["record_sha256"] or str(back[0].get("record_sha256")) != row["record_sha256"] \
            or any(str(back[0].get(k)) != str(row[k]) for k in ("lists", "bars", "events", "discrepancies", "owners",
                                                                 "recorded_run")):
        raise Stop("the decision record read back differs from the one written (publication not verified)")


def write(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any], text: str,
          inputs: Dict[str, Any], now: _dt.datetime, cfg_sha: str, vintage: str) -> None:
    """Owners and their receipt first; members before their session rows; frozen bars and events; the books; the run
    row last."""
    run = "pe-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    stamp = _iso(now)
    run_id = rh._env("GITHUB_RUN_ID")
    fz = freeze_rows(res, run, stamp, vintage)
    for table, spec in SPECS.items():
        if table in (T_MEMBERS, T_SESSIONS, T_BARS, T_EVENTS, T_OWNERS, T_OWNER_RUNS, T_DISPUTES, T_DECISIONS) \
                and "forward" not in res["periods"]:
            continue                                                     # nothing is frozen while the forward record is held
        asd.ensure_table(session, project, dataset, table, spec=spec)

    def load(table: str, rows: List[Dict[str, Any]], schema: List[Dict[str, str]]) -> None:
        if rows:
            asd.load(session, project, dataset, location, table, None, rows, run_id, schema=schema, disposition="WRITE_APPEND")

    load(T_OWNERS, fz["owners"], SCHEMA_OWNERS)               # 1.0.3 (R2): ownership and its receipt come first
    load(T_OWNER_RUNS, fz["owner_receipts"], SCHEMA_OWNER_RUNS)
    if fz["owners"]:                                         # R2.2 (6740c651): read back and verified before dependents
        verify_published_owners(session, project, dataset, location, run, fz["owners"], fz["owner_receipts"][0])
    load(T_MEMBERS, fz["members"], SCHEMA_MEMBERS)
    load(T_SESSIONS, fz["sessions"], SCHEMA_SESSIONS)
    load(T_BARS, fz["bars"], SCHEMA_BARS)
    load(T_EVENTS, fz["events"], SCHEMA_EVENTS)
    load(T_DISPUTES, fz["discrepancies"], SCHEMA_DISPUTES)
    load(T_DECISIONS, fz["decisions"], SCHEMA_DECISIONS)       # 1.0.4: after the evidence it fixes
    if fz["decisions"]:                                       # R2 (25c90b1f): read back and verified before the books
        verify_published_decision(session, project, dataset, location, run, fz["decisions"][0])
    rows = rows_for(res, run)
    load(T_DAILY, rows["daily"], SCHEMA_DAILY)
    load(T_TRADES, rows["trades"], SCHEMA_TRADES)
    load(T_WEEKLY, rows["weekly"], SCHEMA_WEEKLY)
    load(T_RUNS, [{"run": run, "decided_at": stamp, "report": text, "report_sha256": sha_text(text),
                   "inputs": json.dumps(inputs, sort_keys=True), "config_sha256": cfg_sha, "script_version": __version__,
                   "code_commit": rh._env("GITHUB_SHA") or None, "run_id": run_id or None}], SCHEMA_RUNS)
    _out(f"recorded run {run}: {len(fz['sessions'])} sessions, {len(fz['bars'])} bars, {len(fz['events'])} events and "
         f"{len(fz['owners'])} owners frozen; "
         f"{len(rows['daily'])} daily rows, {len(rows['weekly'])} weekly rows")


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
