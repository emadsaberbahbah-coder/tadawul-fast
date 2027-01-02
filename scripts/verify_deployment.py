"""
scripts/verify_deployment.py — TFB Deployment Verifier
=======================================================
VERSION 1.0.0  (2026-07-19)  — NEW SCRIPT (operations, deliverable #24)

WHY: every session ends with a run of one-line version checks pasted one at a
time, and the state of the flag set has to be reconstructed from memory each
time. Both are mechanical and both are error-prone by hand — a flag believed
armed but actually absent has already cost this project real debugging time.
This collapses the whole check into ONE command.

WHAT IT REPORTS:
  1. VERSIONS  — every Gen-1/Gen-2 module's live __version__, compared against
     an expected manifest. Drift is flagged as BEHIND / AHEAD / MISSING, never
     silently tolerated.
  2. FLAGS     — every environment switch the platform reads, with its live
     value, its default, and whether it is ARMED. Kill-switches are shown with
     their safe direction so "off" is never mistaken for "broken".
  3. SELFTESTS — optional (--selftests): runs each module's own selftest and
     reports pass/fail counts.
  4. VERDICT   — one line: CLEAN, DRIFT, or FAIL.

HONESTY: a module that cannot be imported is reported as MISSING with the
exception type — never counted as passing. An unknown flag value is shown
verbatim rather than coerced.

USAGE:
  python3 scripts/verify_deployment.py              # versions + flags
  python3 scripts/verify_deployment.py --selftests  # also run selftests
  python3 scripts/verify_deployment.py --json       # machine-readable
  python3 scripts/verify_deployment.py --strict     # DRIFT exits 2 (v1.0.15+)

EXIT CODES
  Default (v1.0.14-compatible):  FAIL -> 1,  everything else -> 0
  With --strict:                 CLEAN -> 0,  DRIFT -> 2,  FAIL -> 1

SCOPE OF "CLEAN"
  CLEAN describes the Render process this shell can see. Four flags are
  workflow-scoped (set in .github/workflows/daily_sync.yml) and are reported
  but deliberately excluded from the verdict — they are not observable here.
  CLEAN therefore means "the Render side is clean", not "the deployment is".
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import re
import subprocess
import sys
from typing import Any, Dict, List, Optional, Tuple

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _ROOT)

# v1.0.32 pins opportunity_builder 1.23.1->1.23.2, top10_selector
# 4.31.1->4.31.2, and run_dashboard_sync 6.64.1->6.64.2 after the final
# conflict-dominance and freshness-lineage fixes; verifier behavior is unchanged.
# v1.0.31 pins run_dashboard_sync 6.64.0->6.64.1 for exact fresh-coverage
# PAGE-VERDICT telemetry; verifier behavior is unchanged.
# v1.0.30 also pins opportunity_builder 1.23.0->1.23.1 for the
# non-disableable BLOCKED-identity invariant; verifier behavior is unchanged.

# v1.0.34 (2026-10-08): pin dashboard sync 6.64.10 for the blank native-fee
# same-snapshot Cost Basis witness. No verifier logic changed.
# v1.0.33 (2026-10-08): project-review runtime pins and two provider entries.
# Verifier behavior is unchanged; source constants are guarded by blocking CI.
# v1.0.35: identify the F7 failure holdbacks with the engine v5.151.5 pin.
# v1.0.41: pin final market-writer presentation and explicit unknown-cell clearing.
# v1.0.40: pin account/cash evidence, outcome witnesses and sheet presentation.
# v1.0.39: pin validated Insights publication and fail-closed history readers.
# v1.0.38: pin share-class-aware session calendar confirmation.
# v1.0.37: pin truthful Insights publication and fail-closed session calendars.
# v1.0.36: attest unit-aware scoring and supplier versions.
# v1.0.43: pin engine 5.151.9 for the Global Markets model/display-basis repair.
# v1.0.45: pin the behavior-preserving performance statistics extraction.
# v1.0.46 WHY (2026-10-11 WP-02 and implementation): report the horizon,
# INVEST, margin and new default-off precision/USX/crypto modes explicitly.
# Re-pin all changed modules and expose new offline tools; pins attest source
# versions, not operator arming or live data outcomes.
# v1.0.44: pin exact portfolio funding, conflicting quote evidence, atomic
# calendar publication/fallback and the final decision-publication checker.
# The intraday pin includes native epoch quote-time compatibility.
# v1.0.45: pin track_performance 6.44.0 (WP-7 Signal_History repeat measurement,
# default off); manifest only.
# v1.0.46: pin backup_workbook 1.5.0 (WP-0 local export copy for the DQ audit,
# default unset); manifest only.
# v1.0.47: pin run_dashboard_sync 6.65.0 and register TFB_WARNINGS_COMPACT (WP-6,
# workflow-scoped value flag; ARMED only on the word enforce).
# v1.0.48: pin data_engine_v2 5.152.0 (WP-3ab publish-boundary tuple seams, default
# off); manifest only.
# v1.0.49: pin data_engine_v2 5.153.0 (WP-2b TFB_SETTLE_UNRESOLVED), run_dashboard_sync
# 6.66.0 (WP-2c TFB_RANK_OVERALL_PAGE) and opportunity_builder 1.25.1 (settle_unresolved
# reader); register TFB_SCORING_SETTLE / TFB_SETTLE_UNRESOLVED / TFB_RANK_OVERALL_PAGE as
# value flags (kill=False; the rank gate workflow-scoped). ARMED: TFB_SCORING_SETTLE on
# observe or enforce (observe already withholds rows); the other two only on enforce. Value
# flags now render SET/DEFAULT from "explicitly set", not from armed (review fix).
# v1.0.50: integrate both reviewed branches, pin repaired modules and expose
# tuple, archive, tracker and audit rollout controls without claiming live activation.
# v1.0.53: pin the verified pool-reconciliation and activation-evidence tools.
# v1.0.52: pin exact approved roster checks and read-only name evidence.
# Source pins do not establish live acceptance.
# v1.0.51: pin the strict decision-surface audit and report mode controls as
# armed only when their production enforce parser is armed.
# v1.0.56 (2026-10-13): pin the NEW scripts/release_decision_feed.py 1.0.0 (review
# blocker 1 / P0-1 / owner decision D1: the audited release step that may return
# the decision feed to EXECUTABLE) and register its two gates, TFB_DECISION_RELEASE
# and TFB_DECISION_RELEASE_KILL, as WORKFLOW-SCOPED bool flags with kill=False.
# WHY workflow-scoped: both live only in the env of the dispatch-only
# release_decision_feed.yml; this shell cannot observe them. WHY kill=False for
# the KILL flag: unset is its safe default (no kill), so scoring an unset kill as
# a disarmed protection would be a permanent false DRIFT. No verifier logic changed.
# v1.0.56 extended (2026-10-13, Codex P1 on PR #763, same unreleased 1.0.56):
# re-pin release_decision_feed 1.0.0 -> 1.1.0 (writer-start supersede mode),
# run_daily_brief 1.18.0 -> 1.18.1 and send_digest 2.1.0 -> 2.1.1 (release
# expires= enforced in the age-blind consumers). tfb_acceptance is not pinned
# here. Pins only; no verifier logic changed.
# v1.0.57 (2026-10-13) WHY: pin portfolio_actions 1.15.1->1.16.0 (P0-6
# research view behind TFB_PF_RESEARCH_VIEW, default off = v1.15.1 output
# except the version string). Manifest pin only; no verifier logic changed.
# TFB_PF_RESEARCH_VIEW is deliberately NOT added to FLAGS, following the
# existing portfolio mode gates (TFB_PF_DD_EXIT, TFB_PF_ADD_LOSER_VETO,
# TFB_PF_CONFIRM_SESSION), which are also unregistered. Stacked on 1.0.56 (P0-1).
# v1.0.57 extended (2026-10-13, same unreleased 1.0.57): pin main
# APP_ENTRY_VERSION 8.14.3 -> 8.14.4 (/health pf_gates lists
# TFB_PF_RESEARCH_VIEW). Pin only; no verifier logic changed.
# v1.0.58 (2026-10-13) WHY: register the NEW scripts/render_env_contract.py
# 1.0.0 in SCRIPTS (Build Spec H-8: it writes docs/render_env_contract.md, the
# Render ENV contract, from the code by AST). New versioned scripts are pinned
# here (precedent: flag_registry, the other static doc generator), so the
# verifier can show which generator the pod carries. Import-safe for
# check_scripts: stdlib only, no module-level work, main() behind __main__.
# No FLAGS entry and no verifier logic changed. Stacked on 1.0.57 (P0-6).
# v1.0.59 (2026-10-13) WHY: pin main APP_ENTRY_VERSION 8.14.4 -> 8.14.5
# (SECURITY: the global auth wall exempts probe/meta paths on the ASGI scope
# path the router matches, not on the Host-derived request.url.path, so a
# crafted Host such as "x/health?x=" no longer passes the wall). Pin only;
# no FLAGS entry and no verifier logic changed. TFB_GLOBAL_AUTH_ENFORCE keeps
# its meaning. Stacked on 1.0.58 (H-8).
# v1.0.60 (2026-10-13) WHY: pin advanced_analysis 4.18.1 -> 4.18.2 and
# analysis_sheet_rows 4.8.3 -> 4.8.4 (SECURITY follow-up to main 8.14.5: the
# route-layer auth reads the ASGI scope path, not the Host-derived
# request.url.path, so a crafted Host no longer passes it when
# TFB_GLOBAL_AUTH_ENFORCE is falsy). investment_advisor 2.18.1, config route
# 5.9.1, enriched_quote 8.5.2 and core.config 5.8.1 carry the same fix and
# are not in MODULES. Pins only; no FLAGS entry and no verifier logic
# changed. Stacked on 1.0.59.
# v1.0.61 (2026-10-14): pin the Top-10 KPI label compatibility readers.
# Manifest pins only; no release, funding or environment gate changes.
# 2026-10-21 (manifest pins only; SCRIPT_VERSION left unchanged so it does not
# collide with the open PR #809 bump): main APP_ENTRY_VERSION 8.14.5 -> 8.14.6
# (the auth wall stops answering 401 for downstream errors),
# run_dashboard_sync 6.70.0 -> 6.70.2 (KLG-READ from PR #809 + STAMP-RETRY) and
# data_engine_v2 5.154.0 -> 5.155.0 (PR #809 subunit-safe portfolio weight FX);
# FLAGS declares TFB_SR_THREAD_LOCAL_SERVICE. No verifier logic changed.
# 2026-10-28 (D2, same rule): eodhd_provider 4.18.5 -> 4.19.0 and
# data_engine_v2 5.158.0 -> 5.159.0 (TFB_EODHD_ANALYST_TARGET: the EODHD
# analyst target through the fundamentals fallback and the fund cache,
# default off); FLAGS declares the flag. No verifier logic changed.
# 2026-10-28 (same rule): data_engine_v2 5.159.0 -> 5.159.1 (the fund-cache
# hit gate also runs on the 12M forecast; Codex review on #865).
# 2026-10-28 (same rule): data_engine_v2 5.159.1 -> 5.159.2 and normalize
# 5.7.0 -> 5.7.1 (the BB-1 name rescue accepts the verified Yahoo alias it
# requested; Commodities_FX name coverage). No verifier logic changed.
# 2026-11-10 (same rule): run_dashboard_sync 6.71.0 -> 6.72.0 (STAMP-REPAIR,
# default off).
# 2026-10-29 (same rule): run_dashboard_sync 6.70.2 -> 6.71.0 (FW2-STALE-PE,
# TFB_SYNC_FW2_STALE_PE, default off: a row FW-2 would strip for a mildly
# stale P/E keeps its fresh quote with P/E and EPS cleared once its last-good
# row witnesses the instrument). Workflow-scoped like TFB_SYNC_COH_HK_*, so
# FLAGS is unchanged. No verifier logic changed.
# 2026-10-22 (F-7 v2 / v2b, Codex review on #818; SCRIPT_VERSION left unchanged
# while #817 / #818 are open): data_engine_v2 pinned 5.158.0, and FLAGS declares
# TFB_SCORING_SETTLE_PAGES as a Render-scoped value flag beside
# TFB_SCORING_SETTLE, so --strict shows whether enforce settles every market
# (unset / all) or a configured subset. No verifier logic changed.
SCRIPT_VERSION = "1.0.61"  # v1.0.49 (2026-10-11) - pins data_engine_v2 5.152.0->5.153.0, run_dashboard_sync 6.65.0->6.66.0, opportunity_builder 1.25.0->1.25.1 (WP-2bc) and registers three mode flags (TFB_SCORING_SETTLE armed on observe or enforce; TFB_SETTLE_UNRESOLVED and TFB_RANK_OVERALL_PAGE only on enforce) and renders every value flag SET/DEFAULT from whether it is explicitly set (_explicitly_set), so an observe word is never shown as the default; routes/analysis_sheet_rows 4.8.2 is not a pinned module.  # v1.0.48 (2026-10-11) - MANIFEST PIN ONLY: data_engine_v2 5.151.9->5.152.0 (WP-3ab publish-boundary tuple seams: 12M ceiling for keep-last-good targets + noise-class ROI release behind TFB_ROI12_SOFTCAP_GATE / TFB_TUPLE_NOISE_RELEASE, default off = byte-identical; the two new engine mode gates are deliberately NOT registered here yet, like the four existing ones - one verifier hygiene pass later); no verifier logic changed.  # v1.0.47 (2026-10-11) - pin run_dashboard_sync 6.64.14->6.65.0 (WP-6 TFB_WARNINGS_COMPACT Warnings compaction at the market-page write seam, default off) and register TFB_WARNINGS_COMPACT as a workflow-scoped value flag whose only ARMED word is enforce (one exact-word branch mirroring the TFB_SYNC_NAME_DEDUP_MODE precedent; no other verifier logic changed).  # v1.0.46 (2026-10-11) - MANIFEST PIN ONLY: backup_workbook 1.4.0->1.5.0 (WP-0: TFB_BACKUP_LOCAL_COPY local export copy for the same-job DQ audit, default unset = v1.4.0 behaviour; scripts/tfb_workbook_dq_audit.py v1.0.0 deliberately NOT pinned, precedent tfb_export_audit); no verifier logic changed.  # v1.0.45 (2026-10-11) - MANIFEST PIN ONLY: track_performance 6.43.0->6.44.0 (WP-7: P-191 Signal_History same-day repeat measurement behind TRACK_DEDUP_SIGNAL_HISTORY, default off; AST inventory 0 removed, +4 added: _dedup_signal_mode, _dedup_signal_measure, _dedup_signal_token, SignalHistoryStore.load_key_column); no verifier logic changed.  # v1.0.32 (2026-10-06) - MANIFEST PIN ONLY: opportunity_builder 1.23.2, top10_selector 4.31.2, and run_dashboard_sync 6.64.2; no verifier logic changed. v1.0.30 (2026-10-06) - pin top10_selector 4.31.0->4.31.1 for the BC-3 memoryless-admission safety fix; no verifier logic changed. v1.0.29 (2026-10-06) - MANIFEST RE-SYNC, no logic touched, FOURTEEN pins, and the last one that should ever need doing by hand. A full pin-vs-HEAD sweep found this manifest stale on 14 of 27 entries: compliance_gate 1.0.1->1.1.0, scoring 5.11.1->5.11.2, enriched_quote 4.10.0->4.11.0, opportunity_builder 1.15.1->1.23.0, portfolio_actions 1.9.0->1.14.0, top10_selector 4.29.0->4.31.0, yahoo_chart_provider 8.13.0->8.15.0, data_engine_v2 5.133.0->5.151.0, run_shadow_board 1.2.0->1.5.0, run_weekly_brief 1.0.2->1.0.3, run_shadow_scorer 1.6.0->1.9.2, track_performance 6.34.0->6.42.0, run_dashboard_sync 6.46.0->6.64.0, send_digest 2.0.0->2.1.0 - so under this file's own v1.0.10 rule every drift report it produced has been fiction on the decision layer for weeks. EVIDENCE STANDARD, STATED HONESTLY per the v1.0.21 convention: these are HEAD-verified re-syncs (pin == source constant, read by AST literal from the working tree at branch claude/tfb-review-2026-10-06), NOT per-module behavioural diffs - the weaker standard, recorded rather than implied. THE REAL CHANGE IS NOT THIS PIN: v1.0.17 through v1.0.28 are nine consecutive apologies for forgetting a pin ("MY OMISSION, AND THE THIRD TIME"), so the loop is now closed mechanically instead of by diligence - tests/test_verify_manifest_pins.py reads every pinned constant out of the source by AST and asserts it equals the manifest, and it is in the BLOCKING ci.yml lean-unit job (v1.0.6). The next person who bumps a module and forgets the pin gets a red test on the push instead of a wrong VERDICT on the pod weeks later. Proven to fail: an injected stale pin prints "track performance (scripts/track_performance.py): manifest 6.34.0 != source 6.42.0" and exits 1. No production behaviour touched by this pin.   # v1.0.28 (2026-08-27) - MANIFEST RE-SYNC, no logic touched, TWELVE pins. The 2026-08-27 morning session proved live drift the hard way (board meta: builder 1.14.0 while HEAD carries 1.15.1), and a full pin-vs-HEAD sweep found this manifest stale on 12 of 27 entries - under the v1.0.10 rule every drift report here has been fiction for weeks. Pinned to repo-HEAD constants, each read by AST literal from the live main tree (codeload main, 2026-08-27): scoring 5.11.0->5.11.1, opportunity_builder 1.9.0->1.15.1, portfolio_actions 1.7.3->1.9.0, routes.advanced_analysis 4.14.1->4.16.0, top10_selector 4.25.0->4.29.0, yahoo_chart_provider 8.11.0->8.13.0, data_engine_v2 5.119.0->5.133.0, run_shadow_scorer 1.5.0->1.6.0, track_performance 6.32.0->6.34.0, run_dashboard_sync 6.29.0->6.45.0, run_daily_brief 1.16.0->1.17.1, send_digest 1.2.1->2.0.0. EVIDENCE STANDARD, STATED HONESTLY per the v1.0.21 convention: these are HEAD-verified re-syncs (pin == source constant at HEAD), NOT per-module behavioural diffs - the weaker standard, recorded rather than implied otherwise. Two pins carry known deploy state: run_dashboard_sync 6.45.0 was live-verified this morning (sha8 3433f62f + v6.45.0 guard tags in the overnight run log); opportunity_builder 1.15.1 is HEAD while the DEPLOYED pod reports 1.14.0 - after this pin the verifier will correctly report the builder BEHIND until Render redeploys, which is the manifest doing its job (v1.0.18 precedent) and is the standing red that operationalises the drift found today. PENDING NEXT PIN, declared now: run_dashboard_sync 6.46.0 (status-timestamp offset fix) is built and staged, commit gated on the 2026-08-28 hold verdict; bump this pin in the same commit. AMENDED 2026-08-28 pre-commit: 6.46.0 is now live on main (stamps carry v6.46.0 + offset, run 33121085275), so the pin is executed in this same delivery; entry retained for the audit trail.   # v1.0.27 (2026-07-27) — MANIFEST PIN ONLY, no logic touched. MY OMISSION, AND THE THIRD TIME: I bumped three scripts in this session and pinned none of them, so the first --strict run reported DRIFT on code I had built myself hours earlier. v1.0.18 records the same mistake ("two modules had advanced that day and I bumped only one") and v1.0.20 records it again ("the exact v1.0.17 failure repeated"). Pinned: run_shadow_board 1.1.3 -> 1.2.0 (regime history append to Regime_History; the reading was computed every run and overwritten every run, and cannot be backfilled), track_performance 6.30.0 -> 6.32.0 (entry-price sanity gate + placeholder-row rejection, after 24 live Performance_Log records were found built from fail-soft placeholder rows), pit_snapshot 1.0.1 -> 1.1.0 (harvest oracle admitting bare US tickers — NTES, 40.3% of the book, had never once been archived — plus the 8-field diagnostic block). EVIDENCE STANDARD, UNIFORM AND STRONG for all three, unlike the v1.0.25 batch: each was built in this session from the live blob and verified to the full bar — py_compile PASS, AST inventory diff with ZERO removals, the file's own offline selftest re-run green (6/6, 20/20, 15/15 on the deployed pod), and a behavioural harness proving both the fix and its kill-switch reproducing the prior version. No production behaviour touched by this pin. # v1.0.26 (2026-07-27) — UNWIRED-MODULE DETECTION. `[ ok ]` has always meant "imports and version matches", never "is used". core/quality_gates.py v1.0.1 carries 161 lines of its own tests and ZERO production callers, and this verifier reported it green: a fully green verdict sitting on inert code. check_wiring() counts inbound references across core/routes/scripts/integrations, excluding the module itself, tests/ (a test is not a consumer — that is exactly how quality_gates hid), and this verifier (naming a module in a manifest is not using it). An UNDECLARED unwired module degrades the verdict to DRIFT; DECLARED_UNWIRED records the ones parked deliberately, printed with their reason and not scored — the same contract as v1.0.25 DECLARED_DISARMS, so a module can be parked by DECISION but never by forgetting. Fail-soft: any error in the tree walk returns [] and the section is simply not printed, because a verifier that dies on an optional diagnostic is worse than one without it. No production behaviour touched. # v1.0.25 (2026-07-27) — MANIFEST RE-SYNC + DECLARED DISARMS. (A) PINS, all five AHEAD (deployed code the manifest never caught up with, the exact v1.0.21 failure mode): opportunity_builder 1.8.0 -> 1.9.0, portfolio_actions 1.7.1 -> 1.7.3, run_shadow_scorer 1.4.0 -> 1.5.0, track_performance 6.29.0 -> 6.30.0, run_dashboard_sync 6.28.0 -> 6.29.0. EVIDENCE STANDARD, STATED PER PIN because it is NOT uniform: portfolio_actions 1.7.3 was built in this session from the live 1.7.2 blob and verified to the full bar — py_compile PASS, AST inventory 68 -> 68 with ZERO removals and ZERO additions, and a 7-case behavioural harness proving the sukuk exemption fires, that TFB_PA_PROTECT_SUKUK=0 reproduces 1.7.2 output identically, that an omitted cand argument reproduces v1.5.1 verbatim, that the NTES cap trim is preserved and identically sized, that the sector-cap branch is untouched, and that an unavailable compliance_gate fails open. The other four could NOT be diffed — their prior blobs were not retrieved — so they are pinned under the weaker v1.0.5/v1.0.10 "live-verified re-sync" standard: each was read as AHEAD by the live --strict run of 2026-07-27 and has been serving production. Recording the weaker standard rather than implying a diff I did not run. (B) DECLARED_DISARMS: TFB_COMPLIANCE_SURFACE_GATE and TFB_EXIT_BY_RULE_GATE were disarmed by operator decision on 2026-07-27. v1.0.11 correctly scores a disarmed kill-switch as DRIFT, but a DELIBERATE disarm scored as drift forever blinds the operator by the opposite route to the one v1.0.11 guards against — a permanently red verifier is one nobody reads, and the next ACCIDENTAL disarm would land invisibly among the standing complaints. Declared disarms are now printed in their own section with the authorising decision and date, and do not degrade the verdict. They can never become silent: deleting the registry entry restores DRIFT scoring immediately. No production behaviour touched. # v1.0.24 (2026-07-26) — MANIFEST PIN ONLY, no logic touched. run_daily_brief 1.15.1 -> 1.16.0 (PRESENTATION ONLY: execution levels surfaced from columns already on the sheet, Note column un-truncated via wrapping Paragraphs, "NEW BUYS" KPI replaced by ACTIONS TODAY). Verified before bumping: AST diff shows ZERO removals (3 added: _brief_levels_enabled, _lvl, _wrap) and no selection, ranking, gating or exclusion path is touched — both layouts render from one model and TFB_BRIEF_LEVELS=0 restores v1.15.1 exactly. # v1.0.23 (2026-07-26) — MANIFEST PIN ONLY, no logic touched. refresh_shariah_authority 1.1.0 -> 1.2.0. Run #2 exited 0 with only a ::warning:: after finding an empty upload tab, so a QUARTERLY-cron job that refreshed nothing showed a green tick while the live snapshot sat 117/120 days old and heading for FAIL_CLOSED — a refresh that can report success without refreshing manufactures confidence. v1.2.0 escalates NO_SOURCE to exit 3 + ::error:: once the published snapshot is within the alert window of the reader max age, and stays quiet while the runway is comfortable. Verified before bumping: AST diff shows ZERO removals (4 added) and every parse/status-map/hash/publication path is byte-identical. # v1.0.22 (2026-07-26) — MANIFEST PIN ONLY, no logic touched. backup_workbook 1.0.0 -> 1.4.0 (pluggable destination + GCS backend, after Drive proved architecturally impossible for a service account: storageQuotaExceeded) (self-diagnosing auth + Drive-id normalisation, after Actions run #6 failed with a 404 whose error text could not name the service account because the CI credential branch never stamped it). Verified before bumping: AST diff shows ZERO function or class removals (2 added: _creds_email, _drive_id) and export_xlsx / drive_upload_resumable / drive_list / drive_download / append_run_log / daily_name / _env / _env_int / _session are BYTE-IDENTICAL — the backup, upload and retention paths are untouched; only diagnostics and input normalisation changed. # v1.0.21 (2026-07-26) — MANIFEST RE-SYNC, no logic touched. The first live --strict run after the Wave-B session returned DRIFT on FOUR modules; exactly ONE was real (opportunity builder BEHIND at 1.7.0, an uncommitted build). The other three were AHEAD — deployed code the manifest never caught up with — and a verifier that stays red on its own staleness teaches the operator to ignore it, which is the failure mode this file exists to prevent. Pinned to live truth: core.scoring 5.10.0 -> 5.11.0, core.providers.yahoo_chart_provider 8.10.0 -> 8.11.0, run_dashboard_sync 6.27.0 -> 6.28.0. EVIDENCE STANDARD, STATED PER PIN because it is NOT uniform: yahoo_chart_provider was verified to the usual bar — the 8.10.0 blob was retrieved from history and AST-diffed against live, showing ZERO function and ZERO class removals. scoring and run_dashboard_sync could NOT be diffed: the GitHub API rate-limited before their prior blobs could be fetched, so they are pinned under the weaker v1.0.5/v1.0.10 "live-verified re-sync" standard — each was confirmed to import and py_compile from the live tree with a well-formed AST (125 and 164 functions respectively), and run_dashboard_sync 6.28.0 was reviewed in full earlier in this same session (FW-4b keep-one-per-currency survivor selection) when plan item 1.8 flipped name-dedup to observe. Both have been serving production for days. Recording the weaker standard rather than implying a diff I did not run. # v1.0.20 (2026-07-26) — MANIFEST PIN ONLY, MY OMISSION IN v1.0.19: I bumped five pins that day and left core.analysis.opportunity_builder at 1.7.0 while shipping v1.8.0 (PY-1 blended R/R basis + the global activity screen) for deployment. The moment that build lands the verifier would report DRIFT on a module I built myself — the exact v1.0.17 failure repeated. Pinned to 1.8.0. Verified before bumping: AST diff shows ZERO function removals (4 added: _env_blended_rr_basis, _env_global_activity_screen, _activity_screen_fn, global_activity_verdict) and every decision-path helper byte-identical. # v1.0.19 (2026-07-26) — MANIFEST PIN ONLY, no logic touched. FIVE pins, and TWO of them were ALREADY STALE before this session: run_shadow_scorer sat at 1.2.1 while live main ran 1.3.0 (W-7), and track_performance sat at 6.27.0 while live ran 6.28.0 — the verifier has been reporting fiction on both. Wave B advances them to 1.4.0 / 6.29.0 (S-1 criterion 4 measured and consumed instead of hardcoded "PENDING"). (0) core.shariah_authority 1.0.0 -> 1.1.0 (PY-7: retain-last-good on load failure + max-age fail-closed; the v1.0.0 wipe-on-error deleted every AUTHORITY_FAIL during a transient Sheets outage). (1) core.analysis.top10_selector 4.23.0 -> 4.25.0. NOTE: this pin was ALREADY STALE before today — live main carried 4.24.0 while the manifest still said 4.23.0, so the verifier has been reporting a false verdict on the selector since that build landed; PY-10 (v4.25.0, stability history on the ranking score) is pinned here and the drift closed. (2) core.compliance_gate 1.0.0 -> 1.0.1 (activity-screen plural blind spot: "Cigarettes"/"Casinos & Gaming"/"Brewers"/"Wineries"/"Lotteries" all passed CLEAN behind singular-only word-boundary terms, and "WINER" matched no English word at all, leaving the entire wine family unscreened). Verified before bumping: AST diff shows ZERO function removals and the ONLY change is the _ACTIVITY_BLOCK pattern string — every function body byte-identical. Blast radius verified zero: no caller of activity_screen/model_screen exists in the live decision path; the first consumer is opportunity_builder v1.8.0, default-OFF. Pinned here under the standing v1.0.17 rule: a stale manifest reports a deliberate, evidence-checked deployment as DRIFT, and a wrong VERDICT is the one exception to this file window freeze. # v1.0.18 (2026-07-24) — MANIFEST PIN COMPLETION, no logic touched. MY ERROR IN v1.0.17: two modules had advanced that day and I bumped only one. routes.advanced_analysis was left pinned at 4.13.0 while 4.14.1 was already deployed, so the live shell correctly reported DRIFT on a module I had shipped myself hours earlier. Pinned to 4.14.1 here. Verified before bumping: AST diff vs 4.13.0 showed ZERO function removals (90 -> 124, all additive) and all 19 route decorators preserved with none added or removed; the two behaviour changes that shipped armed in the 4.14.0 draft — a Redis-required build lease that would have killed the Top-10 board on any Redis blip, and portfolio off-loop on by default — were re-defaulted to today's behaviour in 4.14.1 before deployment. core.data_engine_v2 stays pinned at 5.119.0: that pin is correct and INTENTIONALLY AHEAD of the deployed 5.118.0, so the verifier keeps reporting the engine as BEHIND until the 5.119.0 upgrade actually lands. That is the manifest doing its job, not a fault. # v1.0.17 (2026-07-24)  # v1.0.17 (2026-07-24) — MANIFEST PIN ONLY, no logic touched. data_engine_v2 advances 5.118.0 -> 5.119.0 (Fix BB: canonical env parsing, bounded batch hydration, thread-safe fundamentals LKG with an identity-compatibility guard, health/stats observability). Verified before bumping: AST diff shows ZERO function or class removals and all 49 decision-related functions — recommendation, investability, scoring, forecast, projection, valuation, ranking, eligibility, Shariah, compliance, risk, target, ROI, confidence and tier logic — are BYTE-IDENTICAL to 5.118.0. Only 14 functions changed, every one of them env parsing, LKG store management, batch hydration, or observability. The author's "no recommendation or numerical-model change" claim is therefore proven, not accepted. This pin is bumped because the verifier's own v1.0.10 rule stands: a stale manifest makes every drift report fiction, and leaving 5.118.0 here would report a deliberate, evidence-checked deployment as DRIFT. That is the one exception to the window freeze on this file — a wrong VERDICT, not a wrong label. # v1.0.16 (2026-07-24)  # v1.0.16 (2026-07-24) — EXTERNAL AUDIT OF v1.0.15, four accepted findings, all REPORTING-ONLY (this script still changes zero production behaviour). (A) MY DEFECT, SHIPPED IN v1.0.15: an EXPLICITLY SET TFB_OPP_MAX_CANDIDATES=0 was scored OUT OF SAFE RANGE, because _range_violation only exempts the UNSET case while the band is 300..2000 and 0 is BOTH the documented code default AND the documented "full pool" value. v1.0.14 fixed unset; the explicitly-set-to-the-default case was one step over and I missed it. _RANGE_FLAGS entries now carry an explicit set of sentinel values that are always legal. (B) BOOLEAN VOCABULARY SPLIT-BRAIN — the audit reported this as a verifier gap; it is worse than that, and it is a PRODUCTION defect the verifier merely made visible. Live grep of main: verifier _ARMED={1,true,yes,on}; run_dashboard_sync _TRUTHY={1,true,yes,y,on}; track_performance _TRUTHY={1,true,yes,y,on,t,enabled,enable}; advanced_analysis carries BOTH {1,true,yes,y,on} AND {1,true,yes}; data_engine_v2 carries THREE different sets. So TFB_X=enabled is ON for track_performance and OFF for advanced_analysis SIMULTANEOUSLY. The naive fix — widen _ARMED to the union — would be actively harmful: it would print ARMED over a flag that half the codebase reads as off, converting a false DRIFT into a false CLEAN. Instead, values inside the union but outside the intersection are now reported AMBIGUOUS and degrade the verdict to DRIFT with the disagreement named. Unifying the production vocabularies is a POST-WINDOW defect (it touches five modules on the hot path). (C) SELFTESTS COULD PASS WITHOUT RUNNING — status was "PASS" if returncode==0, and the SELFTEST marker was only harvested for the summary line, never required. A target that exits 0 without testing anything reported PASS. Marker is now required; returncode 0 with no marker is NO_MARKER, which degrades to DRIFT (not FAIL — the target ran, we just cannot prove it tested). (D) DATA ENGINE WAS UNVERIFIABLE — expected version was "", so check_modules short-circuited to INFO whatever it read. Pinned to 5.118.0 against live main, and the attribute corrected to __version__ (ENGINE_VERSION does not exist in that module; the check was only ever succeeding through the alternate-attribute fallback). ALSO: duplicate "default" key removed from the check_flags record; --strict documented in the usage header; the CLEAN line now states its own scope. AUDIT ITEMS DEFERRED POST-WINDOW, with reasons: subprocess-isolated imports with timeouts (real, but rewriting the import path of the tool we depend on mid-window is the wrong trade); parsing daily_sync.yml for workflow-scoped flags; self-tests for the decision layer (largely answered instead by ci.yml, which now runs the real opportunity_builder and portfolio_actions suites on every push); config/deployment_manifest.json as a shared source; split armed-counts; packaging.version for semantic compare (adds a dependency to solve a problem no current version string has). # v1.0.15 (2026-07-24) — TWO GATE HOLES, both found by live inspection of main, both closed here. (A) DRIFT EXITED 0: main() returned "0 if verdict != FAIL else 1" on BOTH the --json and the text path, so a pipeline that shelled out to this verifier continued happily over BEHIND/AHEAD versions, a disarmed kill-switch, or an out-of-range budget — the verifier said DRIFT and the exit status said proceed. A --strict flag now maps CLEAN=0, DRIFT=2, FAIL=1. It is OPT-IN: without --strict the exit codes are byte-identical to v1.0.14, so no existing caller changes behaviour, and the flag itself is the kill-switch. (B) run_dashboard_sync WAS NOT IN THE MANIFEST AT ALL: the script that writes every market page and My_Portfolio into the production workbook was the one major script whose version this verifier could not see. Added at 6.27.0 (live-verified against main). Import-safety checked before adding: its top-level imports are stdlib+asyncio only (gspread/google/requests are all deferred inside functions), it carries a __main__ guard, and its sole module-level side effect is logging.basicConfig(), which cannot affect this verifier because the verifier prints rather than logs. NOTE for the record: track_performance was NOT missing — it is present at 6.27.0 and matches live. An earlier review claim that the verifier "expects 6.27 while the file shows 6.18" confused the stale module DOCSTRING with the runtime SCRIPT_VERSION constant; the constant is correct and so is this manifest. # v1.0.14 (2026-07-24) — MY BUG, caught by its own first live run: _range_violation was fed the RESOLVED value (env or code default), so an UNSET TFB_OPP_MAX_CANDIDATES resolved to its legitimate default 0 ("no clamp") and printed OUT OF RANGE, forcing a permanent false DRIFT. A verifier that cries wolf is worse than none. The range check now sees the RAW env only: unset => code default governs => no violation, exactly as the v1.0.13 docstring promised. # v1.0.13 (2026-07-24) — MY OWN BUG, caught in review: the v1.0.8/1.0.11 edits appended the new value flags with a str.replace anchored on a token that ends BOTH _VALUE_FLAGS and _WORKFLOW_SCOPED, so seven RENDER-scoped flags (the three rule lists + the four numeric budgets) were silently filed as workflow-only and printed "GH-ENV — NOT visible from this shell" instead of being read from the live process. That is the exact class of fiction this verifier exists to prevent — and it is why TFB_EXIT_BY_RULE_EXTRA looked workflow-scoped on 2026-07-22. _WORKFLOW_SCOPED is now the genuine four. ALSO: numeric budgets are range-checked (a value outside its safe band is DRIFT, not "SET"); TFB_OPP_BUILD_OFFLOOP + TFB_ADV_ENGINE_CALL_TIMEOUT are marked protection-expected-armed so CLEAN can never print over a disabled 502 guard; route pin 4.12.0->4.13.0. # v1.0.12 (2026-07-24): routes.advanced_analysis 4.11.0->4.12.0 (off-loop opportunity build); FLAGS +TFB_OPP_BUILD_OFFLOOP/_S. # v1.0.11 (2026-07-24, external-review catches): +routes.advanced_analysis 4.11.0 pinned (the layer that owns the edge-timeout guard was unverifiable); TFB_OPP_MAX_CANDIDATES + TFB_OPP_AUDIT_ROWS_MAX moved to _VALUE_FLAGS (a numeric 300/1000 was being read as a boolean and printed "off"); FLAGS += eight live-verified switches never checked (TFB_ADV_ENGINE_CALL_TIMEOUT[_S], TFB_PF_IDENTITY_GATE, TFB_PF_CONFIRM_PERSIST, TFB_PF_VF_CONFLICT_GUARD, TFB_RULE1B_CAPPED_EXIT_GATE, TFB_PA_SUKUK_ASSET_CLASS, TFB_OPP_AUDIT_ROWS_MAX); and a DISARMED KILL-SWITCH now degrades the verdict to DRIFT instead of printing CLEAN over an unprotected system. pa pin 1.7.0->1.7.1. # v1.0.10 (2026-07-24): MANIFEST RE-SYNC after two unattended build days — a stale manifest makes every drift report fiction. Live-verified pins: opportunity_builder 1.5.0->1.7.0, portfolio_actions 1.4.0->1.7.0 (PRECEDENCE), run_daily_brief 1.13.0->1.15.1, run_calendar_sync 1.1.0->1.1.1. FLAGS += the five builder/pa switches shipped since v1.0.9 and never checked: TFB_OPP_PREGATE_ORDER, TFB_OPP_SELL_CLASS_GATE, TFB_TRIM_BY_RULE_GATE, TFB_PA_PRECEDENCE_GATE (armed kills) + TFB_OPP_MAX_CANDIDATES, TFB_OPP_INVESTABILITY_GATE, TFB_OPP_RANK_BY_ENGINE_ROI (value flags). # v1.0.9 (2026-07-22): +run_daily_brief 1.13.0 + send_digest 1.2.1 (rulebook on all mail surfaces) + run_calendar_sync 1.1.0 (sticky dates), +run_shadow_scorer 1.2.1 (DEF-R _now_riyadh), +pit_snapshot 1.0.1 (harvest ticker-shape guard); # v1.0.8 (2026-07-21 PM): compliance-gate wave — opportunity_builder 1.5.0, +core.analysis.portfolio_actions 1.4.0; FLAGS +TFB_COMPLIANCE_SURFACE_GATE/TFB_ELIGIBILITY_GATE/TFB_EXIT_BY_RULE_GATE (armed kills) +TFB_SHARIAH_FAIL_LIST/TFB_EXIT_BY_RULE_EXTRA/TFB_KSA_FOREIGN_RESTRICTED (value flags); # v1.0.7 (2026-07-21): WINDOW MANIFEST SYNC — the verifier must mirror every live-verified bump or its drift reports are fiction: opportunity_builder 1.4.0 (W-2), run_shadow_scorer 1.2.0 (P0-C), track_performance 6.27.0 (W-1); +core.providers.yahoo_chart_provider 8.10.0 (W-5); SCRIPTS +refresh_shariah_authority 1.1.0, +backup_workbook 1.0.0 (W-4), +pit_snapshot 1.0.0 (W-6); check_scripts gains a __version__ fallback (new scripts use the calendar_sync convention); FLAGS +W-2 freshness family, +scorer honesty pair (workflow-scoped), +TFB_YC_SYMBOL_SKIP, +TFB_SHARIAH_SHEET_ID; v1.0.6 (2026-07-20): +TFB_SR_TRANSIENT_RETRY; v1.0.5: v1.0.5 (2026-07-20): manifest sync — opportunity_builder 1.3.0, portfolio_actions 1.3.0 (live-verified); v1.0.4: +TFB_OPP_REF_CONSERVATIVE (D-12) in FLAGS

# (import path, version attribute, expected version, label)
MODULES: List[Tuple[str, str, str, str]] = [
    ('main', 'APP_ENTRY_VERSION', '8.14.8', 'application route diagnostics'),
    ('core.price_precision', '__version__', '1.0.0', 'price rounding contract'),
    # 2026-12-03 (new module, pinned on arrival): the worker's memory reading for the Top-10 build
    # (advanced_analysis 4.20.0 imports it; TFB_MEM_RELEASE off | observe | on, the code's default observe).
    ('core.mem_probe', '__version__', '1.0.0', 'worker memory probe'),
    ('core.symbols.crypto_identity', '__version__', '1.0.0', 'crypto name vocabulary'),
    ('core.symbols.normalize', '__version__', '5.7.1', 'symbol normalization'),
    ('core.analysis.identity_guard', 'IDENTITY_GUARD_VERSION', '1.3.1', 'surface identity guard'),
    ('core.surface_action_invariants', '__version__', '1.4.2', 'surface unit/action invariants'),
    ('scripts.performance_math', '__version__', '1.0.0', 'pure performance statistics'),

    ("core.compliance_gate", "__version__", "1.1.0", "compliance gate"),
    ("core.shariah_authority", "__version__", "1.1.0", "shariah authority"),
    ("core.corporate_actions", "__version__", "1.0.0", "corporate actions"),
    # v1.0.26: pinned so the orphan is visible at all. Live-verified 1.0.1;
    # it was absent from the manifest entirely, which is WHY it read green.
    ("core.quality_gates", "__version__", "1.0.1", "quality gates"),
    ("core.regime", "__version__", "1.0.0", "regime"),
    ("core.risk_limits", "__version__", "1.0.0", "risk limits"),
    ("core.validation", "__version__", '1.0.1', "validation harness"),
    ("core.regret", "__version__", "1.0.0", "regret ledger"),
    # 2026-11-24 (manifest pin only): 5.11.4 -> 5.11.5 (an explicit percent
    # string is divided once under TFB_LABEL_TRUTH=enforce; legacy otherwise).
    # 2026-12-04: 5.11.5 -> 5.12.0 (SCORING_SCORE_ONLY_FALLBACK=hold: the score-only REDUCE / SELL fallbacks
    # become HOLD; default reduce = 5.11.5).
    ("core.scoring", "__version__", '5.12.0', "scoring"),
    ("core.financial_units", "__version__", "1.0.0", "financial unit contract"),
    ("core.execution_accounting", "__version__", "1.0.1", "offline execution accounting"),
    ("core.portfolio_reconciliation", "__version__", '1.1.0', "portfolio input reconciliation"),
    ("core.sheet_presentation", "__version__", '1.0.2', "sheet presentation"),
    # 2026-12-26 (pin only): 1.0.2 -> 1.0.3 (the census counts the newest price of an exchange that has held no session since).
    ("core.data_validity", "DATA_VALIDITY_VERSION", "1.0.3", "price acquisition evidence"),
    ("core.exchange_sessions", "EXCHANGE_SESSIONS_VERSION", "1.0.0", "exchange sessions"),
    ("integrations.google_sheets_service", "SERVICE_VERSION", "6.2.2", "Sheets publication writer"),
    ("core.enriched_quote", "MODULE_VERSION", "4.11.2", "enriched quote"),
    # 2026-10-27 (A2; manifest pin only, SCRIPT_VERSION unchanged as in the
    # 2026-10-21 note): 1.27.2 -> 1.28.0 (TFB_OPP_RANK_MODE, default legacy).
    # 2026-11-08 (post-mortem item 3; manifest pin only): 1.28.0 -> 1.29.0
    # (TFB_OPP_SIZING_MODE=risk + TFB_OPP_RISK_BUDGET_PCT, default cap).
    # 2026-12-04 (manifest pin only): 1.31.0 -> 1.31.1 [PCT-TEXT] (a percent
    # read from text is a percent; bare numbers keep the old rule).
    ("core.analysis.opportunity_builder", "OPPORTUNITY_BUILDER_VERSION",
     "1.31.1", "opportunity builder"),
    # 2026-10-28 (manifest pin only): 1.17.0 -> 1.17.1 (D1b malformed
    # post-earnings entry is unknown evidence, never dropped).
    ("core.analysis.portfolio_actions", "PORTFOLIO_ACTIONS_VERSION",
     "1.20.1", "portfolio actions"),
    # 2026-12-03 (pin only): 4.19.0 -> 4.20.0 ([MEM] the opportunity endpoint reads the worker's memory per
    # phase into meta.route.memory; no row, decision or builder input changes).
    ("routes.advanced_analysis", "ADVANCED_ANALYSIS_VERSION", "4.20.0",
     "advanced analysis route"),
    # 2026-11-25 (pin only): 4.8.4 -> 4.9.0 (opt-in response_shape=market-objects.v1; default response unchanged).
    ("routes.analysis_sheet_rows", "ANALYSIS_SHEET_ROWS_VERSION", "4.9.0",
     "analysis sheet publication route"),
    ("core.analysis.top10_selector", "TOP10_SELECTOR_VERSION", "4.31.2",
     "top10 selector"),
    ("core.analysis.insights_builder", "INSIGHTS_BUILDER_VERSION", "8.7.2",
     "insights builder"),
    # 2026-12-06 (same rule): yahoo_chart_provider 8.15.1 -> 8.16.0, eodhd_provider 4.20.0 -> 4.21.0 and
    # yahoo_fundamentals_provider 6.9.1 -> 6.10.0 ([DIV-UNITS] each dividend field in its supplier unit
    # behind TFB_DIVIDEND_UNITS, default off = byte-identical).
    ("core.providers.yahoo_chart_provider", "PROVIDER_VERSION", "8.16.0",
     "yahoo chart provider"),
    # 2026-12-05 (same rule): eodhd_provider 4.19.0 -> 4.20.0 (TTM-PERIODS: twelve-month
    # figures over whole quarters or half-years, TFB_EODHD_TTM_STRICT default on).
    ("core.providers.eodhd_provider", "PROVIDER_VERSION", '4.21.0',
     "eodhd provider"),
    ("core.providers.yahoo_fundamentals_provider", "PROVIDER_VERSION", "6.10.0",
     "yahoo fundamentals provider"),
    # 2026-10-27 (A4; manifest pin only, SCRIPT_VERSION unchanged as in the
    # 2026-10-21 note): 1.2.2 -> 1.3.0 (fetch_last_earnings_map, additive).
    # 2026-10-27 (same rule): 1.3.0 -> 1.3.1 (404 batch split, gated).
    # 2026-10-27 (same rule): 1.3.1 -> 1.3.2 (venue batches + EODHD exchange
    # codes for the calendar, both gated).
    # 2026-11-03 (same rule): 1.3.2 -> 1.4.0 (fetch_next_exdiv_detail, additive;
    # its only caller is run_calendar_sync 1.3.0 behind TFB_CAL_DIVIDENDS).
    ("core.providers.calendar_provider", "__version__", "1.6.0",
     "calendar provider"),
    # v1.0.16: was ("ENGINE_VERSION", "") -> always INFO, never enforced. The
    # attribute does not exist in that module (only __version__), so the read
    # was surviving purely on the alternate-attribute fallback.
    # 2026-11-09 (manifest pin only): 5.159.2 -> 5.160.0 ([EVIDENCE-COHORT]:
    # TFB_EVIDENCE_GATE off|observe|enforce + TFB_EVIDENCE_DEMOTE_COHORTS,
    # default off = byte-identical; owner hit-rate review of 9 Nov).
    # 2026-11-21 (manifest pin only): 5.160.0 -> 5.161.0 ([MARKET-HOLD] +
    # [SELECTION]: TFB_MARKET_GATE / TFB_SELECTION_GATE off|observe|enforce,
    # default off = byte-identical; owner hit-rate request of 21 Nov).
    # 2026-11-23 (manifest pin only): 5.161.0 -> 5.162.0 ([GATE-EVIDENCE]:
    # TFB_GATE_EVIDENCE off|observe|enforce, UNSET = observe (tags only); INVEST
    # needs a BUY-family reco, a positive forecast and a risk reading; the
    # reliability penalties read one warning tag at a time; audit of 23 Nov).
    # 2026-11-24 (manifest pin only): 5.162.0 -> 5.163.0 ([LABEL-TRUTH]:
    # TFB_LABEL_TRUTH off|observe|enforce, unset = observe tags only - the
    # scored horizon on the row, one percent division, the leverage label on
    # ratio D/E, float not borrowed from outstanding shares, Country as text).
    # 2026-11-24 (manifest pin only): 5.163.0 -> 5.164.0 ([LABEL-TRUTH] the leverage label leaves lenders out:
    # a finance sector or a mortgage REIT / mortgage finance industry is never flagged by the D/E ratio rule).
    # 2026-11-25 (manifest pin only): 5.164.0 -> 5.165.0 ([HOLD-PROSE] a HOLD row no longer says "scale in":
    # the post-gate HOLD owns the reason and sizing hint; the pre-gate text stays, labelled).
    # 2026-12-05 (manifest pin only): 5.165.0 -> 5.166.0 ([FUND-OF-RECORD] one source of record per fundamentals
    # field, observe only; TFB_FUND_OF_RECORD default off).
    # 2026-12-06 (manifest pin only): 5.166.0 -> 5.167.0 ([DIV-UNITS] dividend yield and payout ratio in one
    # unit: provider unit tags carried for landed fields, fund-LKG stamp; TFB_DIVIDEND_UNITS default off).
    # 2026-12-10 (manifest pin only): 5.168.0 -> 5.169.0 ([FUND-SPREAD] the fundamentals cache window is spread
    # over the symbols so they do not all come due in one sync; TFB_EODHD_FUND_CACHE_SPREAD_PCT default 0 = off).
    # 2026-12-19 (manifest pin only): 5.169.1 -> 5.170.0 ([V6-RECEIPT] producer receipt hooks: one ContextVar
    # read per scorer call, cache hit and single-flight join; inert unless a request opts in; default off).
    ("core.data_engine_v2", "__version__", "5.170.0", "data engine"),
    # 2026-11-21 (manifest pin only): NEW 1.0.0 - the live condition of the
    # US / Saudi / European / Japanese / Hong Kong markets, read only by the
    # engine's [MARKET-HOLD] tier (stdlib only; reads nothing at import).
    # 2026-11-22 (manifest pin only): 1.0.0 -> 1.0.1 (state() warms the read and
    # reports it; the browser User-Agent of yahoo_chart_provider).
    ("core.market_condition", "__version__", "1.0.2", "market condition"),
    # 2026-11-26 (new module, pinned on arrival): the cash offers standing on listed shares
    # (config/corporate_offers.json), read by the Exit Plan and the Today Action Plan (stdlib only).
    ("core.corporate_offers", "__version__", "1.0.0", "corporate offers"),
    # 2026-12-19 (new module, pinned on arrival): score v6 producer receipts (contract of 19 Dec 2026, PR1):
    # the signed batch receipt of an opted-in /v1/analysis/sheet-rows request; default off (stdlib only).
    # routes.analysis_sheet_rows keeps 4.9.0: its version string is in every response, and the registered
    # identity tests require legacy responses byte for byte.
    ("core.producer_receipt", "__version__", "1.0.0", "producer receipt"),
]

# scripts are checked by SCRIPT_VERSION via a light import
SCRIPTS: List[Tuple[str, str, str]] = [
    ("workflow_activation_receipt", "1.0.1", "non-secret DQ/tracker execution receipts"),
    ("run_inline_page_recovery", "1.2.1", "recovery with child write-receipt retention"),
    ("approved_universe_scope", "1.0.1", "approved exact physical roster membership"),
    # 2026-12-05 (pin only): 1.3.3 -> 1.3.4 (the printed and uploaded report is public_payload(): no holding symbol;
    # payload(), rules, verdicts and exit codes unchanged).
    # 2026-12-09 (pin only): 1.3.4 -> 1.3.5 (a read that timed out, or met the busy workbook's 404, is waited out too).
    # 2026-12-11 (pin only): 1.3.5 -> 1.3.6 (the public form counts a holding that stands twice on the page).
    ("audit_full_refresh_coverage", "1.4.0", "read-only full row coverage audit"),
    # 2026-10-28 (audit; pin only, SCRIPT_VERSION unchanged): 1.3.3 -> 1.3.4
    # (the FEED banner detail keeps up to 1,000 characters).
    # 2026-12-11 (pin only): 1.3.6 -> 1.3.7 (no example from the portfolio page in the public report).
    ("validate_dashboard", "1.3.7", "scoped literal contract and native cockpit validation"),   # 2026-12-09: v1.3.6 a read the busy workbook did not answer is waited out
    ("name_identity_evidence", "1.0.0", "read-only current listing evidence"),
    # 2026-12-09 (pin only): 1.3.2 -> 1.3.3 (every live read waits out a passing Sheets fault, as the coverage audit).
    ("audit_decision_surface_freshness", "1.4.0", "read-only decision surface audit"),
    ("tfb_workbook_dq_audit", "1.0.4", "nightly offline workbook DQ audit"),
    ("compare_broker_observation", "1.0.0", "offline research observation comparison; no funding certificate"),
    ('tfb_capture_evidence', '1.0.0', 'private offline custodian capture'),
    ('repair_pit_legacy_rows', '1.0.0', 'bounded operator PIT repair'),
    # 2026-11-27 (pin only): 1.2.2 -> 1.2.3 (row counts held to the sync's receipt; lateness to the dispatcher).
    ('tfb_export_audit', '1.2.3', 'offline export audit'),
    ('calibration_report', '1.0.1', 'offline calibration evidence'),
    ('audit_workbook', '1.2.1', 'read-only workbook audit'),
    ('flag_registry', '1.0.0', 'static flag inventory'),
    ('render_env_contract', '1.0.0', 'static Render ENV contract (H-8)'),

    ("tfb_import_executions", "1.0.0", "offline execution replay"),
    ("tfb_reconcile_portfolio", "1.0.0", "read-only portfolio reconciliation"),
    # 2026-12-09 (pin only): 1.2.0 -> 1.2.1 (an audit that ended on a fatal is named in the log).
    # 2026-12-11 (pin only): 1.2.1 -> 1.2.2 (the verdict stores the coverage audit in its public form).
    ("finalize_decision_publication", "1.3.0", "final decision-publication acceptance"),
    # 2026-10-29 (pin only, SCRIPT_VERSION unchanged): 1.2.0 -> 1.3.0 (render settle,
    # TFB_RELEASE_RENDER_SETTLE default off; 1.2.1 is claimed by open PR #831).
    # 2026-11-03 (pin only, SCRIPT_VERSION unchanged): 1.3.0 -> 1.4.0 (render hold,
    # vars.TFB_RELEASE_RENDER_HOLD default off; workflow-scoped, never on Render;
    # 1.3.1 is claimed by open PR #831).
    # 2026-11-23 (pin only): 1.4.2 -> 1.4.3 (a quota answer on the key-block read is tried a second time).
    # 2026-12-09 (pin only): 1.4.3 -> 1.4.4 (the [RELEASE-DIAG] line for an audit that ended on a fatal).
    # 2026-12-11 (pin only): 1.4.4 -> 1.5.0 (a scheduled slot with nothing to release ends green; the log names what failed).
    # 2026-12-12: 1.5.0 -> 1.5.1 (a read that gets no answer is tried twice more, after 30 s and 60 s).
    ("release_decision_feed", "1.6.1", "gated audited decision-feed release (P0-1)"),
    ("intraday_quote_refresh", "1.0.5", "witnessed partial quote refresh"),
    ("run_shadow_board", "1.6.1", "shadow board"),
    # 2026-10-29 (pin only, SCRIPT_VERSION unchanged): NEW scripts/await_cockpit_receipts.py
    # 1.0.0 - release_after_sync.yml's read-only wait + one release dispatch
    # (TFB_RELEASE_AFTER_SYNC, default off; workflow-scoped, never on Render).
    # 2026-11-02 (pin only, SCRIPT_VERSION unchanged): 1.0.0 -> 1.1.0 (--wait-only,
    # the sync-render handshake before the final and freshness audits;
    # vars.TFB_SYNC_AWAIT_RENDER, default off; workflow-scoped, never on Render).
    # 2026-11-03 (pin only, SCRIPT_VERSION unchanged): 1.1.0 -> 1.2.0 (the release's
    # own classify_prior for an older run's veto; vars.TFB_RELEASE_AFTER_SYNC_PRIOR,
    # default strict; workflow-scoped, never on Render).
    ("await_cockpit_receipts", "1.4.0", "after-sync release dispatch (read-only wait)"),
    ("run_weekly_brief", "1.0.3", "weekly brief"),
    # 2026-11-27 (pin only): 1.9.7 -> 1.9.8 ([S1-SIGNIFICANCE], observe: a PASS says whether its net alpha could be chance).
    ("run_shadow_scorer", "1.9.8", "shadow scorer"),
    # 2026-10-21 (daily; manifest pin only, SCRIPT_VERSION unchanged as in the
    # 2026-10-21 note above): 6.45.0 -> 6.47.0 (TRACK_HIST_TARGET_CLOSE, default off).
    # 2026-10-22: merged onto main's 6.46.0 pin (#816), so 6.46.0 -> 6.47.0.
    # 2026-10-25: 6.50.0 [LOG-READ] Performance_Log read precision
    # (TRACK_LOG_UNFORMATTED_READ, default off; pin only).
    # 2026-11-02: 6.53.0 [ARCHIVE-BAR + DUE-ONLY] historical close from the
    # BigQuery bar archive (TRACK_HIST_CLOSE_SOURCE, default yfinance) and
    # due-only audit pricing (TRACK_AUDIT_DUE_ONLY, default 0); 6.51.0 and
    # 6.52.0 are claimed by open PRs #845 / #857 (pin only).
    # 2026-12-11 (pin only): 6.55.1 -> 6.56.0 [LEDGER-MASK] (the public log names no lot of the ledger).
    ("track_performance", "6.56.0", "track performance"),
    # v1.0.15: the production workbook writer — every market page and the
    # My_Portfolio rebuild pass through this script. Verified import-safe
    # (stdlib+asyncio at module level) before being added here.
    # 2026-12-09 (pin only): 6.74.0 -> 6.75.0 (the report's summary carries readiness_committed; observability only).
    # 2026-12-11 (pin only): 6.75.0 -> 6.76.0 (the portfolio leg prints "[holding]" for what the page holds
    # and can clear the rows left under a shorter block; the market pages are untouched).
    ("run_dashboard_sync", "6.76.2", "dashboard sync"),
    ("refresh_shariah_authority", "1.2.0", "shariah refresh"),
    ("backup_workbook", "1.5.1", "workbook backup"),
    ("pit_snapshot", "1.1.1", "pit snapshot"),
    # 2026-10-27 (A4 part 2; pin only, SCRIPT_VERSION unchanged): 1.18.1 -> 1.19.0
    # (a post-earnings-tagged seat is held back from the picks and named).
    # 2026-10-28 (audit; pin only): 1.19.0 -> 1.20.0 (send-time label and
    # session hours from the IANA zones).
    ("run_daily_brief", "1.20.1", "daily brief"),
    # 2026-12-05 (pin only): 2.1.2 -> 2.1.3 (no portfolio symbol in the public run log; the e-mail is unchanged).
    ("send_digest", "2.1.3", "digest"),
    # 2026-10-27 (A4; pin only): 1.1.4 -> 1.2.0 (TFB_CAL_LAST_REPORT, default off).
    # 2026-11-03 (pin only, SCRIPT_VERSION unchanged): 1.2.0 -> 1.3.0 (the
    # Dividend_Events tab behind vars.TFB_CAL_DIVIDENDS, default off;
    # workflow-scoped, never on Render).
    # 2026-12-06 (pin only): 1.3.1 -> 1.3.2 (no holding in the public job log: yfinance's own error lines off,
    # the calendar provider's rejected codes printed as a count; the tab is unchanged).
    # 2026-12-23 (pin only): 1.3.2 -> 1.3.3 (a run whose provider gave nothing says so on the rows it carries; daily_plan 1.38.0 reads it).
    ("run_calendar_sync", "1.3.7", "calendar sync"),
    # 2026-10-27 (C8 Phase 1; pin only): the read-only BigQuery archive.
    # 2026-11-26 (pin only): 1.1.0 -> 1.2.0 (the _News_LLM tab, the language
    # model's reading of the news gate's headlines).
    # 2026-12-12: 1.2.0 -> 1.3.0 (a tab the workbook did not answer is read again; bounded waiting budget).
    # 2026-12-22: 1.3.0 -> 1.4.0 (one appended row says when each market page's load finished; its failure is a warning).
    # 2026-12-22: 1.4.0 -> 1.4.1 (on a weekly entry's day the capture from before the open is not replaced after it).
    ("archive_to_bigquery", "1.4.1", "bigquery archive"),
    # 2026-10-29 (C8 Phase 2; pin only, SCRIPT_VERSION unchanged): NEW
    # scripts/apply_bq_views.py, the typed Looker views over the archive.
    # 2026-10-29 (C8 Phase 2b, same rule): 1.0.0 -> 1.1.0 (table functions and
    # the market_series_daily source for the global markets page), plus NEW
    # scripts/archive_market_series.py, the daily bars of the reference markets.
    # 2026-11-08 (manifest pin only): 1.5.0 -> 1.6.0 (v_signal_edge_daily and
    # v_signal_edge) -> 1.7.0 (total-return engine, v_outcome_excess, the
    # regime views); research views, nothing live reads them.
    # 2026-11-21 (manifest pin only): 1.17.0 -> 1.18.0 (v_market_condition, v_market_rank, v_market_trial,
    # v_market_trial_summary - the condition of every market, observe only; three-digit file numbers).
    # 2026-11-21 (manifest pin only): 1.18.0 -> 1.19.0 (v_ready_list, v_ready_trial - the ready list and its
    # scorecard on the names, observe only).
    # 2026-11-21 (manifest pin only): 1.19.0 -> 1.20.0 (v_market_news, v_people_news, v_news_trial,
    # v_news_trial_summary - the news by market and by person and its scorecard, observe only).
    # 2026-11-21 (manifest pin only): 1.20.0 -> 1.21.0 (v_event_calendar, v_event_reactions, v_event_scenarios,
    # v_event_trial, v_event_trial_summary - the forward event scenarios and their scorecard, observe only).
    # 2026-11-22 (manifest pin only): 1.21.0 -> 1.22.0 (v_learning_scorecard - ten rule variants against their
    # baseline on the scored calls, in-sample and forward from 23 Nov, research only).
    # 2026-11-22 (manifest pin only): 1.22.0 -> 1.23.0 (v_options_reading, v_market_drivers,
    # v_market_driver_learning, v_price_drivers, v_driver_learning - the price drivers and their record, research
    # only; options_daily as a source table).
    # 2026-11-23 (manifest pin only): 1.23.0 -> 1.24.0 (v_projection_context, v_projection_scorecard - the
    # projection against its own sigma, the adverse market states and their record, research only).
    # 2026-11-23 (manifest pin only): 1.24.0 -> 1.25.0 (v_news_trend_daily, v_news_trend_learning,
    # v_news_understanding - company news, the price's answer and the trend read together, and their record).
    # 2026-11-23 (manifest pin only): 1.25.0 -> 1.25.1 (v_news_understanding kept lean: BigQuery could not plan it
    # beside the record and the projection context).
    # 2026-11-24 (manifest pin only): 1.25.1 -> 1.26.0 (v_confidence_calibration, v_shock_drop_events,
    # v_shock_drop_learning - confidence by market and the share beating the market; the shock-drop shadow rule).
    # 2026-11-24 (manifest pin only): 1.26.0 -> 1.27.0 (v_symbol_news_class_now - the hourly headlines of
    # scripts/news_now.py read with file 97's rules; NOW_TABLES symbol_news_intraday and news_now_log).
    # 2026-11-24 (manifest pin only): 1.27.0 -> 1.28.0 (v_news_now_eval, v_news_now_learning - the hourly news
    # reading scored against SPY for the rest of the session, 1 and 5 sessions, and its record).
    # 2026-11-24 (manifest pin only): 1.28.0 -> 1.29.0 (SNAP_TABLES; v_symbol_news_class_now joins
    # snap_universe_latest).
    # 2026-11-26 (manifest pin only): 1.29.0 -> 1.30.0 (v_stop_cause_events / _learning, v_value_screen,
    # v_trial_value_screen, v_cash_entry_events / _trial - the stop judgment, the value screen and the cash entry,
    # each recorded and scored, observe only).
    # 2026-11-26 (manifest pin only): 1.30.0 -> 1.31.0 (v_forward_signals, v_forward_signal_gates,
    # v_forward_signal_recon - every signal against the benchmark of its own market net of cost, the blocked winners
    # and the admitted losers per block reason, and the ledger's counts held to v_outcome_engine; research only).
    # 2026-11-26 (pin only): 1.31.0 -> 1.32.0 (the news read twice: v_news_llm,
    # v_news_llm_days, v_news_llm_eval, v_news_llm_duel; research only).
    # 2026-11-27 (pin only): 1.32.0 -> 1.33.0 (v_news_llm_days enters after the model's reading, audit D1).
    # 2026-11-27 (pin only): 1.33.0 -> 1.34.0 (the shadow challenger v0: v_challenger_v0_features, _ranks,
    # _walkforward, _scorecard; research only; check_objects refuses a challenger view that could look ahead).
    # 2026-11-27 (pin only): 1.34.0 -> 1.35.0 (v_outcome_sector: 'beats' / 'loses' need t_adj of 2 or more).
    # 2026-11-27 (pin only): 1.35.0 -> 1.36.0 (the bar archive check: v_bar_jumps, v_bar_jump_symbols; research only).
    # 2026-11-27 (pin only): 1.36.0 -> 1.37.0 (v_bars_clean; the challenger's inputs and results inside one price basis).
    # 2026-11-28 (pin only): 1.37.0 -> 1.38.0 (the shadow regime rule: v_regime_shadow, v_regime_shadow_insample).
    # 2026-11-28 (pin only): 1.38.0 -> 1.39.0 (the forecast record: v_forecast_record, the honest forecast's source).
    # 2026-11-28 (pin only): 1.39.0 -> 1.40.0 (v_forecast_record: the cuts of the thirds are constants in the view).
    # 2026-12-05 (pin only): 1.40.0 -> 1.41.0 (v_cash_hurdle_eval and v_hold_vs_cash: the holdings against the
    # 13-week Treasury bill and what the rule has been worth; research only).
    # 2026-12-06 (pin only): 1.41.0 -> 1.42.0 (the market's state: v_market_state, v_state_scorecard,
    # v_state_names, v_state_limits, v_state_rank_trial; research only).
    # 2026-12-07 (pin only): 1.42.0 -> 1.43.0 (the state views read as the plans do: a deep rise is 'half',
    # a state at most 5 days old, the rank trial needs 4 in 5 of a list's results)
    # 2026-12-07 (pin only): 1.43.0 -> 1.44.0 (v_target_revision: the analyst target's age and direction)
    # 2026-12-08 (pin only): 1.44.0 -> 1.45.0 (the state views read each day with the plan's screen of that day)
    # 2026-12-08 (pin only): 1.45.0 -> 1.46.0 (India, South Korea, Taiwan and Malaysia in the market views)
    # 2026-12-08 (pin only): 1.46.0 -> 1.47.0 (the 30 % screen begins with the plan of 8 Dec, CG-30)
    # 2026-12-09 (pin only): 1.47.0 -> 1.48.0 (v_hit_rate_trial: the Decision page hit rate split, two trials)
    # 2026-12-09 (pin only): 1.48.0 -> 1.49.0 (v_deal_names, v_screen_robust: the screen without what a lead leans on)
    ("apply_bq_views", "1.49.0", "bigquery looker views"),
    # 2026-10-29 (same rule): 1.0.0 -> 1.1.0 (a series Yahoo serves with one
    # daily bar - ^TASI.SR, 000300.SS - is rebuilt from hourly bars; a history
    # still shorter than MIN_BARS fails and keeps its rows).
    # 2026-10-29 (same rule): 1.1.0 -> 1.1.1 (the minimum is window-aware:
    # --days 30 needs 11 bars, not 30; the nightly 1,100 days still 30).
    # 2026-11-08 (manifest pin only): 1.1.1 -> 1.2.0 (series 14 ^VIX, kind
    # "Volatility index", for the regime views).
    # 2026-11-21 (manifest pin only): 1.2.0 -> 1.3.0 (15 ^STOXX and the asset-class funds GLD, IEF, SPSK,
    # VNQ, for the market condition views).
    # 2026-11-22 (manifest pin only): 1.3.0 -> 1.4.0 (the VIX curve, VVIX, SKEW, MOVE, index futures, Treasury
    # yields, the dollar, credit and breadth funds, for the market driver views).
    # 2026-12-08 (pin only): 1.5.0 -> 1.6.0 (EWM, the Malaysia fund)
    ("archive_market_series", "1.6.1", "bigquery market series"),   # 2026-12-15: 1.6.1 live clock
    # 2026-11-22 (new script, pinned on arrival): the nightly options reading (Cboe's delayed chains) and FINRA's
    # daily short volume for the names TFB holds, rates and the largest US names; research table only.
    # 2026-11-22: 1.0.0 -> 1.0.1 (the browser request Cboe's pages make; a failed run counts its misses by reason).
    # 2026-11-23: 1.0.1 -> 1.0.2 (three readers, and a name refused with 429 waits 5 / 10 / 20 s and tries again).
    ("archive_options_reading", "1.0.2", "bigquery options reading"),
    # 2026-12-15 (new script, pinned on arrival): the sealed snapshot of the January test - one capture of the
    # inputs of a paper experiment (config/january_test_protocol_v1.json), appended to three research tables;
    # it reads no live decision and changes none.
    # 2026-12-15 (same day): 1.0.0 -> 1.0.1 (a section the provider answers with a text is read as absent, an
    # answer that cannot be read fails its own name only, the EPS record must be of a fiscal period still open).
    # 2026-12-15 (same day): 1.0.1 -> 1.0.2 (the issuer's country is the headquarters address, a primary ticker
    # refuses a name only when it is listed outside the US, a zero 90 days ago beside a non-zero now is a filler).
    # 2026-12-17 (pin only): 1.0.2 -> 1.1.0 [V6-SAFEGUARDS] (paginated reads, outage-proof table check, NYSE calendar, reservation).
    ("january_test_seal", "1.1.0", "january test sealed snapshot"),
    # 2026-12-16 (new script, pinned on arrival): the research history - daily bars of about sixty US-listed
    # funds from their first day and of every US common stock, listed or delisted, from 2000, appended to four
    # research tables (config/research_history_v1.json). Data only: it ranks nothing, measures no return,
    # reads no live decision and changes none.
    # 2026-12-17 (same day): 1.0.0 -> 1.0.1 (the volume column's description: shares as the provider gives them,
    # adjusted for later splits, not as traded; nothing collected changes).
    ("research_history", "1.0.2", "research history collector"),
    # 2026-12-18 (new script, pinned on arrival): the research daily bulk - the provider's bulk end-of-day,
    # splits and dividends for the whole US exchange, one session at a time, kept going forward after the
    # one-off research history ends. Every row must carry the session's date; answers kept with their SHA-256;
    # a manifest written last after read-back. Data only: it ranks nothing, measures no return, changes nothing live.
    # 2026-12-18 (same day): 1.0.0 -> 1.0.1 (ChatGPT's HOLD R1-R7: off by default, run-wide budget, strict answers,
    # recomputed digests, deterministic load ids, the latest session first).
    # 1.0.1 -> 1.0.2 (ChatGPT's HOLD R8-R12: real counter dates and the UTC day, whole HTTP 200 answers, strict JSON,
    # provenance and receipts in the manifest digest, a commit row as the cutoff evidence).
    # 1.0.2 -> 1.0.3 (ChatGPT's HOLD on 24633ad4: whole counter dates, bytes kept on HTTP errors and cut reads,
    # finite numbers only, commit rows with their own digest read back in full, verification before a first receipt).
    # 1.0.3 -> 1.0.4 (ChatGPT's candidate patch on 2325d260: key echoes withheld, error bytes paired with their status,
    # retry receipts kept apart).
    ("research_daily_bulk", "1.0.6", "research daily bulk"),
    # 2026-12-18 (new script, pinned on arrival): the formation sealer of trial SEL-Q4-LR-01 (C-4). It reads the
    # Global_Markets page and its _Status row after each sync, keeps the read as read, and seals each formation's
    # groups once between 07:30 New York and the next open (or MISSING / LATE). Private research tables only; it
    # measures no return, and no page, gate, plan or order reads what it writes. Preflight until registration.
    # 1.0.0 -> 1.0.1 (ChatGPT's HOLD on f5fcb4fc, R1-R7: exact run and attempt chronology, the page bound to the
    # run's own write receipt, commit times proven before the open, every stored row checked against itself, trial
    # activation disabled in this build, duplicates compared before exclusions, exact decimal order).
    # 1.0.1 -> 1.0.2 (ChatGPT's HOLD on b712b538, R8-R12: the final writer of this run and attempt, capture rows
    # read back once, impossible or unknown commit times stop the seal, discrepancies checked against their seal,
    # the registration check before any table; --verify-all).
    # 1.0.2 -> 1.0.3 (ChatGPT's candidate patch on 93c95f45, R13-R16: precise writer order inside the stamp's second
    # and report interval, the seal's capture verified through its exact capture row, commit order bound into the
    # seal, late-commit evidence digests checked against storage).
    # 1.0.3 -> 1.0.4 (R17, ChatGPT's registration ruling on 369453f1: a run the sync's chain job starts waits for that
    # exact run and attempt to complete before it captures; the backstop gains 10:47 UTC).
    ("sel_q4_seal", "1.0.4", "SEL-Q4-LR-01 formation sealer"),
    # 2026-12-17 (new script, pinned on arrival): the reconciliation the research registry asks for before any
    # return - coverage, fetch integrity, dropped rows, bar checks, identities and split candidates, in counts,
    # with one dated row appended to research_reconciliations. Read only on the research tables; it ranks
    # nothing, measures no return, reads no live decision and changes none.
    ("research_reconcile", "1.0.1", "research reconciliation"),
    # 2026-12-17 (new script, pinned on arrival): the bill series (the Treasury's own feed, primary, and the
    # provider's, a cross-check) and the provider's split events, every answer archived as downloaded, in four
    # research tables (config/research_reference_v1.json). Data only: it ranks nothing, computes no factor or
    # return, reads no live decision and changes none.
    ("research_reference", "1.0.1", "research reference collector"),
    # 2026-12-17 (new script, pinned on arrival): step 3 - which provider codes are one security, by the frozen
    # conventions of config/research_identity_v1.json; every pair's verdict with its evidence and an episode for
    # every list name, bound to the reconcile publication and its exact inputs. Read only on the research tables;
    # it ranks nothing, measures no return, reads no live decision and changes none. 1.0.1 -> 1.0.2 (17 Dec):
    # ChatGPT's four further corrections (calendar coverage and binding, unproven switches, no regenerated id).
    ("research_identity", "1.0.3", "research identity"),
    # 2026-12-18 (new script, pinned on arrival): step 4 of the research programme - dollar volume as traded through
    # each code's confirmed split chain, and the monthly eligibility of MAIN and WIDE (registry 1.0.4, track_b),
    # bound to the newest complete identity publication. Read only on the research tables; recording only when asked.
    ("research_volume", "1.2.2", "research volume"),
    # 2026-12-22 (new scripts, pinned on arrival): study X (config/research_exploratory_v1.json) - the registered stock
    # rules on an explicit proxy universe. Its check publishes counts and digests; its one run waits for an acceptance
    # by commit. Research tables only; a result can only name rules for a forward paper trial.
    ("research_joint", "0.4.1", "research joint arithmetic"),
    ("research_exploratory", "0.6.1", "study X memberships"),
    ("research_exploratory_run", "0.3.1", "study X measurement"),
    ("research_exploratory_study", "0.1.0", "study X check and run"),
    ("research_notices", "1.0.0", "research notices"),
    # 2026-12-18 (new script, pinned on arrival): catalyst programme step 2 - the provider's earnings calendar archived
    # as it arrived, twice a day, so a pre-release consensus can be proven later (config/research_catalysts_v1.json
    # 1.0.0, Q1). Data only: it ranks nothing, measures no return, reads no live decision and changes none.
    ("research_consensus", "1.0.1", "research consensus"),
    # 2026-12-18 (new script, pinned on arrival): news programme N9 step 2 - the provider's news for every bound US
    # common stock of tier 1, every day, metadata only (config/research_news_v1.json 1.0.0 and the source
    # registry, versioned: 1.0.0 then 1.1.0, each frozen and pinned in REGISTRY_HISTORY). Data only: no score, no
    # page, no decision reads it.
    ("research_news", "1.1.0", "research news"),
    # 2026-12-18 (new script, pinned on arrival): catalyst path 1 - EDGAR filings of every filer for the frozen forms
    # (config/research_catalysts_v1.json 1.0.0, design E1-E9 as ruled). Data only: no score, page or decision reads it.
    ("research_catalyst_edgar", "1.0.0", "research catalyst edgar"),
    # 2026-12-22 (new script, pinned on arrival): the SEC's quarterly data sets for study Y, stage 0; off by default.
    ("research_sec_sets", "1.2.0", "research SEC data sets"),
    # 2026-12-19 (new script, pinned on arrival): news programme N9 step 4 - the official T1 feeds approved by the
    # source registry 1.1.0 (Federal Reserve Board, BIS, BLS), validated before collection, metadata only where the
    # registry says so (design P1-P8 frozen by ChatGPT). Data only: no score, page or decision reads it.
    ("research_feeds", "1.0.0", "research feeds"),
    # 2026-12-17 (new script, pinned on arrival): F1/F2 - the recommendations held as portfolios (four weekly cohorts,
    # 10% slots, sector caps, costs, net dividends) against exposure-matched SPY books, and trial C-3, under the
    # frozen rules of config/portfolio_evidence_v1.json 1.0.1. Research only: the history replay is diagnostic and the
    # forward record is held; nothing live reads it.
    ("portfolio_evidence", "1.0.5", "portfolio evidence"),
    ("v6_bind_publication", "1.0.0", "v6 publication evidence (B1, diagnostic)"),
    # 2026-12-18 (new script, pinned on arrival): every buy the page gives held four weeks as a paper recommendation
    # (ChatGPT's P1 ruling: weekly formation, next open, no duplicate, no reset), measured net of costs against SPY
    # and RSP. Read only on the archive; nothing live reads it.
    # 2026-12-22: 1.2.3 -> 1.3.0 (ChatGPT's readiness ruling: captures proven finished before the open, lost weeks
    # unverified, the universe frozen, the forward trial's own book, a rehearsal on tables of its own).
    # 2026-12-22: 1.3.0 -> 1.4.0 (the daily bulk tables as the last price source, through the new bulk_bars 1.0.0).
    # 2026-12-22: 1.4.0 -> 1.4.1 (read_weeks() for selection_arms; nothing measured or recorded changes).
    # 2026-12-22: 1.4.1 -> 1.4.2 (a recorded week whose capture is said to have been loaded at another time is flagged).
    # 2026-12-22: 1.4.2 -> 1.4.3 (one run hands its recommendations to exit_replay; nothing measured changes).
    ("paper_recommendations", "1.4.3", "paper recommendations"),
    ("bulk_bars", "1.0.0", "daily bulk bars"),
    # 2026-12-22 (new script, pinned on arrival): four ways to choose from the same weekly names and a diagnostic
    # (config/selection_arms_v1.json, registered before its first return). Read only.
    # 2026-12-22: 1.0.0 -> 1.1.0 (the recorder of the forward weeks and their verdicts, off by default), and the weekly
    # reading of the quality inputs by score v6's reader (new script, pinned on arrival).
    # 2026-12-26: 1.1.0 -> 1.1.1 (a rehearsal that passed says so in a row of selection_arms_rehearsal_passes; a week's record is as it was).
    # 2026-12-27: 1.1.1 -> 1.1.2 (and that its pass held every check, in a row of selection_arms_rehearsal_completions; a week's record is as it was).
    # 2027-01-02: 1.1.2 -> 1.2.0 (the page's own labels in a week on market hold, by the reviewed clarification
    # config/selection_arms_clarification_v1.json; the registry and the arms are as registered; research, on paper).
    ("selection_arms", "1.2.0", "selection arms"),
    ("selection_arms_capture", "1.0.0", "selection arms reading"),
    # 2026-12-22 (new script, pinned on arrival): every paper recommendation sold by the Exit Plan's own rule, beside
    # the four weeks held and SPY (config/exit_replay_v1.json, registered before its first run). Read only.
    ("exit_replay", "1.0.0", "exit replay"),
    # 2026-12-18 (new script, pinned on arrival): track A of the research registry - the fund-bar, bill and
    # implementation checks (no return), then the one run of the four Protection rules (A1, A3, A5, A6) once a
    # published check report is accepted, under registry 1.0.4 (config/research_registry_v1_0_4.json, the dated
    # successor of the byte-for-byte 1.0.3). Research only; nothing live reads it.
    ("research_track_a", "1.0.4", "research track A"),
    # 2026-10-31 (C8 Phase 3; pin only): NEW scripts/archive_symbol_deep.py -
    # two-year candles (Yahoo), analyst consensus and per-symbol news (EODHD,
    # behind a daily-budget guard) for the portfolio / Top-10 / symbol pages.
    # 2026-11-02 (same rule): 1.0.0 -> 1.1.0 (the symbols with an active
    # Performance_Log record join the bars load for the BigQuery outcome
    # engine; TFB_DEEP_OUTCOME_BARS, default off).
    # 2026-11-24 (pin only): 1.2.0 -> 1.3.0 (the 50 largest US equities and the day's big movers join the core
    # news set, TFB_DEEP_NEWS_WIDE default on, core cap 200).
    # 2026-11-24 (pin only): 1.3.0 -> 1.3.1 (ensure_table / load take an optional spec and write disposition for
    # scripts/news_now.py; every call of the nightly job keeps its defaults).
    # 2026-11-29 (pin only): 1.3.1 -> 1.4.0 (arm E's names of the rebound list join the deep set, bars only;
    # TFB_DEEP_REBOUND default on, nothing changes until rebound_watch_log exists).
    # 2026-12-06 (pin only): 1.4.0 -> 1.4.1 (the failed-call line counts stage and error, never the symbol).
    ("archive_symbol_deep", "1.5.3", "bigquery symbol deep data"),   # 2026-12-22: 1.5.3 a caller can keep the load job's id and end; 2026-12-07: 1.5.0 bars for every called symbol
    # 2026-11-19 (new script, pinned on arrival): the daily world-news themes
    # (GDELT) the news learning loop is taught from; research table only.
    # 2026-11-21: 1.0.0 -> 1.1.0 (three more sources: the fights, the share
    # and the tone of the news by place, and the news of 17 people).
    ("archive_news_themes", "1.1.0", "bigquery news themes"),
    # 2026-11-21 (new script, pinned on arrival): the EODHD economic calendar of six economies, history
    # included, appended to BigQuery as a change log for the forward event scenarios; research table only.
    # 2026-11-21: 1.0.0 -> 1.1.0 (after each written run, the scenarios of the events ahead are logged to
    # event_scenario_log, so the forward trial scores what was said before each event).
    ("archive_econ_calendar", "1.1.0", "bigquery economic calendar and the event scenario log"),
    # 2026-11-19 (new script, pinned on arrival): the News_Board page - the
    # week's news by theme, the sector tilt, the shadow list and the trial,
    # read from the news views (analysis only).
    # 2026-11-21: v1.3.0 [PEERS] the company news record against the same-day US names; v1.4.0 [MARKETS / PEOPLE]
    # sections 8-10: the news by market and by person and every news signal on trial (apply_bq_views 1.20.0).
    # 2026-11-24 (pin only): 1.4.0 -> 1.5.0 ([NEWS NOW]: section 11, each holding and Top 10 name read with
    # the trend from v_news_understanding, its state's forward record; observe only).
    # 2026-11-24 (pin only): 1.5.0 -> 1.6.0 ([INTERIM]: section 12, the forward news record so far - nightly and
    # hourly - with its fixed reading and how far each state is from being read; observe only).
    # 2026-11-24 (pin only): 1.6.0 -> 1.7.0 ([SNAPSHOTS]: sections 11 and 12 read the fresh snapshots of
    # v_news_understanding and v_news_trend_learning, else the views).
    ("news_board", "1.7.1", "news board"),
    # 2026-11-24 (new script, pinned on arrival): each holding and Top 10 name read again every hour of the US
    # session - company news since the last session against the price so far (observe only; News_Now tab).
    # 2026-11-24 (pin only): 1.0.0 -> 1.1.0 (TFB's view read from the fresh snap_universe_latest, else the view).
    # 2026-11-24 (pin only): 1.1.0 -> 1.1.1 (no EODHD news call for .SR names: no feed, not a failure).
    ("news_now", "1.1.2", "news now"),
    # 2026-11-26 (new script, pinned on arrival): the shadow reader the news gate 1.8.0 calls after its verdict -
    # a language model labels the same headlines beside the word lists (observe only; _News_LLM tab).
    ("news_llm_reader", "1.0.0", "news llm reader"),
    # 2026-11-24 (new script, pinned on arrival): the heavy views computed once after each collector into snap_*
    # tables; readers take a snapshot younger than 30 hours, else the view.
    ("bq_snapshots", "1.0.0", "bigquery snapshots"),
    # 2026-11-24 (new script, pinned on arrival): every learning record in BigQuery read daily - proven, against,
    # collecting, what changed (observe only; Learning_Watch tab, learning_watch_log).
    # 2026-11-24 (pin only): 1.0.0 -> 1.0.1 (the calibration pair reading is AGAINST only on the HIGH row;
    # counts shown without a sign).
    # 2026-11-26 (pin only): 1.0.1 -> 1.1.0 (three records join the registry: the stop judgment, the value screen
    # and the cash entry; 21 are read).
    # 2026-11-26 (pin only): 1.1.0 -> 1.2.0 (the gate record joins the registry: v_forward_signal_gates; 22 are read).
    # 2026-11-27 (pin only): 1.2.0 -> 1.2.1 (the sector record is read with its t_adj, views 1.35.0).
    # 2026-12-09 (pin only): 1.2.1 -> 1.3.0 (reads v_hit_rate_trial, the trial rows)
    # 2026-12-09 (pin only): 1.3.0 -> 1.4.0 (reads v_screen_robust, every row)
    ("learning_watch", "1.4.1", "learning watch"),
    # 2026-11-27 (new script, pinned on arrival): the workbook grid trim - every tab's allocated grid against its
    # used extent, and (four gates, by hand) the trailing empty rows and columns deleted. Report by default.
    ("trim_workbook_grid", "1.0.0", "workbook grid trim"),
    # 2026-11-27 (new script, pinned on arrival): each forward book of the shadow challenger frozen once into
    # BigQuery challenger_books, the day it is final (append-only; research only, nothing reads it yet).
    ("challenger_books", "1.0.0", "challenger books"),
    # 2026-11-28 (new module, pinned on arrival): the shadow regime rule's labels, each final close frozen once into
    # BigQuery regime_shadow_log (append-only; research only, nothing reads it).
    ("regime_shadow", "1.0.0", "regime shadow"),
    # 2026-11-28 (new script, pinned on arrival): the Forecast_Record tab - v_forecast_record copied into the
    # workbook, where the Daily Plan (1.12.0) reads each name's honest forecast (observe; markets only, no symbol).
    # 2026-12-13 (pin only): 1.0.0 -> 1.0.1 (share of promise left blank where the promise is under 0.10 points).
    # 2026-12-23 (pin only): 1.0.1 -> 1.0.2 (the page says its row count and the digest of its keys).
    ("forecast_record", "1.0.2", "forecast record"),
    # 2026-12-02 (new script, pinned on arrival): the Call_Outcomes tab - every invest, watch and do-not-invest call
    # against what the price did next (1D to 1Y and to date, against its index), and the missed opportunities.
    ("call_outcomes", "1.0.0", "call outcomes"),
    # 2026-11-29 (new script, pinned on arrival): the Paper_Book tab - four arms on the same money (the Daily Plan as
    # cut, the upside arm, doing nothing, SPY), research only; BigQuery paper_book_plans keeps the ledger's plans.
    # 2026-11-29: 1.0.0 -> 1.1.0 (arm E, the rebound list, from BigQuery rebound_watch_log; a fifth window).
    # 2026-11-30: 1.1.0 -> 1.2.0 (arm F: A's orders at the plan's entry price; A AGAINST F, observe only).
    # 2026-12-03: 1.2.0 -> 1.3.0 (arm J: A's orders, sold at the open after the first close under the 21-session
    # average; A AGAINST J and each arm's closed trades in money, observe only).
    # 2026-12-03 (pin only): 1.3.0 -> 1.3.1 (a lot sold before the book starts is not read for prices; the note).
    # 2026-12-03: 1.3.1 -> 1.4.0 (each arm on the market's rising and falling days; arm K: A's orders with the idle
    # cash in the index; observe only).
    ("paper_book", "1.9.1", "paper book"),   # 2026-12-23: 1.9.1 a row of a technical day is no order of any arm (PR #1359); 2026-12-22: 1.9.0 [SIZE] arms P, Q and R - the plan's picks at 10 % of the arm each, 1.00 %, 1.25 % or no ceiling on the loss at the stop, observe only (owner, 22 Dec); 1.8.0 [TRIAL] arms L and M - the plan at an upside of 15 % and of 30 %, every session counted (registered 8 Dec); 1.7.0 [STATUS-TIME][AFFORD] a pick withdrawn after its session's open is still an order; a buy is the most shares the cash pays for (CG-33, CG-29); 1.6.0 [FEE-SCHEDULE] each order pays the broker's schedule (0.0199 a share, 1.99 at least, + 15 % VAT); 1.5.0 [REAL] a stop on the day of the buy; dividends as the account keeps them (CG-3, CG-7)
    # 2026-11-29 (new script, pinned on arrival): the Rebound_Watch tab - the fallen US names analysts still see well
    # above the price, frozen once a US weekday in BigQuery rebound_watch_log for the paper book's arm E (observe).
    ("rebound_watch", "1.3.0", "rebound watch"),   # 2026-12-08: 1.3.0 [EARN-UNKNOWN] a name whose own last report was not read is left out (CG-21); 1.2.1 an unread last-report calendar leaves the names out (CG-10);   # 2026-12-08: 1.2.0 [EARN-DROP] a name 10 % or more under its close before a report of the last 20 days is left out;   # 2026-12-07: 1.1.0 [EARN-LAST] a name that reported in the last 60 days reads "reported <date>"; the page says how the Daily Plan uses the list (daily_plan 1.31.0)
    # 2026-11-30 (new script, pinned on arrival): the IPO_Watch tab - every new listing from its filing to the end of
    # its seasoning, one snapshot a Riyadh day frozen in BigQuery ipo_watch_log (observe only).
    ("ipo_watch", "1.0.0", "ipo watch"),
    # 2026-11-19 (new script, pinned on arrival): the Trial_Labels tab - what trial C-2 and the news
    # overlay would do with each stock, observe-only, for the columns of 31_Final_Decision_Column 1.4.0.
    ("trial_labels", "1.0.0", "trial labels"),
    # 2026-11-21 (new script, pinned on arrival): the Markets_Board tab - the condition of every market, their
    # order by trend and risk and the scorecard of the forward test, read from the market views (observe only).
    # 2026-11-21: v1.1.0 the ready list, the switch check; v1.2.0 the events ahead and their scorecard (views 1.21.0).
    # 2026-11-28 (pin only): 1.2.0 -> 1.3.0 (the US line and a LIVE RULE line say the live buy rule as configured; the
    # verdict is named as the page's own calm-only market test).
    # 2026-12-05 (pin only): 1.3.0 -> 1.4.0 (5b the cash check against the 13-week bill, views 1.41.0; 5c the AI and
    # data-centre line from data/theme_ai_data_centres.json through scripts/theme_exposure.py 1.0.0; observe only).
    # 2026-12-08 (pin only): 1.4.0 -> 1.5.0 (India, South Korea, Taiwan and Malaysia on the page)
    ("markets_board", "1.5.0", "markets board"),
    # 2026-12-05 (new script, pinned on arrival): the theme map behind the board's section 5c - the US-listed names of
    # eight IBKR investment themes on AI and the data-centre build-out, and the holdings' and the plan's share in them.
    ("theme_exposure", "1.0.0", "theme exposure"),
    # 2026-10-28 (A7 news layer, observe-only; pin only): the news & macro gate.
    # 2026-10-28 (same rule): 1.0.0 -> 1.0.1 (--write needs a workbook session).
    # 2026-11-26 (pin only): 1.8.0 -> 1.8.1 (the public run log names no holding).
    # 2026-11-26 (pin only): 1.8.1 -> 1.9.0 (Gulf rule gap, names first within the row cap, bls.gov contact).
    # 2026-11-26 (pin only): 1.9.0 -> 1.10.0 (a headline copied by several sites is one confirmation).
    # 2026-11-26 (pin only): 1.10.0 -> 1.11.0 (Bank of England, Bank of Japan, Swiss National Bank feeds).
    # 2026-11-27 (pin only): 1.11.0 -> 1.12.0 (five guards from the external audit of 26 Nov).
    # 2026-11-27 (pin only): 1.12.0 -> 1.12.1 (a name item whose issuer could not be checked is counted, audit A2).
    # 2026-11-27 (pin only): 1.12.1 -> 1.13.0 (Yahoo off by default, Arabic Saudi searches, EODHD company news).
    # 2026-11-27 (pin only): 1.13.0 -> 1.13.1 (the two Gulf feeds the runner cannot read taken out).
    ("news_macro_gate", "1.16.0", "news macro gate"),   # 2026-12-23: 1.16.0 [NAMES-RECORD] the whole record of the companies a run checked   # 2026-12-01: 1.15.0 [SECTOR-WATCH] a US bank credit story names the banks for 7 days;   # 2026-11-29: 1.14.0 [ONGOING] an ongoing Gulf situation is CAUTION unless it surges;   # 2026-11-26: v1.5.0 [SOURCES]; v1.6.0 [FINNHUB]; v1.7.0 [MARKETAUX]; v1.8.0 [LLM-SHADOW]
    # 2026-11-08 (new script, pinned on arrival): the Corporate_Events tab from
    # SEC EDGAR 8-K items for the cockpit's v1.27.0 corporate-event guard.
    # 2026-11-08 (review P1 x2; pin only): 1.0.0 -> 1.0.1 (any incomplete
    # read - a failed issuer or an unreadable page - preserves the register).
    ("run_corporate_events", "1.0.1", "corporate events tab"),
    # 2026-11-08 (new script, pinned on arrival): the Pre_Open_Check tab ~30
    # min before the US open (ES=F + pre-market gap verdicts per ticket).
    ("pre_open_check", "1.2.0", "pre-open check tab"),   # 2026-12-01: 1.2.0 [PLAN-PICKS] the check reads the Daily Plan's picks (TFB_PREOPEN_PLAN)
    ("sync_watchdog", "1.1.0", "sync watchdog"),
    # 2026-11-24 (pin only): NEW scripts/collector_catchup.py 1.0.0 - one write
    # dispatch for a BigQuery collector whose cron slot GitHub missed or
    # delivered past its grace (TFB_COLLECTOR_CATCHUP, workflow default observe).
    ("collector_catchup", "1.0.0", "collector catch-up"),
    # 2026-12-08 (new script, pinned on arrival): NEW scripts/chain_dispatch.py 1.0.0 [BOT-CHAIN] - a
    # collector run the workflow token started dispatches the steps that follow it (TFB_CHAIN_DISPATCH).
    ("chain_dispatch", "1.3.0", "chain dispatch"),   # 2026-12-22: 1.3.0 [SELECTION-ARMS-CHAIN] the archive's chain starts the recorder of the selection arms; 2026-12-19: 1.2.1 table only - v6_bind_publication.yml left out on purpose; 2026-12-08: 1.1.0 [SYNC-CHAIN] a sync the watchdog started chains the plan and three audits; 2026-12-18: 1.1.1 table only - sel_q4_seal.yml left out on purpose; 1.2.0 [SEL-Q4-CHAIN] it chains the trial sealer with the run's id and attempt
    # 2026-11-28 (pin only): 1.12.0 -> 1.13.0 (the upside arm goes through the plan's own cash and sector checks).
    # 2026-11-28 (pin only): 1.13.0 -> 1.14.0 (TFB_PLAN_HONEST enforce: the record holds what lost, the best third first).
    # 2026-12-13 (pin only): 1.35.0 -> 1.35.1 [FILL-NOTE] (a pick bought after its plan day's last run is noted in its own column).
    # 2026-12-18 (pin only): 1.35.2 distinguishes pending from completed comparisons.
    # 2026-12-23 (pin only): 1.37.0 -> 1.38.0 [SELECTION-EVIDENCE] (a forecast record that is not whole, a score that is no number and an earnings
    # calendar that failed are no pass).
    ("daily_plan", "1.40.4", "daily plan"),   # 2026-12-08: 1.35.0 [TRIAL] the registered upside trial - the plan decided at 15 % and at 30 %, labelled at each cut (observe); 1.34.0 [FILL-WINS][REVOKE-REPORT][MONEY-LINE][EXEMPT] a bought pick reads EXECUTED though withdrawn, a rebound pick is withdrawn on a fresh report drop, a withdrawn pick leaves the money line (CG-22..24, CG-48); 1.33.0 [US-LISTING] a USD name is bought only as a .US listing (CG-11);   # 2026-12-08: 1.32.0 [REBOUND-SAFE][REVOKE][NAV-SCOPE] no STRONG_SELL / AVOID or risk 70+ name from the second source, a frozen pick withdrawn after the cut, the broker account's own value;   # 2026-12-07: 1.31.0 [REBOUND] a second source of names in a weak or shocked market (TFB_PLAN_REBOUND); 1.30.0 [SECTOR-DAY] one name a sector a day (TFB_PLAN_SECTOR_DAY_MAX); 1.29.0 [DEEP-RISE][STATE-UNREAD] half the size on a first rise from a deep fall and on a state not read; 1.28.0 [STOP-MATCH] sized and ticketed on the Exit Plan's stop   # 2026-12-06: 1.27.0 [STATE] the buy rule and the risk limit follow the market's state; 2026-12-03: 1.25.0 [COST] a ticket whose round-trip commission is over the limit waits (observe); 1.24.0 [PROFIT-TEST] the re-entry test reads the chance of profit (observe); 2026-12-02: 1.23.0 [SEAT-WAIT] a seat the main page has not sized waits (observe); 1.22.0 [RE-ENTRY-TEST] a name back after a loss is tested (observe); 1.21.0 [CHOICE][RE-ENTRY] two labels (observe); 1.20.0 [LOT-AT-COST] a holding not priced yet counts at its cost (observe); 2026-12-01: 1.19.0 [LOSS-LIMIT] the account's own loss limit (observe); 1.18.0 [CONFIRM][GROUP-CAP][READY] off in the code, observe in the workflow; 1.17.0 [REGIME-WATCH][SECTOR-WATCH][GROUP-STRENGTH] observe labels;   # 2026-11-23: 1.10.2 the quota waited out; no pick in the run log; 1.10.3 the open too; 2026-11-28: 1.11.0 the ranker (TFB_PLAN_RANKER); 1.12.0 the honest forecast (TFB_PLAN_HONEST)
    # 2026-11-18 (new module, pinned on arrival): the US market regime for the live plan (daily_plan 1.10.0).
    ("market_regime", "1.1.3", "market regime"),   # 2026-12-06: 1.1.0 [STATE] calm / weak / shock, rising, deep
    # 2026-11-26 (pin only): 1.6.3 -> 1.7.0 ([OFFER] a holding under a standing cash offer is read on the offer's own
    # terms, config/corporate_offers.json; [STOP-JUDGMENT] a fall named with its market or on its own, observe only).
    # 2026-11-26: 1.7.1 the news rows are read from the bottom of the tab
    # 2026-12-01 (pin only): 1.8.0 -> 1.9.0 ([CAPTURE-LOTS] a share the IBKR capture holds and the ledger does not
    # list is a provisional row of HOLDINGS; TFB_EXIT_CAPTURE_LOTS).
    # 2026-12-08 (pin only): 1.12.0 -> 1.13.0 ([STOP-CHECK] one word per holding says how the stop orders working
    # at IBKR stand against the stop of record; TFB_EXIT_STOP_CHECK, off in the code, on in the workflow).
    # 2026-12-08 (pin only): 1.13.0 -> 1.13.1 (a stop at the state rule's floor reads ALIGNED on a row the rule holds).
    # 2026-12-09 (pin only): 1.13.1 -> 1.13.2 (an ALIGNED row the state rule holds says its stop is at the floor).
    # 2026-12-11 (pin only): 1.13.2 -> 1.14.0 [COVER-CONFIRMED] (the stop check counts confirmed stops only, from a capture of this session).
    # 2026-12-13 (pin only): 1.14.0 -> 1.14.1 [BASIS-EXACT] (a stop of record no longer rises by a rounding of its basis).
    # 2026-12-17 (pin only): 1.14.1 -> 1.14.2 [TAB-ORDERS-CAPTURE] (the orders tab counts only with its own capture time).
    ("exit_plan", "1.16.1", "exit plan"),   # 2026-12-06: 1.12.0 [STATE] the exits follow the US market's state; 2026-11-27: 1.8.0 the stop without the news, recorded (audit C1)
    # 2026-11-18 (new script, pinned on arrival): the Holding_Read page - what moved each holding last
    # session (company news, its group or the market) and the next-session read from its own history.
    ("holding_read", "1.0.4", "holding read"),   # 2026-11-23: 1.0.1 no holding in the run log; write quota; 1.0.2 open
    # 2026-11-28 (pin only): 1.5.0 -> 1.6.0 (C16 gate rules: the main page's market gate on Render, the Daily Plan's
    # hold and the Exit Plan's sell note read the same market states).
    ("consistency_check", "1.7.0", "consistency check"),   # 2026-11-21: v1.5.0 C15 reads the tabs the page uses
    # 2026-12-12: 1.2.1 -> 1.2.2 (bq_query asks again after a lost answer; shared by sixteen other scripts).
    # 2026-12-12: 1.2.2 -> 1.3.0 (a newer session in the archive rebuilds the board inside its gap).
    # 2026-12-12: 1.3.0 -> 1.3.1 (the public run log counts the board's names and does not list them).
    ("evidence_board", "1.3.1", "evidence board"),
    # 2026-11-26 (pin only): 1.8.2 -> 1.9.0 (a holding under a standing cash offer whose sale is manual is not asked
    # for a stop: config/corporate_offers.json; TFB_TAP_OFFERS on).
    # 2026-12-06 (pin only): 1.14.0 -> 1.14.1 (the at-the-stop step says what the Exit Plan's state rule does).
    # 2026-12-09 (pin only): 1.14.1 -> 1.15.0 [STOP-WORD] (section B shows the Exit Plan's own stop-check word).
    # 2026-12-11 (pin only): 1.16.0 -> 1.16.1 [COVER-CONFIRMED] (an unconfirmed stop still counts as an order left on a closed position).
    # 2026-12-12 (pin only): 1.16.1 -> 1.17.0 [PLAN-CAUTION] (a buy line says what the plan's checks under test say).
    # 2026-12-13 (pin only): 1.17.0 -> 1.17.1 [PLAN-CAUTION] (the loss limit's note is a caution too).
    # 2026-12-22: 1.18.0 -> 1.18.1 [CLOSED-MARKET] (a HOLD asks for no check while no US session came after the Exit Plan).
    ("today_action_plan", "1.20.3", "today action plan"),
    ("plan_publication", "1.1.3", "the plan's publication record"),   # 2026-12-23: 1.1.0 the forecast record and the calendar's health are part of a cut
    # 2026-12-27: 1.0.5 -> 1.0.6 (a proof names the run that grants it and each reading of the calendar; a list names the cut that settled it).
    ("decision_receipt", "1.0.7", "the day's decision receipt"),   # 2026-12-23: 1.0.2 missing evidence of the selection is no decision
    ("paper_portfolio", "1.0.1", "the executable paper portfolio (O1)"),
    ("paper_ledger", "1.0.0", "what became of every sealed decision (O1)"),
    ("freeze_registry", "1.0.0", "the freeze of the operating registry (O1)"),
    ("plan_archive", "1.1.1", "plan archive"),
    # 2026-12-11 (pin only): 1.4.1 -> 1.5.0 [COVER-CONFIRMED] (a stop order is cover only when its row confirms a working order with shares left).
    # 2026-12-17 (pin only): 1.5.0 -> 1.5.1 [PENDING-NOT-COVER] (a stop the broker has not yet accepted is not cover).
    ("ibkr_capture", "1.6.0", "ibkr capture"),   # 2026-12-05: 1.4.1 a buy without a usable price leaves the cash
    # unknown (1.4.0 "unread" orders hold cash; 1.3.0 "lots")
    # 2026-11-21 (new script, pinned on arrival): _IBKR_NAV_History, _IBKR_Fills and _IBKR_Trades from the daily
    # read-only IBKR history file, for Portfolio_Decision_v2's return and trade record.
    ("ibkr_history", "1.0.0", "ibkr history"),
    ("cash_cells", "1.0.0", "cash cells"),
    ("sheets_quota", "1.2.0", "sheets quota"),
    ("sheets_backoff", "1.1.1", "sheets backoff"),
    # 2026-10-28 (WP-05 read-back, P1-5; pin only): the read-only provider probe.
    ("provider_identity_probe", "1.0.0", "provider identity probe"),
    # 2026-12-03 (new script, pinned on arrival): the read-only probe of what the provider carries before a
    # report (EPS and revenue estimates, timing) - the first step of the earnings-surprise trial. Dispatch only.
    ("earnings_expectations", "1.0.0", "earnings expectations probe"),
    # 2026-12-03 (new script, pinned on arrival): the Selection_Audit tab - what each restriction kept out of the
    # tradable US universe and what that group did 1, 2 and 4 weeks later; observe only, nothing reads it.
    ("selection_audit", "1.3.0", "selection audit"),
    # 2026-12-04 (new script, pinned on arrival): the decision ledger - each archived snapshot day frozen once into
    # BigQuery (decision_ledger, append-only) with the rating rule, the first binding gate and the trial flags, and the
    # Decision_Ledger tab; observe only, nothing reads either to decide. 1.1.0 (2026-12-05) [LABEL-STABILITY]: the tab
    # also shows how long an INVEST label lasts, a shadow 2-of-3 label beside it, why names left INVEST, and today's
    # names with their days on the label; the ledger's layout is unchanged.
    ("decision_ledger", "1.1.1", "decision ledger"),   # 2026-12-05: 1.1.1 the stability part counts US sessions
    # 2026-12-04 (new script, pinned on arrival): the adaptive book - a broad, diversified daily book (eligible pool,
    # 3 best of each sector by a composite, inverse-volatility weights) booked once a day into BigQuery
    # (adaptive_book) and scored against the investable names and SPY; the Adaptive_Book tab; observe only.
    ("adaptive_book", "1.1.1", "adaptive book"),
    # 2026-12-04 (new script, pinned on arrival): selection scenarios - recipes of choosing names, scored month by month
    # from the daily closes per market (US, Saudi) and kind of month, against a fixed mix, a learned recipe and
    # per-sector reads; the Selection_Scenarios tab; observe only.
    ("selection_scenarios", "1.1.0", "selection scenarios"),
]

# (env name, default, meaning when ARMED, is_kill_switch)
# --------------------------------------------------------------------------- #
# v1.0.25: DECLARED DISARMS. A kill-switch read as OFF is normally DRIFT (see  #
# v1.0.11) — silence over an unprotected system is the failure this file       #
# exists to prevent. But an OPERATOR-APPROVED disarm is a different fact, and  #
# scoring it as DRIFT forever produces exactly the same blindness by the other #
# route: a verifier permanently red is a verifier nobody reads.                #
# A flag listed here is still PRINTED, in its own section, with the decision   #
# that authorised it and the date — it can never become invisible. It simply   #
# stops degrading the verdict. Removing an entry restores DRIFT scoring; the   #
# registry lives in code, so every entry is reviewable in git history rather   #
# than hidden in an environment variable.                                      #
# --------------------------------------------------------------------------- #
DECLARED_DISARMS: Dict[str, str] = {
    "TFB_COMPLIANCE_SURFACE_GATE":
        "operator decision 2026-07-27 — Shariah authority gate inactivated "
        "(basis: classification not sufficiently clear to block on). "
        "Eligibility (Nomu + foreign-restricted) deliberately UNAFFECTED.",
    "TFB_EXIT_BY_RULE_GATE":
        "operator decision 2026-07-27 — same decision; compliance verdicts no "
        "longer force EXIT. Risk-budget trims (TFB_TRIM_BY_RULE_GATE) remain "
        "armed and are the surviving uncappable rule.",
}

# --------------------------------------------------------------------------- #
# v1.0.26: DECLARED UNWIRED. `[ ok ]` has only ever meant "the module imports  #
# and its version matches the manifest". It has never meant "anything uses     #
# it". core/quality_gates.py v1.0.1 ships with 161 lines of its own tests and  #
# ZERO production callers, and this verifier reports it green — a fully green  #
# verdict sitting on top of inert code.                                        #
# A module may legitimately be parked ahead of its consumer, so an unwired     #
# module is not automatically a fault. It is a DECISION that must be recorded. #
# Same contract as DECLARED_DISARMS: listed here => printed with its reason,   #
# not scored. Not listed => DRIFT, so it cannot be parked by forgetting.       #
# --------------------------------------------------------------------------- #
DECLARED_UNWIRED: Dict[str, str] = {
    "core.quality_gates":
        "found unwired 2026-07-27 during the full-repo review. Library is "
        "complete and tested (tests/test_quality_gates.py) but no production "
        "caller exists. Either wire it into the decision path or retire it — "
        "this entry records the finding, it does not bless it.",
}

FLAGS: List[Tuple[str, str, str, bool]] = [
    ('TFB_HORIZON_COHERENT', '', 'published horizon-label coherence', False),
    ('TFB_STRICT_INVEST_GATE', '0', 'INVEST demotion below execution floors', False),
    ('TFB_T10_REL_FLOOR_MODE', 'gate', 'Top10 reliability floor policy', False),
    ('TFB_MARGIN_PUBLISH', 'off', 'margin publication receipt contract', False),
    ('TFB_PRICE_PRECISION', '0', 'seven significant digits for small prices', False),
    ('TFB_OPP_FX_USX_SUBUNIT', '0', 'US-cent currency parent conversion', False),
    ('TFB_EODHD_CRYPTO_MAP', '0', 'native EODHD explicit crypto pairs', False),
    ('TFB_CRYPTO_NAME_GATE', 'off', 'Yahoo fundamentals crypto-name screen', False),
    ('TFB_YAHOO_ID_ALIAS', '0', 'verified Yahoo ids for dead or colliding page tickers', False),
    ('TFB_EODHD_ANALYST_TARGET', '0', 'EODHD analyst target through the fallback and fund cache', False),

    ("TFB_COMPLIANCE_GATE_ENABLED", "0", "compliance gate evaluates", False),
    ("TFB_SHADOW_COMPLIANCE", "0", "selector logs [SHADOW-GATE]", False),
    ("TFB_ENRICH_COMPLIANCE", "0", "quotes carry compliance stamp", False),
    ("TFB_OPP_NETEDGE_ANNOTATE", "0", "tickets carry net-edge stamp", False),
    ("TFB_PA_HOLDEDGE_ANNOTATE", "0", "holdings carry hold-edge stamp", False),
    ("TFB_OPP_VENUE_FLOORS", "0", "sub-floor tickets defer (D-8)", False),
    ("TFB_SCORE_ROI_SOFTCAP", "0", "ROI soft-cap ends 35/17.5 saturation", False),
    ("TFB_TOP10_TRADABILITY_GATE", "0", "untradable names excluded (D-10)", False),
    ("TFB_OPP_STOP_VOL_UNITS_FIX", "0", "stop volatility units fixed (D-11)", False),
    ("TFB_OPP_REF_CONSERVATIVE", "0", "ticket ref = min(valuation, engine 12M) (D-12)", False),
    ("TFB_PA_PROTECT_SUKUK", "1", "sukuk never a SELL leg (D-9)", True),
    ("TFB_TRACK_CA_LEDGER", "1", "confirmed CA forces verification", True),
    ("TFB_SR_TRANSIENT_RETRY", "1", "sheets reads retry transient transport errors", True),
    # 2026-10-21: core/symbols_reader 8.7.0 - protective, default on, Render-scoped.
    ("TFB_SR_THREAD_LOCAL_SERVICE", "1", "sheets reader builds one Google service per thread", True),
    ("TRACK_HORIZONS", "1M,3M", "7D/14D checkpoints recorded", False),
    ("TFB_BACKTEST_KSA_YF", "0", "deep history unblocks hypothesis backtest", False),
    ("TFB_BACKTEST_NONOVERLAP", "0", "non-overlapping windows (honest t-stat)", False),
    ("TFB_BACKTEST_DSR_GATE", "0", "deflated-Sharpe penalty on acceptance", False),
    ("TFB_OPP_STOP_VOL_MULT", "2.5", "stop = mult x monthlyized vol", False),
    ("TFB_SYNC_NAME_DEDUP_MODE", "", "duplicate-name quarantine (D-4)", False),
    ("TFB_ROI12_SOFTCAP_GATE", "off", "provider target ROI12 ceiling (off|observe|enforce)", False),
    ("TFB_TUPLE_NOISE_RELEASE", "off", "precision-evidenced tuple release (off|observe|enforce)", False),
    ("TFB_EQ_ROI_UNIT_SENTRY", "off", "enriched-quote fraction-unit sentry (off|observe|enforce)", False),
    ("TRACK_DEDUP_SIGNAL_HISTORY", "off", "same-day repetition measurement only, including enforce", False),
    ("TRACK_CANONICAL_TARGETS", "0", "new tracker targets use versioned percentage-point receipts", False),
    ("TRACK_SIGNAL_PUBLICATION_MODE", "off", "immutable publication-key idempotent append (off|immutable)", False),
    ("TRACK_PUBLICATION_ID", "", "source publication identity; required for immutable writes", False),
    ("TFB_DQ_AUDIT_MODE", "off", "nightly workbook audit (off|observe|enforce)", False),
    ("TFB_WARNINGS_COMPACT", "off", "market Warnings compaction, WP-6 (off|observe|enforce)", False),
    ("TFB_SCORING_SETTLE", "off", "F-7 settle loop runs; observe AND enforce withhold non-converged/error rows (enforce also publishes the settled row) (off|observe|enforce)", False),
    ("TFB_SCORING_SETTLE_PAGES", "", "F-7 enforce scope: market pages (Global_Markets,Market_Leaders,Commodities_FX,Mutual_Funds) whose symbols TFB_SCORING_SETTLE=enforce may settle, by each symbol's inferred market; unset/all = every market, other names ignored (engine 5.157.0+)", False),
    ("TFB_SETTLE_UNRESOLVED", "off", "non-converged rows publish pass-1 scores as WATCHLIST, WP-2b; inert while TFB_SCORING_SETTLE is off (off|observe|enforce)", False),
    ("TFB_RANK_OVERALL_PAGE", "off", "sync publishes Rank (Overall) as a whole-page rank, WP-2c (off|observe|enforce)", False),
    ("TFB_TICKET_FRESHNESS_GATE", "1", "stale-priced candidates defer (W-2)", True),
    ("TFB_TICKET_MAX_QUOTE_AGE_MIN", "15", "in-session live-quote max age (W-2)", False),
    ("TFB_TICKET_FALLBACK_MAX_AGE_H", "78", "no-calendar freshness cap (W-2)", False),
    ("TFB_YC_SYMBOL_SKIP", "", "yahoo-chart hard-skips dead symbols (W-5)", False),
    ("TFB_SHARIAH_SHEET_ID", "", "authority reader workbook override (P0-B)", False),
    ("TFB_SHADOW_PRICE_HONESTY", "1", "scorer excludes stale bars, honest exclusions (P0-C)", True),
    ("TFB_SHADOW_MIN_FRESH_PCT", "60", "challenger fresh-coverage floor (P0-C)", False),
    ("TFB_COMPLIANCE_SURFACE_GATE", "1", "KSA authority FAIL blocks candidates", True),
    ("TFB_ELIGIBILITY_GATE", "1", "Nomu + foreign-restricted blocked (operator universe)", True),
    ("TFB_EXIT_BY_RULE_GATE", "1", "held FAIL names force EXIT-BY-RULE, uncappable", True),
    ("TFB_SHARIAH_FAIL_LIST", "", "authority FAIL override list (CSV)", False),
    ("TFB_EXIT_BY_RULE_EXTRA", "", "operator model-screen exits, e.g. BBD.US,NMM.US", False),
    ("TFB_KSA_FOREIGN_RESTRICTED", "4030.SR", "broker-rejected symbols for the operator", False),
    ("TFB_OPP_PREGATE_ORDER", "1", "candidate clamp cuts the QUALITY slice, not arrival order", True),
    ("TFB_OPP_SELL_CLASS_GATE", "1", "sell-class names excluded from candidates", True),
    ("TFB_TRIM_BY_RULE_GATE", "1", "risk-budget trims uncappable by low confidence", True),
    ("TFB_PA_PRECEDENCE_GATE", "1", "allocator may narrow the engine verdict, never upgrade", True),
    ("TFB_OPP_MAX_CANDIDATES", "0", "0 = full pool; >0 clamps the scan (pregate-ordered)", False),
    ("TFB_OPP_INVESTABILITY_GATE", "0", "engine WATCHLIST/BLOCKED excluded from candidates", False),
    ("TFB_OPP_RANK_BY_ENGINE_ROI", "0", "INVEST pool ordered by engine 12M, not opportunity score", False),
    ("TFB_OPP_AUDIT_ROWS_MAX", "0", "0 = unlimited written audit rows", False),
    ("TFB_ADV_ENGINE_CALL_TIMEOUT", "0", "engine call fails SOFT before Render's ~100s edge kill (502 guard)", True),
    ("TFB_ADV_ENGINE_CALL_TIMEOUT_S", "75", "edge-guard budget in seconds", False),
    ("TFB_PF_IDENTITY_GATE", "0", "holding identity mismatch blocks its action", False),
    ("TFB_PF_CONFIRM_PERSIST", "1", "ADD needs 2 consecutive days before funding", True),
    ("TFB_PF_VF_CONFLICT_GUARD", "0", "valuation EXIT/TRIM withheld on provider conflict", False),
    ("TFB_RULE1B_CAPPED_EXIT_GATE", "1", "capped EXIT still surfaces as a rule exit", True),
    ("TFB_PA_SUKUK_ASSET_CLASS", "0", "sukuk scored on its own asset-class rules", False),
    ("TFB_OPP_BUILD_OFFLOOP", "0", "opportunity build runs off the event loop under a budget (502 cure)", True),
    ("TFB_OPP_BUILD_TIMEOUT_S", "70", "off-loop build budget in seconds", False),
    # v1.0.56 (P0-1): dispatch-only release workflow gates, both default off.
    ("TFB_DECISION_RELEASE", "0", "audited decision-feed release may promote EXECUTABLE (P0-1)", False),
    ("TFB_DECISION_RELEASE_KILL", "0", "no feed promotion; dispatches retract any EXECUTABLE (P0-1)", False),
]

_ARMED = {"1", "true", "yes", "on"}
# v1.0.16: tokens that SOME production modules accept as true and others do not
# (see the version note). A flag carrying one of these is genuinely ambiguous:
# track_performance reads "enabled" as ON while advanced_analysis reads it as OFF.
# We do NOT silently widen _ARMED — that would print CLEAN over a half-armed
# protection. We name the disagreement instead.
_ARMED_AMBIGUOUS = {"y", "t", "enabled", "enable"}


def _bool_ambiguity(value: Any) -> str:
    """'' when the token is unambiguous, else a message naming the split."""
    tok = str(value or "").strip().lower()
    if tok in _ARMED_AMBIGUOUS:
        return ("%r is read as ON by track_performance/data_engine_v2 and as OFF "
                "by advanced_analysis — use 1 or 0" % tok)
    return ""

# v1.0.2: not every env var is a toggle. A multiplier or a mode string is a
# PARAMETER — reporting TFB_OPP_STOP_VOL_MULT=1.5 as "off" because 1.5 is not
# in {1,true,yes,on} is a false alarm on a correctly configured system, which
# is worse than no check at all. Parameters report SET vs DEFAULT instead.
_VALUE_FLAGS = {"TFB_HORIZON_COHERENT", "TFB_T10_REL_FLOOR_MODE",
                "TFB_MARGIN_PUBLISH", "TFB_CRYPTO_NAME_GATE",
                "TFB_OPP_STOP_VOL_MULT", "TFB_BACKTEST_MIN_DSR",
                "TRACK_HORIZONS", "TFB_SYNC_NAME_DEDUP_MODE", "TFB_WARNINGS_COMPACT",
                "TFB_TICKET_MAX_QUOTE_AGE_MIN", "TFB_TICKET_FALLBACK_MAX_AGE_H",
                "TFB_YC_SYMBOL_SKIP", "TFB_SHARIAH_SHEET_ID",
                "TFB_SHADOW_MIN_FRESH_PCT",
                "TFB_SHARIAH_FAIL_LIST", "TFB_EXIT_BY_RULE_EXTRA",
                "TFB_KSA_FOREIGN_RESTRICTED",
                "TFB_OPP_MAX_CANDIDATES", "TFB_OPP_AUDIT_ROWS_MAX",
                "TFB_ADV_ENGINE_CALL_TIMEOUT_S", "TFB_OPP_BUILD_TIMEOUT_S",
                "TFB_SCORING_SETTLE", "TFB_SCORING_SETTLE_PAGES", "TFB_SETTLE_UNRESOLVED", "TFB_RANK_OVERALL_PAGE",
                "TFB_ROI12_SOFTCAP_GATE", "TFB_TUPLE_NOISE_RELEASE", "TFB_EQ_ROI_UNIT_SENTRY",
                "TRACK_DEDUP_SIGNAL_HISTORY", "TRACK_SIGNAL_PUBLICATION_MODE", "TRACK_PUBLICATION_ID",
                "TFB_DQ_AUDIT_MODE"}  # v1.0.49 (WP-2bc)

# v1.0.3: SCOPE. These live in GitHub workflow env blocks, never in Render, so
# this script — which reads the LOCAL process environment — structurally
# cannot see them. Reporting them as "using default" implied they were
# unconfigured when they were correctly committed to daily_sync.yml. A checker
# that cannot observe something must say so, not report absence as a finding.
# v1.0.13: ONLY flags consumed by scripts running inside GitHub Actions. Every
# flag the FastAPI process reads must stay Render-scoped so this shell reports
# the live truth. (The rule lists are read by opportunity_builder INSIDE the
# backend, so they belong here no longer.)
_WORKFLOW_SCOPED = {"TRACK_HORIZONS", "TFB_SYNC_NAME_DEDUP_MODE",
                    "TFB_SHADOW_PRICE_HONESTY", "TFB_SHADOW_MIN_FRESH_PCT",
                    "TFB_WARNINGS_COMPACT",  # v1.0.47 (WP-6): daily_sync / page_refresh_recovery env only
                    "TFB_RANK_OVERALL_PAGE", "TRACK_DEDUP_SIGNAL_HISTORY", "TRACK_CANONICAL_TARGETS",
                    "TRACK_SIGNAL_PUBLICATION_MODE", "TRACK_PUBLICATION_ID", "TFB_DQ_AUDIT_MODE",  # v1.0.49 (WP-2c): daily_sync / page_refresh_recovery env only
                    "TFB_DECISION_RELEASE", "TFB_DECISION_RELEASE_KILL"}  # v1.0.56 (P0-1): release_decision_feed.yml env only

# v1.0.13: numeric budgets whose SAFE band matters — "set" is not "correct".
_RANGE_FLAGS = {
    "TFB_OPP_MAX_CANDIDATES": (300.0, 2000.0),
    "TFB_OPP_AUDIT_ROWS_MAX": (0.0, 1000.0),
    "TFB_OPP_BUILD_TIMEOUT_S": (60.0, 80.0),
    "TFB_ADV_ENGINE_CALL_TIMEOUT_S": (60.0, 85.0),
}

# v1.0.16: values that are ALWAYS legal for a range flag regardless of the band,
# because the flag documents them as a sentinel rather than as a quantity.
# TFB_OPP_MAX_CANDIDATES=0 means "no clamp / full pool" (see FLAGS) and is also
# the code default, so it can be set explicitly and must never read as drift.
_RANGE_SENTINELS = {
    "TFB_OPP_MAX_CANDIDATES": {0.0},
}


def _range_violation(name: str, live: Any) -> str:
    """v1.0.13: '' when fine, else 'value not in lo..hi'. Unset values are
    NOT violations — the code default governs and is documented per flag."""
    band = _RANGE_FLAGS.get(name)
    raw = str(live if live is not None else "").strip()
    if not band or not raw:
        return ""
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return "%s not numeric (expected %g..%g)" % (raw, band[0], band[1])
    if v in _RANGE_SENTINELS.get(name, ()):   # v1.0.16: documented sentinel
        return ""
    if v < band[0] or v > band[1]:
        return "%g not in %g..%g" % (v, band[0], band[1])
    return ""


def check_modules() -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for path, attr, expected, label in MODULES:
        rec: Dict[str, Any] = {"module": path, "label": label,
                               "expected": expected or None}
        try:
            mod = importlib.import_module(path)
            live = str(getattr(mod, attr, "") or "")
            if not live:                      # tolerate alternate attribute names
                for alt in ("__version__", "MODULE_VERSION", "SCRIPT_VERSION",
                            "ENGINE_VERSION", "VERSION"):
                    live = str(getattr(mod, alt, "") or "")
                    if live:
                        break
            rec["live"] = live or None
            if not expected:
                rec["status"] = "INFO"
            elif not live:
                rec["status"] = "NO_VERSION"
            elif live == expected:
                rec["status"] = "OK"
            else:
                rec["status"] = ("AHEAD" if _newer(live, expected) else "BEHIND")
        except Exception as exc:  # noqa: BLE001
            rec["live"] = None
            rec["status"] = "MISSING"
            rec["error"] = f"{type(exc).__name__}: {exc}"
        out.append(rec)
    return out


def _repo_root() -> Optional[str]:
    """Locate the repo tree from this file. None if it cannot be identified —
    the wiring check is then skipped entirely rather than guessed at."""
    here = os.path.dirname(os.path.abspath(__file__))
    for cand in (os.path.dirname(here), here):
        if os.path.isdir(os.path.join(cand, "core")) and \
                os.path.isdir(os.path.join(cand, "routes")):
            return cand
    return None


def check_wiring() -> List[Dict[str, Any]]:
    """v1.0.26 — which manifest modules have NO caller anywhere in the tree.

    Counts inbound references by source text across core/, routes/, scripts/
    and integrations/, excluding the module's own file, tests/ (a test is not
    a consumer — that is precisely how quality_gates hid), and this verifier
    (naming a module in a manifest is not using it).

    Fail-soft: any error returns [] and the section is simply not printed. A
    verifier that dies on an optional diagnostic is worse than one without it.
    """
    out: List[Dict[str, Any]] = []
    try:
        root = _repo_root()
        if not root:
            return []
        sources: List[str] = []
        for sub in ("core", "routes", "scripts", "integrations"):
            base = os.path.join(root, sub)
            if not os.path.isdir(base):
                continue
            for dirpath, dirnames, filenames in os.walk(base):
                dirnames[:] = [d for d in dirnames
                               if d not in ("__pycache__", "tests")]
                for fn_ in filenames:
                    if fn_.endswith(".py"):
                        sources.append(os.path.join(dirpath, fn_))

        self_path = os.path.abspath(__file__)
        cache: Dict[str, str] = {}
        for path, _attr, _exp, label in MODULES:
            own = os.path.join(root, path.replace(".", os.sep) + ".py")
            leaf = path.rsplit(".", 1)[-1]
            needles = (path, "import " + leaf)
            hits: List[str] = []
            for src in sources:
                if os.path.abspath(src) in (self_path, os.path.abspath(own)):
                    continue
                try:
                    if src not in cache:
                        with open(src, "r", encoding="utf-8",
                                  errors="replace") as fh:
                            cache[src] = fh.read()
                    body = cache[src]
                except Exception:  # noqa: BLE001
                    continue
                if any(n in body for n in needles):
                    hits.append(os.path.relpath(src, root))
            if not hits:
                out.append({"module": path, "label": label,
                            "declared": path in DECLARED_UNWIRED,
                            "reason": DECLARED_UNWIRED.get(path, "")})
        return out
    except Exception:  # noqa: BLE001
        return []


def check_coverage() -> Dict[str, Any]:
    """v1.0.26 — how much of the versioned surface this manifest can even see.

    CLEAN has never meant "the system is clean". It means "the modules I was
    told to look at are clean". On 2026-07-27 that was 15 of 55 versioned
    modules — 27% — and the two at the centre of that day's root-cause work
    (routes.advisor, routes.analysis_sheet_rows) were both invisible.

    REPORTED, NOT SCORED. Pinning a module is a decision that should carry
    evidence, and forcing DRIFT until 40 pins appear would make the verifier
    permanently red — the exact failure v1.0.25 was written to prevent. This
    turns an unknown into a measurement and leaves the decision with the
    operator. Fail-soft: returns zeros if the tree cannot be read.
    """
    try:
        root = _repo_root()
        if not root:
            return {}
        pinned = {m[0] for m in MODULES}
        found: List[Tuple[str, str]] = []
        for sub in ("core", "routes", "integrations"):
            base = os.path.join(root, sub)
            if not os.path.isdir(base):
                continue
            for dirpath, dirnames, filenames in os.walk(base):
                dirnames[:] = [d for d in dirnames if d != "__pycache__"]
                for fn_ in filenames:
                    if not fn_.endswith(".py") or fn_ == "__init__.py":
                        continue
                    full = os.path.join(dirpath, fn_)
                    mod = os.path.relpath(full, root)[:-3].replace(os.sep, ".")
                    try:
                        with open(full, "r", encoding="utf-8",
                                  errors="replace") as fh:
                            body = fh.read()
                    except Exception:  # noqa: BLE001
                        continue
                    m = (re.search(r'^__version__\s*=\s*"([\d.]+)"', body, re.M)
                         or re.search(r'^[A-Z_]*VERSION\s*=\s*"([\d.]+)"',
                                      body, re.M))
                    if m:
                        found.append((mod, m.group(1)))
        unpinned = sorted(m for m, _v in found if m not in pinned)
        return {"found": len(found), "pinned": len(pinned),
                "unpinned": unpinned}
    except Exception:  # noqa: BLE001
        return {}


def _newer(a: str, b: str) -> bool:
    def parts(v: str) -> List[int]:
        out = []
        for chunk in str(v).split("."):
            digits = "".join(c for c in chunk if c.isdigit())
            out.append(int(digits) if digits else 0)
        return out
    pa, pb = parts(a), parts(b)
    n = max(len(pa), len(pb))
    pa += [0] * (n - len(pa))
    pb += [0] * (n - len(pb))
    return pa > pb


def check_scripts() -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    scripts_dir = os.path.join(_ROOT, "scripts")
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    for name, expected, label in SCRIPTS:
        rec: Dict[str, Any] = {"module": name, "label": label,
                               "expected": expected}
        try:
            mod = importlib.import_module(name)
            live = str(getattr(mod, "SCRIPT_VERSION", "") or "")
            if not live:  # v1.0.7: calendar_sync-convention scripts use __version__
                live = str(getattr(mod, "__version__", "") or "")
            if not live:  # Read-only audit scripts use VERSION.
                live = str(getattr(mod, "VERSION", "") or "")
            rec["live"] = live or None
            rec["status"] = ("OK" if live == expected else
                             "NO_VERSION" if not live else
                             "AHEAD" if _newer(live, expected) else "BEHIND")
        except Exception as exc:  # noqa: BLE001
            rec["live"] = None
            rec["status"] = "MISSING"
            rec["error"] = f"{type(exc).__name__}: {exc}"
        out.append(rec)
    return out


def _explicitly_set(f: Dict[str, Any]) -> bool:
    """v1.0.49: a flag record whose env var is present and non-blank."""
    return bool(f.get("set")) and str(f.get("value") or "").strip() != ""


def check_flags() -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for name, default, meaning, kill in FLAGS:
        raw = os.getenv(name)
        live = raw if raw is not None else default
        kind = "value" if name in _VALUE_FLAGS else "bool"
        if name == "TRACK_HORIZONS":
            armed = bool(raw) and ("1W" in raw or "2W" in raw)
        elif name == "TFB_SYNC_NAME_DEDUP_MODE":
            armed = str(live).strip().lower() == "quarantine"
        elif name == "TFB_SCORING_SETTLE":
            # v1.0.49 (WP-2bc review): NOT the exact-word rule below. Any word but
            # off runs the F-7 settle loop, and observe already withholds
            # non-converged / error rows exactly as enforce does (blank score and
            # rank, DO_NOT_INVEST, WATCHLIST). It is also what makes
            # TFB_SETTLE_UNRESOLVED take effect. So observe reads as ARMED too.
            armed = str(live).strip().lower() in ("observe", "enforce")
        elif name == "TRACK_DEDUP_SIGNAL_HISTORY":
            armed = False  # Both observe/enforce are explicitly measurement-only.
        elif name == "TRACK_SIGNAL_PUBLICATION_MODE":
            armed = str(live).strip().lower() == "immutable"
        elif name == "TFB_DQ_AUDIT_MODE":
            armed = str(live).strip().lower() in ("observe", "enforce")
        elif name in ("TFB_WARNINGS_COMPACT", "TFB_SETTLE_UNRESOLVED",
                      "TFB_RANK_OVERALL_PAGE", "TFB_ROI12_SOFTCAP_GATE",
                      "TFB_TUPLE_NOISE_RELEASE", "TFB_EQ_ROI_UNIT_SENTRY",
                      "TFB_CRYPTO_NAME_GATE", "TFB_MARGIN_PUBLISH",
                      "TFB_HORIZON_COHERENT"):  # same production exact-word rule
            # v1.0.47 (WP-6): same exact-word rule as the dedup mode above -
            # "observe" only measures, so only "enforce" may read as ARMED.
            armed = str(live).strip().lower() == "enforce"
        elif kind == "value":
            # a parameter is "armed" when explicitly configured, whatever value
            armed = raw is not None and str(raw).strip() != ""
        else:
            armed = str(live).strip().lower() in _ARMED
        out.append({"flag": name, "value": live, "set": raw is not None,
                    "default": default, "armed": armed, "meaning": meaning,
                    "kill_switch": kill, "kind": kind,
                    "scope": ("workflow" if name in _WORKFLOW_SCOPED
                              else "render"),
                    # v1.0.16: "default" appeared twice here; the second literal
                    # silently replaced the first. Same value, so no behaviour
                    # change, but a duplicate key in an audit record is exactly
                    # the kind of thing that hides a real one later.
                    "ambiguous": (_bool_ambiguity(live)
                                  if kind not in ("value",) else ""),
                    "range_bad": _range_violation(name, raw)})
    return out


def run_selftests(timeout: int = 120) -> List[Dict[str, Any]]:
    targets = [("core/regime.py", "regime"), ("core/risk_limits.py", "risk limits"),
               ("core/validation.py", "validation"), ("core/regret.py", "regret"),
               ("core/compliance_gate.py", "compliance gate"),
               ("core/shariah_authority.py", "shariah authority")]
    out: List[Dict[str, Any]] = []
    for rel, label in targets:
        path = os.path.join(_ROOT, rel)
        if not os.path.exists(path):
            out.append({"target": rel, "label": label, "status": "MISSING"})
            continue
        try:
            p = subprocess.run([sys.executable, path], capture_output=True,
                               text=True, timeout=timeout, cwd=_ROOT)
            tail = [ln for ln in (p.stdout or "").strip().splitlines()
                    if "SELFTEST" in ln]
            # v1.0.16: returncode 0 alone proved only that the process exited,
            # not that it tested anything. The SELFTEST marker is now required.
            if p.returncode != 0:
                st = "FAIL"
            elif not tail:
                st = "NO_MARKER"
            else:
                st = "PASS"
            out.append({"target": rel, "label": label, "status": st,
                        "summary": (tail[-1] if tail else
                                    "exited 0 but printed no SELFTEST line")})
        except Exception as exc:  # noqa: BLE001
            out.append({"target": rel, "label": label, "status": "ERROR",
                        "summary": f"{type(exc).__name__}: {exc}"})
    return out


def _exit_code(verdict: str, strict: bool) -> int:
    """Map a verdict to a process exit status.

    v1.0.15. DEFAULT BEHAVIOUR IS UNCHANGED FROM v1.0.14: FAIL -> 1, everything
    else -> 0. That is deliberate; existing callers must not change meaning
    underneath them.

    With --strict, DRIFT gets its own status (2) so a deployment pipeline can
    refuse to continue over a configuration this verifier has already judged
    unsafe. Absence of --strict is the kill-switch: drop the flag and v1.0.14
    semantics return exactly.

        CLEAN -> 0
        DRIFT -> 2 (strict) / 0 (default)
        FAIL  -> 1
    """
    if verdict == "FAIL":
        return 1
    if strict and verdict == "DRIFT":
        return 2
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftests", action="store_true",
                    help="also run each module's selftest")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--strict", action="store_true",
                    help="exit 2 on DRIFT (default: DRIFT exits 0, as v1.0.14)")
    args = ap.parse_args(argv)

    mods = check_modules()
    scripts = check_scripts()
    flags = check_flags()
    tests = run_selftests() if args.selftests else []

    drift = [m for m in mods + scripts
             if m["status"] in ("BEHIND", "AHEAD", "NO_VERSION")]
    missing = [m for m in mods + scripts if m["status"] == "MISSING"]
    # v1.0.16: NO_MARKER is not a failure — the target ran and exited clean, we
    # simply cannot prove it tested anything. That is drift, not breakage.
    failed = [t for t in tests if t["status"] in ("FAIL", "ERROR", "MISSING")]
    nomarker = [t for t in tests if t["status"] == "NO_MARKER"]
    # v1.0.11: a kill-switch that ships ARMED but reads disarmed on the live
    # box is a silently unprotected system — it must never print CLEAN.
    _all_disarmed = [f for f in flags
                     if f.get("kill_switch") and not f.get("armed")
                     and f.get("scope") != "workflow"]
    # v1.0.25: an operator-approved disarm is reported, never scored.
    declared = [f for f in _all_disarmed if f["flag"] in DECLARED_DISARMS]
    disarmed = [f for f in _all_disarmed if f["flag"] not in DECLARED_DISARMS]
    out_of_range = [f for f in flags if f.get("range_bad")]
    # v1.0.16: a token that half the codebase reads as ON and half as OFF is not
    # a clean configuration, whichever way this verifier happens to guess.
    ambiguous = [f for f in flags
                 if f.get("ambiguous") and f.get("scope") != "workflow"]
    # v1.0.26: an UNDECLARED unwired module is drift; a declared one is a
    # recorded decision and is reported without scoring.
    _wiring = check_wiring()
    unwired = [w for w in _wiring if not w["declared"]]
    declared_unwired = [w for w in _wiring if w["declared"]]

    verdict = ("FAIL" if (missing or failed)
               else "DRIFT" if (drift or disarmed or out_of_range or unwired
                                or ambiguous or nomarker)
               else "CLEAN")

    if args.json:
        print(json.dumps({"version": SCRIPT_VERSION, "verdict": verdict,
                          "modules": mods, "scripts": scripts,
                          "flags": flags, "selftests": tests}, indent=2))
        return _exit_code(verdict, args.strict)

    print(f"TFB DEPLOYMENT VERIFIER v{SCRIPT_VERSION}"
          + ("   [--strict: DRIFT will exit 2]" if args.strict else ""))
    print("=" * 64)
    print("\nMODULES")
    for m in mods + scripts:
        mark = {"OK": "  ok  ", "INFO": " info ", "BEHIND": "BEHIND",
                "AHEAD": "AHEAD ", "MISSING": "MISS! ",
                "NO_VERSION": "NOVER "}.get(m["status"], "  ?   ")
        exp = f"(expected {m['expected']})" if m.get("expected") and m["status"] != "OK" else ""
        print(f"  [{mark}] {m['label']:<28} {str(m.get('live') or '-'):<10} {exp}")
        if m.get("error"):
            print(f"           -> {m['error']}")

    print("\nFLAGS")
    for f in flags:
        if f.get("scope") == "workflow":
            state = "GH-ENV"
        elif f.get("kind") == "value":
            # v1.0.49: SET/DEFAULT means "explicitly configured". For a generic value
            # flag that equals `armed`; for the mode flags (armed only on certain
            # words) it does not, so read it from the record itself.
            state = " SET  " if (f["armed"] or _explicitly_set(f)) else "DEFAULT"
        else:
            state = "ARMED " if f["armed"] else "  off "
        if f.get("scope") == "workflow":
            src = "  (set in daily_sync.yml — NOT visible from this shell)"
        else:
            src = "" if f["set"] else "  (not set — using default)"
        if f.get("ambiguous"):
            note = "  [AMBIGUOUS TOKEN — see footer]"
        elif f.get("range_bad"):
            note = "  [OUT OF SAFE RANGE %s]" % (f["range_bad"],)
        elif f["kill_switch"] and not f["armed"]:
            note = ("  [protection expected ARMED in production]"
                    if str(f.get("default")) == "0"
                    else "  [kill-switch: off DISABLES protection]")
        else:
            note = ""
        print(f"  [{state}] {f['flag']:<32} {str(f['value'])[:14]:<15} {f['meaning']}{src}{note}")

    if tests:
        print("\nSELFTESTS")
        for t in tests:
            print(f"  [{t['status']:<5}] {t['label']:<24} {t.get('summary','')}")

    armed_n = sum(1 for f in flags
                  if f["armed"] and f.get("scope") != "workflow")
    wf_n = sum(1 for f in flags if f.get("scope") == "workflow")
    print("\n" + "=" * 64)
    if verdict == "CLEAN":
        # v1.0.16 (audit finding 4): CLEAN is a statement about the Render
        # process this shell can see. Workflow-scoped values live in
        # daily_sync.yml and are NOT part of this verdict.
        print("SCOPE: Render process configuration only — "
              "workflow-scoped flags must be read in daily_sync.yml")
    print(f"VERDICT: {verdict}   modules {len(mods)+len(scripts)} "
          f"({len(drift)} drift, {len(missing)} missing) | "
          f"flags {armed_n}/{len(flags) - wf_n} armed "
          f"(+{wf_n} workflow-scoped, verify in daily_sync.yml)"
          + (f" | selftests {sum(1 for t in tests if t['status']=='PASS')}"
             f"/{len(tests)}" if tests else ""))
    if drift:
        print("  drift: " + ", ".join(f"{m['label']}={m.get('live')}" for m in drift))
    if out_of_range:
        print("  OUT OF RANGE: " + ", ".join(
            "%s=%s" % (f["flag"], f["value"]) for f in out_of_range))
    if disarmed:
        print("  UNARMED PROTECTIONS: "
              + ", ".join(f["flag"] for f in disarmed))
    if declared:
        print("  DECLARED DISARMS (operator-approved, not scored as drift):")
        for f in declared:
            print("    %s = %s" % (f["flag"], f.get("value")))
            print("      %s" % DECLARED_DISARMS[f["flag"]])
    if ambiguous:
        print("  AMBIGUOUS BOOLEANS (production modules disagree on these tokens):")
        for f in ambiguous:
            print("    %s=%s -> %s" % (f["flag"], f["value"], f["ambiguous"]))
    if nomarker:
        print("  SELFTEST UNPROVEN: "
              + ", ".join(t["label"] for t in nomarker)
              + "  (exit 0 but no SELFTEST line printed)")
    _cov = check_coverage()
    if _cov.get("found"):
        _pct = 100.0 * _cov["pinned"] / _cov["found"]
        print("  MANIFEST COVERAGE: %d of %d versioned modules pinned (%.0f%%)"
              " — CLEAN is scoped to the pinned set, not the system"
              % (_cov["pinned"], _cov["found"], _pct))
        if _cov.get("unpinned"):
            print("    unpinned (invisible to this verifier): "
                  + ", ".join(_cov["unpinned"][:8])
                  + (" ... +%d more" % (len(_cov["unpinned"]) - 8)
                     if len(_cov["unpinned"]) > 8 else ""))
    if unwired:
        print("  UNWIRED (version-pinned, zero callers, NOT declared): "
              + ", ".join(w["label"] for w in unwired))
    if declared_unwired:
        print("  DECLARED UNWIRED (recorded decision, not scored as drift):")
        for w in declared_unwired:
            print("    %s" % w["module"])
            print("      %s" % w["reason"])
    if missing:
        print("  MISSING: " + ", ".join(m["label"] for m in missing))
    unarmed = [f["flag"] for f in flags
               if not f["armed"] and not f["kill_switch"]
               and f.get("kind") != "value" and f.get("scope") != "workflow"]
    undef = [f["flag"] for f in flags
             if not f["armed"] and not _explicitly_set(f) and f.get("kind") == "value"
             and f.get("scope") != "workflow"]
    if unarmed:
        print("  not armed: " + ", ".join(unarmed))
    if undef:
        print("  using default: " + ", ".join(undef))
    return _exit_code(verdict, args.strict)


if __name__ == "__main__":
    sys.exit(main())
