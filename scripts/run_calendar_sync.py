#!/usr/bin/env python3
# scripts/run_calendar_sync.py
"""
================================================================================
Calendar Sync — v1.0.0 (F1 wiring, Option B: sheet-as-bus, off request path)
================================================================================
NEW script (owner greenlight 2026-07-05: "go with the recommended one").

WHAT THIS DOES
    Once a day (GitHub Actions: calendar_sync.yml), for the DECISION symbols:
      1. harvests symbols from the pages in TFB_CALENDAR_PAGES
         (default: Top_10_Investments + My_Portfolio),
      2. calls core.providers.calendar_provider.fetch_event_context_sync()
         (EODHD earnings + ex-dividend calendars; KSA symbols honestly None),
      3. REPLACES the Calendar_Events tab with one row per symbol:
         Symbol | Next Earnings Date | Days To Earnings | Next Ex-Div Date |
         Days To ExDiv | Updated At (Riyadh) | Source
    track_performance.py v6.15.0 reads this tab and merges the two date keys
    into the Top10 rows BEFORE building Signal_History snapshots — which is
    how the v6.14.0 "Days To Earnings"/"Days To ExDiv" columns fill.

WHY OPTION B (vs in-process cache on the backend)
    * The Top10 build runs ON the request path behind the ~100s Render edge
      timeout; live calendar calls there would risk it. This job runs entirely
      off that path — the backend and every route are UNTOUCHED (zero Render
      changes for this feature).
    * Calendar facts change at most daily; a daily sheet write is the honest
      cadence, and the sheet doubles as a human-auditable view of exactly
      which event data the system is conditioning on.
    * Scope is deliberately Top_10 + My_Portfolio (~tens of symbols): the
      ex-div endpoint is per-symbol, so widening to Market_Leaders (~1,100)
      means ~1,100 extra calls/day. Widen later via TFB_CALENDAR_PAGES once
      wanted — the code already supports it.

FAIL-SAFETY
    Provider disabled / key missing / any fetch error -> the tab still gets a
    full symbol list with blank dates and a Source note, so the tracker merge
    degrades to no-op instead of breaking. Sheet errors log and exit non-zero
    (the workflow surfaces red) but never raise tracebacks at the user.

ENV
    DEFAULT_SPREADSHEET_ID / SPREADSHEET_ID   production workbook id
    GOOGLE_SHEETS_CREDENTIALS                 service-account JSON (or base64)
    EODHD_API_KEY (+ TFB_CALENDAR_ENABLED=1)  consumed by calendar_provider
    TFB_CALENDAR_PAGES     default "Top_10_Investments,My_Portfolio"
    TFB_CALENDAR_SHEET     default "Calendar_Events"

USAGE
    python scripts/run_calendar_sync.py --dry-run    # print table, write nothing
    python scripts/run_calendar_sync.py --write      # write the tab (CI mode)
================================================================================
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import inspect
import json
import logging
import os
import re
import sys
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

# v1.1.0 (2026-07-22): STICKY DATES — replace-mode amnesia cured.
# EVIDENCE: EXE.US (earnings 2026-07-28, known since Monday) was stripped
# from the harvest pages by Tuesday's provider-429 wave; the full-tab
# REPLACE then erased its known FUTURE date, and Wednesday's selected EXE
# ticket rendered with no ⚠ tag — a protective layer silently lost to an
# unrelated page incident. FIX (merge semantics, three rules):
#   1. FILL:      a harvested symbol whose fetch returns no date inherits
#                 its prior FUTURE date (source column: "... +carried").
#   2. RESURRECT: a symbol missing from today's harvest but holding a
#                 prior FUTURE date keeps its row (the EXE case).
#   3. EXPIRE:    past dates are never carried — they die naturally.
# Fresh provider data always wins; carried rows are visibly marked; the
# summary line reports carried=/resurrected= for the audit chain.
# v1.1.1 (2026-07-23): TICKER-SHAPE GUARD — the pit_snapshot v1.0.1 lesson,
# ported. EVIDENCE (2026-07-22 evening audit of the production workbook):
# Calendar_Events carried section-leak rows in its Symbol column — FORECAST,
# COUNT, 402, 1298, VERSABANK, … — harvested off the Top_10 cockpit's
# multi-section layout exactly the way pit_snapshot's first live run proved
# (11 of 21 "symbols" were artifacts). Two leak paths existed here:
#   (1) harvest_symbols() filtered only blanks/spaces, so any section title
#       or bare count under a later Symbol column entered the universe and
#       burned a per-symbol provider call;
#   (2) WORSE — parse_prior() accepted ANY symbol holding a future date, so
#       the v1.1.0 RESURRECT rule made junk rows IMMORTAL: once a leak row
#       acquired a future date it would be carried forever, surviving every
#       REPLACE.
# FIX: every real decision symbol in this system carries a venue suffix
# (the pit v1.0.1 invariant); both the harvest and the prior-tab reader now
# accept ONLY ticker-shaped tokens (^[A-Z0-9]{1,8}\.[A-Z]{1,4}$ — verbatim
# the pit regex, kept identical ON PURPOSE so the two harvesters share one
# invariant). Existing contamination self-purges on the first run: junk
# can no longer harvest OR resurrect, and the tab is REPLACE-written, so
# the 2026-07-22 leak rows die without operator cleanup. Dropped counts are
# reported (junk_dropped= / prior_junk_purged=) for the audit chain. Note
# the shape excludes '='/'-' classes (GC=F, BRK-B): futures and unsuffixed
# share-classes are not calendar decision symbols today; widen the regex in
# BOTH scripts together if that invariant ever changes. Kill-switch:
# TFB_CALENDAR_TICKER_GUARD=0 restores v1.1.0 byte-identically (junk
# passes again). ZERO functions removed; additions: _ticker_guard_enabled,
# _is_ticker_shaped. Selftest grows 5 -> 9 with the exact production leak
# fixture.
# v1.1.2: validate sticky dates per field, retain either future event, and
# preserve a carried record's original source/as-of instead of stamping it now.
# v1.1.3: retain canonical hyphenated/class symbols, read the bounded full
# prior event table, and label missing event facts without inventing an as-of.
# v1.1.4: replace the complete header/body/tail in one atomic values request.
# A transport failure before commit no longer leaves known events erased;
# lost acknowledgement after commit leaves the complete new table, not a mix.
# v1.2.0 (2026-10-27): LAST REPORT DATE (program register A4, the
# post-earnings quarantine data lane). WHY: FRST.US was bought on 26 Oct two
# sessions after a 22% EPS miss (Q3 reported 22 Oct after the close; -4.1%
# and -3.7% on heavy volume the next sessions). This tab only knew its NEXT
# report (2027-01-28), so neither the cockpit's earnings tag nor the owner's
# manual earnings rule - both forward-only - could see that the name had just
# reported and missed. WHAT: TFB_CAL_LAST_REPORT = off (DEFAULT: the
# 7-column table, the A1:G read and write and every log line are v1.1.4 byte
# for byte) | on. When on, core.providers.calendar_provider v1.3.0
# fetch_last_earnings_sync() adds, per symbol, the LATEST report date in the
# last TFB_CALENDAR_DAYS_BACK days (default 21, 1..120) and its EPS surprise
# %, and three columns are appended AFTER Source: Last Earnings Date | Days
# Since Earnings | EPS Surprise %. Every existing reader is unaffected (the
# GAS cockpit reads A:G; the tracker and the brief read by header name).
# FILL-ONLY CARRY: a harvested symbol whose fresh fetch has no report keeps a
# prior row's last report while it is still inside the window (a provider 429
# must not erase a quarantine); a carried report never resurrects a symbol
# and expires with the window. The prior read widens to A1:J only when the
# tab already has 10 columns; the tab grows to 10 columns before the write.
# One summary line: last_report: with=n fresh=f carried=c window=Nd.
# Rollback: unset TFB_CAL_LAST_REPORT; the next run writes A1:G again and
# blanks H:J in the same atomic update (review fix below).
# Review fix (Codex P2 on PR #850): with the lane off the publication is
# A:G only, so rows could move under H:J values an earlier ON run left
# behind, and a re-arm inside the window would carry another row's report
# (FRST's -22.2% landing on ZTO). When the lane is off and the tab still
# holds the last-report block (>= 10 columns AND H1:J1 equal to the three
# last-report headers), the off run now writes A1:J with H:J blank, header
# included; a 7-column tab (never armed) stays v1.1.4 byte for byte.
# Functions added: _last_report_enabled, _last_report_window, _to_num,
# _days_since, _past_report, parse_prior_last, merge_last_report,
# last_report_cells, _stale_last_report_cols. Removed: 0.
# v1.3.0 (2026-11-03): DIVIDEND DETAIL (the corporate-action guard's data
# lane). WHY: this tab read 'INDV.US | Next Ex-Div Date 2026-11-03 | Days To
# ExDiv 1' on 2 Nov at 16:28 Riyadh; that day's cockpit issued an INDV.US
# ticket and the owner bought it. The dividend was an 8.13 USD special (about
# 22 % of the price; the shares opened ex-dividend at 28.15 and a 30 % US
# withholding applies to a Saudi-resident holder). The date was here; the
# size was not, so neither the cockpit nor the owner could tell a 22 %
# special from a 0.7 % quarterly payment. WHAT: TFB_CAL_DIVIDENDS = off
# (DEFAULT: nothing below runs; this tab, its reads, writes and every log
# line are v1.2.0 byte for byte) | on. When on, AFTER the Calendar_Events
# publication (which is unchanged) the HARVESTED decision symbols (before the
# calendar's sticky resurrection - review fix, Codex P2 on PR #905) go to
# calendar_provider v1.4.0 fetch_next_exdiv_detail_sync() and a SEPARATE tab
# (TFB_CAL_DIVIDENDS_SHEET, default Dividend_Events) is replaced in one
# atomic A1:J update: Symbol | Ex-Div Date | Days To ExDiv | Amount |
# Currency | Pay Date | Record Date | Period | Updated At (Riyadh) | Source.
# A separate tab keeps every Calendar_Events reader (the GAS cockpit reads
# A:G, the tracker and the brief read by header, the A4 lane owns H:J)
# untouched. FILL-ONLY CARRY: a harvested symbol whose fresh fetch has no
# dividend keeps a prior row while its ex-date is still in the future (a
# provider 429 must not erase a known special dividend); a carried row is
# marked '+carried' and keeps its own as-of; a symbol outside the harvest is
# never added. FAIL-SAFE: provider disabled or the tab unreadable -> the tab
# is left exactly as it is (nothing is blanked); a failed fetch publishes
# the prior rows only; a publication failure returns 3 (the calendar
# publication before it already succeeded). One summary line: dividends:
# with=n fresh=f carried=c -> <tab>. Rollback: unset TFB_CAL_DIVIDENDS (the
# tab stays as the last ON run left it; readers decide by its as-of).
# Functions added: _dividends_enabled, _dividends_sheet, parse_prior_div,
# merge_dividends, build_div_rows, dividend_lane. Removed: 0.
# v1.3.1 (2026-11-25): THE SHARED OPENER WAITS OUT THE SHEETS QUOTA. _open_book
# (used by 15 page jobs) authorizes gspread with sheets_backoff 1.0.0's client:
# every request, the open included, waits out an HTTP 429 (65 s + 0-20 s, at
# most three times). TFB_SHEETS_BACKOFF=off in a job's env, or any
# failure building the client, = the plain client of 1.3.0. Functions added: 0.
# v1.3.2 (2026-12-06): NO HOLDING IN THE PUBLIC JOB LOG. This repository is
# public, so the job log is public, and the harvest is Top_10_Investments +
# My_Portfolio. The 5 Dec run printed yfinance's own error line for a holding
# ("<symbol>: No earnings dates found, symbol may be delisted"), and the
# calendar provider's 404-split warning lists up to 40 codes EODHD rejected.
# The command line (python scripts/run_calendar_sync.py, as the workflow runs
# it) now (1) sets the "yfinance" logger to CRITICAL for this process only
# and (2) adds a filter to the calendar provider's logger that prints the
# rejected codes as a count and masks a "symbols=" query value in an error.
# The provider, the tab, the values and the exit codes are unchanged; the
# web service (private logs) is untouched. Added: _PublicLogFilter,
# _quiet_public_log. Removed: 0.
# v1.3.3 (2026-12-23): A RUN WHOSE PROVIDER GAVE NOTHING SAYS SO ON THE ROWS IT
# CARRIES (Codex P2 on #1359). When the provider is disabled or fails, a row
# without any date reads "provider error - blank dates"; but a row that keeps
# an earlier future date took that earlier answer's source alone, so a page
# on which every row was carried looked like an answer of today. The Daily
# Plan (1.38.0) reads the Source column to tell "no date is known" from "the
# calendar gave nothing". A carried row of such a run now ends its source with
# "[sync failed: provider error]" (or "provider disabled") before "+carried".
# The note is this run's alone: the next run that reads the row drops it, as
# it drops "[events unknown:...]". Dates, counts, times and every row of a run
# that answered are unchanged. Added: _SYNC_FAILED_NOTE_RE, _failed_word.
# v1.3.4 (2026-12-23): EVERY ROW SAYS HOW ITS EARNINGS REQUEST WENT, AND A PAGE
# THAT COULD NOT BE READ STOPS THE RUN (ChatGPT's review of #1359 at fa11e129,
# P1-2 and P1-5). The provider answered {} for a timeout, an HTTP error and an
# error object as it does for "nothing is scheduled", and 1.3.3 knew a failure
# only when the whole call raised: a run in which the earnings request failed
# wrote the source of a run that answered. And a decision page that could not
# be read was skipped with a warning: the tab was replaced by the calendar of
# the other page alone, and the names of the page that was not read lost
# their rows without a word.
# WHAT: (1) the run asks calendar_provider 1.5.0's fetch_event_context_report
# and ends each row's source with "[earnings: answered at <time of this run>]",
# "[earnings: failed at <time> - <why>]", "[earnings: rejected at <time>]",
# "[earnings: not covered at <time> - <why>]" or "[earnings: not asked at
# <time> - <why>]" - a row without a date has no other time, and a run in
# which no date came would otherwise have none at all; "; date kept" follows
# when the row's earnings date is an earlier answer's (its own time stays in
# Updated At and its source before the notes, as before). The note is this
# run's alone and is dropped when the row is read again. A run that cannot say per symbol - the
# provider is off, its call raised, or it is one that does not report -
# writes the rows of 1.3.3, without the note: a reader holds such a row to be
# unanswered (plan_publication.earnings_answer: "not said"). (2) A page of
# TFB_CALENDAR_PAGES that cannot be read after three tries ends the run with
# exit 2 before anything is fetched or written: the tab stays as the last
# whole run left it, with that run's own times. Dates, counts, times, the
# carry rules and the exit codes of a run that read its pages are unchanged.
# Added: _EARNINGS_NOTE_RE, _earnings_note, _read_page. Rollback: git revert.
# After ChatGPT's review of that correction (5b57d31b; P1-6, P1-7, rulings i,
# j and k), still 1.3.4:
# (3) A PAGE IS READ WHOLE OR THE RUN STOPS. A page that came back empty, or
# without a Symbol column (a renamed header), was harvested as "no symbols"
# and the tab was replaced by the calendar of the other page: page_fault()
# ends the run with exit 2 before anything is fetched or written. A page
# whose table lists no symbol is whole - an empty table is an answer.
# (4) THE EARNINGS DATE HAS ITS OWN TIME. A row has one Updated At for two
# dates: a row that kept an ex-dividend date of 1 Nov and took a fresh
# earnings answer carried 1 Nov for both. The earnings note is now the
# date's own record: "answered at <time>" is when a fresh date was seen; a
# date that an earlier answer gave says "; date kept from <the time that
# answer was seen>" - the original time, taken from the prior row's own note
# and never renewed by carrying; a kept date whose first time is not known
# says "; date kept" alone, and clears nothing. Updated At and the source
# before the notes are unchanged, for the readers that take them.
# (5) A NAME THAT IS NOT ON THE PAGES OF THIS RUN and keeps its row for a
# future date says "[earnings: not listed at <time>...]" (it said "not asked
# - it is not on the pages of this run").
# (6) WHAT THE RUN WROTE IS LEFT FOR ITS RECORD: after the tab is published
# the run hands its rows, the pages it harvested with their counts and the
# digest of the harvested names to scripts/plan_publication.py (leave_proof;
# the workflow's next command writes the producer record _Run_calendar_sync).
# The Daily Plan holds a name WITHOUT a row to be "not on the pages when the
# calendar ran" only when that record shows that the tab it reads is the one
# this run wrote, within 36 hours, from a harvest of its own decision page.
# Added: page_fault, _prior_earnings_seen, harvest_record. Removed: 0.
# After the review of a66133c9 (P1-4 to P1-7), still 1.3.4:
# (7) THE PLAN'S OWN PAGE IS HARVESTED WHOLE OR NOT AT ALL (page_fault with
# the page's name; PLAN_PAGE): its table of qualified names as the plan
# reads it - one title with its count, the header with every column, that
# many ranked rows with a name each, none twice. A page cut off before that
# table, or a table that lists fewer names than it declares, ends the run
# with exit 2 and the tab untouched. A table that declares no name is whole.
# Every qualified name is asked about (qualified_symbols).
# (8) A PRIOR PAGE THAT IS NOT ITS RUN'S OWN GIVES ITS DATES NO TIME
# (under TFB_PLAN_PUBLICATION, where a run leaves its record; see (12) for
# which reading is held): the tab is held to the digest in the last run's
# record. A date from a page that was changed since is carried - a report
# that may be near must still block - but as "; date kept" alone.
# (9) A NEARER REPORT THAT WAS KNOWN IS NOT DISPLACED by a later date that
# this run read from an answer which failed, or that the fallback gave while
# the primary request did not answer (apply_sticky with the outcomes). The
# provider's own good answer moves a date; a nearer date is always taken.
# (10) A DATE OF THE FALLBACK SAYS WHOSE IT IS: "[earnings: answered at T -
# by the Yahoo fallback, the primary request failed: HTTP 503]".
# (11) THE SPELLINGS OF ONE SHARE CLASS HAVE ONE REPORT (class_key,
# reconcile_classes): QQA-B and QQA.B take the earliest date that either
# has, from this run or carried; the one that takes it holds it as a date
# that is not its own answer's. QQAB is another security.
# Added: PLAN_PAGE, qualified_symbols, class_key, reconcile_classes,
# _primary_answered. Removed: 0.
# After the review of da2b4d5e (P1-3, P1-4; ruling 6), still 1.3.4:
# (12) THE READING THAT IS CARRIED FROM IS THE READING THAT IS HELD TO THE
# RECORD. (8) read the tab a second time for its digest: a tab that said 24
# Dec at the first reading and 12 Nov at the second passed, and 24 Dec was
# carried with its time. The tab is read ONCE (A to J where the grid has
# those columns); that reading gives parse_prior() its dates AND is held to
# the digest in the last run's record (prior_record). The header of H:J is
# taken from the same reading. prior_publication_fault() is gone.
# (13) A DATE THAT WAS KNOWN IS NOT LOST WITH THE CELL THAT HELD IT. A digest
# shows that a page was changed; it cannot say what stood there - so a date
# changed to a later day, or erased, and an honest "nothing is scheduled"
# from the provider left the name free. Each run's record now keeps its
# page's earnings days beside the digest (kept_dates: the day, when it was
# seen, whose answer it is). When the tab is not the record's page - a cell
# changed, a row or the whole tab removed, a tab read while it changed -
# the next run takes what was known from that copy (restore_prior): the
# copy's day with its time; a date that only the tab holds, or a NEARER day
# on the tab than the copy's, is carried without a time (it blocks when it
# is near and clears nothing).
# (14) WHERE NOTHING CAN GIVE THE DATES BACK, NOTHING IS PUBLISHED. The tab
# is not its run's page and the record is torn, cannot be read, or keeps no
# whole copy: exit 2, the tab preserved. The plan goes on seeing a calendar
# that is not its run's own and decides nothing on it, until a person has
# restored the tab or removed both it and the record. A workbook in which
# no run has ever left a record is a beginning: its dates are carried
# without a time, as in (8).
# Added: prior_record, kept_dates, restore_prior, _DATES_MAX. Removed:
# prior_publication_fault.
# After the review of 91494745 (P1-1, P1-4, P1-5; ruling 4), still 1.3.4:
# (15) THE REPORT AFTER THE ROW'S OWN IS KEPT BESIDE IT. The row holds one
# date - the earliest that is ahead on the sync's day. When that day is the
# calendar's own day, or tomorrow, it has passed by the time the plan cuts,
# and a second report two days later was nowhere. The provider now names
# the reports after a name's first (asked[...]["then"], from every supplier
# together); the earliest that is still ahead BY THE SYNC'S OWN DAY (Riyadh;
# the provider counts in UTC - _days_ahead) is the row's date, and the next
# one stands in its earnings note: "; then YYYY-MM-DD". It is carried with
# the date it belongs to (parse_prior "e_then": when the row's date has
# passed, the report after it IS the row's date), kept in the run's record
# (kept_dates: [day, seen, source, then]) and restored from there. Beside a
# nearer date that is KEPT, a later day that this run read - from an answer
# that failed, from the fallback - stands as the report after as well: it
# can block when the kept date has passed, and it clears nothing by itself.
# (16) AN UNREADABLE REPORT TAKES THE TIME FROM A KEPT DATE. The outcome
# "malformed" (calendar_provider) is written as it is; a date that is kept
# beside it stays - it blocks when it is near - and loses the time it was
# seen: "; date kept" alone. No later run that gets no answer can clear the
# name on that date again.
# (17) A NAME THAT STANDS TWICE ON THE TAB (parse_prior "twice") has the
# EARLIEST date of its rows, the next one as the report after it, and no
# time - in whatever order the rows stand. The last row used to win: with
# 12 Nov first and 24 Dec last the name cleared.
# (18) A COPY THAT IS NOT KEPT IS SAID (ruling 4): when the page's earnings
# days do not fit the run's record the run says so in its log, and so does
# the step that writes the record (plan_publication.main).
# Added: _prior_earnings_then, _days_ahead. Removed: 0.
# After the review of ab5c4d2e (six cases: "how evidence survives across
# dates, suppliers and successive runs"; rulings on five points), still
# 1.3.4. ChatGPT's recommendation is the design: what is known of a name is
# ONE ordered collection - the row's date with its own time and supplier,
# and after it EVERY other report that is known, each of which blocks and
# none of which clears - and one rule puts such collections together.
# (19) EVERY REPORT THAT IS KNOWN STAYS KNOWN (P1-1, P1-2, P1-6; ruling 2:
# no bound). "; then d1, d2, ..." names every report after the row's date,
# not one: a calendar is read for 36 hours and crosses two midnights, and
# runs fail on successive days. Only an answer of the provider's OWN that
# NAMES a date for the name replaces what was known of it (ruling 4); an
# answer that is empty for it, a date from an answer that failed, the
# fallback's date - earlier or later - are put together with what was
# known, whichever comes first (apply_sticky). The same when a tab is
# restored from its run's record: the record's days AND the days that the
# changed tab shows (restore_prior). The spellings of one share class
# share ALL the days that any of them knows (reconcile_classes).
# (20) A TIME BELONGS TO ONE DATE (P1-3; _stand). The time in a row's note
# is the time of the row's own date. A report that stood after it - named
# by an answer that failed, by another supplier, by a changed tab - takes
# no time with it when the row's date has passed: it is carried as a date
# that blocks when it is near and clears nothing. That holds when the tab
# is read (parse_prior), when it is restored (restore_prior) and when two
# rows of one name are put together.
# (21) A REPORT THAT WAS NOT READ STAYS UNREAD (P1-4, taken across runs).
# The outcome "malformed" stands on the name's row until its report is read
# anew (_read_anew): by the provider's OWN request - with a date or with
# none - or, for a name that the provider cannot answer for at all (not
# covered, a rejected code), by the fallback, which is then the only reader
# there is. An outage does not end it, the fallback's date beside an outage
# does not (calendar_provider holds that within one run; here it holds from
# run to run), and neither does a run whose provider raised. The run's
# record keeps the names ("unread") for a tab that was changed; one
# spelling of a share class has it for all.
# (22) A RUN THAT CANNOT SAY HOW ITS REQUESTS WENT (the provider raised or
# is switched off: rows as 1.3.3 wrote them) still writes the note of a
# row that has something to keep - the reports after its date, or that its
# report was not read. Such a run used to drop both with the note.
# Added: _stand, _then_of, _prior_earnings_unread, _read_anew, UNREAD_WHY.
# Removed: 0.
# After the review of 49f8b279 (four cases; rulings 2 and 3 changed: "apply
# replacement and resolution once per security"), still 1.3.4:
# (23) REPLACEMENT IS THE PRIMARY'S OWN (P1-1; _replaces). What was known of
# a security's reports is replaced by the provider's OWN request, answered
# whole, that names a report of it which is still ahead on this run's day -
# decided on the primary's own word and its own days (calendar_provider's
# "own") BEFORE the suppliers are put together. A fallback that names an
# earlier day beside such an answer does not undo it (the known 12th went on
# blocking beside a primary 24 Dec and a Yahoo 22 Dec); a fallback's later
# day beside a primary date that has passed here does not make one (after
# midnight in Riyadh the primary's 9th had passed and Yahoo's 22 Dec erased
# a known 12th). A run in which a reading of the name was no report
# replaces nothing.
# (24) ONE CLOCK. The provider is handed this run's own day and counts
# every reading of its report from it (fetch_event_context_report(symbols,
# today)): between 00:00 and 03:00 Riyadh its own day (UTC) is the day
# before, and "the fallback names an earlier report", "the primary names
# none" were decided on a day the run did not share.
# (25) ONE DAY FOR THE WHOLE RUN (P1-4; main, _run_day). The day on which
# the run begins is the day of every count in it. A run that passed
# midnight between putting together what is known and writing the rows
# chose the 9th as a row's date and then left it out as past, and the 12th
# after it went with it.
# (26) WHAT IS KNOWN IS THE SECURITY'S (P1-2; apply_sticky, class_key). The
# spellings of one share class are one security: replacement (23) and the
# reading anew of an unread report (21) hold for every spelling once one of
# them has it - a spelling that is on no page any more does not bring back
# a date that the security's own answer replaced, nor an unread mark that
# it ended. And an unread report is kept BY SECURITY IN THE RUN'S RECORD
# (harvest "unread": kept_dates, apply_sticky.unread), with a row or
# without one: a name that left every page, or came back under the other
# spelling of its class, is still unread. Absence resolves nothing. The
# list is kept also where the copy of the dates is not.
# Added: _replaces, _run_day, _RUN_DAY, _run (main's body). Removed: 0.
#
# After the review of 28a1adda (four cases and one P2; rulings 1, 3 and 4
# agreed, 2 changed: "the remaining failures concern evidence belonging to
# one security across multiple answers"). As its workflow asks, the calendar
# puts the two spellings of a share class into two requests: each has an
# answer of its own.
# (27) ONE ANSWER FOR THE SECURITY (P1-1; apply_sticky). A security of which
# ANY reading in this run was no report is replaced under no spelling: a
# whole answer with a far date under one spelling beside an unreadable
# report under the other gives up nothing that was known. "A security in
# the malformed set cannot simultaneously belong to the replacement set."
# (28) READ ANEW, FOR THE SECURITY (P1-2; _read_anew, _own_word). An unread
# report is read anew when the provider's own request answered whole under
# any spelling of the security on this run's pages - or when EVERY such
# spelling is one that the provider rejects or does not cover and the
# fallback answered. A rejection of one spelling beside an outage of the
# other does not show that the provider cannot cover the security. Nor
# does it while a spelling under which the security stood on the pages
# unread is on no page of this run: that spelling was not asked, and absence
# resolves nothing - the record names the unread securities BY EVERY SUCH
# SPELLING (harvest "unread": kept_dates, apply_sticky.unread).
# (29) THE UNREAD LIST'S SIZE IS SAID, AND THE LIST IS PRESERVED WHEN ROOM
# FAILS (ruling 3; record_room, UNREAD_WARN). The list has no expiry. Every
# run says how many letters of its record the list takes, and loudly from
# UNREAD_WARN. Where the record is short of room the copy of the dates goes
# first and the names stay (plan_publication.producer_record); a run whose
# record could not hold the names even then publishes NOTHING (exit 2): the
# tab and the record of the run before stay a pair, with that run's list.
# Added: _own_word, record_room, UNREAD_WARN. Removed: 0.
#
# After the review of b3b9da28 (three cases and two P2; rulings 1, 2 and 4
# agreed, 3 changed - the provider's part is in calendar_provider).
# (30) THE SECURITY IS THE REQUEST (P1-3; class_key,
# calendar_provider.request_code). QQA and QQA.US, QQA.B and QQA.B.US are
# ONE request of the provider's. The provider now answers every symbol of
# the pages that the request is made for, and this run holds what it knows
# by the request's code: the order in which the pages name a security
# decides nothing, and a report that was unread under QQA.B is unread
# under QQA.B.US.
# (31) THE RUN'S OWN LIST NAMES THE UNREAD SPELLINGS (P2; apply_sticky,
# kept_dates, main). Where the last run's record names them, the rows add
# nothing: a row of a spelling that left the pages before the report was
# unread, kept for its dividend alone, says "unread" with its security and
# was never asked - it held the fallback off for good. Rows speak only
# where no record names any.
# (32) A NAME THAT THE RUN ASKS ABOUT IS NO JUNK (found with the model;
# parse_prior's keep). A name of the plan's qualified table is asked about
# whatever its shape (QQA, QQA-B); the ticker-shape guard purged its row
# from the prior tab at the next run, and a report that the run had read
# was forgotten overnight. A row of a name that this run asks about, or
# whose days its last run's record holds, is read like the others.
# Added: 0 functions (parse_prior takes keep). Removed: 0.
# v1.3.4, after ChatGPT's review of d8e850a2 (P1-4, P1-5, P2):
# (33) AN AUTHENTICATED PAGE HOLDS NO JUNK (P1-4; main, parse_prior's
# keep=True). The names that (32) keeps came from the record's copy of the
# page's dates - which is optional, and is left out when it is longer than
# its cell (881 dated rows). The tab was its run's own page, held to that
# record's digest, and the guard still purged QQA: QQA.US was bought on the
# fallback's later date. Every row of a tab that IS the page its last run's
# record speaks of is that run's word and is read, with or without the
# copy, and across a day on which no page names it. A tab that is not that
# page is read as before ((32): the names of the record's copy).
# (34) THE CODE DECIDES THE SECURITY, FOR BARE CLASS SPELLINGS TOO (P1-5;
# class_key over calendar_provider.request_code, which now asks QQA-C as
# QQA-C.US). QQA-C and QQA-C.US were two securities with one fallback
# ticker: a near date known under the first was forgotten under the second.
# (35) ABSENCE IS THE REQUEST'S, NOT THE SPELLING'S (P2; _asked_as,
# apply_sticky). A spelling under which a security stood unread is away
# only when the request that asks it is not made in this run: unread under
# QQA, then QQA.US on the page and turned away with the fallback answering,
# is read anew - the provider was asked the very same code.
# Added: 1 function (_asked_as). Removed: 0.
# v1.3.4, after ChatGPT's review of 013bbe3c (P1-5):
# (36) ANOTHER SPELLING OF A KEPT SECURITY IS NO JUNK (P1-5; parse_prior).
# On a tab that is not its run's page the guard kept the rows of the names
# that the run asks about - by their spelling. QQA had an honest empty
# answer; a date was written into its cell; the next page listed QQA.US, and
# the row was purged: bought on the fallback's later date. A row whose name
# is another spelling of a security that is kept (class_key) is read; its
# date is carried without its time, as every date that only the tab shows.
# Added: 0 functions. Removed: 0.
# v1.3.4, after ChatGPT's review of d816c215 (P1-5):
# (37) THE RECORD'S SECURITIES ARE KEPT ON A CHANGED TAB (P1-5; main). (36)
# kept the other spellings of the names that the run asks about; a security
# that is absent from today's pages was not among them. QQA.US had 24 Dec;
# its row was renamed QQA and dated 12 Nov by hand; the next page did not
# list it, the row was purged, and a day later it was bought on the
# fallback's date. The securities that the last run's record names - by a
# date, or as unread - are kept by any spelling, whether a page lists them
# today or not.
# Added: 0 functions. Removed: 0.
# v1.3.4, after ChatGPT's review of 6c6d7cee (P1-4, P1-5):
# (38) THE RECORD ESTABLISHES THE NAMES OF ITS HARVEST (P1-4; harvest_names,
# main). QQA stood alone on the pages, was answered honestly with no report,
# and a date was then written into its row - the name untouched. The record
# named it by no date; on a day when no page listed it the row was purged as
# junk, and when QQA.US came back the date was gone: bought on the
# fallback's later one. "The recorded harvest count and digest still match
# the unchanged symbol column ... Use that evidence where it establishes the
# names": the names of the tab's symbol column - all of them, or the first
# as many as that run harvested, which a run writes before the rows it only
# carries - that have the record's count and digest are its harvest, and
# their rows are no junk whatever was written into the other cells. "A
# manually added date has blocking authority only": it is carried without a
# time, as every date that only the tab shows. And from this version on the
# record NAMES the harvested names that have no venue ("bare";
# harvest_record) - "retain the non-ticker spellings of authenticated rows
# in the producer record" - so that their rows are kept by name also where
# another row of the tab was renamed and the digest establishes nothing.
# v1.3.4, after ChatGPT's review of ac0eff29 (P1-3, P2):
# (40) THE TAB'S TABLE IS FOUND AS THE PLAN FINDS IT (P1-3; _prior_table,
# _plan, parse_prior, harvest_names). (39) shared the reading of a date
# cell; the header was still chosen apart - the first row of five with a
# Symbol, the last column with "next earnings" in its header - while the
# plan takes the first row of eight that has both Symbol and Days To
# Earnings and the exact column. A header renamed "Next Earnings Notes", a
# second "Next Earnings Date", a row above the header or five blank ones:
# the sync read another cell than the plan, dropped the day that the plan
# blocked on and restored the record's later one. The plan's own selection
# (daily_plan.table_index) is used; the old one only where the plan finds
# no table and so reads nothing of the tab.
# (41) THE BARE NAMES HAVE THE RECORD'S ROOM (P2; harvest_record): no limit
# of their own - a record that is too long stops the publication, as it
# does for the unread securities.
# Added: 2 functions (_plan, _prior_table). Removed: 0.
# After ChatGPT's review of a23f06d2 (three P1, one P2), still 1.3.4:
# (42) A COUNT THAT STANDS ALONE IS CARRIED OR REFUSED (P1-1 - a regression
# of (40); _prior_table, count_alone, parse_prior, main). The plan's table
# with its earnings column renamed gave (40) no column: the nearer day in it
# was dropped and the record's later one restored, while the plan - reading
# no date - had blocked on the row's count. Where the plan's own name is not
# on the header row, the ONE other column that says "next earnings" is read
# by likeness, and its day is carried without the time it was seen: for
# blocking only. A row that gives a count of nought or more and no date that
# the plan reads is answered by a carried day that is at least as near as
# the count, or by the record itself (with its copy of the dates put back,
# the tab is the record's own page: only dates were taken off) - or the run
# publishes NOTHING and exits 2. No day is made from a count.
# (43) THE RECORD'S ROOM IS LOOKED AT ON EVERY RUN OF THE EVIDENCE (P2;
# main): since (41) a record can be too long with no unread security at all.
# Added: 1 function (count_alone). Removed: 0.
# After ChatGPT's review of eb40a90f (three P1, two P2), still 1.3.4:
# (44) A COUNT IS ANSWERED BY ITS OWN DAY OR BY THE ORIGINAL PUBLICATION
# (P1-1, P2-2; count_alone). (42) let any carried day at least as near as
# the count answer it: a report of today answered a count of three that a
# person had written, was published, had passed by the next cut, and the
# count was gone. A carried day answers a count only when it is exactly the
# count's own day. Before that the tab is held to the original publication:
# with the plan's name back on a header read by likeness and the record's
# copy of its date back on EVERY row whose date cell is blank, its digest is
# the record's - then every count is the last run's own (two erased dates
# no longer stop the run). The rows that stand open are named by row and
# symbol.
# Added: 0. Removed: 0.
# After ChatGPT's review of 61ac5169 (three P1), still 1.3.4:
# (45) THE PRIOR TAB IS READ THROUGH ITS OWN WIDTH, UP TO J (P1-1; main): a
# tab of eight or nine columns was read to G, and what a person had moved to
# H or I - the earnings date, the count - was not seen.
# Added: 0. Removed: 0.
# 1.3.5 (24 Dec 2026) - THE COLUMNS H TO J BELONG TO THE RUN (the P2 of
# ChatGPT's last review of #1359): with the last-report lane off a note that
# a person wrote there outlived the update of A to G, the run ended well,
# and its page could not be proven: no record of it was left, and only the
# record step said so, in a count. The run names the cells and says what
# follows (reserved_cells). It erases nothing to obtain a proof, and what
# it writes, its exit code and the proof itself are as they were.
# Added: 1. Removed: 0.
# (39) A CELL OF THE TAB IS READ AS THE PLAN READS IT (P1-5; _sheet_day,
# parse_prior). The plan read 11/13/2026 and "2026-11-13 00:00:00" in the
# cell and blocked; the sync read the cell by the supplier's strict form,
# dropped the day and restored the later one that its record held. "Use one
# worksheet-date interpretation for adverse evidence": the prior tab's two
# date cells are read by daily_plan.parse_date and written back as
# YYYY-MM-DD. "Keep the supplier's JSON date contract strict": _future_date
# reads the supplier's answers, as before.
# Added: 2 functions (_sheet_day, harvest_names). Removed: 0.
# 1.3.6 (24 Dec 2026) - HOW EACH DIVIDEND REQUEST WENT (the pre-freeze
# follow-up that ChatGPT's reviews of #1359 kept apart). A dividend request
# that failed read as "no dividend". Under the record of the cut the run now
# asks once for each name (calendar_provider 1.6.0, "dividends" and "paid"),
# makes the rows of the dividend tab BEFORE anything is published, and
# writes into its own record what it knows (dividend_record): the ex-date,
# amount and currency of each name that has one, and the names whose request
# did not answer. The daily plan reads that (daily_plan 1.40.0). Where the
# dividend tab's prior rows cannot be read nothing is published at all.
# After ChatGPT's review of 10c21c5a: the record NAMES the securities whose
# request was answered (a name on no list was not asked about); it holds
# EVERY dividend ahead (known_dividends) - all of the answer, the day that
# only the fallback names, and what the last run's record held, by security
# and whatever became of the tab's cells since: the date, the amount and the
# currency are one fact. A row that neither knows is kept as a day without
# an amount. The page shows the first of the days, the tab the first of the
# dividends that has a detail. The prior tab's dates are read as the plan
# reads them; a cell that is no date stops the run, unless the last record
# holds that security's dividend.
# After ChatGPT's review of 5bdf9f08 (P1-1): what is known of the dividends is
# on the record whatever became of today's requests, and where it does not
# fit nothing is published; no answer makes a known dividend smaller before
# its day has passed, and one that was not whole names a day and no amount;
# the row of the tab names the other dividends of its name (also_ahead), so
# that a run whose record was never written takes none of them with it.
# After its review of d5b16476: a part of a declaration and a cell of the tab
# are what is paid at least ("least"), never the amount of the day; a day that
# the last whole answer left open is open until another one closes it.
# After its review of 577ef970: what whole answers have said of a day is kept
# by security, ex-date and currency apart from whether today's answer can be
# used ("held" of the record, also_said of the tab's row) - 8.13 dollars, then
# an answer of 0.05 Canadian dollars or without an amount, then 0.05 dollars
# was 0.05; the other dividends of a row are read also after the row's own day
# has passed.
# After its review of 4872a6e5 was cut off (25 Dec; it named "a dividend the
# plan sees but the next sync drops"): this run now looks at the two pages
# where the plan looks. The dividend tab's header is found in the first eight
# rows (_div_table; it was the first row alone), a day on the calendar's own
# page stands beside a later one of today's answer (page_exdivs), and a count
# of days without a date that answers it stops the run (counted).
# After its review of 47d06934: what the plan goes by in a row of the dividend
# tab is asked first - the date where it reads one, else the count - and only
# then what this run can read there. A count beside a day that has passed
# under another header, and a count of nought that is a number and stands
# alone in its row, were dropped while the plan held a purchase back by them.
# After its reviews of b989a776 and 334dd86e: an amount on the tab is read as
# the plan reads it too (_sheet_amount, daily_plan.dividend_amount): "$8.13"
# and "8.13 USD" were none, and 1.00E+01, which is ten, was one.
# Without the record of the cut the lane is 1.3.0's, request for request.
# Added: 10 (dividend_record, known_dividends, prior_div_rows, dividend_read,
# dividend_publish, also_ahead, also_said, _div_table, page_exdivs, counted).
# Removed: 0.
# 1.3.7 (24 Dec 2026) - A RUN THAT ASKED AND PUBLISHED NOTHING IS SEEN
# (ChatGPT's ruling before the freeze: "a known failed publication must
# prevent fresh economic authorization"). Under the record of the cut a run
# that writes leaves its mark before the first request (mark_attempt), under
# a name of its own; its record, after the publication, carries the same
# name (P1-3 of 0ee57970: two times do not say that two things are one run).
# A run that fails in between leaves the mark alone, and the daily plan
# (1.40.1) then decides nothing on the older page. A run that stops before it has asked
# (a page that is not whole) leaves none: it knows nothing new.
# Added: 1 (mark_attempt). Removed: 0.
__version__ = "1.3.7"
_RIYADH = ZoneInfo("Asia/Riyadh")
_MAX_CALENDAR_BODY_ROWS = 5000

HEADERS = ["Symbol", "Next Earnings Date", "Days To Earnings",
           "Next Ex-Div Date", "Days To ExDiv", "Updated At (Riyadh)", "Source"]
# v1.2.0: appended after Source only when TFB_CAL_LAST_REPORT is on.
LAST_REPORT_HEADERS = ["Last Earnings Date", "Days Since Earnings",
                       "EPS Surprise %"]
# v1.3.0: the separate dividend-detail tab (TFB_CAL_DIVIDENDS=on only).
DIV_HEADERS = ["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency",
               "Pay Date", "Record Date", "Period", "Updated At (Riyadh)", "Source"]


def _out(msg: str) -> None:
    sys.stderr.write(f"[calendar_sync v{__version__}] {msg}\n")


def _env(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


# A venue suffix remains mandatory: cockpit headings/counts are not symbols.
# Canonical class/unit roots include GRT-UN.TO and BRK.B.US, not just letters.
_TICKER_RE = re.compile(r"^[A-Z0-9]{1,8}(?:[-.][A-Z0-9]{1,3})?\.[A-Z]{1,4}$")
_UNKNOWN_EVENT_NOTE_RE = re.compile(
    r"\s*\[events unknown:(?:earnings|ex-div)(?:/(?:earnings|ex-div))?\]")
_SYNC_FAILED_NOTE_RE = re.compile(r"\s*\[sync failed: [^\]]*\]")      # v1.3.3
_FAILED_SOURCES = ("provider error", "provider disabled")             # how main() names a run that fetched nothing
_EARNINGS_NOTE_RE = re.compile(r"\s*\[earnings: [^\]]*\]")           # v1.3.4
_PAGE_TRIES = 3                                                       # v1.3.4: a decision page is read this often before the run stops
_PAGE_WAIT_S = 20


def _failed_word(source: str) -> str:
    """v1.3.3: 'provider error' or 'provider disabled' when this run's source
    says that nothing was fetched, else ''."""
    low = str(source or "").strip().lower()
    return next((w for w in _FAILED_SOURCES if low.startswith(w)), "")


_NOTE_STAMP = r"\d{4}-\d\d-\d\d \d\d:\d\d"
_EARNINGS_SEEN_RE = re.compile(r"\[earnings: (answered|failed|malformed|rejected|not covered|not asked|not listed|not said)(?: at (%s))?[^\];]*(; date kept(?: from (%s))?)?"
                               r"(?:; then (\d{4}-\d\d-\d\d(?:, \d{4}-\d\d-\d\d)*))?\]" % (_NOTE_STAMP, _NOTE_STAMP))


def _earnings_note(said: Optional[Dict[str, Any]], kept: bool, stamp: str = "", kept_from: str = "", then: str = "") -> str:
    """v1.3.4: how this run's earnings request for one symbol went, as the
    note that ends its source: the outcome, the time of this run (a row
    without a date has no other time), why, and whether the row's earnings
    date is an earlier answer's (kept) - with the time that answer was seen
    (kept_from), when it is known. said is the provider's {"outcome", "why"}
    for it; None = the provider does not say. then (P1-1 of 91494745, P1-1
    of ab5c4d2e): EVERY report that is known after the row's own date,
    "d1,d2,..." - the row's date, and the one after it, may have passed when
    the calendar is read. PURE."""
    outcome = str((said or {}).get("outcome") or "not said").strip().lower()
    why = " ".join(str((said or {}).get("why") or "").replace("]", " ").replace("[", " ").replace(";", ",").split())
    if outcome not in ("answered", "failed", "malformed", "rejected", "not covered", "not asked", "not listed"):
        outcome, why = "not said", ""
    by_other = outcome == "answered" and bool((said or {}).get("supplier"))      # P1-6 of a66133c9: a date of the fallback names its supplier and what the primary request did
    return " [earnings: %s%s%s%s%s]" % (outcome, (" at " + stamp) if stamp else "",
                                        (" - " + why) if why and (by_other or outcome not in ("answered", "rejected", "not listed")) else "",
                                        ("; date kept from " + kept_from) if kept and re.fullmatch(_NOTE_STAMP, kept_from or "")
                                        else "; date kept" if kept else "",
                                        ("; then " + ", ".join(_THEN_SPLIT.split(then.strip())))
                                        if re.fullmatch(r"\d{4}-\d\d-\d\d(?:,\s*\d{4}-\d\d-\d\d)*", (then or "").strip()) else "")      # P1-1 of 91494745: the report(s) after the row's own


def _prior_earnings_seen(source: Any) -> str:
    """When the earnings date on a prior row was first seen, by that row's own
    note: the time of an answer that gave it, or the time its note says it was
    kept from. '' when the row does not say (a row of 1.3.3, a date read from
    an answer that failed, a kept date without its first time). PURE."""
    m = _EARNINGS_SEEN_RE.search(str(source or ""))
    if not m:
        return ""
    if m.group(3):
        return m.group(4) or ""
    return (m.group(2) or "") if m.group(1) == "answered" else ""


_THEN_SPLIT = re.compile(r"\s*,\s*")
UNREAD_WHY = "an earlier reading of its report was no report, and its report has not been read anew since"
UNREAD_WARN = 10000     # letters of the unread securities' names in a run's record from which the run says so loudly (ruling 3 on 28a1adda)


def _prior_earnings_unread(source: Any) -> bool:
    """Does a prior row's own note say that the last reading of the name's
    report was no report ("malformed")? PURE."""
    m = _EARNINGS_SEEN_RE.search(str(source or ""))
    return bool(m) and m.group(1) == "malformed"


def _own_word(said: Optional[Dict[str, Dict[str, Any]]], symbol: str) -> str:
    """How the provider's OWN request for the symbol went in this run - its
    outcome word; where a supplier stands beside it (the fallback gave the
    date, or named an earlier one) the primary's own word is under "primary".
    '' when the provider does not say (said None, or no word for it). PURE."""
    one = (said or {}).get(symbol) or {}
    own = (one.get("primary") if isinstance(one.get("primary"), dict) else {}) if one.get("supplier") else one
    return str(own.get("outcome") or "").strip().lower()


def _read_anew(said: Optional[Dict[str, Dict[str, Any]]], symbol: Any, away: Any = ()) -> bool:
    """Has the SECURITY's report been read anew in this run, so that an earlier
    reading that was no report need not stand any longer? symbol: a spelling
    of it, or every spelling of it that is on this run's pages (P1-2 of
    ChatGPT's review of 28a1adda: the answer is the security's, not one
    spelling's).
    Yes when the provider's OWN request answered whole under any of them -
    with a date or with none (the fallback may have named an earlier date
    beside it: the primary's own word is then under "primary").
    Yes too when the provider cannot answer for the security at all - EVERY
    spelling of it is one that it does not cover or rejects - and the fallback
    answered: the fallback is then the only reader there is, and this is its
    own new reading. A rejection of one spelling beside an outage of the other
    does not show that the provider cannot cover the security: the other
    spelling is unresolved. So is a spelling under which the security stood
    on the pages while its report was unread and that is on NO page of this
    run (away): it was not asked, and absence resolves nothing - the fallback
    alone does not read the report anew then. An outage is no reading, and
    the fallback's date beside an outage is none. False when the provider
    does not say (said None): nothing is known of this run's requests. PURE."""
    names = [symbol] if isinstance(symbol, str) else list(symbol or ())
    words = [_own_word(said, x) for x in names]
    if "answered" in words:
        return True
    return bool(words) and not list(away or ()) and all(w in ("rejected", "not covered") for w in words) and any(
        str(((said or {}).get(x) or {}).get("outcome") or "").strip().lower() == "answered" for x in names)


def _replaces(said: Optional[Dict[str, Dict[str, Any]]], symbol: str, handed: Any) -> bool:
    """P1-1 of ChatGPT's review of 49f8b279: does this run's answer REPLACE
    what was known of the name's reports? Only the provider's OWN request,
    answered whole, that names at least one report of the name which is still
    ahead on this run's day. Decided on the primary's own word and its own
    days ("own": calendar_provider) BEFORE the suppliers are put together:
    which of them names the earliest date of the run plays no part. A
    fallback that names an earlier day beside such an answer does not undo
    the replacement; a fallback's later day beside a primary date that has
    passed here does not make one. A run in which a reading of the name was
    no report replaces nothing. handed: the days that the provider handed
    for the name - they stand for its own days where it does not say which
    are its own (a provider without "own", and no supplier beside it). A
    provider that does not say how its requests went (said None, rows as
    1.3.3 wrote them) replaces with any date, as it always did."""
    if said is None:
        return bool(_days_ahead(handed))
    one = said.get(symbol) or {}
    if _own_word(said, symbol) != "answered":
        return False
    if str(one.get("outcome") or "").strip().lower() == "malformed":
        return False                           # a reading of the name in this run was no report (the fallback's): what it stood for may be a nearer report - nothing that was known is given up on it
    own = one["own"] if "own" in one else ([] if (one.get("supplier") or "primary" in one) else handed)
    return bool(_days_ahead(own))


def _prior_earnings_then(source: Any) -> str:
    """The reports after a prior row's own date, by that row's own note, as
    "d1,d2,..."; '' when the row names none. PURE."""
    m = _EARNINGS_SEEN_RE.search(str(source or ""))
    return ",".join(_THEN_SPLIT.split(m.group(5))) if m and m.group(5) else ""


def _days_ahead(*days: Any) -> List[str]:
    """The days among `days` (texts - one day or several with commas - or
    lists of them) that are whole dates and not past BY THE SYNC'S OWN DAY
    (Riyadh), each once, earliest first. P1-1 of 91494745: the provider
    counts its days in UTC; a day that the provider still held to be ahead
    and that has passed here is left out before the row's date is chosen,
    and the one after it takes its place."""
    out = set()
    todo = list(days)
    while todo:
        d = todo.pop()
        if isinstance(d, (list, tuple, set)):
            todo.extend(d)                     # lists within lists: every day of them
            continue
        for one in (_THEN_SPLIT.split(d.strip()) if isinstance(d, str) else [d]):
            ok = _future_date(one)
            if ok:
                out.add(ok)
    return sorted(out)


def _then_of(days: Any, after: Optional[str]) -> str:
    """EVERY day of `days` that comes after `after`, as "d1,d2,..."; '' when
    there is none or no date to come after. (P1-1 of ab5c4d2e: no bound - a
    calendar is read for 36 hours, runs fail on successive days, and a day
    that is left out here is a report that nobody knows of at the cut.)"""
    return ",".join([d for d in _days_ahead(days) if d > after]) if after else ""


def _stand(own: Any, seen: str, *others: Any) -> Tuple[Optional[str], str, str]:
    """After ChatGPT's review of ab5c4d2e: ONE rule for every place where the
    days that are known for a name are put together - a row with its note,
    two rows of one name, a tab with the copy in its run's record. Returns
    (the name's next report, the time that stands behind it, the reports
    after it "d1,d2,...").
    Every day that is still ahead here stays known (P1-1, P1-2). The earliest
    is the next report. It has a time only when it is `own` - the one day
    that `seen` was given for; any other day that comes first - a report that
    a note named after it, another row's, a day that only a damaged tab holds
    - is the word of nobody (P1-3): it blocks when it is near and clears
    nothing, and it takes no other day's time with it."""
    mine = _future_date(own)
    days = _days_ahead(own, *others)
    if not days:
        return None, "", ""
    return days[0], (str(seen or "") if days[0] == mine else ""), ",".join(days[1:])


PLAN_PAGE = "Top_10_Investments"       # the Daily Plan's own page (daily_plan.PAGE): its qualified table is what the plan judges


def page_fault(values: Any, page: str = "") -> str:
    """v1.3.4 (P1-6 of 5b57d31b): '' when a decision page that was read holds
    its table - a row with a Symbol cell; else what is wrong with it. A table
    that lists no symbol is whole.
    After the review of a66133c9 (P1-4): the plan's own page (PLAN_PAGE) is
    whole only as the plan itself reads it - its one title of the qualified
    names with their count, the header under it with every column, and that
    many ranked rows, each with a name that is read, none twice
    (plan_publication.board_state, on daily_plan.read_qualified). A page cut
    off before that table, or one whose table lists fewer names than it
    declares, would give a calendar that does not know a name the plan will
    judge - and its record would call it whole. A table that declares no name
    and lists none is whole. PURE."""
    rows = [[str(c or "").strip() for c in (r or [])] for r in (values or [])]
    if not any(c for r in rows for c in r):
        return "it came back empty"
    if not any(c.lower() == "symbol" for r in rows for c in r):
        return "it holds no table with a Symbol column"
    if page == PLAN_PAGE:
        from scripts import plan_publication  # noqa: PLC0415
        from scripts.daily_plan import QUAL_TITLE, read_qualified  # noqa: PLC0415
        st = plan_publication.board_state(values, QUAL_TITLE, [q["symbol"] for q in read_qualified(values)])
        if not st["whole"] and not st.get("twice"):                             # 1.3.7: two spellings of one security are both asked about; the plan decides nothing on such a list
            return "its table of qualified names is not whole (%d title(s), %s declared, %d ranked, %d read%s)" % (
                st["titles"], "no count" if st["declared"] is None else st["declared"], st["ranked"], st["read"],
                "" if st["header"] else ", no header with every column")
    return ""


def qualified_symbols(values: Any) -> List[str]:
    """The names of the plan's page's qualified table, as the plan reads them:
    every one of them is asked about, wherever harvest_symbols() found its own
    Symbol column. PURE."""
    from scripts.daily_plan import read_qualified  # noqa: PLC0415
    return [str(q["symbol"]).strip().upper() for q in read_qualified(values) if str(q.get("symbol") or "").strip()]


def mark_attempt(book: Any) -> str:
    """v1.3.7: this run is about to ask the provider - its mark, before the first
    request (plan_publication.ATTEMPT_TAB: the time, the run's id and the name
    that this run gives itself, new every time). A run that fails afterwards
    has read something that no page and no record holds; the plan sees by
    the mark that it was there. The name when it is written, tried
    _PAGE_TRIES times, else ''; without it nothing is asked."""
    name = uuid.uuid4().hex
    for attempt in range(1, _PAGE_TRIES + 1):
        try:
            from scripts import plan_publication  # noqa: PLC0415
            from scripts.daily_plan import write_grid  # noqa: PLC0415
            write_grid(book, plan_publication.ATTEMPT_TAB, plan_publication.attempt_cells(_dt.datetime.now(_dt.timezone.utc), os.environ.get("GITHUB_RUN_ID"), name), 4, 5)
            return name
        except Exception as e:  # noqa: BLE001 - said by its kind alone; what could not be written is not begun
            _out(f"the mark of this run could not be written ({type(e).__name__}) - try {attempt} of {_PAGE_TRIES}")
            if attempt < _PAGE_TRIES:
                time.sleep(_PAGE_WAIT_S)
    return ""


def prior_record(book: Any) -> Tuple[str, Optional[Dict[str, Any]]]:
    """The record that the calendar's last run left of itself
    (_Run_calendar_sync), as (state, record): ("whole", its words);
    ("none", None) - no run has left one: the tab is not there or holds
    nothing; ("torn", None) - something is there and is not a whole record;
    ("unread", None) - it could not be read. Only "none" is a beginning: a
    record that is torn or cannot be read is evidence that was there and
    cannot be held to anything."""
    grid: List[List[Any]] = []
    for attempt in range(1, _PAGE_TRIES + 1):  # read as often as a decision page is: one busy minute of the workbook does not stop the run
        try:
            from scripts import plan_publication  # noqa: PLC0415
            from scripts.daily_plan import _read  # noqa: PLC0415
            grid = _read(book, plan_publication.producer_tab("calendar_sync"), "A1:C2") or []
            break
        except Exception as e:  # noqa: BLE001 - what cannot be read is not verified
            if attempt == _PAGE_TRIES:
                return "unread", None
            _out(f"the record of the calendar's last run: read failed ({type(e).__name__}) - try {attempt} of {_PAGE_TRIES}")
            time.sleep(_PAGE_WAIT_S)
    if not any(str("" if c is None else c).strip() for r in grid for c in r):
        return "none", None
    said = plan_publication.read_producer(grid, "calendar_sync")
    return ("whole", said) if said is not None else ("torn", None)


_DIV_RECORD_MAX = 8000  # v1.3.6: letters of the dividend part of a run's record
_DATES_MAX = 40000      # letters of the copy in a run's record: one cell of the workbook holds 50,000


def kept_dates(rows: List[List[Any]], unread_too: Any = None) -> Dict[str, Any]:
    """After ChatGPT's review of da2b4d5e (P1-3, P1-4): the earnings days of
    the page that a run writes, as its RECORD keeps them beside the digest
    of the page - {"dates": {SYMBOL: [day, when it was seen by its row's own
    note ('' when the row does not say), which of "sources", the reports after
    it that the row names ("d1,d2,...", '' when it names none)]}, "sources": whose answers
    they are, and - when there are any - "unread": the SECURITIES whose
    report was not read, by every spelling under which they stood on the
    pages while it was (after the review of 28a1adda: a spelling that is on
    no page is not asked, and is not resolved): those whose rows say
    "malformed", and unread_too - those that the run still holds unread
    without a row (apply_sticky.unread; P1-2 of 49f8b279). That list is the record's own
    and is kept also where the copy of the dates is not}. A digest shows that a page was changed; it
    cannot say what stood there. With this copy the next run can: a date
    that was known is not lost with the cell that held it. A copy that
    would not fit its cell is not kept ("dates": None) - the next run then
    has nothing to restore from, and says so. PURE."""
    from scripts import plan_publication  # noqa: PLC0415
    sources: List[str] = []
    dates: Dict[str, List[Any]] = {}
    unread: List[str] = sorted({str(y).strip().upper() for y in (unread_too or ()) if str(y or "").strip()})      # P1-2 of 49f8b279: also of securities that have no row
    for r in rows:
        sym, day = str(r[0] if r else "").strip().upper(), str(r[1] if len(r) > 1 and r[1] is not None else "").strip()
        note = r[6] if len(r) > 6 else ""
        # P2 of b3b9da28: the run's own list (apply_sticky.unread) is the list - the spellings that stood on the PAGES unread. A
        # row may say "unread" for a spelling that left the pages long before and is kept for its dividend alone: it is not a
        # spelling that was asked, and must not hold the fallback off. Rows speak only where no list is handed in.
        if unread_too is None and sym and _prior_earnings_unread(note) and sym not in unread:
            unread.append(sym)                # with or without a day: that its report was not read is what the row knows - of the SECURITY, under this spelling
        if not sym or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):      # the day as the row holds it (a run writes days ahead only); restore_prior leaves out what has passed
            continue
        src = plan_publication.earnings_source(note)
        if src not in sources:
            sources.append(src)
        dates[sym] = [day, _prior_earnings_seen(note), sources.index(src), _prior_earnings_then(note)]      # the day, when it was seen, whose answer, the report after it
    names = {"unread": sorted(unread)} if unread else {}
    out = {"dates": dates, "sources": sources, **names}
    return out if len(json.dumps(out, ensure_ascii=False, separators=(",", ":"))) <= _DATES_MAX else {"dates": None, "sources": [], **names}


def restore_prior(prior: Dict[str, Dict[str, Any]], record: Optional[Dict[str, Any]]
                  ) -> Optional[Tuple[Dict[str, Dict[str, Any]], int]]:
    """P1-3 and P1-4 of ChatGPT's review of da2b4d5e: the calendar tab is
    NOT the page that its last run's record speaks of - a cell was changed,
    a date erased, a row removed, or the tab was read while it changed. What
    that run knew is taken from the copy in its record (kept_dates), not
    from the tab: (the prior to carry from, how many dates came from the
    record), or None when the record keeps no whole copy.
    A name of the copy carries the copy's day with the time it was seen
    ("e_ok": the record answers for it). The tab's own word is nobody's: a
    date that only the tab holds, or a NEARER day than the copy's, is
    carried without a time - it blocks when it is near and clears nothing.
    Days that have passed are not carried. After the review of ab5c4d2e
    (_stand): every day of the copy and of the tab that is still ahead stays
    known - a LATER day of the tab too, as a report after - and a report
    that the copy names after its own day has no time when that day has
    passed. PURE."""
    took = (record or {}).get("harvest") if isinstance((record or {}).get("harvest"), dict) else {}
    dates, sources, unread = took.get("dates"), took.get("sources"), took.get("unread", [])
    if not isinstance(dates, dict) or not isinstance(sources, list) or not all(isinstance(x, str) for x in sources):
        return None
    if not isinstance(unread, list) or not all(isinstance(x, str) and x.strip() for x in unread):
        return None
    out = {s: dict(p) for s, p in prior.items()}
    for sym in unread:                         # what the run knew of a report that it could not read stays known, whatever the tab says now
        out.setdefault(sym.strip().upper(), {})["unread"] = True
    n = 0
    for sym, v in dates.items():
        if not (isinstance(sym, str) and isinstance(v, list) and len(v) == 4 and isinstance(v[0], str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", v[0])
                and isinstance(v[1], str) and (v[1] == "" or re.fullmatch(_NOTE_STAMP, v[1]))
                and isinstance(v[2], int) and not isinstance(v[2], bool) and 0 <= v[2] < len(sources)
                and isinstance(v[3], str) and (v[3] == "" or re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:,\d{4}-\d{2}-\d{2})*", v[3]))):
            return None
        known = _days_ahead(v[0], v[3])        # the copy's day and the reports after it: what of them is still ahead
        if not known:
            continue
        p = out.setdefault(sym.strip().upper(), {})
        # P1-2 and P1-3 of ab5c4d2e: the copy's days AND the days that the tab shows are all kept - whichever comes first. The
        # earliest is the name's next report; it has the copy's time only when it is the copy's OWN day (a report that the copy
        # names after its day, or a day that only the tab holds, has no time: it blocks when it is near and clears nothing).
        first, seen, after = _stand(v[0], v[1], v[3], p.get("e"), p.get("e_then"))
        p.pop("e_then", None)
        if first not in known:                 # a nearer day that only the tab holds: the tab's word, with what the record knew after it
            p.update(e=first, e_seen="", **({"e_then": after} if after else {}))
            continue
        p.update(e=first, e_seen=seen, e_ok=True, source=sources[v[2]], asof=p.get("asof") or v[1], **({"e_then": after} if after else {}))
        p.pop("twice", None)
        n += 1
    return out, n


def class_key(symbol: str) -> str:
    """One word for every spelling of a share class: QQA-B.US and QQA.B.US are
    one security, QQAB.US is another. The venue is the part after the last
    dot; in what stands before it a dash and a dot are the same sign.
    After ChatGPT's review of b3b9da28 (P1-3): the word is made of the code
    under which the provider is ASKED about the symbol
    (calendar_provider.request_code) - QQA and QQA.US, QQA.B and QQA.B.US are
    one request, and so one security: what the run knows of a report is not
    held apart by the way a page happens to write the name. Of the symbol
    itself where the provider cannot say. PURE but for the provider's rule."""
    head, dot, venue = _asked_as(symbol).rpartition(".")
    return (head.replace("-", ".") + dot + venue) if dot else venue.replace("-", ".")


def _asked_as(symbol: Any) -> str:
    """The code under which the provider is asked about a symbol of the pages
    (calendar_provider.request_code); the symbol itself where the provider
    cannot say. QQA and QQA.US are asked as QQA.US: one request."""
    sym = str(symbol or "").strip().upper()
    try:
        from core.providers.calendar_provider import request_code  # noqa: PLC0415
        return str(request_code(sym) or "").strip().upper() or sym
    except Exception:  # noqa: BLE001 - without the provider's rule the symbol stands for itself
        return sym


def reconcile_classes(symbols: List[str], ctx: Dict[str, Dict[str, Optional[str]]], carried: set) -> int:
    """After the review of a66133c9 (P1-7): the spellings of one share class
    on the pages have ONE next report - the earliest that any of them has,
    from this run or carried. A spelling that takes the date of another holds
    it as a date that is not its own answer's (kept, without a time): it
    blocks when it is near and clears nothing. After the review of ab5c4d2e
    (P1-6): the reports AFTER it are the class's too - every later day that
    any spelling knows stands on every spelling's row. Returns how many rows
    took a date. Mutates ctx and carried."""
    groups: Dict[str, List[str]] = {}
    for s in symbols:
        groups.setdefault(class_key(s), []).append(s)
    took = 0
    for members in groups.values():
        if len(members) < 2:
            continue
        # P1-6 of ab5c4d2e: EVERY day that any spelling knows - its date and the reports after it - is the class's: the earliest
        # is the one next report of all of them, and all the others stand after it on every row
        if any((ctx.get(m) or {}).get("_unread") for m in members):      # one security: a report of it that was not read is not read under any spelling
            for m in members:
                ctx.setdefault(m, {})["_unread"] = True
        dates = _days_ahead([[(ctx.get(m) or {}).get("next_earnings_date"), (ctx.get(m) or {}).get("_then")] for m in members])
        if not dates:
            continue
        after = ",".join(dates[1:])
        for m in members:
            c = ctx.setdefault(m, {})
            if _future_date(c.get("next_earnings_date")) == dates[0]:
                c["_then"] = after
                continue
            giver = next((x for x in members if _future_date((ctx.get(x) or {}).get("next_earnings_date")) == dates[0]), "another")
            fields = {f for f in str(c.get("_carried_fields") or "").split(",") if f} | {"e"}
            c.update({"next_earnings_date": dates[0], "_carried_fields": ",".join(sorted(fields)), "_carried_e_seen": "", "_then": after,
                      "_carried_source": str(c.get("_carried_source") or "") or "the other spelling of its share class (%s)" % giver})
            carried.add(m)
            took += 1
    return took


def harvest_record(pages: List[Tuple[str, int]], symbols: List[str], stamp: str, reports: bool,
                   rows: Optional[List[List[Any]]] = None, unread: Any = None) -> Dict[str, Any]:
    """What this run harvested, for its producer record: when (the time its
    notes carry), from which pages with how many names each, how many names
    in all with the SHA-256 of their sorted list, and whether the run could
    say how each name's request went. rows: the page's rows as this run
    writes them - their earnings days are kept in the record (kept_dates),
    so that the next run can restore what a changed tab no longer says.
    unread: the securities whose report the run still holds unread - also
    those that have no row (P1-2 of 49f8b279).
    After the review of 6c6d7cee (P1-4: "retain the non-ticker spellings of
    authenticated rows in the producer record"): "bare" - the harvested names
    that have no venue (QQA, QQA-B), which the guard against junk cannot tell
    from a leaked token by their shape. The next run keeps their rows by
    name, whatever else was changed on the tab. Only when there are any: a
    record of pages whose names all carry a venue is what it was. After the
    review of ac0eff29 (P2: "the 2,000-character limit on bare still has a
    predictable failure boundary ... use available record capacity"): the
    list has the record's own room, like the list of the unread securities -
    where the record is short of room the copy of the dates is what goes
    (plan_publication.producer_record), and a record that is too long even
    without it is not written: the run then publishes nothing (record_room),
    and the last page and its record stand. The list is never left out
    silently. PURE."""
    import hashlib  # noqa: PLC0415
    names = sorted({str(s).strip().upper() for s in symbols if str(s).strip()})
    bare = [n for n in names if not _is_ticker_shaped(n)]
    said = {"bare": bare} if bare else {}
    return {"harvest": {"at": stamp, "pages": {p: int(n) for p, n in pages}, "symbols": len(names),
                        "keys": hashlib.sha256("\n".join(names).encode("utf-8")).hexdigest(), "reports": bool(reports), **said,
                        **(kept_dates(rows, unread) if rows is not None else {})}}


def dividend_record(symbols: List[str], known: Dict[str, List[Dict[str, Any]]], said: Optional[Dict[str, Dict[str, str]]], tab: bool) -> Dict[str, Any]:
    """v1.3.6: what this run knows of the harvested names' dividends, for its
    producer record (whose own time is theirs) - {"answered": the names whose
    OWN request was answered, "unread": {SYMBOL: how its request went, for
    each that did not answer}, "never": {the same, of a name that the provider
    cannot answer for}, "known": {SYMBOL: [[ex-date, amount or None,
    currency], ...]} - EVERY dividend ahead (known_dividends), the earliest
    first, "held" and "least" (only beside a day whose amount is not known
    now): {SYMBOL: [[ex-date, amount, currency], ...]} - what whole answers
    gave as its amount, and what is paid on it at least, "tab": did this run write the dividend tab}. A
    name in none of the first three was not asked about by this run:
    that it stands on no list of failures is no answer (ChatGPT's review of
    10c21c5a, P1-1: "Require affirmative evidence that this security's
    dividend request was answered. Absence from the failure list proves
    nothing").
    How the requests of today went and what is known of the dividends are two
    things (P1-1 of its review of 5bdf9f08: "need separate persistence. If the
    collection cannot be preserved, refuse publication"). Where the run
    cannot say how they went, or the lists of them are longer than
    _DIV_RECORD_MAX beside the dividends, the three lists are None - the plan
    then has no answer - and "known" stays. {"dividends": None} when the
    dividends alone are longer than that: nothing may be published. PURE."""
    names = [s for s in dict.fromkeys(str(x).strip().upper() for x in symbols) if s]
    went = lambda s: (said or {}).get(s) or {}  # noqa: E731
    word = lambda s: ": ".join(x for x in (str(went(s).get("outcome") or "not said"), str(went(s).get("why") or "")) if x)  # noqa: E731
    how = {s: str(went(s).get("outcome") or "not said") for s in names}
    size = lambda x: len(json.dumps(x, ensure_ascii=False, separators=(",", ":")))  # noqa: E731
    out = {"answered": sorted(s for s in names if how[s] == "answered"),
           "unread": {s: word(s) for s in names if how[s] not in ("answered", "rejected", "not covered")},
           "never": {s: word(s) for s in names if how[s] in ("rejected", "not covered")},
           "known": {s: [[d["ex_date"], None if d.get("amount") is None else round(float(d["amount"]), 6), str(d.get("currency") or "")] for d in days] for s, days in known.items() if days},
           "tab": bool(tab)}
    for word in ("held", "least"):
        beside = {s: [[d["ex_date"], round(float(a), 6), c] for d in days for a, c in d.get(word) or []] for s, days in known.items()}
        if any(beside.values()):
            out[word] = {s: x for s, x in beside.items() if x}
    if said is None or size(out) > _DIV_RECORD_MAX:
        out.update(answered=None, unread=None, never=None)
    return {"dividends": out if size(out) <= _DIV_RECORD_MAX else None}


def known_dividends(symbols: List[str], paid: Dict[str, Dict[str, Any]], others: Dict[str, List[str]], kept: Dict[str, Any],
                    tab: Dict[str, List[Dict[str, Any]]], last: Any, said: Optional[Dict[str, Dict[str, str]]] = None, page: Optional[Dict[str, List[str]]] = None) -> Dict[str, List[Dict[str, Any]]]:
    """v1.3.6: {SYMBOL: every dividend ahead that anything names for it, the
    earliest first} - one entry a day, with the date, the amount and the
    currency bound together. After ChatGPT's review of 10c21c5a (P1-2: "Keep
    every applicable distribution"; P1-3: "Bind the date, amount and currency
    together by security. Restore or refuse discrepancies before
    republishing"; its P2: a known amount was lost with the detail lane off).
    What stands behind a day, the best first: the answer of this run's own
    request (paid); the record that the last run left (last: its harvest's
    "dividends"), by security - whichever way the page writes the name; the
    dividend tab's own row (tab), when no record holds it, as a day without an
    amount: a cell that no record knows is the word of nobody, it holds a
    purchase back when it is near and tells no size; the day that only the fallback names
    (others) or that the calendar's row kept, without an amount. So is a day
    that stood on the calendar's own page (page: page_exdivs()): the plan
    holds a purchase back by it, and today's answer of a later one left it
    out.
    An answer of today that no longer names a dividend that was known does not
    take it away: it stands until its day has passed. Nor does a day on which
    no page named the security: what the last record or the tab holds of it
    stays. Nor does an answer make it smaller: of two amounts of one day the
    larger stands. "An incomplete answer must never reduce an authenticated
    adverse amount" (P1-1 of ChatGPT's review of 5bdf9f08) - and it tells no
    amount of its own either: of an answer that was not whole (said) a day is
    known, and how much is paid on it only as far as the last record knew it
    and the answer names no more.
    After its review of 577ef970 (P1-2: "Preserve the authenticated amount by
    security, ex-date and currency separately from the current answer's
    usability") and of d5b16476 (P1-1: "Neither a partial amount nor an
    unauthenticated cell may establish a previously unknown total"), three
    things are kept apart by security, day and currency until the day has
    passed: what whole answers gave as the amount of the day (hold), the
    largest of each; what is paid at least (least) - a part of a declaration
    that does not add up ("parts" of the provider's detail), a cell of the tab
    that says more than the record; and whether the amount is open (open_):
    the last whole answer named the day without one, two currencies were
    said, or more than any whole answer gave. The amount is known where it is
    not open, of one currency, and nothing says that it is more. "held" and
    "least" of an entry are what stands beside a day without an amount. PURE."""
    was: Dict[str, List[List[Any]]] = {}
    left: Dict[str, str] = {}
    hold: Dict[str, Dict[str, Dict[str, float]]] = {}            # what whole answers gave as the amount of the day
    least: Dict[str, Dict[str, Dict[str, float]]] = {}           # what is at least paid on it: a part of a declaration, a cell of the tab

    def note(into: Dict[str, Dict[str, Dict[str, float]]], key: str, day: Any, amount: Any, money: Any) -> None:
        if amount is not None and amount > 0 and _future_date(day):
            by = into.setdefault(key, {}).setdefault(str(day), {})
            by[str(money or "")] = max(by.get(str(money or ""), 0.0), float(amount))
    for word in ("known", "held", "least"):
        for sym, days in ((last or {}).get(word) or {}).items() if isinstance(last, dict) else ():
            if isinstance(days, (list, tuple)):
                mine_ = [d for d in days if isinstance(d, (list, tuple)) and len(d) == 3]
                if word == "known":
                    was.setdefault(class_key(sym), []).extend(mine_)
                    left.setdefault(class_key(sym), str(sym).strip().upper())
                for d in mine_:
                    note(least if word == "least" else hold, class_key(sym), d[0], _to_num(d[1]), d[2])
    for key, shown in tab.items():
        for d in shown:                                          # a cell that says another currency than the record was changed: the record stands, unless the cell says more
            there, money, amount = (hold.get(key) or {}).get(str(d.get("ex_date"))) or {}, str(d.get("currency") or ""), _to_num(d.get("amount"))
            if last is None or d.get("said") or not there or set(there) == {money} or amount is not None and amount > max(there.values()):
                note(least, key, d.get("ex_date"), amount, money)
    whole = lambda s: said is None or (said.get(s) or {}).get("outcome") == "answered"  # noqa: E731
    answer = lambda s: [d for d in ((paid or {}).get(s) or {}).get("every") or ([paid[s]] if (paid or {}).get(s) else []) if _future_date(d.get("ex_date"))]  # noqa: E731
    for s in dict.fromkeys(str(x).strip().upper() for x in symbols if str(x or "").strip()):
        for d in answer(s) if whole(s) else ():
            note(hold, class_key(s), d["ex_date"], _to_num(d.get("amount")), d.get("currency"))
            for money, part in d.get("parts") or []:             # one answer that names 8.13 dollars and 0.05 Canadian dollars of one day says both of them
                note(least, class_key(s), d["ex_date"], _to_num(part), money)
    out: Dict[str, List[Dict[str, Any]]] = {}
    names = list(dict.fromkeys(str(x).strip().upper() for x in symbols if str(x or "").strip()))
    asked = {class_key(s) for s in names}
    for key in tab:
        left.setdefault(key, key)
    bare: Dict[str, List[Any]] = {}                              # by security too: Yahoo is asked about each spelling apart
    for s, more in [*(others or {}).items(), *((s, [d]) for s, d in kept.items()), *(page or {}).items()]:
        bare.setdefault(class_key(s), []).extend(more or [])
    for s in page or {}:                                         # a name that no page lists today keeps the day that its row had
        left.setdefault(class_key(s), str(s).strip().upper())
    for s in [*names, *(sym for key, sym in left.items() if key not in asked)]:
        days: Dict[str, Dict[str, Any]] = {}
        by, over = hold.get(class_key(s)) or {}, least.get(class_key(s)) or {}

        def of_day(day: Any, amount: Any, money: Any) -> Dict[str, Any]:
            """What is paid on the day: the amount that a whole answer gave for it, when all that was ever said of the day is of that one
            currency and nothing says that it is more."""
            there, part, money = by.get(str(day)) or {}, over.get(str(day)) or {}, str(money or "")
            if set(there) == {money} >= set(part) and there[money] >= max(amount or 0, part.get(money, 0) - 1e-9):
                return {"amount": there[money], "currency": money or None}
            return {"amount": None, "currency": None if there or part or amount is not None else money or None}
        mine: Dict[str, Dict[str, Any]] = {}
        for d in tab.get(class_key(s)) or []:                    # one day a line: the row that has the most to tell of it
            if not d.get("said") and len(d) > len(mine.get(str(d.get("ex_date"))) or {}):
                mine[str(d.get("ex_date"))] = d
        # a day whose amount nobody knew after the last answer that was whole: only another whole one gives it an amount again. The record says so, and
        # the row of a run that was cut off before its record (also_said)
        open_ = {str(day) for day, amount, _c in was.get(class_key(s)) or [] if _to_num(amount) is None} | {str(d.get("ex_date")) for d in tab.get(class_key(s)) or [] if d.get("said")}
        for d in answer(s):
            unsaid = _to_num(d.get("amount")) is None if whole(s) else d["ex_date"] in open_
            days[d["ex_date"]] = dict(d, carried=False, **(of_day(d["ex_date"], _to_num(d.get("amount")), d.get("currency")) if not unsaid else {"amount": None, "currency": None}))
        for day, amount, money in was.get(class_key(s)) or []:
            if _future_date(day) and day not in days:
                there = mine.get(day) or {}                      # the pay and the record date, the row's own time: what the tab alone holds
                days[day] = {**there, "ex_date": day, "carried": True, **({"amount": None, "currency": (str(money or "") or None) if _to_num(amount) is None else None} if str(day) in open_ else of_day(day, _to_num(amount), money))}
        for day, d in mine.items():
            if day not in days:
                days[day] = dict(d, carried=True, amount=None, currency=None)      # a cell is no answer: it says that the day is there, and what is paid at least
        for day in bare.get(class_key(s)) or []:
            if _future_date(day) and day not in days:
                days[str(day)] = {"ex_date": str(day), "amount": None, "currency": None, "bare": True}
        for day, d in days.items():
            for word, all_ in (("held", by), ("least", over)):   # beside a known amount nothing more is to be said of either
                if d.get("amount") is None and all_.get(str(day)):
                    d[word] = sorted((a, c) for c, a in all_[str(day)].items())
        if days:
            out[s] = [days[d] for d in sorted(days)]
    return out


def record_room(headers: List[Any], rows: List[List[Any]], left: Dict[str, Any]) -> str:
    """Ruling 3 on 28a1adda - the list of the unread securities has no expiry,
    and it is PRESERVED ON A FAILURE OF CAPACITY. '' when the record that this
    run would leave fits its one cell - with the copy of the page's dates or,
    where that is too long, without it (plan_publication.producer_record
    drops the copy and keeps the names of the unread securities). Else why
    not: the record is too long even without the copy, and the run must not
    publish a page whose record cannot name the securities it holds unread -
    the last run's page and record then stay as they are, a pair, with that
    run's list. Anything else that goes wrong here is not this check's to
    judge ('' - the record's own step says it)."""
    try:
        from pathlib import Path  # noqa: PLC0415
        from scripts import plan_publication  # noqa: PLC0415
        plan_publication.producer_record("calendar_sync", dict(os.environ), Path(__file__).resolve().parents[1],
                                         _dt.datetime.now(_dt.timezone.utc), [list(headers)] + [list(r) for r in rows], left)
    except ValueError as e:
        return str(e) if "longer than its cell" in str(e) else ""      # room alone: no other fault is this check's
    except Exception:  # noqa: BLE001 - a record that is missing is seen by its reader
        return ""
    return ""


def _read_page(book: Any, page: str) -> List[List[Any]]:
    """v1.3.4: one decision page, read up to _PAGE_TRIES times. Raises the
    last error: a page that cannot be read is not skipped."""
    last: Optional[Exception] = None
    for attempt in range(1, _PAGE_TRIES + 1):
        try:
            return book.worksheet(page).get("A1:DZ2000")
        except Exception as e:  # noqa: BLE001
            last = e
            if attempt < _PAGE_TRIES and type(e).__name__ != "WorksheetNotFound":
                _out(f"page {page}: read failed ({type(e).__name__}) - try {attempt} of {_PAGE_TRIES}")
                time.sleep(_PAGE_WAIT_S)
            else:
                break
    raise last if last is not None else RuntimeError("not read")


def _ticker_guard_enabled() -> bool:
    """v1.1.1 kill-switch — DEFAULT ON. TFB_CALENDAR_TICKER_GUARD=0
    restores the v1.1.0 unguarded harvest/prior byte-identically."""
    return (_env("TFB_CALENDAR_TICKER_GUARD", "1") or "1").strip().lower() \
        not in ("0", "false", "off", "no")


def _is_ticker_shaped(sym: str) -> bool:
    """True when `sym` matches the venue-suffixed decision-symbol shape."""
    return bool(_TICKER_RE.match((sym or "").strip().upper()))


def _last_report_enabled() -> bool:
    """v1.2.0 gate - DEFAULT OFF. TFB_CAL_LAST_REPORT=on (or 1/true/yes)
    adds the three last-report columns; anything else is v1.1.4."""
    return _env("TFB_CAL_LAST_REPORT", "off").lower() in ("on", "1", "true", "yes")


def _last_report_window() -> int:
    """v1.2.0: look-back days for the last report (TFB_CALENDAR_DAYS_BACK,
    default 21, clamped 1..120 - the provider's own bounds)."""
    try:
        v = int(float(_env("TFB_CALENDAR_DAYS_BACK", "21") or "21"))
    except ValueError:
        v = 21
    return max(1, min(120, v))


def _dividends_enabled() -> bool:
    """v1.3.0 gate - DEFAULT OFF. TFB_CAL_DIVIDENDS=on (or 1/true/yes)
    publishes the dividend-detail tab; anything else runs nothing new."""
    return _env("TFB_CAL_DIVIDENDS", "off").lower() in ("on", "1", "true", "yes")


def _dividends_sheet() -> str:
    """v1.3.0: the dividend-detail tab name (default Dividend_Events)."""
    return _env("TFB_CAL_DIVIDENDS_SHEET", "Dividend_Events") or "Dividend_Events"


def _to_num(value: Any) -> Optional[float]:
    """v1.2.0: finite float from a cell or payload value, else None."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip().replace("%", "").replace(",", "")
    if not text:
        return None
    try:
        v = float(text)
    except ValueError:
        return None
    return v if v == v and v not in (float("inf"), float("-inf")) else None


def _today_riyadh() -> _dt.date:
    return _dt.datetime.now(_RIYADH).date()


_RUN_DAY: Optional[_dt.date] = None      # P1-4 of 49f8b279: the ONE day that a run counts from, taken once when it begins (main)


def _run_day() -> _dt.date:
    """The day that every count of this run starts from: the day on which the
    run began. A run that crosses midnight used to count its dates from one
    day and write them from the next - a report of "today" was chosen as the
    row's date and then left out as past, and the reports after it went with
    it. Outside a run (a function called by itself): the day it is."""
    return _RUN_DAY or _today_riyadh()


def _days_until(iso: Optional[str]) -> Any:
    if not iso:
        return ""
    try:
        d = _dt.datetime.strptime(str(iso)[:10], "%Y-%m-%d").date()
        return (d - _run_day()).days
    except Exception:
        return ""


def _days_since(iso: Any) -> Any:
    """v1.2.0: whole days from a YYYY-MM-DD report to today (Riyadh); ''."""
    text = str(iso or "").strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return ""
    try:
        return (_run_day() - _dt.date.fromisoformat(text)).days
    except ValueError:
        return ""


def _past_report(value: Any, window: int) -> Optional[str]:
    """v1.2.0: the canonical report day when it lies 1..window days ago."""
    d = _days_since(value)
    if d == "" or not (1 <= d <= window):
        return None
    return str(value).strip()


def _future_date(value: Any) -> Optional[str]:
    """Canonical future calendar day, or None for a malformed/expired field."""
    text = str(value or "").strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return None
    try:
        day = _dt.date.fromisoformat(text)
        return day.isoformat() if day >= _run_day() else None
    except ValueError:
        return None


def _plan() -> Any:
    """The Daily Plan's own module (scripts/daily_plan.py), whose reading of
    the calendar tab this sync shares: its date reader and its header
    selection. Run as a file without the repository on its path
    (--selftest), the sync puts it there as the plan itself does."""
    try:
        from scripts import daily_plan  # noqa: PLC0415
    except ModuleNotFoundError:
        sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from scripts import daily_plan  # noqa: PLC0415
    return daily_plan


def _prior_table(values: Any) -> Tuple[int, int, int, int, int, int, int, bool]:
    """Where the calendar tab's table stands and which of its columns are
    read: (header row, Symbol, Next Earnings Date, Next Ex-Div Date, Updated
    At (Riyadh), Source, Days To Earnings, whether the earnings column was
    found BY LIKENESS and not by the plan's own name) - -1 for what is not
    there.
    P1-3 of ChatGPT's review of ac0eff29: "Sharing the date parser fixed one
    half of the worksheet boundary. Share the header selection as well." The
    plan finds the first of the top eight rows that carries both Symbol and
    Days To Earnings and reads the columns by their exact names, the first
    of a name that stands twice (daily_plan.table_index, read_earnings).
    This reader took the first row of the top five with a Symbol and let the
    last column whose header holds "next earnings" win: a header renamed
    "Next Earnings Notes", a second "Next Earnings Date", a row above the
    header or five blank ones made it read another cell than the plan - the
    day that the plan blocked on was dropped, the later one of the record
    restored, and clearance published. THE PLAN'S OWN SELECTION is used:
    daily_plan.table_index with the plan's two required headers, and the
    columns by the names that this sync writes. Only where the plan finds NO
    table - it then reads nothing of the tab: no date, and no block that
    could be lost - is the tab read as before. PURE.
    P1-1 of ChatGPT's review of a23f06d2 - THAT STEP LOST A DAY OF ITS OWN:
    the plan's table with its earnings column renamed ("next earnings date",
    "Next Earnings") gave no column at all here, the nearer day in it was
    dropped and the record's later one restored - while the plan, reading no
    date, had blocked on the row's count of two days: CLEAR, and a buy. "A
    uniquely recognizable spelling of the earnings-date column can be used
    for blocking only": where the plan's own name is not on the header row,
    the ONE other column whose header says "next earnings" is read - by
    likeness (the last value; parse_prior then carries its day without the
    time it was seen: it blocks when near and clears nothing). Two such
    columns, or none, give no column: what then stands on the rows as a
    count alone is count_alone()'s to refuse."""
    rows = list(values or [])
    try:
        h, col = _plan().table_index(rows, ("Symbol", "Days To Earnings"))
    except Exception:  # noqa: BLE001 - a tab that the plan's reader cannot take is read as before
        h, col = None, {}
    if h is not None:
        ce, like = col.get("Next Earnings Date", -1), False
        if ce < 0:
            alike = [j for j, c in enumerate(rows[h]) if "next earnings" in " ".join(str(c or "").split()).lower()]
            ce, like = (alike[0], True) if len(alike) == 1 else (-1, False)
        return (h, col.get("Symbol", -1), ce, col.get("Next Ex-Div Date", -1),
                col.get("Updated At (Riyadh)", -1), col.get("Source", -1), col.get("Days To Earnings", -1), like)
    hdr_i, cs, ce, cx, ca, cp, cn = -1, -1, -1, -1, -1, -1, -1
    for i, row in enumerate(rows[:5]):
        low = [str(c or "").strip().lower() for c in row]
        if "symbol" in low:
            hdr_i, cs = i, low.index("symbol")
            for j, h_ in enumerate(low):
                if "next earnings" in h_:
                    ce = j
                elif "ex-div" in h_ or "ex div" in h_:
                    cx = j
                elif h_ == "updated at (riyadh)":
                    ca = j
                elif h_ == "source":
                    cp = j
                elif h_ == "days to earnings" and cn < 0:
                    cn = j
            break
    return hdr_i, cs, ce, cx, ca, cp, cn, (ce >= 0 and str(rows[hdr_i][ce] or "").strip() != "Next Earnings Date")


def count_alone(values: Any, prior: Optional[Dict[str, Dict[str, Any]]] = None, record: Optional[Dict[str, Any]] = None) -> List[str]:
    """The rows of the calendar tab whose COUNT OF DAYS TO THE REPORT STANDS
    ALONE, each as "row N: SYMBOL" (N as the sheet counts its rows): a count
    of nought or more, no date that the plan reads beside it, and nothing
    that says which day it stands for.
    P1-1 of ChatGPT's review of a23f06d2: "a changed table with a readable
    near count and a missing or ambiguous date column must preserve the
    adverse evidence or refuse publication ... Do not manufacture an
    announcement date from a count alone." Where a row gives no date in the
    plan's own column, the plan judges by its count ("the calendar counts 2
    day(s) to its report": BLOCK). This sync never writes a count without
    its date, so such a row is a person's doing - and a run that wrote the
    tab anew would write the count of whatever day it carries: the block
    could be gone, and nobody would have said that the report moved.
    prior: what this run carries from the tab, AFTER its record's copy was
    restored (main); record: the last run's whole record, when there is one.
    P1-1 of the review of eb40a90f: "An unproven count needs an
    independently established matching day, or proof that the count belongs
    to the original publication. An earlier report can coexist with a later
    one. It cannot dispose of the evidence of that later report." That step
    let any carried day that was AT LEAST AS NEAR as the count answer it: a
    report of today (nought days) answered a count of three that a person
    had written, was published, had passed by the next cut - and the count
    was gone. So:
      - THE ORIGINAL PUBLICATION. With the plan's own name back on a header
        that was read by likeness, and the record's copy of its date back
        on EVERY row whose date cell is blank (P2-2: all of them together,
        not only the rows that are still open), the tab is the page that
        the record speaks of (its digest). Then only the header's name or
        dates were taken off: every count is the last run's own, the record
        says which day each stood for and restores what is still ahead of
        it. No row is named.
      - Else A MATCHING DAY, row by row: the day that the run carries for
        the symbol - read from the one column found by likeness, or
        restored from the record's copy - is EXACTLY the count's own day,
        the run's day and the count's days after it. An earlier day, or a
        later one, answers nothing.
    Every other such row is named: main() then publishes nothing and exits 2,
    and the tab and the last run's record stay as they are. A row where the
    plan reads a date in its own column is judged by the date, by the plan
    as by this run, and is not looked at; nor is a count below nought, which
    blocks nothing at the plan. Every other row is looked at, whatever its
    symbol's shape (ruling 1: "an unresolved count must be visible. Name the
    offending row and symbol in the diagnostic"). PURE but for the run's
    day."""
    rows = list(values or [])
    h, cs, ce, _cx, _ca, _cp, cn, like = _prior_table(rows)
    if h < 0 or cs < 0 or cn < 0:
        return []
    plan, own, open_ = _plan(), (-1 if like else ce), []
    for i, row in enumerate(rows[h + 1:], h + 1):
        sym = str(row[cs] if cs < len(row) else "").strip().upper()
        n = plan.num(row[cn] if cn < len(row) else "")
        if not sym or sym == "SYMBOL" or n is None or n < 0:
            continue
        if own >= 0 and plan.parse_date(row[own] if own < len(row) else "") is not None:
            continue
        open_.append((i, sym, n))
    if not open_:
        return []
    took = (record or {}).get("harvest") if isinstance((record or {}).get("harvest"), dict) else {}
    copy = {str(k).strip().upper(): v for k, v in took["dates"].items()} if isinstance(took.get("dates"), dict) else {}
    if ce >= 0 and (record or {}).get("page_sha256"):      # the original publication: the header's own name and every erased date put back
        back = [list(r) for r in rows]
        back[h] += [""] * (ce + 1 - len(back[h]))
        back[h][ce] = "Next Earnings Date"
        for i in range(h + 1, len(back)):
            sym = str(back[i][cs] if cs < len(back[i]) else "").strip().upper()
            was = copy.get(sym)
            if sym and str(back[i][ce] if ce < len(back[i]) else "").strip() == "" and (
                    isinstance(was, list) and was and isinstance(was[0], str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", was[0])):
                back[i] += [""] * (ce + 1 - len(back[i]))
                back[i][ce] = was[0]
        try:
            from scripts import plan_publication as _pub  # noqa: PLC0415
            if _pub.page_sha(back, "calendar_sync") == record["page_sha256"]:
                return []
        except Exception:  # noqa: BLE001 - a page that cannot be held to the record is not the record's
            pass
    out = []
    for i, sym, n in open_:
        carried = str(((prior or {}).get(sym) or {}).get("e") or "")
        try:
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", carried) and (_dt.date.fromisoformat(carried) - _run_day()).days == n:
                continue
        except ValueError:
            pass
        out.append("row %d: %s" % (i + 1, sym))
    return out


def _sheet_day(value: Any) -> Optional[str]:
    """A day that a CELL OF THE CALENDAR TAB holds and that is still ahead,
    read AS THE DAILY PLAN READS IT (daily_plan.parse_date), or None.
    P1-5 of ChatGPT's review of 6c6d7cee: "the plan and sync disagree about
    readable worksheet dates" - a person writes 11/13/2026 or "2026-11-13
    00:00:00" into the cell, the plan reads the 13th and blocks, and the sync,
    which read the cell with the supplier's strict form, dropped the day and
    restored the later one that its record held: CLEAR, and a buy before the
    report. "Use one worksheet-date interpretation for adverse evidence":
    what the plan can read on the tab, the sync keeps - written back as
    YYYY-MM-DD. "Keep the supplier's JSON date contract strict": answers of
    the supplier are read by _future_date, as before. The plan finds a day
    INSIDE a cell's text ("2026-10-20junk" is the 20th to it, and it blocks
    on it): so does this reader - until now such a cell was dropped here
    while the plan went on blocking on it. PURE but for the run's day."""
    day = _plan().parse_date(value)
    return day.isoformat() if (day is not None and day >= _run_day()) else None


def _sheet_amount(value: Any) -> Optional[float]:
    """An amount that a CELL OF THE DIVIDEND TAB holds, read AS THE DAILY PLAN
    READS IT (daily_plan.dividend_amount), or None. P1-1 of ChatGPT's review
    of b989a776: "$8.13" and "8.13 USD" held a purchase back at the plan and
    were no amount to this run, so the 0.05 of an older record was all that
    was left of the day; P1-1 of its review of 334dd86e: 1.00E+01 is ten.
    Without a sign: a dividend in brackets is one. The numbers of the
    supplier's answers keep their own reading (_to_num). PURE."""
    n = _plan().dividend_amount(value)
    return None if n is None else abs(n)


def harvest_names(values: List[List[Any]], record: Optional[Dict[str, Any]]) -> List[str]:
    """The names of a tab's rows that its last run's record ESTABLISHES as
    that run's own harvest - [] when it establishes none.
    P1-4 of ChatGPT's review of 6c6d7cee: QQA stood alone on the pages, was
    answered honestly with no report, and a person then wrote a date into
    its row. The tab was no longer the page of the record (a cell had
    changed), the record named QQA by no date, and on a day when no page
    listed it the row - a name without a venue - was purged as junk; when
    QQA.US came back the date was gone. "The recorded harvest count and
    digest still match the unchanged symbol column ... There is sufficient
    evidence to distinguish these names from junk. Use that evidence where
    it establishes the names."
    The record keeps how many names its run harvested and the SHA-256 of
    their sorted list (harvest_record). A run writes its harvested names
    first and the rows that it only carries after them: the names of the
    symbol column - all of them, or the first that many - that have that
    count and that digest ARE that harvest, whatever was written into the
    other cells since. Nothing else of the tab is taken on trust by this:
    "a manually added date has blocking authority only". PURE."""
    import hashlib  # noqa: PLC0415
    took = (record or {}).get("harvest") if isinstance((record or {}).get("harvest"), dict) else {}
    count, keys = took.get("symbols"), took.get("keys")
    if not (isinstance(count, int) and not isinstance(count, bool) and count > 0 and isinstance(keys, str) and keys):
        return []
    names: List[str] = []
    hdr_i, cs = _prior_table(values)[:2]      # (P1-3 of ac0eff29: the symbol column of the table that the plan reads)
    for r in (list(values or [])[hdr_i + 1:] if (hdr_i >= 0 and cs >= 0) else []):
        sym = str(r[cs] if cs < len(r) else "").strip().upper()
        if sym and sym != "SYMBOL" and sym not in names:
            names.append(sym)
    for some in (names, names[:count]):
        if len(some) == count and hashlib.sha256("\n".join(sorted(some)).encode("utf-8")).hexdigest() == keys:
            return list(some)
    return []


def _prior_asof(value: Any) -> str:
    """Retain a valid supplied timestamp; absent/invalid observation stays unknown."""
    text = str(value or "").strip()
    if "T" not in text and " " not in text:
        return ""
    try:
        _dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
        return text
    except ValueError:
        return ""


# ----------------------------------------------------------------------------- #
# Google Sheets (gspread) — mirrors track_performance's best-effort loader
# ----------------------------------------------------------------------------- #
def _credentials():
    from google.oauth2 import service_account  # local import: CI only
    raw = (_env("GOOGLE_SHEETS_CREDENTIALS") or _env("GOOGLE_CREDENTIALS"))
    if not raw:
        return None
    s = raw
    if not s.startswith("{"):
        try:
            dec = base64.b64decode(s).decode("utf-8", errors="replace").strip()
            if dec.startswith("{"):
                s = dec
        except Exception:
            pass
    try:
        info = json.loads(s)
        return service_account.Credentials.from_service_account_info(
            info, scopes=["https://www.googleapis.com/auth/spreadsheets"])
    except Exception as e:
        _out(f"ERROR: credentials unusable: {e}")
        return None


def _open_book():
    import gspread  # local import: CI only
    creds = _credentials()
    kw = {}
    try:                                             # 1.3.1: every request waits out the Sheets quota (HTTP 429)
        from scripts import sheets_backoff  # noqa: PLC0415
        if sheets_backoff.backoff_on():
            kw["http_client"] = sheets_backoff.quota_http_client()
    except Exception:  # noqa: BLE001 - the plain client, exactly as in 1.3.0
        kw = {}
    gc = gspread.authorize(creds, **kw) if creds else gspread.service_account(**kw)
    sid = _env("DEFAULT_SPREADSHEET_ID") or _env("SPREADSHEET_ID")
    if not sid:
        raise RuntimeError("DEFAULT_SPREADSHEET_ID / SPREADSHEET_ID not set")
    return gc.open_by_key(sid)


# ----------------------------------------------------------------------------- #
# Pure helpers (unit-tested offline)
# ----------------------------------------------------------------------------- #
def harvest_symbols(values: List[List[Any]]) -> List[str]:
    """Symbols from a raw sheet matrix: locate a header row containing
    'Symbol', then collect that column below it. Filters headers repeated in
    body, blanks, and cell values with spaces (labels, notes)."""
    out: List[str] = []
    dropped: List[str] = []
    harvest_symbols.last_dropped = dropped  # v1.1.1: telemetry, reset per call
    col: Optional[int] = None
    for row in values or []:
        cells = [str(c or "").strip() for c in row]
        if col is None:
            for i, c in enumerate(cells):
                if c.lower() == "symbol":
                    col = i
                    break
            continue
        v = cells[col] if col < len(cells) else ""
        if not v or " " in v or v.lower() == "symbol":
            continue
        # v1.1.1: ticker-shape guard — section titles (FORECAST), counts
        # (402, 1298) and bare names (VERSABANK) are not venue-suffixed;
        # they never enter the universe or burn a provider call.
        if _ticker_guard_enabled() and not _is_ticker_shaped(v):
            dropped.append(v.upper())
            continue
        out.append(v.upper())
    harvest_symbols.last_dropped = dropped
    seen: set = set()
    return [s for s in out if not (s in seen or seen.add(s))]


def parse_prior(values: List[List[Any]], keep: Any = None) -> Dict[str, Dict[str, str]]:  # keep: names that are no junk; True - no row is
    """v1.1.0: {SYM: {"e": date, "x": date}} from the existing tab —
    FUTURE dates only (rule 3: the past is never carried). "e_then": the
    reports after "e" that the row's note names (P1-1 of 91494745); a name
    that stands twice has the earliest of its rows' dates, without a time,
    whatever the order of the rows (P1-5; "twice"). After the review of
    ab5c4d2e (P1-3): "e_seen" is the time of the row's OWN date - a report
    that stood after it and is the next one now has none."""
    out: Dict[str, Dict[str, str]] = {}
    parse_prior.junk_purged = 0
    if not values:
        return out
    kept_keys = {class_key(k) for k in keep} if isinstance(keep, (list, tuple, set)) else set()      # the securities that are kept, by any spelling
    hdr_i, cs, ce, cx, ca, cp, _cn, like = _prior_table(values)      # (P1-3 of ac0eff29: the table and its columns as the plan finds them)
    if hdr_i < 0 or cs < 0:
        return out
    for row in values[hdr_i + 1:]:
        sym = str(row[cs] if cs < len(row) else "").strip().upper()
        if not sym or sym == "SYMBOL":
            continue
        # v1.1.1: junk must not be immortal — a leak row holding a future
        # date would otherwise RESURRECT forever (rule 2). Purged rows die
        # on this run's REPLACE write.
        # (After the review of b3b9da28, found with the model: keep - the names that this run asks about, and those whose days
        # its last run's record holds. A name of the plan's qualified table is asked about whatever its shape - QQA, QQA-B, which
        # the provider is asked about as QQA.US and QQA.B.US - and its row is the run's own word, not a leak: purged, the run
        # forgot overnight a report that it had read, and the name was bought on the fallback's later date.)
        # (P1-5 of 013bbe3c: ... nor is a row whose name is another spelling of a security that is kept - QQA beside the
        # page's QQA.US, QQA-B beside QQA-B.US: on a changed tab its date is the security's, carried without its time)
        if _ticker_guard_enabled() and not _is_ticker_shaped(sym) and keep is not True and sym not in (keep or ()) and (
                class_key(sym) not in kept_keys):
            parse_prior.junk_purged += 1
            continue
        rec: Dict[str, Any] = {}
        for key, cix in (("e", ce), ("x", cx)):
            d = _sheet_day(row[cix] if 0 <= cix < len(row) else "")      # (P1-5 of 6c6d7cee: a cell of the tab, as the plan reads it)
            if d is not None:
                rec[key] = d
        src = str(row[cp] if 0 <= cp < len(row) else "").strip()
        # P1-1 of 91494745: the row's own date and the reports after it (its note's "then") - the earliest of them that is still
        # ahead is the row's next report, and the others stay the reports after it. P1-3 of ab5c4d2e: the time in the row's note
        # is the time of the row's OWN date. A report that was named after it - by an answer that failed, perhaps, or by
        # another supplier - does not inherit that time when the row's date has passed: it is carried without one.
        first, seen, after = _stand(rec.get("e"), "" if like else _prior_earnings_seen(src), _prior_earnings_then(src))      # (P1-1 of a23f06d2: a day from a column found by likeness is carried without its time - for blocking only)
        rec.pop("e", None)
        if first:
            rec["e"] = first
            if after:
                rec["e_then"] = after
        unread = _prior_earnings_unread(src)   # after the review of ab5c4d2e: the row's last reading of the name's report was no report
        if rec or unread:
            rec["asof"] = _prior_asof(row[ca] if 0 <= ca < len(row) else "")
            rec["source"] = src
            if unread:
                rec["unread"] = True
            if rec.get("e"):                  # v1.3.4: when that earnings date was first seen, by the row's own note
                rec["e_seen"] = seen
            if sym in out:
                # P1-5 of 91494745: a tab that holds a name twice is no run's page (a run writes each name once), and which of its
                # rows stands last decides nothing. Of the dates of both rows the EARLIEST is the name's next report and the next
                # one the report after it - in whatever order the rows stand - and the date has no time: two rows are the word of
                # nobody (it blocks when it is near and clears nothing).
                was = out[sym]
                first, _none, after = _stand(None, "", was.get("e"), was.get("e_then"), rec.get("e"), rec.get("e_then"))
                xs = _days_ahead(was.get("x"), rec.get("x"))
                merged = dict(was if (was.get("e") or "9999") <= (rec.get("e") or "9999") else rec)
                merged.pop("e", None), merged.pop("e_then", None), merged.pop("x", None)
                if first:
                    merged.update(e=first, e_seen="", **({"e_then": after} if after else {}))
                if xs:
                    merged["x"] = xs[0]
                if was.get("unread") or rec.get("unread"):
                    merged["unread"] = True
                merged["twice"] = True
                rec = merged
            out[sym] = rec
    return out


def _primary_answered(said: Optional[Dict[str, Dict[str, Any]]], symbol: str) -> bool:
    """Did the calendar's own (primary) request for the symbol answer in this
    run? True too for a provider that does not say (said None: the rows are
    1.3.3's and no evidence either way). PURE."""
    if said is None:
        return True
    one = said.get(symbol) or {}
    return str(one.get("outcome") or "").strip().lower() == "answered" and not one.get("supplier")


def apply_sticky(symbols: List[str],
                 ctx: Dict[str, Dict[str, Optional[str]]],
                 prior: Dict[str, Dict[str, str]],
                 said: Optional[Dict[str, Dict[str, Any]]] = None,
                 prior_ok: bool = True,
                 unread: Any = None
                 ) -> Tuple[List[str], Dict[str, Dict[str, Optional[str]]],
                            set, int, int]:
    """v1.1.0 merge: (symbols_out, ctx_out, carried_syms, n_fill, n_resur).
    Fresh provider data ALWAYS wins; prior fills blanks (rule 1) and
    resurrects vanished symbols (rule 2); only future dates exist in
    `prior` by construction (rule 3).
    After the review of a66133c9. said: how each symbol's earnings request
    went (P1-6) - an EARLIER report that the prior page holds is not displaced
    by a later date that this run read from an answer which failed, or that
    the fallback gave while the primary request did not answer: the earlier
    one stays, as a kept date. prior_ok: the prior page is the one its last
    run's record speaks of (P1-5) - a date carried from a page that is not
    keeps no time of its own: it blocks when near and clears nothing; an
    entry that the record itself answers for ("e_ok": restore_prior) keeps
    the time the record gives it.
    After the review of 28a1adda (P1-1, P1-2): with each spelling of a share
    class in a request of its own, a security has SEVERAL ANSWERS in one run.
    Any of them that is no report keeps the security from being replaced
    under every spelling, and its report is read anew once for the security
    (_read_anew over all its spellings on this run's pages).
    After the review of 49f8b279 (P1-1, P1-2; rulings 2 and 3): what is known
    belongs to the SECURITY, not to a row or a spelling (class_key).
    REPLACEMENT is decided once for the security, on the primary's own answer
    alone (_replaces): when it holds for any spelling of the security on this
    run's pages, what was known of the security's reports is gone under EVERY
    spelling - also on a row of a spelling that is on no page any more.
    AN UNREAD REPORT is the security's as well. unread: the securities (by
    every spelling under which they were on the pages meanwhile) whose
    report was not read, as the last run's record names them - with the rows
    whose notes say so, that is what was known. It stays until the report is
    read anew under any spelling of the security (_read_anew) and no spelling
    of it reads as no report in this run. A security that is on no page of
    this run keeps the word: absence resolves nothing. What stands after the
    run is left in apply_sticky.unread for the run's record."""
    ctx_out = {s: dict(ctx.get(s) or {}) for s in symbols}
    # The security -> every spelling under which it stood on the calendar's pages while its report was unread: as the last run's
    # record names them, and the rows whose notes say so.
    # (P2 of b3b9da28: where the last run's record names them - unread is a list - the rows add nothing: a row of a spelling that
    # left the pages before the report was unread, kept for its dividend, says "unread" with its security and was never asked.)
    held: Dict[str, set] = {}
    for x in [y for y in (unread or ()) if str(y or "").strip()] + ([y for y, p in prior.items() if p.get("unread")] if unread is None else []):
        held.setdefault(class_key(x), set()).add(str(x).strip().upper())
    was_unread = set(held)
    replaced, bad = set(), set()                   # per security, of this run
    spelt: Dict[str, List[str]] = {}               # the security -> its spellings on this run's pages
    for s, c in ctx_out.items():
        # P1-1 of 91494745: this run's days for the name - its date and the reports that the provider names after it - by the
        # SYNC'S day. The earliest that is still ahead here is the row's date; the next ones are kept beside it ("_then").
        handed = [c.get("next_earnings_date"), ((said or {}).get(s) or {}).get("then")]
        ahead = _days_ahead(handed)
        c["next_earnings_date"] = ahead[0] if ahead else None
        c["_then"] = ",".join(ahead[1:])
        c["_days"] = ahead                    # every day that this run read for the name and that is still ahead here
        c["next_ex_div_date"] = _future_date(c.get("next_ex_div_date"))
        key = class_key(s)
        spelt.setdefault(key, []).append(s)
        if _replaces(said, s, handed):
            replaced.add(key)
        if str(((said or {}).get(s) or {}).get("outcome") or "").strip().lower() == "malformed":
            bad.add(key)
    # After ChatGPT's review of 28a1adda: ONE ANSWER FOR THE SECURITY, over every spelling of it on this run's pages.
    # P1-1: a security of which ANY reading in this run was no report is replaced under no spelling - a valid date under one
    # spelling beside an unreadable report under the other gives up nothing that was known (ruling 1, across the security).
    # P1-2: its report is read anew when the provider's own request answered under any spelling, or when EVERY spelling is one
    # that the provider cannot answer for and the fallback answered (_read_anew) - not when one spelling is rejected and the
    # other is merely out, and not while a spelling under which it was unread is on no page of this run (it was not asked).
    replaced -= bad
    # (P2 of d8e850a2: "compare applicable request codes when determining absence" - a spelling under which the security stood
    # unread is away only when the REQUEST that it was asked by is not made in this run: QQA, unread, is not away while QQA.US
    # is on a page - the provider is asked the very same code.)
    anew = {key for key, names in spelt.items()
            if _read_anew(said, names, {x for x in held.get(key, set()) if _asked_as(x) not in {_asked_as(n) for n in names}})}
    # After the reviews of ab5c4d2e (P1-4, taken across runs) and 49f8b279 (P1-2): a reading of the security's report that was no
    # report - in this run or in an earlier one - stays known until its report is read anew (_read_anew): by the provider's OWN
    # request, or - for a name that the provider cannot answer for at all - by the fallback. An outage is no such reading, and
    # neither is a date of the fallback beside one; a row that is gone, or the other spelling of the name, resolves nothing.
    still = {k for k in was_unread | bad if k in bad or k not in anew}
    for s, c in ctx_out.items():
        if class_key(s) in still:
            c["_unread"] = True
    carried: set = set()
    n_fill = 0
    for s in symbols:
        p = prior.get(s)
        if not p:
            continue
        c = ctx_out[s]
        fields = []
        own = True
        gone = class_key(s) in replaced       # the security's known reports were replaced in this run: nothing of them is carried
        d, fresh = (None if gone else _future_date(p.get("e"))), c.get("next_earnings_date")
        known = [] if gone else _days_ahead(p.get("e"), p.get("e_then"))      # what the prior row knew: its date and the reports after it
        if not gone:
            # ONE rule (ChatGPT's reviews of ab5c4d2e and 49f8b279; ruling 4): only an answer of the provider's own that NAMES a
            # date of the security which is still ahead replaces what was known of it. Everything else - no date in this run
            # (an answer that is empty for it too), a date read from an answer that failed, the fallback's - is put together
            # with what was known: every day of both that is still ahead stays known, whichever comes first. The earliest is
            # the row's date: the prior row's own (kept, with the time of its own answer - parse_prior, restore_prior) or this
            # run's; all the others are the reports after it. They block when the row's date has passed; they clear nothing by
            # themselves (daily_plan.earnings_evidence).
            days = _days_ahead(c.get("_days"), known)
            if days and days[0] != fresh:
                c["next_earnings_date"] = days[0]     # rule 1, and P1-6 of a66133c9: the prior date fills the blank or stays the nearer one
                fields.append("e")
                own = days[0] == d                    # the prior row's OWN date: the one day that the prior row's time was given for
            c["_then"] = ",".join(days[1:])
        x = _future_date(p.get("x"))
        if not c.get("next_ex_div_date") and x:
            c["next_ex_div_date"] = x
            fields.append("x")
        if fields:
            c["_carried_fields"] = ",".join(fields)
            c["_carried_asof"] = _prior_asof(p.get("asof"))
            c["_carried_source"] = str(p.get("source") or "").strip()
            c["_carried_e_seen"] = str(p.get("e_seen") or "") if (own and (prior_ok or p.get("e_ok"))) else ""      # v1.3.4; P1-5: no time from a page that is nobody's
            carried.add(s)
            n_fill += 1
    symbols_out = list(symbols)
    n_res = 0
    for s, p in prior.items():
        gone = class_key(s) in replaced       # P1-2 of 49f8b279: a spelling that is on no page does not bring back what its security's own answer replaced
        e, x = (None if gone else _future_date(p.get("e"))), _future_date(p.get("x"))
        if s in ctx_out or not (e or x):
            continue
        symbols_out.append(s)
        ctx_out[s] = {"next_earnings_date": e, "next_ex_div_date": x, "_then": _then_of(p.get("e_then"), e), **({"_unread": True} if class_key(s) in still else {}),
                      "_carried_fields": ",".join(k for k, d in (("e", e), ("x", x)) if d),
                      "_carried_asof": _prior_asof(p.get("asof")),
                      "_carried_source": str(p.get("source") or "").strip(),
                      "_carried_e_seen": str(p.get("e_seen") or "") if (prior_ok or p.get("e_ok")) else ""}      # v1.3.4; P1-5
        carried.add(s)
        n_res += 1
    # The securities whose report is still unread after this run - with a row or without one - BY EVERY SPELLING under which
    # they stood on the pages while it was: the run's record keeps them, and the fallback alone reads a report anew only when
    # every one of them is asked and turned away.
    apply_sticky.unread = sorted({x for k in still for x in held.get(k, set()) | {str(n).strip().upper() for n in spelt.get(k, [])}})
    return symbols_out, ctx_out, carried, n_fill, n_res


apply_sticky.unread = []


def parse_prior_last(values: List[List[Any]], window: int) -> Dict[str, Dict[str, Any]]:
    """v1.2.0: {SYM: {"date": iso, "surprise": float|None}} from the prior
    tab's Last Earnings Date / EPS Surprise % columns - reports still inside
    the window only (the past expires); ticker-shape guarded like
    parse_prior. A tab without the column yields {}."""
    out: Dict[str, Dict[str, Any]] = {}
    if not values:
        return out
    hdr_i, cs, cd, cp = -1, -1, -1, -1
    for i, row in enumerate(values[:5]):
        low = [str(c or "").strip().lower() for c in row]
        if "symbol" in low:
            hdr_i, cs = i, low.index("symbol")
            for j, h in enumerate(low):
                if h == "last earnings date":
                    cd = j
                elif h == "eps surprise %":
                    cp = j
            break
    if hdr_i < 0 or cs < 0 or cd < 0:
        return out
    for row in values[hdr_i + 1:]:
        sym = str(row[cs] if cs < len(row) else "").strip().upper()
        if not sym or sym == "SYMBOL" or sym in out:
            continue
        if _ticker_guard_enabled() and not _is_ticker_shaped(sym):
            continue
        d = _past_report(row[cd] if cd < len(row) else "", window)
        if d is None:
            continue
        out[sym] = {"date": d,
                    "surprise": _to_num(row[cp] if 0 <= cp < len(row) else None)}
    return out


def merge_last_report(symbols: List[str],
                      fresh: Dict[str, Dict[str, Any]],
                      prior_last: Dict[str, Dict[str, Any]],
                      window: int) -> Tuple[Dict[str, Dict[str, Any]], int, int]:
    """v1.2.0: (merged, n_fresh, n_carried). Fresh provider data wins; a
    prior report fills a symbol the fresh fetch left empty while it is still
    inside the window; a symbol outside `symbols` is never added."""
    merged: Dict[str, Dict[str, Any]] = {}
    n_fresh = n_carried = 0
    for s in symbols:
        f = (fresh or {}).get(s) or {}
        d = _past_report(f.get("last_earnings_date"), window)
        if d:
            merged[s] = {"date": d, "surprise": _to_num(f.get("eps_surprise_pct")),
                         "carried": False}
            n_fresh += 1
            continue
        p = (prior_last or {}).get(s) or {}
        d = _past_report(p.get("date"), window)
        if d:
            merged[s] = {"date": d, "surprise": _to_num(p.get("surprise")),
                         "carried": True}
            n_carried += 1
    return merged, n_fresh, n_carried


def _stale_last_report_cols(ws: Any, first_row: Optional[List[Any]] = None) -> bool:
    """v1.2.0 review fix: True when the tab still carries the last-report
    block of an earlier ON run - at least 10 columns AND H1:J1 equal to
    LAST_REPORT_HEADERS. A narrower tab -> False without any read; a failed
    header read -> WARN and False (H:J left as is). first_row (P1-3 of
    da2b4d5e): the tab's first row as the run's ONE reading of it gave it,
    A to J - then the tab is not read again."""
    cols = getattr(ws, "col_count", None)
    if not isinstance(cols, int) or cols < len(HEADERS) + len(LAST_REPORT_HEADERS):
        return False
    if first_row is not None:
        return [str(c or "").strip() for c in first_row][7:10] == LAST_REPORT_HEADERS
    try:
        got = ws.get("A1:J1")
    except Exception as e:
        _out(f"WARN: last-report header read failed ({e}) - H:J left as is")
        return False
    head = [str(c or "").strip() for c in (got[0] if got else [])][7:10]
    return head == LAST_REPORT_HEADERS


def reserved_cells(values: Any, first: int = len(HEADERS), last: int = len(HEADERS) + len(LAST_REPORT_HEADERS)) -> List[str]:
    """The cells of the prior reading that hold something in the columns after `first` up to `last` - H to J, which belong to this run
    although it fills A to G alone while the last-report lane is off (P2 of ChatGPT's review of 25541bd9): ["H3", ...]. What a person
    writes there outlives the run's own update, and the page then is not the one that the run wrote."""
    return ["%s%d" % (chr(ord("A") + c), n) for n, row in enumerate(values or [], 1) for c in range(first, min(last, len(row))) if str("" if row[c] is None else row[c]).strip()]


def last_report_cells(symbol: str, merged: Dict[str, Dict[str, Any]]) -> List[Any]:
    """v1.2.0: [Last Earnings Date, Days Since Earnings, EPS Surprise %]."""
    m = (merged or {}).get(symbol)
    if not m:
        return ["", "", ""]
    sp = m.get("surprise")
    return [m["date"], _days_since(m["date"]), "" if sp is None else round(float(sp), 1)]


def build_rows(symbols: List[str],
               ctx: Dict[str, Dict[str, Optional[str]]],
               source: str,
               carried: Optional[set] = None,
               asked: Optional[Dict[str, Dict[str, Any]]] = None,
               stamp: Optional[str] = None) -> List[List[Any]]:
    """v1.3.4: with `asked` (how each symbol's earnings request went in this
    run) every row's source ends with that; without it the rows are 1.3.3's.
    stamp: the time of this run as its notes carry it (default: now)."""
    stamp = stamp or _dt.datetime.now(_RIYADH).strftime("%Y-%m-%d %H:%M")
    carried = carried or set()
    rows: List[List[Any]] = []
    for s in symbols:
        c = ctx.get(s) or {}
        e, x = _future_date(c.get("next_earnings_date")), _future_date(c.get("next_ex_div_date"))
        row_src, row_stamp = source, stamp if (e or x) else ""
        if s in carried:
            row_stamp = _prior_asof(c.get("_carried_asof"))
            prior_source = _EARNINGS_NOTE_RE.sub("", _SYNC_FAILED_NOTE_RE.sub("", _UNKNOWN_EVENT_NOTE_RE.sub(
                "", str(c.get("_carried_source") or "")))).strip().removesuffix(" +carried")
            prior_source = prior_source or "prior source unknown"
            fields = set(str(c.get("_carried_fields") or "").split(","))
            fresh = [label for key, d, label in (("e", e, "earnings"), ("x", x, "ex-div"))
                     if d and key not in fields]
            if fresh:
                old = "/".join(label for key, label in (("e", "earnings"), ("x", "ex-div")) if key in fields)
                row_src = f"fresh {'/'.join(fresh)}: {source}; carried {old}: {prior_source} +carried"
            else:
                row_src = prior_source + " +carried"
        # Missing facts are not a neutral event result or a successful lookup.
        # This is derived row status, not provider provenance; remove the prior
        # annotation on roundtrip so newly known fields do not retain old status.
        unknown = [label for d, label in ((e, "earnings"), (x, "ex-div")) if not d]
        if unknown:
            suffix = " +carried" if row_src.endswith(" +carried") else ""
            row_src = row_src.removesuffix(suffix) if suffix else row_src
            row_src += f" [events unknown:{'/'.join(unknown)}]" + suffix
        # v1.3.3: a carried row keeps an earlier answer's source; this run's
        # failure is said beside it, never in its place.
        if s in carried and _failed_word(source):
            suffix = " +carried" if row_src.endswith(" +carried") else ""
            row_src = (row_src.removesuffix(suffix) if suffix else row_src) + f" [sync failed: {_failed_word(source)}]" + suffix
        then = _then_of(str(c.get("_then") or ""), e)
        if asked is not None or then or c.get("_unread"):      # v1.3.4: how this run's own request for the name went
            # After the review of ab5c4d2e: a run that cannot say how its requests went (asked None: the provider raised, or is
            # switched off) still writes the note of a row that has something to keep - the reports after its date, or that its
            # report was not read. Without the note the next run would not know of them. Every other row of such a run is 1.3.3's.
            kept = bool(e) and s in carried and "e" in set(str(c.get("_carried_fields") or "").split(","))
            said = None if asked is None else asked.get(s) if s in asked else {"outcome": "not listed"}      # it is not on the pages of this run
            if c.get("_unread") and str((said or {}).get("outcome") or "").strip().lower() != "malformed":
                now = str((said or {}).get("outcome") or "not said").strip().lower()
                said = dict(said or {}, outcome="malformed", why="%s (this run: %s%s)" % (UNREAD_WHY, now, (" - " + str(said["why"])) if (said or {}).get("why") else ""))
            suffix = " +carried" if row_src.endswith(" +carried") else ""
            # P1-4 of 91494745: a reading of this name's report that was no report takes the TIME from the date that is kept beside
            # it. The date stays - it blocks when it is near - and from here on it is a date without a time: no later run that gets
            # no answer (an outage) can clear the name on it again.
            unread = str((said or {}).get("outcome") or "").strip().lower() == "malformed"
            row_src = (row_src.removesuffix(suffix) if suffix else row_src) + _earnings_note(
                said, kept, stamp, str(c.get("_carried_e_seen") or "") if (kept and not unread and asked is not None) else "", then) + suffix      # (a run that cannot say how its requests went keeps no time, as its rows without a note keep none)
        rows.append([s, e or "", _days_until(e), x or "", _days_until(x),
                     row_stamp, row_src])
    return rows


# ----------------------------------------------------------------------------- #
# v1.3.0 dividend-detail lane (TFB_CAL_DIVIDENDS=on only)
# ----------------------------------------------------------------------------- #
def parse_prior_div(values: List[List[Any]], guard: bool = True) -> Dict[str, Dict[str, Any]]:
    """v1.3.0: {SYM: detail} from the prior Dividend_Events tab - rows whose
    ex-date is still in the future only (the past is never carried);
    ticker-shape guarded like parse_prior. A tab without the headers -> {}."""
    out: Dict[str, Dict[str, Any]] = {}
    if not values:
        return out
    head = [str(c or "").strip().lower() for c in values[0]]
    if "symbol" not in head or "ex-div date" not in head:
        return out
    col = {h: i for i, h in enumerate(head) if h}

    def cell(row: List[Any], name: str) -> Any:
        i = col.get(name.lower())
        return row[i] if i is not None and i < len(row) else ""
    for row in values[1:]:
        sym = str(cell(row, "Symbol") or "").strip().upper()
        if not sym or sym == "SYMBOL" or sym in out:
            continue
        if guard and _ticker_guard_enabled() and not _is_ticker_shaped(sym):
            continue
        ex = _future_date(cell(row, "Ex-Div Date"))
        if ex is None:
            continue
        text = lambda name: str(cell(row, name) or "").strip() or None  # noqa: E731
        out[sym] = {"ex_date": ex, "amount": _sheet_amount(cell(row, "Amount")),
                    "currency": (text("Currency") or "").upper() or None, "pay_date": text("Pay Date"),
                    "record_date": text("Record Date"), "period": text("Period"),
                    "asof": _prior_asof(cell(row, "Updated At (Riyadh)")),
                    "source": str(cell(row, "Source") or "").strip()}
    return out


def _div_table(values: Any) -> Tuple[int, Dict[str, int]]:
    """(the header row of the dividend tab, {a header of DIV_HEADERS: its
    column}) - THE PLAN'S OWN SELECTION (daily_plan.table_index with the three
    headers that its readers ask for): the first of the top eight rows that
    carries them, each column by its exact name, the first of a name that
    stands twice. The calendar's tab has been read so since the review of
    ac0eff29 (_prior_table); this one took the first row alone: a line above
    the header, and the plan went on blocking on a special dividend that the
    next run did not see and published away. Where the ex-date's own name is
    not on that row, the one other column that says "ex-div" and no "days" is
    read, for what is adverse. Only where the plan finds no table - it then
    reads nothing of the tab - are the names taken in any case, in the first
    of those rows that has a symbol and an ex-date. (-1, {}): none. PURE."""
    rows = list(values or [])
    try:
        h, col = _plan().table_index(rows, ("Symbol", "Days To ExDiv", "Amount"))
    except Exception:  # noqa: BLE001 - a tab that the plan's reader cannot take is read as before
        h, col = None, {}
    if h is not None:
        at = {name: col[name] for name in DIV_HEADERS if name in col}
        if "Ex-Div Date" not in at:
            low = [" ".join(str(c or "").split()).lower() for c in rows[h]]
            alike = [j for j, c in enumerate(low) if ("ex-div" in c or "ex div" in c or "exdiv" in c) and "days" not in c]
            if len(alike) == 1:
                at["Ex-Div Date"] = alike[0]
        return h, at
    for i, row in enumerate(rows[:8]):
        low = [str(c or "").strip().lower() for c in row]
        if "symbol" in low and "ex-div date" in low:
            return i, {name: low.index(name.lower()) for name in DIV_HEADERS if name.lower() in low}
    return -1, {}


def page_exdivs(values: Any) -> Tuple[Dict[str, List[str]], List[Tuple[int, str, float]]]:
    """({symbol: every day ahead that the rows of the calendar's own page have for
    its next ex-dividend}, [(the row as the sheet counts, its symbol, its
    count of days) of each row whose count stands without a date that the
    plan reads]) - the page's table and columns as the plan finds them
    (read_calendar: a date, or else the count, holds a purchase back). PURE
    but for the run's day."""
    rows, days, alone = list(values or []), {}, []
    h, cs, _ce, cx, *_rest = _prior_table(rows)
    if h < 0 or cs < 0:
        return days, alone
    plan = _plan()
    head = [str(c or "").strip() for c in rows[h]]
    cn = head.index("Days To ExDiv") if "Days To ExDiv" in head else -1
    for i, row in enumerate(rows[h + 1:], h + 2):
        sym = str(row[cs] if cs < len(row) else "").strip().upper()
        if not sym or sym == "SYMBOL":
            continue
        cell = row[cx] if 0 <= cx < len(row) else ""
        if plan.parse_date(cell) is not None:
            day = _sheet_day(cell)
            if day is not None and day not in days.setdefault(sym, []):
                days[sym].append(day)
            continue
        n = plan.num(row[cn]) if 0 <= cn < len(row) else None
        if n is not None and n >= 0:
            alone.append((i, sym, n))
    return days, alone


def counted(n: Any, days: Any, *runs: Optional[_dt.date]) -> bool:
    """Is a count of days that stands without its date the one of a day that is
    known (days), by one of the runs - this one, or the last one, which wrote
    it? "An unproven count needs an independently established matching day"
    (P1-1 of ChatGPT's review of eb40a90f, of the reports; an ex-dividend
    day is held to the same). PURE."""
    for day in days or ():
        try:
            if any(run is not None and (_dt.date.fromisoformat(str(day)) - run).days == n for run in runs):
                return True
        except ValueError:
            continue
    return False


def prior_div_rows(values: List[List[Any]]) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, str]]:
    """v1.3.6: (every row of the prior dividend tab whose ex-date is ahead, by
    security - whatever spelling the row has; {the security: the cell} of each
    row whose date is no date). A date is read as the plan reads it (_sheet_day): 11/12/2026 and
    2026-11-12 00:00:00 were blocked on by the plan and unread by the next
    run, which then published a tab without them (P1-3 of 10c21c5a). The
    detail of a row is parse_prior_div's; the other dividends that its Source
    names (also_ahead) and what was said of a day whose amount is not known
    (also_said: "said") stand beside it - whether or not the row's own day is
    still ahead (P1-1 of 577ef970: the first of two dividends had passed, and
    the second went with it). The table is where the plan finds it
    (_div_table). prior_div_rows.odd: [(the security, the cell, the row's count
    of days, its amount, its currency, its own day or None)] of each such row -
    the plan judges by the count, and a record that knows another dividend of
    the security does not hold this one - and of each row whose date, passed
    or not, stands under another name than the plan's: that day has to answer
    the count that the plan goes by."""
    out: Dict[str, List[Dict[str, Any]]] = {}
    odd: Dict[str, str] = {}
    prior_div_rows.odd = []
    h, at = _div_table(values)
    if h < 0 or "Symbol" not in at:
        return out, odd
    i_s, i_d = at["Symbol"], at.get("Ex-Div Date", -1)
    unnamed = "Ex-Div Date" not in [str(c or "").strip() for c in values[h]]      # the plan reads no date of this tab then: it judges by the counts alone
    get = lambda row, name: row[at[name]] if name in at and at[name] < len(row) else ""  # noqa: E731
    for n, row in enumerate(values[h + 1:], h + 2):
        sym = str(row[i_s] if i_s < len(row) else "").strip().upper()
        if not sym or sym == "SYMBOL":
            continue
        words = str(get(row, "Source") or "")
        read = lambda pattern: [{"ex_date": ex, "amount": _to_num(amount), "currency": money or None}  # noqa: E731
                                for hit in [pattern.search(words)] if hit for ex, amount, money in _DIV_ONE.findall(hit.group(1)) if _future_date(ex)]
        beside = [*read(_DIV_ALSO), *(dict(d, said=True) for d in read(_DIV_SAID))]
        cell = str(get(row, "Ex-Div Date") or "").strip()
        day, own, count = _sheet_day(cell), _plan().parse_date(cell), _plan().num(get(row, "Days To ExDiv"))
        amount, money = _sheet_amount(get(row, "Amount")), str(get(row, "Currency") or "").strip().upper()
        # what the plan goes by here: the date where it reads one, else the count, whatever this run can read under another name and whether or not that day
        # has passed (P1-1 of ChatGPT's review of 47d06934). A count of nought is one, as a number too
        if own is None and any(str("" if c is None else c).strip() for j, c in enumerate(row) if j != i_s) or own is not None and unnamed and count is not None and count >= 0:
            odd[class_key(sym)] = (chr(ord("A") + i_d) if i_d >= 0 else "row ") + str(n)
            prior_div_rows.odd.append((class_key(sym), odd[class_key(sym)], count, amount, money, own.isoformat() if own is not None else None))
        if day is not None:
            fixed = [day if name == "Ex-Div Date" else get(row, name) for name in DIV_HEADERS]
            one = parse_prior_div([list(DIV_HEADERS), fixed], guard=False).get(sym)
            beside = ([one] if one else []) + beside
        if beside:
            out.setdefault(class_key(sym), []).extend(beside)
    return out, odd


def merge_dividends(symbols: List[str],
                    fresh: Dict[str, Dict[str, Any]],
                    prior: Dict[str, Dict[str, Any]]
                    ) -> Tuple[Dict[str, Dict[str, Any]], int, int]:
    """v1.3.0: (merged, n_fresh, n_carried). Fresh provider data wins when it
    carries a future ex-date; a prior row fills a harvested symbol the fresh
    fetch left empty while its ex-date is still in the future; a symbol
    outside `symbols` is never added."""
    merged: Dict[str, Dict[str, Any]] = {}
    n_fresh = n_carried = 0
    for s in symbols:
        f = (fresh or {}).get(s) or {}
        ex = _future_date(f.get("ex_date"))
        if ex:
            merged[s] = dict(f, ex_date=ex, carried=False)
            n_fresh += 1
            continue
        p = (prior or {}).get(s) or {}
        ex = _future_date(p.get("ex_date"))
        if ex:
            merged[s] = dict(p, ex_date=ex, carried=True)
            n_carried += 1
    return merged, n_fresh, n_carried


_DIV_ALSO = re.compile(r"\s*\| also ahead: (.*)$")
_DIV_SAID = re.compile(r"\s*\| also said: ([^|]*?)(?=\s*\||$)")
_DIV_ONE = re.compile(r"(\d{4}-\d\d-\d\d) (\?|[0-9.]+)(?: ([A-Z]{3}))?")


def also_ahead(days: List[Dict[str, Any]]) -> str:
    """v1.3.6: the dividends of a name beside the one that its row shows, as the
    row's Source says them - " | also ahead: 2026-11-12 8.13 USD; 2026-12-14 ?".
    A person sees them there, and a run whose record was never written has not
    taken them with it: prior_div_rows() reads them back. PURE."""
    one = lambda d: "%s %s" % (d["ex_date"], "?" if d.get("amount") is None else " ".join(x for x in ("%.6f" % float(d["amount"]), str(d.get("currency") or "")) if x))  # noqa: E731
    return " | also ahead: " + "; ".join(one(d) for d in days) if days else ""


def also_said(days: List[Dict[str, Any]]) -> str:
    """v1.3.6: what whole answers have said of the days whose amount is not
    known now (known_dividends: "held"), beside them in the row's Source -
    " | also said: 2026-11-12 11.000000 CAD; 2026-11-12 8.130000 USD". The
    record holds it too; a run that was cut off before its record has left it
    here. PURE."""
    said = [(d["ex_date"], a, c) for d in days for a, c in sorted({*map(tuple, d.get("held") or []), *map(tuple, d.get("least") or [])})]
    return " | also said: " + "; ".join(" ".join(x for x in (day, "%.6f" % a, c) if x) for day, a, c in said) if said else ""


def build_div_rows(symbols: List[str], merged: Dict[str, Dict[str, Any]],
                   source: str) -> List[List[Any]]:
    """v1.3.0: one Dividend_Events row per symbol with a known dividend, in
    harvest order. Amount is a number (or '' when unknown). v1.3.6: "also" of
    a dividend: the others of its name (also_ahead)."""
    stamp = _dt.datetime.now(_RIYADH).strftime("%Y-%m-%d %H:%M")
    rows: List[List[Any]] = []
    for s in symbols:
        m = merged.get(s)
        if not m:
            continue
        amount = m.get("amount")
        amount = "" if amount is None else round(float(amount), 6)
        if m.get("carried"):
            prior_source = _DIV_SAID.sub("", _DIV_ALSO.sub("", str(m.get("source") or ""))).strip().removesuffix(" +carried")
            row_src = (prior_source or "prior source unknown") + " +carried"
            row_stamp = _prior_asof(m.get("asof"))
        else:
            row_src, row_stamp = source, stamp
        rows.append([s, m["ex_date"], _days_until(m["ex_date"]), amount,
                     m.get("currency") or "", m.get("pay_date") or "",
                     m.get("record_date") or "", m.get("period") or "",
                     row_stamp, row_src + also_said([m, *(m.get("also") or [])]) + also_ahead(m.get("also") or [])])
    return rows


def dividend_lane(book: Any, symbols: List[str], write: bool) -> int:
    """v1.3.0: fetch, merge and (write mode) publish the dividend-detail tab
    in one atomic A1:J update. Returns 0 (published, dry run or left as is)
    or 2/3 (prior unreadable / publication unconfirmed). Never raises.
    v1.3.6: dividend_read() and dividend_publish(), one after the other."""
    code, lane = dividend_read(book, symbols)
    return code if lane is None else dividend_publish(book, lane, write)


def dividend_read(book: Any, symbols: List[str], know: Any = None) -> Tuple[int, Optional[Tuple[Any, int, List[List[Any]]]]]:
    """v1.3.6: the first half of the lane - (0, (the tab, its extent, the rows
    to write)), or (0 or 2, None) when it is left as it is or its prior rows
    could not be read. know: a run that already knows its names' dividends
    from its own request hands in what makes them of the prior tab's rows -
    know(rows by security, {security: the cell whose date is no date}) ->
    {SYMBOL: every dividend ahead}, or None to refuse; without it they are asked for here, as
    before. Writes nothing."""
    tab = _dividends_sheet()
    width = len(DIV_HEADERS)
    try:
        from core.providers.calendar_provider import (  # noqa: PLC0415
            fetch_next_exdiv_detail_sync, is_enabled, __version__ as pv)
    except Exception as e:
        _out(f"dividends: provider unavailable ({e}) - {tab} left as is")
        return 0, None
    if not is_enabled():
        _out(f"dividends: provider disabled - {tab} left as is")
        return 0, None
    prior: Dict[str, Dict[str, Any]] = {}
    prior_extent = 0
    ws = None
    try:
        ws = book.worksheet(tab)
        rows_alloc = getattr(ws, "row_count", None)
        cols_alloc = getattr(ws, "col_count", None)
        if isinstance(rows_alloc, int) and rows_alloc > _MAX_CALENDAR_BODY_ROWS + 1:
            _out(f"dividends: ERROR prior {tab} exceeds the bounded table - preserving tab")
            return 2, None
        read_rows = rows_alloc if isinstance(rows_alloc, int) and rows_alloc > 0 \
            else _MAX_CALENDAR_BODY_ROWS + 2
        read_cols = min(width, cols_alloc) if isinstance(cols_alloc, int) and cols_alloc > 0 else width
        prior_values = ws.get(f"A1:{chr(ord('A') + read_cols - 1)}{read_rows}")
        prior_extent = max(min(read_rows, _MAX_CALENDAR_BODY_ROWS + 1), len(prior_values))
        prior = parse_prior_div(prior_values)
    except Exception as e:
        if type(e).__name__ != "WorksheetNotFound":
            _out(f"dividends: ERROR prior {tab} unreadable ({e}) - preserving tab")
            return 2, None
        ws, prior_values = None, []
    source = f"eodhd /div via calendar_provider v{pv}"
    if know is not None:
        known = know(*prior_div_rows(prior_values))
        if known is None:
            return 2, None
        # the tab has one row a name, as its readers take it: the first dividend that has a detail, and the others in its Source. Every one is in
        # the run's record. A name that no page lists today keeps its row while a dividend of it is ahead
        first = {s: next((d for d in days if not d.get("bare")), None) for s, days in known.items()}
        rows = build_div_rows([*symbols, *(s for s in known if s not in symbols)], {s: dict(d, also=[x for x in known[s] if x is not d]) for s, d in first.items() if d}, source)
        more = sum(1 for days in known.values() if len(days) > 1)
        _out(f"dividends: with={len(rows)} carried={sum(1 for d in first.values() if d and d.get('carried'))}"
             f"{f' | {more} name(s) with more than one ahead (in the record)' if more else ''} -> {tab}")
        return 0, (ws, prior_extent, rows)
    try:
        fresh = fetch_next_exdiv_detail_sync(symbols) or {}
    except Exception as e:
        _out(f"dividends: WARN fetch failed ({e}) - prior rows only")
        fresh = {}
    merged, n_fresh, n_carried = merge_dividends(symbols, fresh, prior)
    rows = build_div_rows(symbols, merged, source)
    _out(f"dividends: with={len(rows)} fresh={n_fresh} carried={n_carried} -> {tab}")
    return 0, (ws, prior_extent, rows)


def dividend_publish(book: Any, lane: Tuple[Any, int, List[List[Any]]], write: bool) -> int:
    """v1.3.6: the second half of the lane - the rows of dividend_read() in one
    atomic A1:J update (or printed, without write). 0, or 3 when the
    publication is not confirmed. Never raises."""
    ws, prior_extent, rows = lane
    tab = _dividends_sheet()
    width = len(DIV_HEADERS)
    last_col = chr(ord("A") + width - 1)
    if not write:
        for r in rows[:15]:
            _out("  div " + " | ".join(str(c) for c in r))
        return 0
    try:
        extent = max(1000, len(rows) + 1, prior_extent)
        if ws is None:
            ws = book.add_worksheet(title=tab, rows=extent, cols=width)
        else:
            rows_alloc = getattr(ws, "row_count", None)
            cols_alloc = getattr(ws, "col_count", None)
            if isinstance(rows_alloc, int) and rows_alloc < extent:
                ws.resize(rows=extent)
            if isinstance(cols_alloc, int) and cols_alloc < width:
                ws.resize(cols=width)
        values = [list(DIV_HEADERS)] + rows + [
            [""] * width for _ in range(extent - len(rows) - 1)]
        ws.update(values=values, range_name=f"A1:{last_col}{extent}",
                  value_input_option="RAW")
        try:
            ws.freeze(rows=1)
        except Exception:
            pass
        _out(f"dividends: wrote {len(rows)} rows -> {tab}")
        return 0
    except Exception as e:
        _out(f"dividends: ERROR publication unconfirmed: {e}; read back before retrying")
        return 3


# ----------------------------------------------------------------------------- #
# Main
# ----------------------------------------------------------------------------- #
class _PublicLogFilter(logging.Filter):
    """v1.3.2: the calendar provider's warnings, as this public job prints them.
    The 404-split line's rejected-code list becomes a count; a "symbols=" query
    value inside an error text is masked. Never drops a record."""

    _REJECTED = re.compile(r"(EODHD rejected \d+ code\(s\)): [^;]*")
    _QUERY = re.compile(r"(symbols=)[^&\s'\"]+")

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = record.getMessage()
            new = self._REJECTED.sub(r"\1 (codes not printed: public log)", msg)
            new = self._QUERY.sub(r"\1<not printed>", new)
            if new != msg:
                record.msg, record.args = new, ()
        except Exception:  # noqa: BLE001 - a log filter must never fail the job
            pass
        return True


def _quiet_public_log() -> None:
    """v1.3.2: this job's log is public. yfinance names the symbol in its own
    error lines, so its logger is set to CRITICAL here (this process only),
    and the calendar provider's logger gets _PublicLogFilter once."""
    logging.getLogger("yfinance").setLevel(logging.CRITICAL)
    provider_log = logging.getLogger("core.providers.calendar_provider")
    if not any(isinstance(f, _PublicLogFilter) for f in provider_log.filters):
        provider_log.addFilter(_PublicLogFilter())


def main(argv: Optional[List[str]] = None) -> int:
    """P1-4 of ChatGPT's review of 49f8b279: ONE Riyadh day for the whole run -
    the day on which it begins. Every count of the run (what is ahead, the
    days to a report, the day handed to the provider) starts from it, however
    long the run takes and whatever the clock says when it writes."""
    global _RUN_DAY
    _RUN_DAY = _today_riyadh()
    try:
        return _run(argv)
    finally:
        _RUN_DAY = None


def _run(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Write the Calendar_Events tab.")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--write", action="store_true", help="write the tab (CI mode)")
    g.add_argument("--dry-run", action="store_true", help="print table only")
    g.add_argument("--selftest", action="store_true",
                   help="offline logic harness (no network)")
    args = ap.parse_args(argv)
    if getattr(args, "selftest", False):
        return _selftest()
    write = bool(args.write) and not args.dry_run

    pages = [p.strip() for p in _env(
        "TFB_CALENDAR_PAGES", "Top_10_Investments,My_Portfolio").split(",") if p.strip()]
    tab = _env("TFB_CALENDAR_SHEET", "Calendar_Events")

    try:
        book = _open_book()
    except Exception as e:
        _out(f"ERROR: cannot open workbook: {e}")
        return 2

    symbols: List[str] = []
    page_counts: List[Tuple[str, int]] = []     # v1.3.4: what each page gave, for the run's record
    for p in pages:
        try:
            vals = _read_page(book, p)
        except Exception as e:
            # v1.3.4: a calendar of the other pages alone would read as whole
            _out(f"ERROR: cannot read page {p} ({type(e).__name__}) — nothing fetched, the tab is left "
                 "as the last whole run wrote it")
            return 2
        wrong = page_fault(vals, p)             # v1.3.4 (P1-6): read, and no table in it; P1-4 of a66133c9: the plan's page whole, as the plan reads it
        for attempt in range(2, _PAGE_TRIES + 1):   # a page that is being written while it is read is whole a moment later: read again before the run stops
            if not wrong:
                break
            _out(f"page {p} is not whole ({wrong}) - try {attempt} of {_PAGE_TRIES}")
            time.sleep(_PAGE_WAIT_S)
            try:
                vals = _read_page(book, p)
            except Exception as e:  # noqa: BLE001 - a read that now fails leaves the page as it was found: not whole
                _out(f"page {p}: read failed ({type(e).__name__})")
                break
            wrong = page_fault(vals, p)
        if wrong:
            _out(f"ERROR: page {p} is not whole ({wrong}) — nothing fetched, the tab is left "
                 "as the last whole run wrote it")
            return 2
        got = harvest_symbols(vals)
        if p == PLAN_PAGE:                      # every qualified name is asked about, whichever table harvest_symbols() took its column from
            got += [q for q in qualified_symbols(vals) if q not in got]
        page_counts.append((p, len(got)))
        _dropped = list(getattr(harvest_symbols, "last_dropped", []) or [])
        _out(f"page {p}: {len(got)} symbols"
             + (f" | junk_dropped={len(_dropped)}"
                f" ({', '.join(_dropped[:6])}{'…' if len(_dropped) > 6 else ''})"
                if _dropped else ""))
        symbols += [s for s in got if s not in symbols]
    if not symbols:
        _out("ERROR: no symbols harvested — nothing to do")
        return 2
    _out(f"decision symbols total: {len(symbols)}")

    source = f"eodhd calendar via calendar_provider"
    # v1.3.4: how each symbol's earnings request went. None = this run cannot say per symbol (the provider is off, its
    # call raised, or it is one that does not report): the rows are then 1.3.3's, and a reader holds a row without the
    # note to be unanswered.
    run_name = ""
    if write and _env("TFB_PLAN_PUBLICATION", "off").strip().lower() == "on":      # v1.3.7: before the first request
        run_name = mark_attempt(book)
        if not run_name:
            _out("ERROR: this run could not leave its mark: nothing is asked and the tab is preserved")
            return 2
    asked: Optional[Dict[str, Dict[str, Any]]] = None
    div_said: Optional[Dict[str, Dict[str, Any]]] = None      # v1.3.6: the same of each name's dividend request; None: not said
    paid: Dict[str, Dict[str, Any]] = {}                      # ... and the dividends that they named
    others: Dict[str, List[str]] = {}                         # ... and the ex-dates that only the fallback names
    try:
        from core.providers.calendar_provider import (  # noqa: PLC0415
            fetch_event_context_sync, is_enabled, __version__ as pv)
        _cp = sys.modules.get("core.providers.calendar_provider")
        if not is_enabled():
            _out("provider disabled (TFB_CALENDAR_ENABLED!=1 or key missing) "
                 "— writing blank dates")
            ctx, source = {}, "provider disabled — blank dates"
        else:
            report = getattr(_cp, "fetch_event_context_report_sync", None)
            if callable(report):
                # ONE CLOCK: the provider counts from the day that this run counts from (Riyadh), not from its own (UTC) - see
                # calendar_provider.fetch_event_context_report. A report function that takes no day is asked as before.
                try:
                    takes_day = "today" in inspect.signature(report).parameters
                except (TypeError, ValueError):
                    takes_day = False
                ctx, said = report(symbols, today=_run_day()) if takes_day else report(symbols)
                asked = {s: dict((said.get("earnings") or {}).get(s) or {"outcome": "not said"}) for s in symbols}
                if isinstance(said.get("dividends"), dict):      # v1.3.6: a provider that says how its dividend requests went, and what they named
                    div_said, paid = {s: dict(said["dividends"].get(s) or {"outcome": "not said"}) for s in symbols}, dict(said.get("paid") or {})
                    others = dict(said.get("others") or {})
                for what, words in (("earnings", asked), ("dividend", div_said)):
                    went: Dict[str, int] = {}
                    for a in (words or {}).values():
                        went[str(a.get("outcome"))] = went.get(str(a.get("outcome")), 0) + 1
                    if words is not None:
                        _out(f"{what} requests: " + ", ".join(f"{n} {w}" for w, n in sorted(went.items())))
            else:
                ctx = fetch_event_context_sync(symbols)
            source = f"eodhd via calendar_provider v{pv}"
    except Exception as e:
        _out(f"WARN: provider failed ({e}) — writing blank dates")
        ctx, source, asked, div_said, paid, others = {}, f"provider error — blank dates", None, None, {}, {}

    # v1.2.0: the last-report lane (DEFAULT OFF = v1.1.4 byte for byte).
    lr_on = _last_report_enabled()
    lr_window = _last_report_window()
    prior_last: Dict[str, Dict[str, Any]] = {}

    # Read one sentinel row beyond the supported full table. Never replace a
    # truncated prior table: that would erase unseen future sticky events.
    prior: Dict[str, Dict[str, str]] = {}
    prior_extent = 0
    prior_sheet = None
    prior_values: List[List[Any]] = []         # the ONE reading of the tab that this run carries from - and the one that is held to the record (P1-3 of da2b4d5e)
    wide_reading = False                       # was that reading of the columns A to J?
    # P1-5 of a66133c9: only a run under the record of the cut (TFB_PLAN_PUBLICATION, on in the workflow) leaves the record that says
    # whose page the tab is; without it no run answers for the page, and nothing of that is read or said.
    evidence_on = _env("TFB_PLAN_PUBLICATION", "off").strip().lower() == "on"
    try:
        prior_sheet = book.worksheet(tab)
        allocated_rows = getattr(prior_sheet, "row_count", None)
        if isinstance(allocated_rows, int) and allocated_rows > _MAX_CALENDAR_BODY_ROWS + 1:
            _out("ERROR: prior calendar grid exceeds bounded full-table capacity — preserving tab")
            return 2
        read_rows = allocated_rows if isinstance(allocated_rows, int) and allocated_rows > 0 \
            else _MAX_CALENDAR_BODY_ROWS + 2
        # v1.2.0: widen the read only when the tab already holds the
        # last-report columns (a read beyond the grid would fail).
        prior_cols = getattr(prior_sheet, "col_count", None)
        # (under the record of the cut the reading is the whole page as its record's digest takes it, A to J, whenever the grid has
        # those columns: the reading that is carried from is the reading that is authenticated)
        # P1-1 of ChatGPT's review of 61ac5169: "The prior read chooses G or J. It never chooses H or I." On a tab of eight or
        # nine columns a column that a person had moved to H or I - the earnings date, or the count - was not read at all: the
        # nearer day in it was lost, or its count stood unseen, and the run published. "In evidence mode, read through the
        # actual allocated width up to J. Do this before resizing or writing."
        wide_cols = len(HEADERS) + len(LAST_REPORT_HEADERS)
        if evidence_on and isinstance(prior_cols, int):
            last_col = min(max(prior_cols, len(HEADERS)), wide_cols)      # the tab's own width: G, H, I or J
        else:
            last_col = wide_cols if (lr_on and isinstance(prior_cols, int) and prior_cols >= wide_cols) else len(HEADERS)
        read_last = chr(ord("A") + last_col - 1)
        prior_values = prior_sheet.get(f"A1:{read_last}{read_rows}")
        wide_reading = read_last == "J"
        if len(prior_values) > _MAX_CALENDAR_BODY_ROWS + 1:
            _out("ERROR: prior calendar exceeds bounded full-table capacity — preserving tab")
            return 2
        prior_extent = max(min(read_rows, _MAX_CALENDAR_BODY_ROWS + 1), len(prior_values))
        prior = parse_prior(prior_values, symbols)      # (a row of a name that this run asks about is no junk, whatever its shape)
        if lr_on:
            prior_last = parse_prior_last(prior_values, lr_window)
    except Exception as e:
        _out(f"WARN: prior-tab read failed ({e}) — no carry this run")
        if write and type(e).__name__ != "WorksheetNotFound":
            _out("ERROR: cannot establish prior event provenance — preserving tab")
            return 2
    harvested = list(symbols)   # v1.3.0 review fix: the dividend lane's universe
    # P1-5 of a66133c9, P1-3 and P1-4 of da2b4d5e: is the tab the page that its last run wrote? The reading above - the very one
    # that parse_prior() took its dates from - is held to the digest in that run's record; the tab is not read a second time. When it
    # is not that page, what the run knew comes from the copy in its record (restore_prior): a date that was changed or erased on
    # the tab is not lost, and an answer of this run that names no report does not stand in its place. A record that is torn, cannot
    # be read, or keeps no copy leaves nothing to restore from: the tab is preserved as it is and nothing is published, so that the
    # plan goes on seeing a calendar that is not its run's own - and decides nothing on it - until a person has looked.
    not_its_own = "no run answers for it" if prior and not evidence_on else ""
    held_unread: Optional[List[str]] = None   # P1-2 of 49f8b279: the securities whose report was not read, as the last run's record names them (None: no whole record names any)
    if evidence_on:
        from scripts import plan_publication as _pub  # noqa: PLC0415
        state, last_run = prior_record(book)
        lost = ""
        if state == "whole":
            # P1-4 of ChatGPT's review of d8e850a2: "an authenticated producer page must preserve its known reports independently
            # of whether its optional recovery copy fits." A tab that IS the page which its last run's record speaks of - the
            # reading above, held to that record's digest - holds no junk: every row of it is that run's own word, whatever
            # the shape of its name and whether a page still names it. (The names were taken from the record's copy of the
            # dates; with 881 dated rows that copy did not fit, the guard discarded QQA, and QQA.US was bought on the
            # fallback's later date.)
            # On a tab that is NOT that page - a date was changed or erased on it - a name whose days the record's own copy
            # holds is no junk either (as before): its row is read like the others, and what the tab alone shows of it is
            # carried without its time.
            had = (last_run.get("harvest") or {}).get("dates") if isinstance(last_run.get("harvest"), dict) else None
            more = [str(x).strip().upper() for x in had if isinstance(x, str)] if isinstance(had, dict) else []
            # (P1-5 of d816c215: "the prior authenticated record already identifies the security. Include its security keys when
            # deciding whether purged rows of a changed tab must be reconsidered, even when the security is absent from the
            # current harvest." The securities that the record names - by a date, or as unread - are kept by any spelling.)
            unread_ = (last_run.get("harvest") or {}).get("unread") if isinstance(last_run.get("harvest"), dict) else None
            more += [str(x).strip().upper() for x in unread_ if isinstance(x, str) and x.strip()] if isinstance(unread_, list) else []
            # (P1-4 of 6c6d7cee: ... and the names that the record's own count and digest of its harvest establish on the
            # tab's symbol column - a name without a venue that the last run harvested, read with no report, and that a
            # person has dated since, is that run's own name and no junk, on a day when no page lists it too.)
            if getattr(parse_prior, "junk_purged", 0) and last_run.get("page_sha256") == _pub.page_sha(prior_values, "calendar_sync"):
                prior = parse_prior(prior_values, True)
            elif getattr(parse_prior, "junk_purged", 0):
                bare_ = (last_run.get("harvest") or {}).get("bare") if isinstance(last_run.get("harvest"), dict) else None
                more += [str(x).strip().upper() for x in bare_ if isinstance(x, str) and x.strip()] if isinstance(bare_, list) else []
                more += harvest_names(prior_values, last_run)      # (a record of an earlier version names none: its count and digest may)
                if more:
                    prior = parse_prior(prior_values, list(symbols) + more)
            # That a report was not read is the SECURITY's, and is kept in the run's record whether a row survives or not: a
            # name that left the pages, or came back under the other spelling of its class, is still unread.
            names = (last_run.get("harvest") or {}).get("unread", []) if isinstance(last_run.get("harvest"), dict) else []
            if isinstance(names, list) and all(isinstance(x, str) and x.strip() for x in names):
                held_unread = list(names)
            else:
                lost = "the record of its last run does not say whole which reports were not read"
        if lost:
            pass
        elif state == "none":
            not_its_own = "its last run left no record" if prior else ""
        elif state != "whole":
            not_its_own = lost = "the record of its last run %s" % ("is not whole" if state == "torn" else "could not be read")
        elif last_run.get("page_sha256") != _pub.page_sha(prior_values, "calendar_sync"):
            not_its_own = "it is not the page that its last run's record speaks of"
            back = restore_prior(prior, last_run)
            if back is None:
                lost = "it is not the page that its last run's record speaks of, and that record keeps no copy of its dates"
            else:
                prior = back[0]
                _out(f"prior calendar: {not_its_own} - {back[1]} earnings date(s) are restored from that record's own copy, with the time each was seen")
        if lost:
            _out(f"ERROR: the prior calendar cannot be held to its last run ({lost}): what that run knew of a report cannot be restored. "
                 f"Nothing is published and the tab is preserved; restore the tab, or remove both {tab} and its run's record to begin the calendar anew")
            if write:
                return 2
        elif not_its_own:
            _out(f"prior calendar: {not_its_own} - the dates that only the tab holds are carried without their time (they block when near and clear nothing)")
    alone = count_alone(prior_values, prior, last_run if (evidence_on and state == "whole") else None)
    if alone:      # P1-1 of a23f06d2: "must preserve the adverse evidence or refuse publication ... exit 2 with no writes"
        _out(f"ERROR: {len(alone)} row(s) of {tab} count the days to a report and give no date that answers the count ({', '.join(alone[:5])}"
             f"{', ...' if len(alone) > 5 else ''}): the plan blocks on such a count, and this run cannot say which day it stands for. "
             f"Nothing is published and the tab is preserved; restore the header 'Next Earnings Date' and the dates under it, or clear those counts")
        return 2
    symbols, ctx, carried, n_fill, n_res = apply_sticky(symbols, ctx, prior, asked, not not_its_own, held_unread)
    still_unread = list(apply_sticky.unread)
    if still_unread:
        # Ruling 3 on 28a1adda: the list has no expiry - its size in the run's record is said on every run, and loudly once it
        # takes a real part of the record's one cell. Where the record is short of room the copy of the dates is what goes
        # (plan_publication.producer_record): the names of the unread securities stay.
        size = len(json.dumps(still_unread, ensure_ascii=False, separators=(",", ":")))
        _out(f"reports that were not read: {len({class_key(x) for x in still_unread})} security(ies) stay unread until their report is read anew "
             f"({size} characters of the run's record)")
        if size > UNREAD_WARN:
            _out(f"WARN: the list of unread securities takes {size} characters of the run's record (the cell holds 50,000): "
                 f"look at why their reports are not read anew")
    n_class = reconcile_classes(symbols, ctx, carried)      # P1-7 of a66133c9: the spellings of one share class have one next report
    if n_class:
        _out(f"share classes: {n_class} row(s) took the earlier report of another spelling of their class")
    if len(symbols) > _MAX_CALENDAR_BODY_ROWS:
        _out("ERROR: merged calendar exceeds bounded full-table capacity — preserving tab")
        return 2
    lane: Optional[Tuple[Any, int, List[List[Any]]]] = None
    dividends: Dict[str, Any] = {}
    if evidence_on and write:
        # v1.3.6: what the dividend tab will say is part of the run's record. It is made before anything is published, from the
        # one request of each name - and where the tab's prior rows cannot be read nothing is published: a special dividend that
        # only they hold is not left out in silence, and the last run's pages and record stay together.
        # The dividends of the last run's record are held to the tab by security: what it held is restored where a cell was changed.
        took = last_run.get("harvest") if state == "whole" else None
        last_div = took["dividends"] or {} if isinstance(took, dict) and "dividends" in took else None      # None: that run was one that kept none
        if last_div is not None and not (isinstance(last_div, dict) and isinstance(last_div.get("known"), dict) and all(isinstance(last_div.get(x, {}), dict) for x in ("held", "least"))):
            _out("ERROR: the record of the calendar's last run does not say whole which dividends it knew: nothing is published and both tabs are preserved")
            return 2
        known: Dict[str, List[Dict[str, Any]]] = {}
        held_div: Dict[str, Dict[str, set]] = {}                 # {security: {a day of the last run's record: every (amount, currency) that it has of it}}
        for word in ("known", "held", "least"):
            for s, days in ((last_div or {}).get(word) or {}).items():
                for d in days if isinstance(days, (list, tuple)) else ():
                    if isinstance(d, (list, tuple)) and len(d) == 3:
                        held_div.setdefault(class_key(s), {}).setdefault(str(d[0]), set()).add((_to_num(d[1]), str(d[2] or "").upper()))
        made_at = _pub.when_utc(last_run.get("at")) if state == "whole" else None
        runs = (_run_day(), made_at.astimezone(_RIYADH).date() if made_at is not None else None)      # a count is of the run that wrote it, or of today
        page_days, page_alone = page_exdivs(prior_values)

        def know(tab_rows: Dict[str, List[Dict[str, Any]]], odd: Dict[str, str]) -> Optional[Dict[str, List[Dict[str, Any]]]]:
            # a row whose date the plan does not read is known only by a day that answers its count: the row's own, where only this run can read it, or a
            # dividend of the last run's record that answers its amount too
            there = lambda key, n, amount, money, own: counted(n, [own], *runs) or any((n is None or n < 0 or counted(n, [day], *runs)) and (amount is None or any(a is not None and abs(a - amount) <= 1e-6 and (not money or c == money) for a, c in of))  # noqa: E731
                                                      for day, of in (held_div.get(key) or {}).items())
            lost_ = sorted({cell for key, cell, *says in (prior_div_rows.odd if odd else ()) if not there(key, *says)})
            if lost_:
                _out(f"ERROR: {len(lost_)} cell(s) of {_dividends_sheet()} hold an ex-date that is no date ({', '.join(lost_[:5])}{', ...' if len(lost_) > 5 else ''}), or that does not answer the count of days beside it, and "
                     "the last run's record does not hold what stood there")
                return None
            known.update(known_dividends(harvested, paid, others, {s: (c or {}).get("next_ex_div_date") for s, c in ctx.items()}, tab_rows, last_div, div_said, page_days))
            return known
        if _dividends_enabled():
            code, lane = dividend_read(book, harvested, know)
            if code:
                _out(f"ERROR: the prior {_dividends_sheet()} could not be read: nothing is published and both tabs are preserved")
                return code
        if lane is None:
            know({}, {})
        days_of: Dict[str, set] = {key: set(days) for key, days in held_div.items()}
        for s, all_ in known.items():
            days_of.setdefault(class_key(s), set()).update(str(d["ex_date"]) for d in all_)
        lone = [f"row {i}: {s}" for i, s, n in page_alone if not counted(n, days_of.get(class_key(s)), *runs)]
        if lone:
            _out(f"ERROR: {len(lone)} row(s) of {tab} count the days to an ex-dividend date and give no date that answers the count ({', '.join(lone[:5])}{', ...' if len(lone) > 5 else ''}): "
                 "the plan holds a purchase back by such a count, and this run cannot say which day it stands for. Nothing is published and both tabs are preserved; "
                 "restore the header 'Next Ex-Div Date' and the dates under it, or clear those counts")
            return 2
        dividends = dividend_record(harvested, known, div_said, lane is not None)
        if dividends["dividends"] is None:
            _out(f"ERROR: the run's record cannot hold the dividends that are known of {len(known)} name(s) (more than {_DIV_RECORD_MAX} characters): nothing is "
                 "published, and the last run's pages and record stay together")
            return 2
        soonest = {class_key(s): days[0]["ex_date"] for s, days in known.items()}      # the page shows the first of them, whoever named it
        for s in symbols:
            if class_key(s) in soonest:
                ctx[s] = dict(ctx.get(s) or {}, next_ex_div_date=soonest[class_key(s)])
    run_stamp = _dt.datetime.now(_RIYADH).strftime("%Y-%m-%d %H:%M")      # v1.3.4: one time for the notes and the run's record
    rows = build_rows(symbols, ctx, source, carried, asked, run_stamp)
    filled = sum(1 for r in rows if r[1] or r[3])
    _out(f"rows: {len(rows)} | with at least one date: {filled} | "
         f"carried={n_fill} resurrected={n_res} | "
         f"prior_junk_purged={getattr(parse_prior, 'junk_purged', 0)}")
    headers = list(HEADERS)
    if lr_on:
        fresh_last: Dict[str, Dict[str, Any]] = {}
        try:
            from core.providers.calendar_provider import (  # noqa: PLC0415
                fetch_last_earnings_sync, is_enabled as _lr_enabled)
            if _lr_enabled():
                fresh_last = fetch_last_earnings_sync(symbols, lr_window) or {}
        except Exception as e:
            _out(f"WARN: last-report fetch failed ({e}) - prior reports only")
        merged_last, n_lf, n_lc = merge_last_report(symbols, fresh_last, prior_last, lr_window)
        rows = [r + last_report_cells(r[0], merged_last) for r in rows]
        headers += LAST_REPORT_HEADERS
        _out(f"last_report: with={len(merged_last)} fresh={n_lf} carried={n_lc} "
             f"window={lr_window}d")
    last_col = "J" if lr_on else "G"

    if not write:
        for r in rows[:15]:
            _out("  " + " | ".join(str(c) for c in r))
        if _dividends_enabled():   # v1.3.0 (default off)
            dividend_lane(book, harvested, write=False)
        _out("dry-run — nothing written (pass --write to publish)")
        return 0

    # v1.2.0 review fix: lane off on a tab an earlier ON run widened -> blank
    # H:J (header included) in the same atomic update, so the old reports can
    # never be carried onto rows that moved under them.
    if not lr_on and prior_sheet is not None and _stale_last_report_cols(
            prior_sheet, (prior_values[0] if prior_values else []) if (evidence_on and wide_reading) else None):
        headers += [""] * len(LAST_REPORT_HEADERS)
        rows = [r + [""] * len(LAST_REPORT_HEADERS) for r in rows]
        last_col = "J"
        _out("last_report: off - clearing H:J left by an earlier ON run")
    elif not lr_on and evidence_on:
        theirs = reserved_cells(prior_values)
        if theirs:
            _out(f"WARN: {len(theirs)} cell(s) of {tab} in the columns H to J hold text that this run did not write and does not erase "
                 f"({', '.join(theirs[:5])}{', ...' if len(theirs) > 5 else ''}). Columns A to J belong to this run: while they stand its page cannot be "
                 f"proven, NO record of this run is left, and the daily plan does not count this calendar as whole. Clear those cells by hand and run it again")

    if evidence_on:
        def record_of() -> Dict[str, Any]:
            left_ = harvest_record(page_counts, harvested, run_stamp, asked is not None, rows, still_unread)
            left_["harvest"].update(dividends)
            return dict(left_, attempt=run_name)                 # v1.3.7: the name that its mark carries
        # Ruling 3 on 28a1adda: a run whose record cannot hold the securities that it holds unread publishes nothing. The tab and
        # the record of the last run stay a pair, and that record still names its unread securities.
        # P2 of a23f06d2: "Run record_room() whenever publication evidence is enabled" - the names that are no ticker by their
        # shape have the record's room since a23f06d2, so a record can be too long with no unread security at all (4,800 such
        # names: the tab was written, and its record then could not be).
        full = record_room(headers, rows, record_of())
        if full:
            _out(f"ERROR: the run's record cannot hold the {len({class_key(x) for x in still_unread})} security(ies) whose report was not read "
                 f"and the page's names that are no ticker by their shape ({full}). "
                 f"Nothing is published and the tab is preserved: the record of the last run keeps its own lists")
            return 2

    try:
        extent = max(1000, len(rows) + 1, prior_extent)
        ws = prior_sheet
        if ws is None:
            ws = book.add_worksheet(title=tab, rows=extent, cols=len(headers))
        else:
            allocated_rows = getattr(ws, "row_count", None)
            if isinstance(allocated_rows, int) and allocated_rows < extent:
                # Growing the grid preserves all existing cells. A cancelled
                # or rejected publication after resize still has its old facts.
                ws.resize(rows=extent)
            # v1.2.0: the last-report columns need a 10-column grid.
            allocated_cols = getattr(ws, "col_count", None)
            if lr_on and isinstance(allocated_cols, int) and allocated_cols < len(headers):
                ws.resize(cols=len(headers))
        values = [list(headers)] + rows + [
            [""] * len(headers) for _ in range(extent - len(rows) - 1)]
        # Sheets applies one Values.update atomically. Include explicit blanks
        # through the entire old extent: null/omitted cells would retain stale
        # values. Do not clear separately or retry after an ambiguous response;
        # acknowledgement loss may mean the complete replacement already won.
        ws.update(values=values, range_name=f"A1:{last_col}{extent}",
                  value_input_option="RAW")
        try:
            ws.freeze(rows=1)
        except Exception:
            pass
        _out(f"wrote {len(rows)} rows -> {tab}")
        try:                                   # v1.3.4: what this run wrote, for its producer record; never fails the run
            from scripts import plan_publication  # noqa: PLC0415
            left = record_of() if evidence_on else harvest_record(page_counts, harvested, run_stamp, asked is not None, rows, still_unread)
            if left["harvest"].get("dates") is None:      # ruling 4 on 91494745: recovery coverage that is not there is said
                _out("WARN: the copy of this page's earnings days is too long for the run's record and is not kept: "
                     "the next run cannot restore a changed tab from it")
            plan_publication.leave_proof(tab, [list(headers)] + rows, left)
        except Exception as e:  # noqa: BLE001 - a record that is missing is seen by its reader
            _out(f"WARN: the run's record was not prepared ({type(e).__name__})")
    except Exception as e:
        _out(f"ERROR: sheet publication unconfirmed: {e}; read back before retrying")
        return 3
    if _dividends_enabled():   # v1.3.0 (default off): after the calendar publication
        if evidence_on:
            return dividend_publish(book, lane, True) if lane is not None else 0
        return dividend_lane(book, harvested, write=True)
    return 0




# ----------------------------------------------------------------------------- #
# v1.1.0 offline selftest
# ----------------------------------------------------------------------------- #
def _selftest() -> int:
    today = _dt.datetime.now(_RIYADH).date()
    fut = (today + _dt.timedelta(days=6)).isoformat()
    fut2 = (today + _dt.timedelta(days=13)).isoformat()
    past = (today - _dt.timedelta(days=2)).isoformat()
    tab = [["Symbol", "Next Earnings Date", "Days To Earnings",
            "Next Ex-Div Date", "Days To ExDiv", "Updated At (Riyadh)",
            "Source"],
           ["EXE.US", fut, 6, "", "", "x", "eodhd"],
           ["OLD.US", past, -2, "", "", "x", "eodhd"],
           ["MRP.US", fut2, 13, past, -2, "x", "eodhd"]]
    prior = parse_prior(tab)
    checks = []
    checks.append(("prior: future kept, past expired (rows and fields)",
                   "EXE.US" in prior and "OLD.US" not in prior
                   and prior["MRP.US"].get("e") == fut2
                   and "x" not in prior["MRP.US"]))
    syms, ctx, carried, nf, nr = apply_sticky(
        ["MRP.US", "NEW.US"],
        {"MRP.US": {"next_earnings_date": ""},
         "NEW.US": {"next_earnings_date": fut}},
        prior)
    checks.append(("fill: harvested blank inherits prior future",
                   ctx["MRP.US"]["next_earnings_date"] == fut2
                   and "MRP.US" in carried and nf == 1))
    checks.append(("resurrect: vanished EXE returns carried",
                   "EXE.US" in syms and ctx["EXE.US"]["next_earnings_date"] == fut
                   and "EXE.US" in carried and nr == 1))
    checks.append(("fresh wins: provider date untouched",
                   ctx["NEW.US"]["next_earnings_date"] == fut
                   and "NEW.US" not in carried))
    rows = build_rows(syms, ctx, "eodhd v1.2.0", carried)
    by = {r[0]: r for r in rows}
    checks.append(("rows: carried marked, days computed",
                   by["EXE.US"][6].endswith("+carried")
                   and by["EXE.US"][2] == 6
                   and by["NEW.US"][6] == "eodhd v1.2.0 [events unknown:ex-div]"))
    # --- v1.1.1: the exact 2026-07-22 production leak, both guard states ---
    leak_page = [["Rank", "Symbol", "Name"],
                 ["1", "1050.SR", "BSF"],
                 ["2", "RCI.US", "Rogers"],
                 ["", "FORECAST", ""],
                 ["", "COUNT", ""],
                 ["", "402", ""],
                 ["", "1298", ""],
                 ["", "VERSABANK", ""],
                 ["3", "0405.HK", "Yuexiu"]]
    os.environ.pop("TFB_CALENDAR_TICKER_GUARD", None)
    got_on = harvest_symbols(leak_page)
    checks.append(("guard ON: leak tokens dropped, real symbols kept",
                   got_on == ["1050.SR", "RCI.US", "0405.HK"]
                   and sorted(harvest_symbols.last_dropped)
                   == ["1298", "402", "COUNT", "FORECAST", "VERSABANK"]))
    junk_tab = [["Symbol", "Next Earnings Date", "Days To Earnings",
                 "Next Ex-Div Date", "Days To ExDiv", "Updated At (Riyadh)",
                 "Source"],
                ["EXE.US", fut, 6, "", "", "x", "eodhd"],
                ["FORECAST", fut, 6, "", "", "x", "eodhd"],
                ["402", fut2, 13, "", "", "x", "eodhd"]]
    p_on = parse_prior(junk_tab)
    checks.append(("guard ON: junk never resurrects (immortality cured)",
                   list(p_on) == ["EXE.US"] and parse_prior.junk_purged == 2))
    os.environ["TFB_CALENDAR_TICKER_GUARD"] = "0"
    got_off = harvest_symbols(leak_page)
    p_off = parse_prior(junk_tab)
    checks.append(("guard OFF: v1.1.0 verbatim (junk passes both paths)",
                   "FORECAST" in got_off and "402" in got_off
                   and "FORECAST" in p_off and "402" in p_off
                   and parse_prior.junk_purged == 0))
    os.environ.pop("TFB_CALENDAR_TICKER_GUARD", None)
    checks.append(("shape edge cases: suffix required, bounded canonical class roots",
                   _is_ticker_shaped("1050.SR") and _is_ticker_shaped("0405.HK")
                   and _is_ticker_shaped("MPHASIS.NS")
                   and _is_ticker_shaped("GRT-UN.TO")
                   and _is_ticker_shaped("BRK.B.US")
                   and not _is_ticker_shaped("FICO")
                   and not _is_ticker_shaped("GC=F")
                   and not _is_ticker_shaped("BRK-B")
                   and not _is_ticker_shaped("TOOLONGNAME.US")))
    # --- v1.2.0: last-report lane (pure helpers; gate parsing) ---
    d3 = (today - _dt.timedelta(days=3)).isoformat()
    d30 = (today - _dt.timedelta(days=30)).isoformat()
    lr_tab = [HEADERS + LAST_REPORT_HEADERS,
              ["FRST.US", "", "", "", "", "x", "eodhd", d3, 3, -22.2],
              ["OLD.US", "", "", "", "", "x", "eodhd", d30, 30, 5.0],
              ["FORECAST", "", "", "", "", "x", "eodhd", d3, 3, 1.0]]
    pl = parse_prior_last(lr_tab, 21)
    checks.append(("last report: prior inside the window kept, expired/junk dropped",
                   list(pl) == ["FRST.US"] and pl["FRST.US"] == {"date": d3, "surprise": -22.2}
                   and parse_prior_last(tab, 21) == {}))
    merged, nf2, nc2 = merge_last_report(
        ["FRST.US", "NEW.US", "GONE.US"],
        {"NEW.US": {"last_earnings_date": d3, "eps_surprise_pct": 4.04},
         "GONE.US": {"last_earnings_date": d30, "eps_surprise_pct": 1.0}},
        {"FRST.US": pl["FRST.US"], "LOST.US": {"date": d3, "surprise": 1.0}}, 21)
    checks.append(("last report: fresh wins, prior fills, out-of-window and unharvested ignored",
                   sorted(merged) == ["FRST.US", "NEW.US"] and nf2 == 1 and nc2 == 1
                   and merged["FRST.US"]["carried"] is True
                   and merged["NEW.US"]["carried"] is False))
    checks.append(("last report: cells (date, days since, surprise rounded 0.1; blanks)",
                   last_report_cells("NEW.US", merged) == [d3, 3, 4.0]
                   and last_report_cells("ABSENT.US", merged) == ["", "", ""]))
    saved_lr = os.environ.get("TFB_CAL_LAST_REPORT")
    states = []
    for v in (None, "", "off", "observe", "on", "1", "TRUE"):
        if v is None:
            os.environ.pop("TFB_CAL_LAST_REPORT", None)
        else:
            os.environ["TFB_CAL_LAST_REPORT"] = v
        states.append(_last_report_enabled())
    if saved_lr is None:
        os.environ.pop("TFB_CAL_LAST_REPORT", None)
    else:
        os.environ["TFB_CAL_LAST_REPORT"] = saved_lr
    checks.append(("last report: gate default off; on/1/true arm it",
                   states == [False, False, False, False, True, True, True]))
    passed = sum(1 for _, ok in checks if ok)
    for name, ok in checks:
        print(("PASS " if ok else "FAIL ") + name)
    print(f"[calendar_sync v{__version__}] SELFTEST {passed}/{len(checks)}")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    _quiet_public_log()      # v1.3.2: the job log is public (the command line only; main() stays a library call)
    raise SystemExit(main())
