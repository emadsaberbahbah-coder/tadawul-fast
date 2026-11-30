/**
 * 10_My_Portfolio.gs
 * Tadawul Tracker — My Portfolio Page Module
 * Version: 1.5.23
 *
 * v1.5.23 (2026-11-30)  (ASSET-CLASS: A POSITION WHOSE CAPTURE OMITS ITS
 *                        ASSET CLASS STILL LINKS; ALL v1.5.22 logic carried
 *                        verbatim)
 * ---------------------------------------------------------------
 * WHY (full review, Mon 30 Nov 2026 09:12 Riyadh; owner, 15 Nov 2026: this
 * page must not show a holding as BLOCK). The IBKR capture of 08:41 that
 * morning listed six positions; on one of them the asset_class field was
 * missing (the same contract read STK in every earlier capture). Only an
 * STK position gets a native symbol here, so that holding was left
 * unlinked: Portfolio_Decision showed it BLOCK (custody_unknown), withheld
 * the new-money verdict on every holding and left the KPI tiles blank,
 * while the shares, the currency and the broker's count all matched.
 * WHAT: pdIbkrNative_ treats a MISSING asset class like STK for a plain
 * ticker (a USD position whose symbol has no space gets its .US name; an
 * option or class-share description is never read without its class). A position
 * whose asset class is present and is not STK (an option, a fund, a bond)
 * still gets none, and a link still needs exactly one position with that
 * name and currency. Nothing else changes.
 * GATE: none (a present asset class reads exactly as in v1.5.22).
 * Functions added 0, removed 0. Changed: pdIbkrNative_ (one condition).
 * Harness: tests/test_pd_v1523_asset_class.js (REAL file; the v1.5.22 base
 * is rebuilt by reversing these edits, SHA-256 pinned).
 * ROLLBACK: re-paste v1.5.22.
 *
 * v1.5.22 (2026-11-19)  (TOTAL-RETURN: A HOLDING'S P&L ON PORTFOLIO_DECISION
 *                        COUNTS THE DIVIDENDS IT RECEIVED; ALL v1.5.21 logic
 *                        carried verbatim)
 * ---------------------------------------------------------------
 * WHY (owner, 19 Nov 2026 10:04 Riyadh: 'still in some pages I see that
 * SUPN.US showing high loss but the impact of the dividends received is not
 * effective ... check and solve that now and in the future as well').
 * Since v1.5.21 the backend's loss rules count the dividends a holding has
 * received, but this page's 'P&L SAR' and 'P&L %' columns still printed the
 * price-only figure: SUPN.US read -18.3% while the ledger's own Return %,
 * with the special dividend kept after tax, was about -2.2%.
 * WHAT: portfolio_actions 1.20.0 sends, for a holding whose ledger dividend
 * it counts, dividends_sar, total_pnl_sar and total_pnl_pct, and in the
 * KPIs total_pnl_sar and total_pnl_pct. pdTotalOr_ (pure) takes the total
 * when it is a finite number and the price-only figure otherwise.
 *  (1) pdActionToRow_: 'P&L SAR' and 'P&L %' show the total; the Advisor
 *      Note of that row ends ' | P&L counts dividends received <d> SAR
 *      (price only <p>%)' (pdTotalNote_, pure), so both figures are on the
 *      page.
 *  (2) pdKpiValues_: the 'P&L (SAR)' and 'P&L %' tiles show the totals.
 * Every future dividend, and the tax recorded against it in _Dividend_Log,
 * reaches these columns the same way: through the ledger, with no change
 * here. A row and a KPI block without a counted dividend, and any reply of
 * an older backend, render exactly as in v1.5.21. The column names do not
 * change, so every reader of the page by header keeps working.
 * GATE: none in this file. The switch is the backend's TFB_PF_TOTAL_RETURN
 * (default on; off sends no totals and the page shows price only).
 * Functions added (0 removed): pdTotalOr_, pdTotalNote_ (pure). Changed:
 * pdActionToRow_ (three cells), pdKpiValues_ (two cells).
 * Harness: tests/test_pd_v1522_total_return.js (REAL file; the v1.5.21 base
 * is rebuilt by reversing these edits, SHA-256 pinned).
 * ROLLBACK: backend TFB_PF_TOTAL_RETURN = off (no re-paste); or re-paste
 * v1.5.21.
 *
 * v1.5.21 (2026-11-18)  (DIV-BASIS: THE DIVIDENDS A HOLDING HAS RECEIVED GO
 *                        TO THE BACKEND WITH ITS ROW, SO A LOSS RULE DOES
 *                        NOT READ A PAID-OUT DIVIDEND AS A LOSS; ALL v1.5.20
 *                        logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (owner, 18 Nov 2026 09:36 Riyadh: 'check all report data accuracy';
 * 16:04: go to the next step). Portfolio_Decision printed
 * '[dd-observe] drawdown -18.1% breaches -8.0% budget - would EXIT under
 * enforce' on SUPN.US. The holding paid a special dividend of 8.13 a share
 * after the purchase; the price fell by it on the ex-date and the owner
 * kept it less the tax withheld, so his result was about -2.6%. The
 * backend's two loss rules (the drawdown / time guard and the add-on-loser
 * veto) see only what this file sends - quantity, buy price and the price -
 * and so read the paid-out dividend as a loss. Armed to enforce, the guard
 * would order the full sale of a holding that is roughly flat.
 * WHAT: the ledger already keeps the answer. _Portfolio_CostBasis column
 * 'Dividends Recv' is each lot's total from _Dividend_Log, in the
 * instrument's own currency, a tax row counted as its negative amount.
 *  (1) _myPortfolioLedgerMap_ sums that column over a symbol's ACTIVE lots
 *      (the same lots whose shares and cost it already sums) into
 *      map[SYMBOL].divRecv - set only when the sum is above zero, so a
 *      symbol without dividends has the v1.5.20 entry key for key.
 *  (2) pdDivRecvApply_ (pure) puts it on the row sent to
 *      /sheet-rows/portfolio-actions as 'Dividends Recv' when the amount is
 *      a finite number above zero and the position has a quantity.
 *      pdCollectHoldings_ calls it where it applies the ledger's quantity
 *      and buy price, so the three always come from the same lots.
 *  portfolio_actions 1.19.0 (Render) counts it in the two loss rules only:
 *  (P&L + dividends received) / cost. The page's own P&L columns, the
 *  sizing, the funding and every other rule are unchanged. An older backend
 *  ignores the field.
 * NOT changed: the rendered page, B2, the KPIs, the action log, the evidence
 * publication, the cash snapshot. A workbook whose ledger has no
 * 'Dividends Recv' column, or no dividend on an active lot, sends the
 * v1.5.20 body byte for byte.
 * GATE: none in this file (no Script Property is read). The switch is the
 * backend's TFB_PF_DD_DIV_BASIS (default on; off restores the price-only
 * basis with the field still sent).
 * Functions added (0 removed): pdDivRecvApply_ (pure). Changed:
 * _myPortfolioLedgerMap_ (one column, one sum), pdCollectHoldings_ (one
 * call).
 * Harness: tests/test_pd_v1521_div_basis.js (REAL file; the v1.5.20 base is
 * rebuilt by reversing these edits, SHA-256 pinned).
 * ROLLBACK: backend TFB_PF_DD_DIV_BASIS = off (no re-paste); or re-paste
 * v1.5.20.
 * ES5; ASCII; all prior WHYs verbatim; PD_VERSION and the header version
 * bumped in lockstep.
 *
 * v1.5.20 (2026-11-16)  (EXIT-PLAN-STOP: THE STOP SAR COLUMN OF
 *                        PORTFOLIO_DECISION SHOWS THE EXIT PLAN'S STOP, THE
 *                        STOP OF RECORD -- PD_EXIT_PLAN_STOP, default ON; ALL
 *                        v1.5.19 logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (owner, 16 Nov 2026: 'pages may use different scripts and factors,
 * but each stock must end with ONE final decision shown the same on every
 * page'; 14:41 Riyadh: 'for any approval required from me take the best
 * available option'). The internal control Consistency_Check C9 has read
 * MISMATCH every hour since it exists: the Stop SAR column here is the
 * backend engine's stop, while the stop the owner places is the Exit Plan's
 * (per stock, reviewed daily, never lowered - the owner's rule of 11 Nov).
 * On 16 Nov one holding showed three stops on three pages. The Today Action
 * Plan, the FINAL DECISION column and Decision Pages v2 1.4.3 already lead
 * with the Exit Plan's stop; this page was the last one showing another.
 * WHAT (Script Property PD_EXIT_PLAN_STOP; 0 / off / false / no = every
 * cell byte-identical to v1.5.19, apart from that one property read per
 * rendered refresh; anything else, absent or a property fault = on):
 *  (1) pdExitStopsFromValues_ (pure): the _Exit_Plan ledger (written by
 *      scripts/exit_plan.py: Date | Run At | Symbol | Lot | ... | Stop) ->
 *      {SYMBOL: {stop, day}} from each symbol's newest day, no older than
 *      PD_EXIT_STOP_MAX_DAYS (4) and not in the future; a symbol whose lots
 *      carry different stops that day is left out (the engine's stop stays).
 *  (2) pdExitStopsApply_ (pure): on the RENDERED rows only, a holding with
 *      an entry gets Stop SAR = stop x (Price SAR / Price) (x 1 for a SAR
 *      row without both prices), 2 decimals, and its Advisor Note gains
 *      ' | Stop SAR: Exit Plan <stop> <ccy> of <day>; engine stop <x> SAR'.
 *      A row without an entry, or without a usable rate, is unchanged.
 *  (3) pdRenderPayload_ applies it between building the rows and writing
 *      the table. The payload is NOT changed: the POST body, B2, the KPIs,
 *      the action log (_Portfolio_Action_Log keeps the engine's own stop for
 *      tracking), the evidence publication and every other cell are the
 *      v1.5.19 ones. No row is added, so every reader finds the header where
 *      it was.
 * GATES: PD_EXIT_PLAN_STOP (display only; nothing is sent, weighted,
 * blocked or unblocked by it).
 * Functions added (0 removed): pdExitStopOn_, pdExitStopDay_ (pure),
 * pdExitStopsFromValues_ (pure), pdExitStopsApply_ (pure),
 * pdExitStopsRead_, pdExitStopCoreOk_ (pure). Vars added:
 * PD_EXIT_STOP_PROP, PD_EXIT_STOP_SHEET, PD_EXIT_STOP_MAX_DAYS. Changed:
 * pdRenderPayload_ (the overlay), pdSelfTest (one line).
 * Harness: tests/test_pd_v1520_exit_plan_stop.js (REAL file; golden negative
 * on the v1.5.19 base rebuilt by reversing these edits, SHA-256 pinned).
 * ROLLBACK: PD_EXIT_PLAN_STOP = off (no re-paste); or re-paste v1.5.19.
 * ES5; ASCII; all prior WHYs verbatim; PD_VERSION and the header version
 * bumped in lockstep.
 *
 * v1.5.19 (2026-11-03)  (PLAIN BLOCK REASONS + TICKER-CHANGE HINT: ONE LINE
 *                        ABOVE THE ACTIONS TABLE SAYS WHY EVERY HOLDING IS
 *                        BLOCKED AND THE ONE STEP THAT CLEARS IT --
 *                        PD_PLAIN_REASONS, default off; ALL v1.5.18 logic
 *                        carried verbatim)
 * ---------------------------------------------------------------
 * WHY (owner, 3 Nov 2026 12:14 Riyadh: 'still my portfolio showing Block'):
 * IBKR moved the INDV shares to the new contract SUPN after the Indivior -
 * Supernus merger while the ledger still said INDV.US. pdIbkrPlan_ linked
 * 4 of 5 rows; B2 read '... linked 4/5; IBKR not on page: SUPN ...' and
 * every row read 'BLOCKED; RECONCILIATION_REQUIRED: custody_unknown,
 * unrepresented_positions'. After the ledger rename the rows read
 * 'RECONCILIATION_REQUIRED: holding_quote_unverified' (the feed still priced
 * the old SUPN.US listing). The page never said, in words, that a ticker
 * had changed or what to do; the owner had to ask.
 * WHAT (Script Property PD_PLAIN_REASONS = on, trimmed, any case; absent or
 * any other word = every cell, row, request and line byte-identical to
 * v1.5.18, apart from that one property read per refresh):
 *  (1) pdIbkrDrift_ (pure): inside pdIbkrApply_, a valid FRESH plan's page
 *      rows (the 14-minute send window; a stale capture may predate the
 *      rename) that link to no IBKR position and the positive IBKR positions
 *      no row represents are paired ONE TO ONE when their share counts are
 *      equal -> [{row, position, quantity}] (a likely ticker change; any
 *      doubt = no pair). Computed, never sent: the request is unchanged.
 *  (2) pdPlainCodes_ (pure): the reason codes of the payload's BLOCK rows
 *      (Advisor Note 'RECONCILIATION_REQUIRED: a, b' and
 *      detail.reconciliation_status), sorted and unique; BLOCK rows from the
 *      other gates (no code) are counted apart and keep their own notes.
 *  (3) pdPlainLine_ (pure): '' without a coded BLOCK row; else 'WHY BLOCKED
 *      (n of m holdings): <plain clause per code (code)>. NEXT: <one step>.'
 *      The step follows a fixed priority: a ticker-change pair (rename that
 *      row in _Portfolio_CostBasis), a share-count difference, an unmatched
 *      row or position, a holding without a current price (wait for the
 *      feed), a missing or stale capture (refresh within 14 minutes of the
 *      next one), a cash code (check the cash and the working BUY orders),
 *      else each row's Advisor Note; the other BLOCK rows are counted at
 *      the end. The text never contains the words the readers use to
 *      find the ACTIONS header ('action', 'symbol': run_daily_brief
 *      _find_header matches substrings).
 *  (4) pdRenderPayload_ writes the line, merged across the page and
 *      wrapped, between the ACTIONS section title and its header row; the
 *      readers find that header by its cells, so they are unaffected.
 * GATES: PD_PLAIN_REASONS (display only; nothing is sent, weighted,
 *   funded or actioned differently).
 * Functions added (0 removed): pdPlainMode_, pdIbkrDrift_, pdPlainCodes_,
 *   pdPlainClause_, pdPlainLine_, pdWritePlainLine_, pdPlainCoreOk_. Changed:
 *   pdIbkrApply_ (res.drift), pdRenderPayload_ (a fifth argument),
 *   refreshPortfolioDecision (the gate, the line), pdSelfTest (one line,
 *   only while the gate is on).
 *   Vars added: PD_PLAIN_PROP, PD_PLAIN_TEXT.
 * Harness: tests/test_pd_v1519_plain_block.js (REAL file; golden negative on
 *   the v1.5.18 base rebuilt by reversing these edits, SHA-256 pinned).
 * ROLLBACK: delete PD_PLAIN_REASONS (no re-paste); or re-paste v1.5.18.
 * ES5; ASCII; every prior WHY verbatim; PD_VERSION and the header bumped in
 * lockstep.
 *
 * v1.5.18 (2026-11-02)  (CASH EVIDENCE ROW + LAST-KNOWN CASH + FOLLOW-UP
 *                        RETRY: _Cash_Snapshot GETS ONE CERTIFIABLE IBKR
 *                        ROW PER RIYADH DAY, A STALE RENDER NAMES THE LAST
 *                        KNOWN CASH, ONE RETRY AFTER A COCKPIT COLLISION --
 *                        PD_CASH_SNAPSHOT_WRITE and PD_IBKR_FOLLOWUP_RETRY,
 *                        both default off; ALL v1.5.17 logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (workbook review 2 Nov 2026; owner: 'cash can be added automatically
 * -- you have IBKR access, add it yourself'): three cash numbers disagree.
 * Top_10's panel 'Cash Available (SAR)' reads 72,747 SAR from _Cash_Snapshot,
 * whose last row is 27 Oct, typed by the operator (its note still reads
 * 'Derayah ... Al Rajhi sukuk only'); Portfolio_Decision_v2 reads that
 * panel; THIS page shows 'PF: Cash Available 0 SAR', KPI Cash 0, Cash % 0
 * and Deployable 0 whenever the capture is older than 14 minutes at render
 * time (the 1 Nov archive: 'BLOCKED; RECONCILIATION_REQUIRED:
 * missing_evidence | [custody-unverified]'); IBKR itself holds 19,399.20 USD
 * settled (~72,797 SAR). The read-only captures (TFB_IBKR_Capture_*.json:
 * hourly 10:05-14:05 Sun-Thu, from 2 Nov also 17:35-23:35 Mon-Fri, plus
 * 08:40 daily) already give this page a certifiable settled-cash figure
 * several times a day (v1.5.12 pdIbkrPlan_: settled less working-BUY
 * reservations at the declared 3.75 peg), and nothing writes it down.
 * _Run_Log of 1 Nov also shows the evidence follow-up rendering five times
 * (packet age 5-6 min) and skipped once with 'cockpit refresh in progress':
 * the 11:10 scheduled cockpit refresh collided with the 11:06 capture.
 * WHAT (two Script Properties; absent = off = every line, request, cell,
 * row, trigger and property byte-identical to v1.5.17; the writer never
 * touches _Cash_Snapshot when off):
 *  (1) PD_CASH_SNAPSHOT_WRITE = off (default) | observe | on. Inside
 *      pdIbkrApply_ -- the one place a capture becomes a plan, so the
 *      watcher, the scheduled refresh and a manual refresh all pass here --
 *      when the plan is valid, fresh under the existing 14-minute rule and
 *      plan.cashCents is not null, pdCashSnapApply_ appends ONE
 *      _Cash_Snapshot row per Riyadh day: the first certifiable capture of
 *      the day; never a second row for the same Riyadh date (Script
 *      Property PD_CASH_SNAPSHOT_LAST, then a scan of the tail rows' Date,
 *      any writer); never an overwrite or a delete; append-only below the
 *      last used row (appendRow). The cells land BY HEADER NAME, the names
 *      and aliases the export audit certifies (scripts/tfb_export_audit.py,
 *      cash certification contract v1.1.1; tests/test_cash_snapshot_
 *      certification.py 'live v1.0.1 header with appended columns'):
 *      Date (the capture's Riyadh day, a date cell), Time ('HH:mm:ss'
 *      Riyadh), Balance SAR (= plan.cashCents / 100, the certified cash the
 *      request carries), Account ('IBKR (<account_alias>)'), Currency,
 *      Balance Type 'settled_cash', Balance (native settled cash less
 *      working-BUY reservations -- the figure the SAR cents derive from, so
 *      Balance SAR = Balance x FX within the audit's one halala), FX to SAR
 *      (the declared peg, 3.75 for USD), FX As Of (the capture instant,
 *      '+03:00'); when the header also carries them: As Of / Timestamp, Type
 *      'SNAPSHOT (IBKR capture)', Amount SAR 0, Delta vs Prev (vs the newest
 *      numeric Balance SAR), Note ('ibkr-capture:<file>; captured_at <iso>;
 *      written <date HH:MM> Riyadh, age <Nm>; settled/reserved; FX
 *      policy://sama-usd-peg-3.75 @ 3.75; writer 10_My_Portfolio v1.5.18'),
 *      Source Ref / Source / Evidence Ref, FX Source, Writer. A missing tab,
 *      an empty header, a header without Date / Time / Balance SAR / Account
 *      / Currency / Balance Type (or without Balance / FX to SAR / FX As Of
 *      for a non-SAR balance), several cash currencies in one capture, or a
 *      withheld cash figure -> nothing is written and the reason is in the
 *      status line (on: also one _Run_Log row, handler pdCashSnapApply_,
 *      page _Cash_Snapshot, status SKIPPED). observe -> nothing is written;
 *      the status line carries ' | [cash-snapshot-observe] would append
 *      (<the cells>)' or ' | [cash-snapshot-observe] would not append:
 *      <why>' and Logger one line (never amounts). on -> ' | cash snapshot
 *      appended (...)' with one _Run_Log OK row, ' | cash snapshot NOT
 *      appended: <why>' or ' | cash snapshot kept: row for <date> exists'.
 *      The whole writer runs inside its own try/catch: a Sheets failure
 *      becomes ' | cash snapshot ERROR (...)' (+ one FAILED row) and the
 *      evidence send, the controls and the packet are untouched.
 *  (2) Last-known cash, presentation only (same property, observe or on):
 *      when the capture is NOT fresh at render time, or there is none, the
 *      status line gains ' | last known cash <N> SAR (as of <date HH:MM>
 *      Riyadh, <age> old; not applied to funding)' from the newest
 *      _Cash_Snapshot row with a numeric Balance SAR (any writer; a row
 *      without a time reads '(no time), at least <age> old'). The controls
 *      sent to the backend, the funding rule, the 14-minute rule, the
 *      packet, the all-cash gate and the KPI cells are unchanged: cash that
 *      is not proven fresh is never sent as fundable.
 *  (3) PD_IBKR_FOLLOWUP_RETRY = off (default) | on. When
 *      pdIbkrEvidenceFollowUp skips with 'cockpit refresh in progress',
 *      pdIbkrRetryAfterSkip_ arms ONE one-off trigger
 *      pdIbkrEvidenceFollowUpRetry (+3 min; the follow-up's own mechanism)
 *      only if the packet will still be inside PD_IBKR_FOLLOWUP_MAX_AGE_MS
 *      when it fires; the retry run clears its trigger, runs the same
 *      guards and render, logs ' (retry)' in its line and its _Run_Log row
 *      (handler pdIbkrEvidenceFollowUpRetry) and never re-arms. The skip
 *      line gains '; retry armed (+3m) (packet Nm old at the retry)' or
 *      '; retry not armed: <why>'; the _Run_Log details gain 'retry'.
 *  pdSelfTest reports the writer mode, the last date written here, the
 *  tab's header verdict, row count and newest row day (never amounts, the
 *  alias or the file name), a pure 'cash snapshot core' check, the retry
 *  mode, the retry trigger state and a pure 'retry core' check.
 * ES5. Functions added: 20 (pdCashSnapMode_, pdCashSnapRiyadh_,
 * pdCashSnapHeaderMap_, pdCashSnapCents_, pdCashSnapStampMs_, pdCashSnapRead_,
 * pdCashSnapTailScan_, pdCashSnapRow_, pdCashSnapToken_,
 * pdCashSnapLastKnownNote_, pdCashSnapApply_, pdCashSnapSheetState_,
 * pdCashSnapCoreOk_, pdIbkrRetryMode_, pdIbkrRetryCore_, pdIbkrRemoveRetry_,
 * pdIbkrArmRetry_, pdIbkrRetryAfterSkip_, pdIbkrEvidenceFollowUpRetry,
 * pdIbkrRetryState_). Changed: pdIbkrApply_ (gated hook + note suffix),
 * pdIbkrRunLog_ (optional handler / page; defaults unchanged),
 * pdIbkrEvidenceFollowUp (retry marker, line token, details), pdSelfTest
 * (three lines). Vars added: 17 (PD_CASH_SNAP_PROP, PD_CASH_SNAP_LAST_PROP,
 * PD_CASH_SNAP_SHEET, PD_CASH_SNAP_TYPE, PD_CASH_SNAP_BALANCE_TYPE,
 * PD_CASH_SNAP_HANDLER, PD_CASH_SNAP_SCAN_ROWS, PD_CASH_SNAP_MAX_COLS,
 * PD_CASH_SNAP_RIYADH_MS, PD_CASH_SNAP_DAY_MS, PD_CASH_SNAP_FIELDS,
 * PD_CASH_SNAP_FOREIGN_KEYS, PD_IBKR_RETRY_PROP, PD_IBKR_RETRY_HANDLER,
 * PD_IBKR_RETRY_DELAY_MS, PD_IBKR_RETRY_REASON, PD_IBKR_RETRY_RUN_).
 * Removed: 0.
 * Harness: tests/test_my_portfolio_v1518_cash_snapshot.js (REAL file in a
 * vm with service stubs; off compared live with the v1.5.17 base; golden
 * negative; mutants). Rollback: PD_CASH_SNAPSHOT_WRITE=off and
 * PD_IBKR_FOLLOWUP_RETRY=off (or delete them) with no re-paste, or re-paste
 * v1.5.17; rows already appended stay (they are evidence).
 * LIMIT: no lock is taken around the same-day check (the watcher already
 * holds the script lock while it renders), so two renders inside the same
 * second could both append; the audits report a duplicate date as WARN.
 * The Top_10 panel cell is not written here. ORDER: paste, run pdSelfTest
 * once, PD_CASH_SNAPSHOT_WRITE=observe for one capture cycle (read the
 * would-append line), then on; PD_IBKR_FOLLOWUP_RETRY=on.
 *
 * v1.5.17 (2026-10-28)  (D1b POST-EARNINGS INPUTS: Calendar_Events REACHES
 *                        THE PORTFOLIO_DECISION BACKEND GUARD; ALL v1.5.16
 *                        logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (weekly review 28 Oct, defect D1): the page recommended 'ADD 48
 * FRST.US (~2,671 SAR)' five sessions after a -22.2 % EPS miss (reported
 * 22 Oct). The interim trading policy forbids adding inside 5 sessions of a
 * report (10 after an EPS miss), and the Top-10 board already tags its seats
 * from Calendar_Events (16_Decision_Top10 v1.18.0), but the backend that
 * decides ADD never sees the calendar: the 122 My_Portfolio columns carry no
 * report date. portfolio_actions 1.17.0 adds the guard (Render
 * TFB_PF_ADD_POST_EARN = off | observe | enforce, default off) and needs the
 * report dates in the request.
 * WHAT: Script Property PD_POST_EARN = off (default: no Calendar_Events read,
 * request and every line byte-identical to v1.5.16) | on. When on,
 * refreshPortfolioDecision adds body.post_earnings = pdPostEarnBody_
 * (schema tfb.pd-post-earnings/v1): status ok | unavailable | stale, asof
 * (Riyadh date), updated (newest 'Updated At (Riyadh)' day), reports (recent
 * reports in the calendar) and, for the held symbols only, {date, sessions,
 * surprise} from the Top-10's own reader dt10PostEarnMapFromValues_ (same
 * sessions, same 31-day window, Sun-Thu for KSA), plus a held name whose
 * Last or Next Earnings Date is today at 0 sessions (review fix: that reader
 * keeps strictly past reports only). A missing sheet, header or
 * 16_Decision_Top10 parser, or any read error -> 'unavailable'; a newest
 * update older than PD_POST_EARN_STALE_DAYS (7) -> 'stale'. The backend
 * ignores the object unless the guard is armed, and pops it before meta, so
 * with the guard off the page, the action log and every line are unchanged
 * even when PD_POST_EARN is on; the field is never logged. Order: paste,
 * set PD_POST_EARN=on, then arm the Render guard (an armed guard without
 * inputs holds every ADD as 'earnings calendar absent'). pdMetaLine_ gains
 * ' | post-earn <mode> (...)'
 * and ' | tickets <open>/<cap> <mode> (...)' ONLY when the response carries
 * meta.post_earn_guard / meta.ticket_cap (guards armed on Render).
 * pdSelfTest reports the mode and the inputs a run would send now.
 * ES5. Functions added: 4 (pdPostEarnMode_, pdPostEarnRiyadhDay_,
 * pdPostEarnCore_, pdPostEarnBody_). Changed: refreshPortfolioDecision (one
 * gated request field), pdMetaLine_ (two conditional tokens), pdSelfTest
 * (one line). Vars added: 3 (PD_POST_EARN_PROP, PD_POST_EARN_SCHEMA,
 * PD_POST_EARN_STALE_DAYS). Removed: 0.
 * Harness: tests/test_pd_post_earn_inputs.js (REAL file; golden negative on
 * the v1.5.16 base). Rollback: PD_POST_EARN=off (or delete it) with no
 * re-paste, or re-paste v1.5.16; with either, an armed Render guard reads
 * 'earnings calendar absent', so turn the guard off first.
 *
 * v1.5.16 (2026-10-26)  (EVIDENCE PUBLICATION: THE SENT PACKET BECOMES THE
 *                        TOP_10 COCKPIT'S FUNDING EVIDENCE -- PD_IBKR_EVIDENCE_PUBLISH,
 *                        default off; ALL v1.5.15 logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (Monday 26 Oct 2026, the first 3/3 board): Top_10_Investments
 * confirmed FRST.US / ZTO.US / CRC.US ACTIVE (day 3) and rendered them
 * UNSIZED (Ticket 0 SAR, Shares 0, 'Research seat -- no executable
 * allocation today', EXECUTABLE 0 of 10; Portfolio_Decision v2 read 'IBKR
 * evidence UNKNOWN'). The backend's allocate stage certifies executable
 * funding only from a fresh (<= 900 s) broker packet in
 * portfolio.reconciliation_evidence. This page has built exactly that
 * packet from the read-only IBKR capture since v1.5.12 and sent it with its
 * own request (status line 'ibkr evidence SENT (...)'), but the cockpit
 * forwards the DOCUMENT PROPERTY TFB_PORTFOLIO_RECONCILIATION_EVIDENCE_V1,
 * which nothing wrote ('Nothing writes it today', v1.5.11). Two producers,
 * one packet, no hand-over.
 * WHAT: Script Property PD_IBKR_EVIDENCE_PUBLISH = off (default: every
 * line, request and property byte-identical to v1.5.15) | on. Under
 * PD_IBKR_EVIDENCE=enforce, when the plan is fresh and the packet is SENT,
 * pdIbkrPublish_ writes that SAME packet (JSON, <= 9,000 chars, the limit
 * both readers apply) to the document property and the status line gains
 * ' | evidence published' (or ' | evidence NOT published: <reason>').
 * Not fresh, observe, off or a failed publication -> nothing is written
 * and the previous property is left for the backend's own freshness check
 * to reject. ORDER: the backend accepts the packet for 900 s, so Top_10
 * must render within ~14 min of the capture; pdIbkrCaptureWatch, after a
 * refresh that published, arms ONE one-off trigger pdIbkrEvidenceFollowUp
 * (+60 s) which clears itself, re-reads the packet age (<= 840 s), asks the
 * Decision Chain's guards when 26_Decision_Chain is present
 * (tfbDcReadInputs_: automation paused, sync in flight, cockpit running,
 * quiet window) and then calls refreshDecisionTop10() -- the cockpit takes
 * its own lock and its own gates; nothing here changes a verdict. One
 * _Run_Log row (handler pdIbkrEvidenceFollowUp, page Top_10_Investments,
 * OK/FAILED/SKIPPED) and one Logger line; never the packet. The cockpit
 * side (16_Decision_Top10 v1.16.0, DT10_FUNDING_EVIDENCE=on) applies the
 * property to its request: certified cash, links, peg FX, exclusions.
 * pdSelfTest reports the publish mode, the follow-up trigger state and a
 * pure 'follow-up core' check.
 * ES5. Functions added: 8 (pdIbkrPublishMode_, pdIbkrPublish_,
 * pdIbkrRemoveFollowUp_, pdIbkrArmFollowUp_, pdIbkrFollowUpCore_,
 * pdIbkrRunLog_, pdIbkrEvidenceFollowUp, pdIbkrFollowUpState_). Changed:
 * pdIbkrApply_ (publication + note suffix, enforce/fresh/on only),
 * pdIbkrCaptureWatch (marker + follow-up arming), pdSelfTest. Vars added: 5
 * (PD_IBKR_PUBLISH_PROP, PD_IBKR_FOLLOWUP_HANDLER, PD_IBKR_FOLLOWUP_DELAY_MS,
 * PD_IBKR_FOLLOWUP_MAX_AGE_MS, PD_IBKR_PUBLISHED_RUN_). Removed: 0.
 * Harness: tests/test_pd_evidence_publish.js (REAL file; golden negative on
 * the v1.5.15 base). Rollback: PD_IBKR_EVIDENCE_PUBLISH=off (and delete the
 * document property if a stale packet should not linger), or v1.5.15.
 * Arming is an owner step AFTER the first funded ticket of 26 Oct 2026 is
 * recorded.
 *
 * v1.5.15 (2026-10-24)  (PD-ALLCASH: A BROKER-PROVEN ALL-CASH BOOK IS A
 *                        DECIDED STATE -- PD_ALLCASH_OK, default enforce;
 *                        ALL v1.5.14 logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (verified 2026-10-24): the brokerage account has been all cash since
 * the DDI sale on 22 Oct (0 positions). The only My_Portfolio row (5023.SR)
 * is outside the execution scope, so the backend answers status 'empty'
 * and pdReceiptNote_ withheld the receipt with 'decision status empty'.
 * B2 read: 'Last run 2026-10-24 17:43:37 | status: empty | holdings 1 rows
 * from My_Portfolio (qty/cost from cost-basis: 1) | source readiness
 * WITHHELD: decision status empty | ibkr evidence SENT (capture 17:39 age
 * 4m; linked 0/0; cash 82819.20 SAR; USD 3.75; excluded 5023.SR) | ...'.
 * The release gate (audit_decision_surface_freshness PF_STATUS_NOT_OK and
 * PF_SOURCE_CONSUMPTION_UNPROVEN) therefore failed on every attempt since
 * 23 Oct and no Top-10 ticket could be sized. An empty book that the
 * broker capture proves is a legitimate decided state.
 * WHAT: Script Property PD_ALLCASH_OK = enforce (default; owner decision
 * 2026-10-24) | off (every line byte-identical to v1.5.14). Any other value
 * is enforce. Pure pdAllCashProof_(payload, ibkr) is true only when the
 * decision status is 'empty' with no actions AND this run's IBKR evidence
 * was SENT (enforce, capture within PD_IBKR_SEND_MAX_AGE_MS) AND that
 * capture holds 0 positions and 0 links; anything missing or unknown is
 * false (fail-closed). When it holds under enforce: (a) pdReceiptNote_
 * accepts 'empty' as the decision status (source cohort, binding and every
 * other readiness check unchanged); (b) the B2 status token is 'ok' and the
 * line gains ' | book all-cash (broker 0 positions, decisions 0)' right
 * after it. Otherwise (no capture, stale capture, positions > 0, any other
 * status) every line is v1.5.14 byte-identical. The Logger line, the
 * broker reads, the exclusion logic, the action log and the renderer are
 * untouched; pdIbkrApply_ only exposes the plan's positions, linked and
 * ageMs on its result (read-only). pdSelfTest reports the gate.
 * ES5. Functions added: 2 (pdAllCashMode_, pdAllCashProof_). Changed:
 * pdReceiptNote_ (optional 7th arg), pdIbkrApply_ (result fields),
 * refreshPortfolioDecision, pdSelfTest. Removed: 0. Rollback:
 * PD_ALLCASH_OK=off, or v1.5.14.
 *
 * v1.5.14 (2026-10-20)  (LEDGER READER EXCLUDES SOLD/CLOSED LOTS)
 * ---------------------------------------------------------------
 * WHY: _myPortfolioLedgerMap_ skipped only Status 'inactive', so Sold and
 * Closed lots in _Portfolio_CostBasis were aggregated as active. Active 10
 * @ 100 (fee 5) + Sold 10 @ 80 read as qty 20 / cost 90.5 instead of qty
 * 10 / cost 100.5. The Python ledger readers (run_dashboard_sync
 * _read_cost_basis, audit_full_refresh_coverage ledger_symbols) exclude
 * {inactive, closed, sold}.
 * WHAT: the same set is excluded here (trimmed, case-insensitive). Blank or
 * absent Status still counts as active, exactly as ledger_symbols and the
 * 21 dropdown default treat it. Functions changed: 1
 * (_myPortfolioLedgerMap_). Added/removed: 0. Rollback: v1.5.13.
 *
 * v1.5.13 MAIN CHANGES  (RECEIPT BOUND TO THE ROWS ACTUALLY READ -- applies
 *                        only when PD_SOURCE_RECEIPT is observe/enforce;
 *                        ALL v1.5.12 logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (Codex P1 review on PR #776, verified on the 14 Oct export): the
 * v1.5.11 receipt bound only the _Status row. The export shows the sync
 * publication of My_Portfolio at 02:46 Riyadh (run 38486122061), then the
 * GAS auto refresh (tfbAutoRefreshTrigger -> refreshPageInBatches) rewrote
 * every My_Portfolio row at 07:40 without touching _Status. The 08:50
 * decision therefore consumed 07:40 rows while v1.5.11 would have written
 * 'source readiness VERIFIED (run 38486122061)', an overclaim the final
 * audit cannot see. A sync that rewrites rows before stamping _Status is
 * the same blind spot.
 * WHAT (observe/enforce only; off still never reads _Status):
 *  pdCollectHoldings_ returns, on request, each consumed row's Symbol and
 *  Last Updated (UTC) instant (a naive value in that column is UTC). The
 *  receipt is VERIFIED only when every consumed row lies inside the run
 *  window [publication - 3 h, publication + 2 min] and the same rows
 *  re-read after the decision are unchanged. Otherwise WITHHELD with
 *  'holdings refreshed after the publication (HH:MM > HH:MM Riyadh)',
 *  'holdings older than the publication', 'holdings changed during the
 *  decision', 'holdings re-read failed', 'holding timestamp unverified
 *  (SYM)' or 'holdings timestamps unavailable'. pdSrcReadinessCore_ now
 *  exposes the publication instant (stamp_ms); pdSelfTest reports the
 *  binding verdict for the rows on the page now.
 * LIMIT: an edit that leaves Last Updated (UTC) untouched is not
 * detectable here; that needs a producer-issued digest of the written rows
 * that GAS can reproduce.
 * ES5. Functions added: 2 (pdSrcUtcMs_, pdSrcBindingCore_). Changed:
 * pdSrcReadinessCore_ (adds stamp_ms), pdReceiptNote_ (optional binding),
 * pdCollectHoldings_ (optional stamps), refreshPortfolioDecision,
 * pdSelfTest. Removed: 0. Rollback: PD_SOURCE_RECEIPT=off, or v1.5.12.
 *
 * v1.5.12 MAIN CHANGES  (IBKR CAPTURE EVIDENCE + EXECUTION SCOPE + USD PEG +
 *                        QUOTE PROVENANCE + CAPTURE WATCHER -- default OFF;
 *                        ALL v1.5.11 logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (2026-10-14; the REAL portfolio_actions build replayed offline on the
 * owner's read-only IBKR positions, balances and working orders): every
 * holding stays BLOCK because the request can never be certified. The
 * build withheld, in order, on (1) custody_unknown: the 5023.SR sukuk is
 * held outside the IBKR account, so no capture can link it;
 * (2) fx_basis_mismatch / cash_request_mismatch: the caller FX (TFB_FX_LOOKUP
 * USD 3.75547) and the panel cash are on a different basis from any
 * evidence; (3) holding_quote_unverified: this page never sent the quote
 * provenance columns (Data Provider, Warnings acquisition tokens, Last
 * Updated (UTC)); (4) the evidence must reach the request within 900 s of
 * the broker read. With the sukuk outside the execution scope, USD at the
 * 3.75 peg in both places, the provenance columns sent and a fresh capture
 * attached, the same build returned certified / funding_eligible.
 * WHAT: Script Property PD_IBKR_EVIDENCE = off (default) | observe | enforce
 * (any other value = off).
 *  off     -> no Drive read; request, render and status line are v1.5.11
 *             byte-identical.
 *  observe -> reads the newest capture and appends ' | [ibkr-observe] ...'
 *             (what enforce would send, or why not); request unchanged.
 *  enforce -> (a) rows whose Symbol is listed in PD_EXECUTION_EXCLUDE (comma
 *             list, e.g. 5023.SR) are not sent; they render in an OUTSIDE
 *             EXECUTION SCOPE section and still count as consumed for the
 *             v1.5.11 receipt; (b) fx_rates.USD = 3.75 (SAMA peg); (c) the
 *             three provenance columns travel with each holding; (d) the
 *             IBKR capture is the only evidence source: when the newest
 *             capture in PD_IBKR_CAPTURE_FOLDER_ID is at most 14 minutes
 *             old it becomes body.reconciliation_evidence (schema_version 1:
 *             one account, complete positions, settled cash less working
 *             BUY limit reservations, explicit links SYMBOL.US + USD ->
 *             IBKR contract, a USD 3.75 policy proof) and the request cash
 *             becomes that certified cash, rounded half-even to the cent
 *             exactly as the backend compares it. Otherwise no evidence is
 *             sent and the status line says why.
 *  A capture is a JSON file 'TFB_IBKR_Capture_*.json' (schema
 *  tfb.ibkr-capture/v1) carrying the verbatim read-only IBKR positions,
 *  balances and orders responses and captured_at with an explicit offset.
 *  It is rejected when captured_at is in the future or disagrees with the
 *  Drive creation time by more than 10 minutes. Orders carry no currency, so
 *  a BUY limit order is reserved against the only cash currency (rounded up
 *  to the cent); with several cash currencies, or a BUY without a limit
 *  price, reservations are declared incomplete and the cash stays withheld.
 *  pdIbkrCaptureWatch (pdInstallCaptureWatcher: every 5 min; acts only in
 *  observe/enforce and inside PD_IBKR_WATCH_WINDOW, default 08:30-10:30
 *  Riyadh) runs refreshPortfolioDecision once per new capture at most 10
 *  minutes old (PD_IBKR_LAST_PROCESSED, set after a completed refresh).
 *  pdSelfTest also reports the mode, exclusions, the newest capture's
 *  verdict and the watcher trigger, never amounts or the packet. The packet
 *  is never logged or rendered.
 * NOTE: this adds DriveApp to the project. Run pdSelfTest once from the
 * editor right after pasting and approve the Drive permission; until then
 * time-driven triggers in this project may fail authorization.
 * ES5. Functions added: 27. Changed: pdCollectHoldings_ (optional extra
 * fields), refreshPortfolioDecision (IBKR hook; returns its outcome),
 * pdRenderPayload_ (optional out-of-scope section), pdSelfTest (report
 * lines). Removed: 0. Rollback: unset PD_IBKR_EVIDENCE and run
 * pdRemoveCaptureWatcher, or reinstall v1.5.11.
 *
 * v1.5.11 MAIN CHANGES  (SOURCE RECEIPT + RECONCILIATION EVIDENCE TRANSPORT —
 *                        receipt default OFF, evidence inert until the owner
 *                        populates it; ALL v1.5.10 logic carried verbatim)
 * ---------------------------------------------------------------
 * WHY (2026-10-14 full project review; the repository's real
 * final-publication audit replayed offline on the 14 Oct export, sync run
 * 38486122061):
 * (A) Final publication fails PF_SOURCE_CONSUMPTION_UNPROVEN on every run.
 *     audit_decision_surface_freshness 1.3.x requires Portfolio_Decision B2
 *     to carry exactly one 'source readiness VERIFIED (run <id>)' receipt
 *     whose run equals the My_Portfolio _Status publication run. This
 *     producer never wrote one; the replay shows a correct receipt clears
 *     the finding.
 * (B) Every holding renders BLOCK 'RECONCILIATION_REQUIRED: missing_evidence'.
 *     portfolio_actions 1.15+ certifies holdings only from
 *     body.reconciliation_evidence, and this caller never sent it.
 *     16_Decision_Top10 already forwards the private document property
 *     TFB_PORTFOLIO_RECONCILIATION_EVIDENCE_V1; this page did not.
 * WHAT:
 *  (A) Script Property PD_SOURCE_RECEIPT = off (default) | observe | enforce
 *      (any other value = off).
 *      off     -> no _Status read; the status line is v1.5.10 byte-identical.
 *      observe/enforce -> the _Status My_Portfolio row is captured BEFORE the
 *      holdings read and re-checked after the render (a one-page port of
 *      16_Decision_Top10 dt10SourceReadinessCore_): exactly one row; one
 *      positive run= token; status OK/SUCCESS/VALID/PASS/COMPLETE; timestamp
 *      parseable, not in the future, at most 8 h old (the final audit's
 *      My_Portfolio window); acquired N/N (100%); acquisition=COMPLETE;
 *      data=COMPLETE; fetchfail_effective off/observe/enforce; published
 *      rows == holdings consumed; the row unchanged and no newer than the
 *      capture; decision status ok.
 *      observe -> appends ' | [receipt-observe] would publish VERIFIED
 *                 (run N)' (or 'WITHHELD: why'), text the audit ignores.
 *      enforce -> appends ' | source readiness VERIFIED (run N)' or
 *                 ' | source readiness WITHHELD: why' (exactly one).
 *  (B) pdEvidencePacket_ reads that document property with Top_10's
 *      contract (string, <= 9,000 chars, JSON object, schema_version 1)
 *      and, when present, sends it as body.reconciliation_evidence.
 *      Nothing writes the property today, so the request is unchanged
 *      until an authorized capture populates it. Never logged or rendered.
 *  pdSelfTest also reports the receipt mode, the current My_Portfolio
 *  publication verdict and whether the evidence property is present
 *  (never its contents).
 * ES5. Functions added: 10 (pdReceiptMode_, pdEvidencePacket_,
 * pdSrcNormToken_, pdSrcStampMs_, pdSrcToken_, pdSrcCount_,
 * pdSrcReadinessCore_, pdSrcReadiness_, pdSrcCapture_, pdReceiptNote_).
 * Removed: 0. Rollback: unset PD_SOURCE_RECEIPT (receipt) and leave the
 * evidence property unset, or reinstall v1.5.10.
 *
 * v1.5.10 MAIN CHANGES  (DELTA SHARES RENDERS FOR TRIM/EXIT — one-expression
 *                        render fix; ALL v1.5.9 logic carried verbatim,
 *                        zero regressions, §8 honored)
 * ---------------------------------------------------------------
 * WHY (2026-09-07 six-gate audit + off-platform real-module harness):
 * portfolio_actions v1.9.0 (D1, 2026-08-26) share-resolves the SELL side —
 * every EXIT/TRIM row carries a SIGNED INTEGER suggested_delta_shares
 * (EXIT: -quantity; TRIM: the smallest whole-share count whose sale brings
 * post-trade weight to/below the position cap). The 2026-09-07 live board
 * proved the value is computed but never shown: HCI.US TRIM rendered
 * Delta SAR -1,746 with Delta Shares BLANK, while the harness (the REAL
 * build_portfolio_actions, the board's own seven holdings, x3 identical
 * runs) emitted suggested_delta_shares = -3 (post-trade weight 19.6% vs
 * the 20% cap). ROOT CAUSE is ONE expression in pdActionToRow_: the
 * Delta Shares cell was gated ADD-only
 * (a.action === 'ADD' ? pdCell_(a.suggested_delta_shares) : '') — written
 * for v1.5.0, when only the ADD funding pass populated the field, and
 * never revisited when D1 extended it to the sell side. The renderer
 * therefore DISCARDED the backend's integer. (The Delta SAR cell proved
 * the bespoke branch: for TRIM/EXIT it renders -proceeds_sar, which is
 * why -1,746 appeared while the payload's suggested_delta_sar is None on
 * TRIM rows.)
 * WHAT (one expression): the Delta Shares cell is now unconditionally
 * pdCell_(a.suggested_delta_shares).
 *   - ADD rows: byte-identical (same field, same pdCell_).
 *   - TRIM/EXIT: render the signed integer when the backend supplies it;
 *     pdCell_ maps null/undefined -> '' so a pre-1.9.0 backend renders
 *     exactly the previous blank — forward AND backward compatible.
 *   - Column 16 already carries PD_FMT_INT; no format-map change.
 *   - _Portfolio_Action_Log inherits automatically (pdActLogRowFromAction_
 *     reuses pdActionToRow_ verbatim); log width unchanged (32).
 * DELIBERATELY NOT CHANGED: Delta SAR for TRIM/EXIT stays -proceeds_sar
 * (the cap-exact SAR target); Delta Shares is the smallest whole-share
 * EXECUTION that clears the cap, so the two can differ by sub-share
 * rounding (HCI: -1,746 target vs -3 sh ~ -2,113 executable) — target and
 * execution shown side by side, per the audit rule 'no advisory SAR
 * amount without an executable quantity'. post_trade_weight_pct (also new
 * in D1) still has no column — Register item; schema change deliberately
 * deferred.
 * ES5. ZERO functions added or removed; ONE expression changed inside
 * pdActionToRow_; PD_VERSION and the header version bumped in lockstep.
 *
 * v1.5.9 MAIN CHANGES  (LEDGER-V2 AWARENESS + PORTFOLIO ACTION LOG PORT —
 *                       two coupled fixes shipped together by design; ALL
 *                       v1.5.8 logic carried verbatim, zero regressions)
 * ---------------------------------------------------------------
 * (A) LEDGER-V2 AWARENESS. 21_Portfolio_Ledger.gs v1.0.0 migrates
 * _Portfolio_CostBasis to the v2 lot ledger: header at ROW 4 (23 cols,
 * 'Symbol'..'Holding Days'), data rows 5+, Status dropdown (Active/Inactive),
 * qty under 'Shares' (not 'Quantity'), one row per LOT (a symbol can have
 * many). This file had THREE readers that all assumed the v1 layout (header
 * row 1, 'Quantity'):
 *   1. the seed/reseed hooks (via 14_Portfolio_PnL seedPortfolioInputsFrom-
 *      CostBasis_) — v1-layout reader; against a migrated sheet it silently
 *      seeds nothing;
 *   2. the symbol-universe union (_myPortfolioCostBasisSymbols_) — row-1
 *      'Symbol' scan finds nothing on v2 -> [] -> HIDE-UNHELD bypassed,
 *      target-only BLOCK rows reappear, and the cost-basis wipe-guard
 *      fallback goes blind;
 *   3. the decision-layer qty/cost override (pdCollectHoldings_ via
 *      readCostBasisMap_) — inherits whatever 14's reader vintage does
 *      against the v2 sheet: a row-1 reader returns {} (the exact v1.5.4
 *      BLOCK bug reborn); a scanning reader happens to cope. Either way the
 *      override is one 14 paste away from going blind — v1.5.9 removes the
 *      cross-file dependency for v2 books.
 * FIX (all three, one shared reader):
 *   - NEW _myPortfolioLedgerMap_() detects v2 by the row-4 fingerprint
 *     (A4 === 'Symbol', matching 18_Decision_Diagnostics v1.3.0), locates
 *     Symbol/Status/Buy Date/Buy Price/Shares/Buy Fees BY HEADER NAME on
 *     row 4, and aggregates ACTIVE lots per symbol: qty = sum of Shares;
 *     cost = shares-weighted average Buy Price INCLUDING Buy Fees,
 *     deliberately UNROUNDED — numerically identical to 21's
 *     syncLedgerToPortfolio and 14 v2.5.0's pfReadCostBasisV2_, so the
 *     feeders can never oscillate the Avg Cost cell between runs; Buy Date
 *     = earliest lot. Inactive lots are excluded per the FEEDER RULE
 *     (My_Portfolio reads ACTIVE lots only), so a fully-sold symbol drops
 *     off the universe on the next refresh — and the working-list
 *     resurrection of sold rows (21's prune deletes the row, the next page
 *     refresh re-adds it from the working list) ends here, because the
 *     held-filter now sees the ACTIVE set. Returns NULL when the sheet is
 *     absent / still v1 / unreadable, so every caller falls through to the
 *     legacy chain.
 *   - _myPortfolioCostBasisSymbols_ returns the v2 ACTIVE-symbol set when v2
 *     is detected; otherwise the legacy chain (readCostBasisMap_ -> row-1
 *     direct read) runs verbatim. Once v2 is detected the legacy chain is
 *     NEVER consulted (it would read the row-1 title banner as a header).
 *   - pdCollectHoldings_ prefers the v2 aggregate for the qty/cost override;
 *     legacy chain unchanged otherwise. Same {qty, buyPrice} map shape.
 *   - The seed/reseed hooks prefer 21's syncLedgerToPortfolio() (the ACTIVE-
 *     lot feeder that OWNS the input columns and prunes unheld rows) via the
 *     shared _myPortfolioLedgerSeed_ helper when 21 is installed; 14's
 *     seeder remains ONLY as the fallback for 14-only installs.
 *     This also removes the dual-writer from this file's side (14's own seed
 *     retirement is a separate 14_Portfolio_PnL revision). On feeder failure
 *     the hook degrades to a WARN — it never falls back to the v1 seeder
 *     against a migrated ledger.
 * WIPE-GUARDS preserved: v2-empty / v2-read-failure both yield an empty
 * cost-basis set -> the v1.5.6 held-filter is bypassed and the v1.5.1 union
 * survives; a transient ledger problem can never blank the page. Deploy
 * order safe both ways: without 21 pasted (and ledger un-migrated) every
 * path behaves exactly as v1.5.8.
 *
 * (B) PORTFOLIO ACTION LOG PORT (item 12 — closes the last capability gap
 * from retiring 17_Selection_Log.gs). The cockpit now owns its audit trail,
 * same pattern as 16_Decision_Top10 v1.3.1: after every successful render,
 * refreshPortfolioDecision appends the IN-MEMORY actions to
 * _Portfolio_Action_Log — no sheet-offset re-reads, so future layout changes
 * cannot break the trail (what broke 17 twice). Details:
 *   - SCHEMA: 17's documented row preserved — [Logged At | Run Info | Source
 *     Page] + the 26 ACTIONS grid columns VERBATIM (pdActionToRow_ is reused
 *     field-for-field) + [Panel Snapshot (JSON) | Outcome | Review Notes]
 *     (Outcome / Review Notes are blank operator columns, L14). 32 columns.
 *   - HEADER SELF-HEAL: fresh sheet -> full header. A legacy 17-era sheet
 *     (25-col grid, no 'Engine ROI %') gets ONE column INSERTED right after
 *     the 'ROI %' header column, so historical rows keep their alignment and
 *     their new cell is honestly blank. Blank header cells are stamped;
 *     non-blank cells are never overwritten.
 *   - CADENCE (ScriptProperty PD_ACTION_LOG): 'off' kill-switch | 'always'
 *     every run | unset DEFAULT = once per UTC day PLUS any run whose logged
 *     action set changed (signature = sorted Symbol|Action join, so an
 *     action FLIP re-logs same-day; repeated identical runs do not flood).
 *   - HOLD rows are skipped by default (17's default: ADD/TRIM/EXIT/BLOCK
 *     are the decisions, HOLD is the steady state) and the skip is DISCLOSED
 *     in the note — 'ActLog: +N (M HOLD skipped)'; ScriptProperty
 *     PD_ACTLOG_HOLDS='1' captures everything.
 *   - NEVER THROWS: any failure becomes an 'ActLog: ERROR ...' tail on the
 *     status line; the render is never touched. State (day + signature)
 *     lives in ScriptProperty PD_ACTLOG_STATE and is saved ONLY when rows
 *     are actually appended, so a skipped/empty run can never mask a later
 *     real change.
 * The _Portfolio_Action_Log WARN in 18_Decision_Diagnostics v1.3.0 clears on
 * the first refreshPortfolioDecision run after this paste.
 *
 * FUNCTIONS: all 69 v1.5.8 functions carried verbatim; TEN added
 * (_myPortfolioLedgerMap_, _myPortfolioLedgerSeed_, pdActLogMode_,
 * pdActLogToday_, pdActLogSignature_, pdActLogRowFromAction_,
 * pdActLogStateLoad_, pdActLogStateSave_, pdActLogSheet_,
 * pdAppendActionLog_) = 79. SIX bodies extended (_myPortfolioSeedManual-
 * Inputs_, _myPortfolioReseedInputsAfterRefresh_, _myPortfolioCostBasis-
 * Symbols_, pdCollectHoldings_, refreshPortfolioDecision, pdSelfTest).
 * FIVE constants added (PD_ACTLOG_*).
 * Aligned with: 16_Decision_Top10.gs v1.3.1, 21_Portfolio_Ledger.gs v1.0.0,
 * 18_Decision_Diagnostics.gs v1.3.0, 14_Portfolio_PnL.gs v2.4.0 (seed path
 * retirement pending there), portfolio_actions v1.0.5, route v4.11.0.
 *
 * OPERATIONAL: paste AFTER 21_Portfolio_Ledger.gs is live — this file
 * PREFERS its feeder (with only 14 present, behaviour is unchanged from
 * v1.5.8; with neither, seeding skips honestly). No build step needed —
 * the log sheet self-creates / self-heals on first use. Expected first
 * 'Refresh Portfolio Decision' against the current book (1 ADD + 1 TRIM +
 * 7 HOLD): status line ends '… | ActLog: +2 (7 HOLD skipped)', and
 * 18_Decision_Diagnostics' LOGS WARN for _Portfolio_Action_Log flips to
 * PASS on its next run. Then DELETE 17_Selection_Log.gs (its menu items,
 * triggers and file) — its manual-run wrapper writes this same sheet and
 * would double-log every manual refresh.
 *
 * v1.5.8 MAIN CHANGES  (PROPOSAL-PALETTE RESKIN of the Portfolio_Decision
 *                       cockpit — PRESENTATION ONLY; ALL v1.5.7 logic carried
 *                       verbatim, zero regressions, §8 honored)
 * ---------------------------------------------------------------
 * Restyles the 'Portfolio_Decision' sheet to the approved TFB_Final_Proposal
 * navy/gold cockpit palette so it matches 16_Decision_Top10.gs (Top 10
 * cockpit, delivered v1.1.0) and the rest of the reskin. This is the PD_*
 * section ONLY — the 122-column My_Portfolio engine page above is untouched.
 * NOTHING about behaviour changes: no schema, no payload field, no column
 * count (ACTIONS stay 26 / PD_LAST_COL 26), no sizing, no action/gate/sort
 * logic, no verdict mapping. Only fill/font colours, a gold title rule, the
 * version marker and this block change. All 69 functions are carried verbatim.
 * PALETTE (from TFB_Final_Proposal 'Portfolio Evaluation' sheet):
 *   - brand navy  #1F3A5F  -> title banner + CONTROL PANEL / KPIs / section
 *                             banners + every column-header row (white text)
 *   - light tint  #EEF2F7  -> KPI tiles + control-panel labels (navy text)
 *   - body zebra  #F5F7FA  (was #FAFAFA)
 *   - border      #D6DEE8  (was #E0E0E0)
 *   - ink         #1A2433  -> table body text
 *   - muted       #6B7280  -> status / footer / labels (was #5F6368)
 *   - gold        #C8A04B  -> title bottom-rule accent ONLY (not a data column)
 *   - verdicts    ADD green #146C43/#E6F4EA, TRIM amber #9A6700/#FFF3CD,
 *                 EXIT red #B3261E/#FBE4E2, BLOCK muted #5B6470/#ECEEF1
 *   - operator    blue #1A57C2 on #E8F0FE
 * pdColorActions_ maps ADD/TRIM/EXIT/BLOCK onto the VERDICT_* tokens, so it
 * auto-adopts the new verdict colours with no change to its own code. The
 * design-token named range (TFB_DESIGN_TOKENS) publishes COLOR_* keys, which
 * the renderers never read (they read HEADER / VERDICT_* / OPERATOR_INPUT), so
 * recolouring the PD_FALLBACK_TOKENS map reskins immediately on the next
 * Build + Refresh — the schema contract is never reopened.
 * OPERATIONAL: paste + Save, then run 'Build Portfolio Decision Layout' ONCE
 * (restyles the fixed title / control panel / KPI band), then 'Refresh
 * Portfolio Decision' (restyles the dynamic ACTIONS / SECTOR / ALERTS zones
 * every run). Order matters. Portfolio_Decision reads My_Portfolio, so refresh
 * My_Portfolio first.
 *
 * v1.5.7 MAIN CHANGES  (ENGINE ROI % COLUMN on Portfolio_Decision — single
 *                       additive column; ALL v1.5.6 logic carried verbatim,
 *                       zero regressions)
 * ---------------------------------------------------------------
 * The Portfolio_Decision ACTIONS grid gains one column, 'Engine ROI %', placed
 * immediately after the existing 'ROI %'. They are DIFFERENT measures, shown
 * side by side and never substituted:
 *   - 'ROI %' (roi_pct) is the holding's VALUATION upside the action engine
 *     already surfaces.
 *   - 'Engine ROI %' (engine_roi_pct) is the engine's honest 12-month forecast
 *     return, emitted per action row by portfolio_actions. It is already in
 *     percent units (same scale as ROI %), so it renders with PD_FMT_PCT.
 * SINGLE MASTER SWITCH: portfolio_actions only populates engine_roi_pct when
 * the backend env flag TFB_PF_ENGINE_ROI_DISPLAY=1 (portfolio_actions v1.0.1+).
 * With the flag OFF the field is absent and pdCell_ renders the cell blank — so
 * the column is inert (header shows, cells empty) until the flag is set on
 * Render. There is deliberately NO separate GAS flag.
 * CHANGES (render-only; §8 honored — no action/sizing logic added):
 *   1. PD_ACTION_HEADERS: 'Engine ROI %' inserted after 'ROI %' (25 -> 26).
 *   2. pdActionToRow_: pdCell_(a.engine_roi_pct) emitted after a.roi_pct.
 *   3. PD_LAST_COL 25 -> 26; the ACTIONS format map shifts the post-ROI%
 *      columns by one (col 22 Engine ROI % = PD_FMT_PCT). All PD_LAST_COL-
 *      driven merges, column widths, and the advisor-note wrap auto-follow.
 * The SECTOR SUMMARY and ALERTS tables are unchanged. No change to holdings
 * collection, the cost-basis override, KPIs, the control panel, or any
 * My_Portfolio 115/122 page logic. Every other byte carried verbatim from
 * v1.5.6.
 *
 * v1.5.6 MAIN CHANGES  (HIDE UNHELD/TARGET-ONLY SYMBOLS — single fix; ALL v1.5.5
 *                       logic carried verbatim, zero regressions)
 * ---------------------------------------------------------------
 * SYMPTOM: My_Portfolio and My_Portfolio_Decision show unrelated symbols (e.g.
 * the configured target-allocation tickers) as BLOCK / "missing quantity" even
 * though they are not held. ROOT CAUSE: the symbol universe is the UNION of the
 * page working list and the cost-basis symbols (v1.5.3); a ticker listed in the
 * working set but never bought has no cost-basis row -> no quantity -> BLOCK.
 * FIX: new module flag MY_PORTFOLIO_HIDE_UNHELD_ (default true) restricts the
 * universe to symbols that actually have a position in _Portfolio_CostBasis via
 * the new helper _filterToHeldSymbols_. The filter runs ONLY when cost-basis is
 * non-empty, so the v1.5.1 WIPE-GUARD still holds (a transient empty read can
 * never blank the page). Because both pages derive from the same written sheet,
 * this clears the stray BLOCK rows from BOTH. Set the flag to false to restore
 * the v1.5.3 union behavior. NOTE: this does not touch P&L — an incorrect P&L is
 * an input/data issue in _Portfolio_CostBasis (e.g. a wrong Buy Price), not a
 * symbol-universe issue.
 *
 * v1.5.5 MAIN CHANGES  (POST-REFRESH DISPLAY RE-SEED — single fix; ALL v1.5.4
 *                       logic carried verbatim, zero regressions)
 * ---------------------------------------------------------------
 * SYMPTOM: after a My_Portfolio refresh, the page's own Position Qty / Avg Cost
 * cells (canonical cols 75/76) are BLANK — so the per-row economics look empty
 * on My_Portfolio itself, even though the decision page is correct. ROOT CAUSE
 * (documented since v1.5.4): the cost-basis seed writes those manual inputs
 * BEFORE refresh, the engine reads them and computes the position math, but the
 * engine does NOT preserve Position Qty / Avg Cost on write-back, so the two
 * input cells are blanked by the time the refresh returns.
 *
 * FIX: a guarded POST-refresh re-seed. After refresh (and validation), this file
 * re-runs 14_Portfolio_PnL.gs's existing seedPortfolioInputsFromCostBasis_ to
 * restore Position Qty / Avg Cost / Buy Date / Target Weight % onto the page for
 * DISPLAY. This is SAFE: it writes ONLY the manual-input columns (exactly the
 * same cells the existing pre-refresh seed writes) — it never touches an
 * engine-output column, never changes width, is sort-safe (the seeder re-joins
 * on Symbol), and is idempotent. New entry point: _myPortfolioReseedInputsAfter-
 * Refresh_ (called from _myPortfolioRunOptionalPostProcessors_, BEFORE the
 * validation pass so the page is validated in its final displayed state).
 * Default-ON; disable per-call with options.reseedAfterRefresh === false. It is
 * a safe no-op when 14_Portfolio_PnL.gs is absent (typeof-guarded). No other
 * change from v1.5.4.
 *
 * BOUNDARY (read this): the re-seed restores the INPUT columns (Position Qty /
 * Avg Cost / Buy Date / Target Weight %). If Position Value / Unrealized P&L
 * (engine-COMPUTED columns) ALSO show blank after a refresh, that means the
 * engine is not persisting the computed position math — and the complete fix is
 * a small backend change (add Position Qty / Avg Cost to data_engine_v2's
 * manual-preserve whitelist). This file deliberately does NOT write any
 * engine-output column: that path was retired in 14_Portfolio_PnL.gs v2.0.0
 * because it corrupted the 122-column contract.
 *
 * v1.5.4 MAIN CHANGES  (DECISION READS COST BASIS DIRECTLY — single fix; ALL
 *                       v1.5.3 logic carried verbatim, zero regressions)
 * ---------------------------------------------------------------
 * SYMPTOM: every holding on Portfolio_Decision returned BLOCK with
 * "Data gate: missing quantity". The backend RECEIVED the holdings
 * (status holdings=13) and processed them — it was not a payload/key
 * rejection — but Quantity and Avg Cost arrived empty, because the manual
 * Position Qty / Avg Cost cells on My_Portfolio were blank at read time. The
 * cost-basis seed writes them pre-refresh, but the engine refresh does not
 * preserve those two canonical columns, so they are blank again by the time
 * the decision page reads My_Portfolio. (Adding snake_case key aliases does
 * nothing here: the value is absent, not mis-keyed.)
 *
 * FIX: pdCollectHoldings_ now reads Quantity + cost DIRECTLY from
 * _Portfolio_CostBasis (via readCostBasisMap_, typeof-guarded) and OVERRIDES
 * whatever My_Portfolio holds for those fields when the cost-basis row supplies
 * them. The decision POST therefore carries qty + cost from the durable source
 * regardless of the seed/preserve hop. Cost is sent under BOTH 'Buy Price' (the
 * proven backend key) and 'Avg Cost'. The status line reports how many rows got
 * qty/cost from cost basis. This fixes ONLY the decision layer; My_Portfolio's
 * own position-math columns stay blank until the engine preserves Position Qty /
 * Avg Cost on refresh (a separate, backend change). No other change from v1.5.3.
 *
 * Aligned with — current 122 investment reliability contract
 *   (My_Portfolio = canonical 115 + 7 engine-native decision columns;
 *    Top_10_Investments = decision cockpit, 16_Decision_Top10.gs)
 * - 00_Config.gs        v1.12.6
 * - 01_Menu.gs          v2.10.0
 * - 03_Schema.gs        v2.7.0
 * - 04_Format.gs        v2.14.0
 * - 05_Refresh.gs       v1.12.0
 * - 06_Market_Leaders.gs v1.6.0
 * - 07_Global_Markets.gs v1.7.1
 * - 08_Commodities_FX.gs v1.3.0
 * - 09_Mutual_Funds.gs  v1.4.0
 * - 11_SpecialPages.gs  v1.8.4
 * - 14_Portfolio_PnL.gs v2.1.1
 * - 99_Data_Audit.gs    v1.4.0
 * - 99_Diag.gs          v2.4.0
 *
 * v1.5.3 MAIN CHANGES  (COST-BASIS UNIVERSE UNION — single fix; ALL v1.5.2
 *                       logic carried verbatim, zero regressions)
 * ---------------------------------------------------------------
 * SYMPTOM: a holding ADDED to _Portfolio_CostBasis did not appear on
 * My_Portfolio (and therefore not on Portfolio_Decision). ROOT CAUSE: the
 * cost-basis seeder (14_Portfolio_PnL seedPortfolioInputsFromCostBasis_)
 * JOINS cost basis onto rows that ALREADY EXIST on My_Portfolio — it walks
 * the existing My_Portfolio symbols and fills each from cost basis. It never
 * CREATES a row. And getMyPortfolioSymbols_ only consulted _Portfolio_CostBasis
 * when the page working list was EMPTY (the v1.5.1 wipe-guard fallback). So a
 * brand-new cost-basis symbol that was not already in the working list got no
 * My_Portfolio row, nothing to seed, and never showed downstream.
 *
 * FIX: getMyPortfolioSymbols_ now returns the UNION of the page working list
 * and the _Portfolio_CostBasis symbols (de-duplicated, normalized). Adding a
 * holding to _Portfolio_CostBasis now gives it a My_Portfolio row on the next
 * refresh — which then seeds (Position Qty / Avg Cost / Buy Date / Target
 * Weight %), the engine computes position math + weights, and the decision
 * layer renders it. The v1.5.1 wipe-guard still holds: when BOTH the working
 * list and cost basis are empty, the refresh entry points abort rather than
 * fall back to default symbols. No other change from v1.5.2.
 *
 * NOTE (operational): the seed runs as a PRE-REFRESH step, so editing
 * _Portfolio_CostBasis only takes effect on the NEXT My_Portfolio refresh.
 * Edit cost basis, then refresh My_Portfolio, then refresh Portfolio_Decision.
 *
 * v1.5.2 MAIN CHANGES  (COST-KEY FIX — single fix; ALL v1.5.1 logic carried
 *                       verbatim, zero regressions)
 * ---------------------------------------------------------------
 * The decision-layer holdings POST sent the average-cost value under the
 * JSON key 'Avg Cost'. But the backend action engine
 * (core/analysis/portfolio_actions v1.0.0) is proven against the key
 * 'Buy Price' — that is the key its own acceptance test feeds and the key
 * routes/advanced_analysis.py v4.8.0 documents ("Quantity and Buy Price").
 * opportunity_builder (to which portfolio_actions delegates row
 * normalization) carries NO cost/quantity alias at all, so the cost parse is
 * portfolio_actions' own code and the only confirmed key there is 'Buy Price'.
 * If that parser does not also accept 'Avg Cost', every holding POSTed cost
 * basis under a key the engine ignores -> P&L returns None -> the exact bug #2
 * (cost basis never reaching the compute layer) reappears, this time as a
 * field-name mismatch.
 *
 * FIX: PD_HOLDING_FIELDS now emits the average-cost value under BOTH
 * 'Buy Price' (the proven/documented key) AND 'Avg Cost' (back-compat),
 * reading the identical My_Portfolio column for each. Both keys carry the
 * same value, so whichever alias the parser reads, cost basis arrives;
 * sending an extra recognized-or-ignored key is harmless to a tolerant
 * builder. No other change from v1.5.1.
 *
 * v1.5.1 MAIN CHANGES  (WIPE-GUARD — incident fix, 2026-06-12)
 * ---------------------------------------------------------------
 * INCIDENT: a My_Portfolio refresh ran while the page's working symbol
 * list was empty. getMyPortfolioSymbols_() fell back to
 * getDefaultSymbols('My_Portfolio') — the generic 3-symbol sample list —
 * and the symbol-keyed writer rewrote the page to that universe,
 * REPLACING all real holdings (inputs survived only because
 * _Portfolio_CostBasis is the durable home).
 *
 * FIX (defaults are NEVER a sane fallback for a portfolio page):
 * 1. getMyPortfolioSymbols_(): empty working list now falls back to the
 *    symbols in _Portfolio_CostBasis (via 14_Portfolio_PnL
 *    readCostBasisMap_ when present, else a local direct read). The
 *    getDefaultSymbols fallback is REMOVED for this page. Had this been
 *    in place, today's refresh would have self-healed from cost basis.
 * 2. refreshMyPortfolio_ / refreshMyPortfolioInBatches_: if the resolved
 *    symbol list is STILL empty (working list and cost basis both empty),
 *    the refresh ABORTS with { ok:false, aborted:true,
 *    reason:'no_symbols' } and a clear operator message — it never fires
 *    a request that would let any fallback universe replace holdings.
 * 3. Everything else carried verbatim from v1.5.0 (+2 helper functions:
 *    _myPortfolioCostBasisSymbols_, _myPortfolioAbortNoSymbols_).
 *
 * v1.5.0 MAIN CHANGES  (Plan v5.0 P6 / milestone M2 — Portfolio_Decision page)
 * --------------------------------------------------------------------------
 * 1. NEW DECISION LAYER (additive — ALL v1.4.0 logic carried verbatim, zero
 *    regressions). The 122-column My_Portfolio page is unchanged and remains
 *    the engine-enriched holdings source. v1.5.0 adds a separate
 *    'Portfolio_Decision' sheet rendered from the backend action engine:
 *      core/analysis/portfolio_actions.py v1.0.0 (P5) via
 *      POST /sheet-rows/portfolio-actions (routes/advanced_analysis.py
 *      v4.8.0 [PF-ADD], P5b).
 *    Per holding: one L3 action (ADD/HOLD/TRIM/EXIT/BLOCK), SAR sizing under
 *    the L7 funding identity (Target-Cash floor, mode-aware TRIM/EXIT
 *    proceeds, funds_from labels), L8 one-sentence advisor notes, sector
 *    summary, and alerts. This file ONLY collects inputs and renders the
 *    payload — no action/gate/sizing logic is re-implemented in GAS (§8).
 *
 * 2. HOLDINGS POOL (§5 GAS-pool pattern, same as 16_Decision_Top10.gs):
 *    refreshPortfolioDecision() reads the refreshed My_Portfolio rows through
 *    the existing v1.4.0 header machinery (getHeaderMapMyPortfolio_ /
 *    myPortfolioResolveHeaderColumn_) and POSTs ~20 fields per holding.
 *    'Position Qty' is sent as 'Quantity' and the average cost is sent as
 *    BOTH 'Buy Price' (proven key, v1.5.2) and 'Avg Cost' — the keys the
 *    action engine's cost-basis parser consumes — so the Option-A seeded
 *    inputs now reach the decision compute layer end-to-end.
 *    Analyst-target headers only are mapped to 'Target Price' (engine
 *    'Forecast Price 12M' is intentionally excluded — L5 double-count guard).
 *
 * 3. CONTROL PANEL: the 7 §3.2 'PF: *' labels verbatim (defaults re-seeded
 *    from _Lists_Config TFB_PANEL_DEFAULTS; operator-blue per L14), sent as
 *    criteria keys verbatim — the route's _PF_CONTROLS_ALIASES maps them.
 *    FX rates are read from TFB_FX_LOOKUP (backend never reads the sheet).
 *
 * 4. NEW ENTRY POINTS (wire into 01_Menu.gs; no onOpen here):
 *      buildPortfolioDecisionLayout()  one-time/repair: panel + formats
 *      refreshPortfolioDecision()      collect -> POST -> render
 *      pdSelfTest()                    config/named-range/mapping dry checks
 *      pdInstallCaptureWatcher()       v1.5.12: 5-min IBKR capture watcher
 *      pdRemoveCaptureWatcher()        v1.5.12: remove that trigger
 *    Honest empties per L13; §3.4 design tokens with hardcoded fallbacks;
 *    breakApart() guards before every merged-zone rewrite.
 *
 * v1.4.0 MAIN CHANGES  (engine-native portfolio decision layer — "Option A")
 * --------------------------------------------------------------------------
 * 1. EXPECTED WIDTH 115 -> 122. My_Portfolio now carries the 7 engine-native
 *    decision columns appended after Block Reason (cols 116-122), matching
 *    data_engine_v2 v5.80.0 + schema_registry v2.14.0 + 00_Config.gs v1.12.3:
 *      Buy Date | Target Weight % | Actual Weight % | Weight Gap |
 *      Rebalance Action | Investor Decision | User Notes
 *    Validation / diagnostics / sort / layout inference are all 122-aware,
 *    so a correctly-refreshed sheet no longer trips a width WARN.
 *
 * 2. OWNERSHIP: the ENGINE owns the decision math. Actual Weight %, Weight Gap,
 *    Rebalance Action and Investor Decision are computed cross-sectionally by
 *    data_engine_v2 _compute_portfolio_fields() on every refresh. Buy Date,
 *    Target Weight % and User Notes are MANUAL inputs: the engine reads them
 *    from the sheet (RowsReader external-rows path) and preserves them (they
 *    are NOT in the live-overwrite whitelist), so they survive every refresh.
 *
 * 3. INPUT FEED (Option A): the engine computes weights only when the manual
 *    inputs (Position Qty, Avg Cost, Buy Date, Target Weight %) are present on
 *    the sheet. refreshMyPortfolio_/refreshMyPortfolioInBatches_ now call a
 *    guarded pre-refresh seeder (_myPortfolioSeedManualInputs_) that, when
 *    14_Portfolio_PnL.gs v2.0.0+ is present, copies those inputs from the
 *    _Portfolio_CostBasis sheet onto My_Portfolio BEFORE the engine reads it.
 *    The hook is a no-op (safe) when the feed module is absent, and can be
 *    disabled per-call with options.seedInputs === false.
 *
 * 4. New awareness surface: MY_PORTFOLIO_PORTFOLIO_DECISION_HEADERS_ (the 7
 *    new headers), decision-coverage helpers, and a richer layout label
 *    ('full_122_investment_schema'). All v1.3.0 logic is carried verbatim.
 *
 * v1.3.0 MAIN CHANGES
 * -------------------
 * 1. Updates My_Portfolio from the old v1.2.2 dependency chain
 *    to the current 115-column main-page contract.
 *
 * 2. Adds explicit investment-gate header tracking:
 *      Forecast Source
 *      Data Quality Score
 *      Forecast Reliability Score
 *      Provider/Engine Conflict
 *      Conflict Type
 *      Final Decision Basis
 *      Investability Status
 *      Final Action
 *      Block Reason
 *
 * 3. Uses the current 05_Refresh validators when available:
 *      validateExpectedRefreshWidth_
 *      validatePostRefreshIntegrity_
 *    This keeps My_Portfolio aligned with the same validation layer
 *    used by Market_Leaders, Global_Markets, Commodities_FX, and
 *    Top_10_Investments.
 *
 * 4. Removes the duplicate shared dispatcher manageSymbolsForPage_().
 *    That dispatcher must live only in the central menu/special-pages
 *    layer to avoid Apps Script global-namespace overwrites. This file
 *    keeps only manageMyPortfolioSymbols_().
 *
 * 5. Keeps the useful existing logic:
 *      - build / refresh / batch refresh wrappers
 *      - selected-row refresh wrapper
 *      - portfolio-specific preserve and sort logic
 *      - symbol normalization
 *      - header diagnostics
 *
 * 6. Adds debugMyPortfolioInvestmentGate_(symbol) for a direct
 *    row-level check of the current investment-gate fields.
 */

'use strict';

/* =========================================================
 * Top-level identifiers
 * ========================================================= */

var MY_PORTFOLIO_PAGE_ = SHEET_NAMES.MY_PORTFOLIO;
var MY_PORTFOLIO_EXPECTED_COLUMNS_ = 122;

/* v1.5.6 HIDE-UNHELD: when true, the My_Portfolio symbol universe is restricted
 * to symbols that actually have a position in _Portfolio_CostBasis. This drops
 * "target-only" / watch symbols (present in the page working list but never
 * bought, hence no quantity) so they no longer appear as BLOCK ("missing
 * quantity") rows on My_Portfolio or My_Portfolio_Decision. The filter is
 * applied ONLY when cost-basis has at least one symbol, so a transient
 * cost-basis read failure can never wipe the page (the v1.5.1 WIPE-GUARD intent
 * is preserved). Set to false to restore the v1.5.3 working+cost-basis union. */
var MY_PORTFOLIO_HIDE_UNHELD_ = true;

var MY_PORTFOLIO_REQUIRED_BUSINESS_HEADERS_ = Object.freeze([
  'Symbol',
  'Name',
  'Asset Class',
  'Exchange',
  'Currency',
  'Country',
  'Current Price',
  'Position Qty',
  'Avg Cost',
  'Position Cost',
  'Position Value',
  'Unrealized P/L',
  'Unrealized P/L %',
  'Percent Change',
  'Opportunity Score',
  'Overall Score',
  'Rank (Overall)',
  'Recommendation',
  'Recommendation Detail',
  'Recommendation Reason',
  'Data Provider',
  'Last Updated (Riyadh)',
  'Warnings'
]);

var MY_PORTFOLIO_INVESTMENT_GATE_HEADERS_ = Object.freeze([
  'Forecast Source',
  'Data Quality Score',
  'Forecast Reliability Score',
  'Provider/Engine Conflict',
  'Conflict Type',
  'Final Decision Basis',
  'Investability Status',
  'Final Action',
  'Block Reason'
]);

/*
 * v1.4.0: the 7 engine-native portfolio decision columns (cols 116-122),
 * appended after the canonical 115. Mirrors data_engine_v2 v5.80.0
 * MY_PORTFOLIO_EXTRA_HEADERS and 00_Config.gs v1.12.3. Header order is the
 * contract — do not reorder.
 */
var MY_PORTFOLIO_PORTFOLIO_DECISION_HEADERS_ = Object.freeze([
  'Buy Date',
  'Target Weight %',
  'Actual Weight %',
  'Weight Gap',
  'Rebalance Action',
  'Investor Decision',
  'User Notes'
]);

/*
 * v1.4.0: the manual-input columns the engine reads from the sheet and never
 * overwrites (preserved across refresh). These are what the Option-A cost-basis
 * feed seeds so the engine can compute the weight columns. Two of them live in
 * the canonical position block (Position Qty / Avg Cost, cols 75-76); the rest
 * are in the new decision block.
 */
var MY_PORTFOLIO_MANUAL_INPUT_HEADERS_ = Object.freeze([
  'Position Qty',
  'Avg Cost',
  'Buy Date',
  'Target Weight %',
  'User Notes'
]);

/* =========================================================
 * Public page module entry points
 * ========================================================= */

function buildMyPortfolio_() {
  return buildPage_(MY_PORTFOLIO_PAGE_);
}

function refreshMyPortfolio_(options) {
  options = options || {};

  _myPortfolioSeedManualInputs_(options);

  var symbols = normalizeMyPortfolioSymbols_(
    options.symbols && options.symbols.length
      ? options.symbols
      : getMyPortfolioSymbols_()
  );

  /* v1.5.1 WIPE-GUARD: never fire a refresh without holdings symbols. */
  if (!symbols.length) {
    return _myPortfolioAbortNoSymbols_();
  }

  var payloadOverrides = {
    symbols: symbols,
    tickers: symbols,
    direct_symbols: symbols
  };

  if (options.limit) {
    payloadOverrides.limit = options.limit;
  }

  if (options.mode) {
    payloadOverrides.mode = options.mode;
  }

  var refreshOpts = {
    payloadOverrides: payloadOverrides,
    applyFormat: options.applyFormat !== false,
    applySort: options.applySort !== false,
    allowAutoBatch: options.allowAutoBatch !== false
  };

  if (options.forceHeaders === true) {
    refreshOpts.forceHeaders = true;
  }

  if (options.forceHeaders === false) {
    refreshOpts.forceHeaders = false;
  }

  if (options.legacyPath === true) {
    refreshOpts.legacyPath = true;
  }

  var result = refreshPage_(MY_PORTFOLIO_PAGE_, refreshOpts);
  result = appendMyPortfolioFallbackWarning_(result);

  if (!result || result.paused || result.partial) {
    return result;
  }

  result = _myPortfolioRunOptionalPostProcessors_(result, options);
  return result;
}

function refreshMyPortfolioSelectedRow_(options) {
  options = options || {};
  var result = refreshSelectedRow_(MY_PORTFOLIO_PAGE_, options);
  result = _myPortfolioRunOptionalPostProcessors_(result, {
    skipValidation: false,
    reseedAfterRefresh: options.reseedAfterRefresh
  });
  return result;
}

function refreshMyPortfolioInBatches_(options) {
  options = options || {};

  _myPortfolioSeedManualInputs_(options);

  var symbols = normalizeMyPortfolioSymbols_(
    options.symbols && options.symbols.length
      ? options.symbols
      : getMyPortfolioSymbols_()
  );

  /* v1.5.1 WIPE-GUARD: never fire a batch refresh without holdings symbols. */
  if (!symbols.length) {
    return _myPortfolioAbortNoSymbols_();
  }

  var payloadOverrides = {
    symbols: symbols,
    tickers: symbols,
    direct_symbols: symbols,
    mode: options.mode || getDefaultMode()
  };

  if (options.limit) {
    payloadOverrides.limit = options.limit;
  }

  var batchOpts = {
    batchSize: options.batchSize || REFRESH_BATCH_SIZE_DEFAULT_,
    payloadOverrides: payloadOverrides,
    applyFormat: options.applyFormat !== false,
    applySort: options.applySort !== false
  };

  if (options.forceHeaders === true) {
    batchOpts.forceHeaders = true;
  }

  if (options.forceHeaders === false) {
    batchOpts.forceHeaders = false;
  }

  if (options.legacyPath === true) {
    batchOpts.legacyPath = true;
  }

  var result = refreshPageInBatches_(MY_PORTFOLIO_PAGE_, batchOpts);
  result = appendMyPortfolioFallbackWarning_(result);

  if (!result || result.paused || result.partial) {
    return result;
  }

  result = _myPortfolioRunOptionalPostProcessors_(result, options);
  return result;
}

function validateMyPortfolio_() {
  var page = getPageConfig(MY_PORTFOLIO_PAGE_);
  var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var rowCount = Math.max(0, sheet.getLastRow() - 1);
  var headerMap = getHeaderMapMyPortfolio_(headers);

  var expectedWidth = Number(page.expectedColumnCount || MY_PORTFOLIO_EXPECTED_COLUMNS_);
  var preserveColumns = getMyPortfolioPreserveColumns_() || [];
  var missingBusinessHeaders = getMissingMyPortfolioBusinessHeaders_(headerMap);
  var missingPreserveColumns = preserveColumns.filter(function (h) {
    return !myPortfolioResolveHeaderColumn_(headerMap, h);
  });
  var missingGateHeaders = getMissingMyPortfolioInvestmentGateHeaders_(headerMap);
  var missingDecisionHeaders = getMissingMyPortfolioDecisionHeaders_(headerMap);
  var inferredLayout = inferMyPortfolioLayout_(headerMap);

  var strictResult = null;
  var mappingResult = null;
  var widthValidation = null;
  var postRefreshValidation = null;

  try {
    strictResult = validatePage_(MY_PORTFOLIO_PAGE_);
  } catch (e) {
    strictResult = {
      ok: false,
      error: e && e.message ? e.message : String(e),
      missingHeaders: [],
      extraHeaders: [],
      missingRequiredKeys: [],
      unmappedHeaders: []
    };
  }

  if (strictResult && strictResult.mappingModeUsed) {
    mappingResult = {
      ok: (strictResult.unmappedHeaders || []).length === 0,
      pageName: strictResult.pageName || MY_PORTFOLIO_PAGE_,
      unmapped: (strictResult.unmappedHeaders || []).slice(),
      backendNew: [],
      counts: {
        total: strictResult.actualHeadersCount || headers.length,
        mapped: Math.max(0, (strictResult.actualHeadersCount || headers.length) -
          (strictResult.unmappedHeaders || []).length),
        unmapped: (strictResult.unmappedHeaders || []).length,
        userOwned: 0,
        backendNew: 0
      }
    };
  }

  if (typeof validateExpectedRefreshWidth_ === 'function') {
    try {
      widthValidation = validateExpectedRefreshWidth_(MY_PORTFOLIO_PAGE_, sheet);
    } catch (e1) {
      widthValidation = {
        ok: false,
        warnings: ['Width validation failed: ' + (e1 && e1.message ? e1.message : String(e1))]
      };
    }
  } else {
    widthValidation = {
      ok: expectedWidth <= 0 || headers.length === expectedWidth,
      expected: expectedWidth,
      actual: headers.length,
      warnings: headers.length === expectedWidth
        ? []
        : ['Width mismatch: expected ' + expectedWidth + ', actual ' + headers.length]
    };
  }

  if (typeof validatePostRefreshIntegrity_ === 'function') {
    try {
      postRefreshValidation = validatePostRefreshIntegrity_(MY_PORTFOLIO_PAGE_, sheet, {
        expectedSymbolCount: getMyPortfolioSymbols_().length
      });
    } catch (e2) {
      postRefreshValidation = {
        ok: false,
        warnings: ['Post-refresh validation failed: ' + (e2 && e2.message ? e2.message : String(e2))]
      };
    }
  } else {
    postRefreshValidation = validateMyPortfolioGateLocally_(sheet, headers);
  }

  var strictOk = !strictResult || strictResult.ok !== false;
  var mappingOk = !mappingResult || mappingResult.ok !== false;
  var widthOk = !widthValidation || widthValidation.ok !== false;
  var postOk = !postRefreshValidation || postRefreshValidation.ok !== false;

  var ok = strictOk && mappingOk && widthOk && postOk &&
    headers.length === expectedWidth &&
    missingBusinessHeaders.length === 0 &&
    missingPreserveColumns.length === 0 &&
    missingGateHeaders.length === 0 &&
    missingDecisionHeaders.length === 0;

  var warningsList = []
    .concat(missingBusinessHeaders.map(function (h) { return 'Missing business header: ' + h; }))
    .concat(missingPreserveColumns.map(function (h) { return 'Missing preserve header: ' + h; }))
    .concat(missingGateHeaders.map(function (h) { return 'Missing gate header: ' + h; }))
    .concat(missingDecisionHeaders.map(function (h) { return 'Missing decision header: ' + h; }))
    .concat(strictResult && strictResult.missingHeaders ? strictResult.missingHeaders : [])
    .concat(strictResult && strictResult.extraHeaders ? strictResult.extraHeaders : [])
    .concat(strictResult && strictResult.missingRequiredKeys ? strictResult.missingRequiredKeys : [])
    .concat(strictResult && strictResult.unmappedHeaders ? strictResult.unmappedHeaders : [])
    .concat(widthValidation && widthValidation.warnings ? widthValidation.warnings : [])
    .concat(postRefreshValidation && postRefreshValidation.warnings ? postRefreshValidation.warnings : []);

  warningsList = myPortfolioUniqueStrings_(warningsList);

  var enrichedResult = {
    ok: ok,
    pageName: MY_PORTFOLIO_PAGE_,
    expectedColumnCount: expectedWidth,
    actualHeadersCount: headers.length,
    rowCount: rowCount,
    inferredLayout: inferredLayout,
    missingBusinessHeaders: missingBusinessHeaders,
    missingPreserveColumns: missingPreserveColumns,
    preserveColumnCount: preserveColumns.length,
    missingGateHeaders: missingGateHeaders,
    missingDecisionHeaders: missingDecisionHeaders,
    missingHeaders: strictResult.missingHeaders || [],
    extraHeaders: strictResult.extraHeaders || [],
    orderMatches: !!strictResult.orderMatches,
    missingRequiredKeys: strictResult.missingRequiredKeys || [],
    strictResult: strictResult,
    mappingResult: mappingResult,
    widthValidation: widthValidation,
    postRefreshValidation: postRefreshValidation,
    gateCoverage: getMyPortfolioInvestmentGateCoverage_(headerMap),
    decisionCoverage: getMyPortfolioDecisionCoverage_(headerMap),
    strictApprovedRows: getMyPortfolioStrictApprovedRows_(),
    validationMode: mappingResult ? 'header-map' : 'strict-positional'
  };

  logRun_(
    enrichedResult.ok ? 'INFO' : 'WARN',
    'validateMyPortfolio',
    MY_PORTFOLIO_PAGE_,
    enrichedResult.ok
      ? 'My_Portfolio validation passed as full 122-column investment page.'
      : 'My_Portfolio validation found issues.',
    {
      status: enrichedResult.ok ? 'PASS' : 'WARN',
      details: {
        ok: enrichedResult.ok,
        validationMode: enrichedResult.validationMode,
        expectedColumnCount: expectedWidth,
        actualHeadersCount: enrichedResult.actualHeadersCount,
        rowCount: enrichedResult.rowCount,
        inferredLayout: inferredLayout,
        missingBusinessHeaders: missingBusinessHeaders,
        missingPreserveColumns: missingPreserveColumns,
        missingGateHeaders: missingGateHeaders,
        missingDecisionHeaders: missingDecisionHeaders,
        widthValidation: widthValidation,
        postRefreshValidation: postRefreshValidation
      }
    }
  );

  writePageStatus_(MY_PORTFOLIO_PAGE_, {
    status: enrichedResult.ok ? 'VALID' : 'WARN',
    message: enrichedResult.ok
      ? 'My_Portfolio validation passed - full 122-column investment page'
      : 'My_Portfolio validation issues found',
    endpoint: '',
    httpCode: '',
    rows: rowCount,
    columns: headers.length,
    durationMs: '',
    warnings: warningsList
  });

  return enrichedResult;
}

function sortMyPortfolio_() {
  return withScriptLock_(function () {
    var page = getPageConfig(MY_PORTFOLIO_PAGE_);
    var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
    var headers = readCurrentSheetHeaders_(sheet);
    var lastRow = sheet.getLastRow();

    if (lastRow <= 2 || !headers.length) {
      return {
        ok: true,
        pageName: MY_PORTFOLIO_PAGE_,
        skipped: true,
        message: 'No data rows to sort.'
      };
    }

    var headerMap = getHeaderMapMyPortfolio_(headers);
    var sortPlan = resolveMyPortfolioSortPlan_(page, headerMap);

    if (!sortPlan || !sortPlan.column) {
      return {
        ok: true,
        pageName: MY_PORTFOLIO_PAGE_,
        skipped: true,
        message: 'No usable My_Portfolio sort field found.'
      };
    }

    var expectedWidth = Number(page.expectedColumnCount || MY_PORTFOLIO_EXPECTED_COLUMNS_);
    var sortRangeCols = Math.min(
      Math.max(1, headers.length),
      Math.max(1, sheet.getLastColumn())
    );

    if (expectedWidth > 0) {
      sortRangeCols = Math.min(sortRangeCols, expectedWidth);
    }

    if (sortPlan.column > sortRangeCols) {
      sortRangeCols = Math.min(sortPlan.column, sheet.getLastColumn());
    }

    sheet.getRange(2, 1, lastRow - 1, sortRangeCols).sort({
      column: sortPlan.column,
      ascending: sortPlan.ascending
    });

    logRun_(
      'INFO',
      'sortMyPortfolio',
      MY_PORTFOLIO_PAGE_,
      'My_Portfolio sorted successfully.',
      {
        status: 'OK',
        sortField: sortPlan.field,
        ascending: sortPlan.ascending,
        sortRangeCols: sortRangeCols
      }
    );

    writePageStatus_(MY_PORTFOLIO_PAGE_, {
      status: 'SORT_OK',
      message: 'Sorted by ' + sortPlan.field,
      endpoint: '',
      httpCode: '',
      rows: lastRow - 1,
      columns: headers.length,
      durationMs: '',
      warnings: []
    });

    return {
      ok: true,
      pageName: MY_PORTFOLIO_PAGE_,
      sortedBy: sortPlan.field,
      ascending: sortPlan.ascending,
      sortRangeCols: sortRangeCols
    };
  });
}

function manageMyPortfolioSymbols_() {
  var symbols = getMyPortfolioSymbols_();
  var ui = SpreadsheetApp.getUi();

  ui.alert(
    'My Portfolio Symbols',
    symbols.length ? symbols.join(', ') : 'No symbols configured.',
    ui.ButtonSet.OK
  );

  return {
    ok: true,
    pageName: MY_PORTFOLIO_PAGE_,
    symbols: symbols
  };
}

/* =========================================================
 * Optional post-processors
 * ========================================================= */

/*
 * v1.4.0: Option-A input feed hook. The engine computes the portfolio weight
 * columns (Actual Weight %, Weight Gap, Rebalance Action, Investor Decision)
 * only when the manual inputs (Position Qty, Avg Cost, Buy Date, Target
 * Weight %) are already present on the sheet when the engine reads it. This
 * guarded hook seeds those inputs from the _Portfolio_CostBasis sheet via
 * 14_Portfolio_PnL.gs v2.0.0+ (seedPortfolioInputsFromCostBasis_) BEFORE the
 * refresh request fires. It is a safe no-op when that module is absent, and
 * can be disabled per-call with options.seedInputs === false.
 */
function _myPortfolioSeedManualInputs_(options) {
  options = options || {};

  if (options.seedInputs === false) {
    return { ok: true, skipped: true, reason: 'seedInputs disabled by caller' };
  }

  /* v1.5.9 LEDGER-V2: when 21_Portfolio_Ledger.gs is installed, its ACTIVE-
   * lot feeder syncLedgerToPortfolio() OWNS the My_Portfolio input columns
   * (qty aggregated per symbol, weighted avg cost, unheld rows pruned) and is
   * v2-layout native. Prefer it. The 14_Portfolio_PnL seeder below reads the
   * v1 layout (header row 1 / 'Quantity') and silently seeds nothing against
   * a migrated ledger — it remains ONLY as the fallback for 14-only installs.
   * On feeder failure we WARN and stop: falling back to the v1 seeder here
   * would reintroduce the dual-writer this revision removes. */
  var ledgerSeed = _myPortfolioLedgerSeed_('seedMyPortfolioInputs',
      'Seeded My_Portfolio inputs via 21_Portfolio_Ledger syncLedgerToPortfolio (ACTIVE lots) before refresh.');
  if (ledgerSeed) { return ledgerSeed; }

  if (typeof seedPortfolioInputsFromCostBasis_ !== 'function') {
    return {
      ok: true,
      skipped: true,
      reason: 'no input feeder present (21_Portfolio_Ledger syncLedgerToPortfolio or 14_Portfolio_PnL seedPortfolioInputsFromCostBasis_)'
    };
  }

  try {
    var seedResult = seedPortfolioInputsFromCostBasis_() || { ok: true };

    logRun_(
      'INFO',
      'seedMyPortfolioInputs',
      MY_PORTFOLIO_PAGE_,
      'Seeded My_Portfolio manual inputs from _Portfolio_CostBasis before refresh.',
      {
        status: 'OK',
        details: seedResult
      }
    );

    return seedResult;
  } catch (e) {
    logRun_(
      'WARN',
      'seedMyPortfolioInputs',
      MY_PORTFOLIO_PAGE_,
      'Manual-input seeding failed (non-fatal): ' + (e && e.message ? e.message : String(e)),
      {
        status: 'WARN'
      }
    );

    return { ok: false, error: e && e.message ? e.message : String(e) };
  }
}

/*
 * v1.5.5: POST-refresh display re-seed. The engine reads the manual inputs
 * (Position Qty / Avg Cost / Buy Date / Target Weight %) seeded BEFORE refresh,
 * computes the position math, but does NOT preserve those input cells on
 * write-back — so they are blank on the page after the refresh returns. This
 * hook re-runs 14_Portfolio_PnL.gs's seedPortfolioInputsFromCostBasis_ AFTER
 * the refresh to restore them for DISPLAY.
 *
 * SAFE BY CONSTRUCTION: it calls the SAME seeder the pre-refresh hook uses, so
 * it writes ONLY the manual-input columns (sparse: only where _Portfolio_Cost-
 * Basis supplies a value), never an engine-output column, never changes width,
 * and re-joins on Symbol so it is sort-safe. Idempotent. Disable per-call with
 * options.reseedAfterRefresh === false. Safe no-op when 14_Portfolio_PnL.gs is
 * absent (typeof-guarded) or when the seeder throws (caught, logged WARN).
 *
 * NOTE: this restores the INPUT columns only. Engine-COMPUTED columns (Position
 * Value / Unrealized P&L) are owned by the engine; if those are also blank, the
 * engine is not persisting the computed position math and the complete fix is a
 * backend preserve-whitelist change (see the v1.5.5 header BOUNDARY note). This
 * file never writes engine-output columns (retired in 14_Portfolio_PnL v2.0.0).
 */
function _myPortfolioReseedInputsAfterRefresh_(options) {
  options = options || {};

  if (options.reseedAfterRefresh === false) {
    return { ok: true, skipped: true, reason: 'reseedAfterRefresh disabled by caller' };
  }

  /* v1.5.9 LEDGER-V2: same preference as the pre-refresh hook — 21's ACTIVE-
   * lot feeder restores Position Qty / Avg Cost for display (and prunes
   * unheld rows) with v2-native reads; 14's v1-layout seeder is fallback
   * only. On feeder failure: WARN, no v1 fallback (dual-writer guard). */
  var ledgerReseed = _myPortfolioLedgerSeed_('reseedMyPortfolioInputs',
      'Re-seeded My_Portfolio inputs via 21_Portfolio_Ledger syncLedgerToPortfolio after refresh (display restore).');
  if (ledgerReseed) { return ledgerReseed; }

  if (typeof seedPortfolioInputsFromCostBasis_ !== 'function') {
    return {
      ok: true,
      skipped: true,
      reason: 'no input feeder present (21_Portfolio_Ledger syncLedgerToPortfolio or 14_Portfolio_PnL seedPortfolioInputsFromCostBasis_)'
    };
  }

  try {
    var seedResult = seedPortfolioInputsFromCostBasis_() || { ok: true };

    logRun_(
      'INFO',
      'reseedMyPortfolioInputs',
      MY_PORTFOLIO_PAGE_,
      'Re-seeded My_Portfolio manual inputs from _Portfolio_CostBasis after refresh (display restore).',
      {
        status: 'OK',
        details: seedResult
      }
    );

    return seedResult;
  } catch (e) {
    logRun_(
      'WARN',
      'reseedMyPortfolioInputs',
      MY_PORTFOLIO_PAGE_,
      'Post-refresh re-seed failed (non-fatal): ' + (e && e.message ? e.message : String(e)),
      {
        status: 'WARN'
      }
    );

    return { ok: false, error: e && e.message ? e.message : String(e) };
  }
}

function _myPortfolioRunOptionalPostProcessors_(result, options) {
  options = options || {};
  result = result || {};

  /* v1.5.5: restore the manual-input columns (Position Qty / Avg Cost / Buy
   * Date / Target Weight %) that the engine blanks on write-back, so the
   * My_Portfolio page DISPLAYS them. Runs BEFORE validation so the page is
   * validated in its final displayed state. Writes only manual-input columns
   * (never engine-output columns); safe no-op when 14_Portfolio_PnL.gs absent. */
  result.myPortfolioReseed = _myPortfolioReseedInputsAfterRefresh_(options);

  if (options.skipValidation !== true) {
    try {
      result.myPortfolioValidation = validateMyPortfolio_();
    } catch (e) {
      result.warnings = (result.warnings || []).concat([
        'My_Portfolio validation failed: ' + (e && e.message ? e.message : String(e))
      ]);
    }
  }

  return result;
}

function appendMyPortfolioFallbackWarning_(result) {
  if (typeof appendGenericFallbackWarning_ === 'function' && result) {
    return appendGenericFallbackWarning_(MY_PORTFOLIO_PAGE_, result) || result;
  }

  if (!result || !result.endpointUsed) return result;

  var page = getPageConfig(MY_PORTFOLIO_PAGE_);
  var primaryEndpoint = page.primaryEndpoint;

  if (result.endpointUsed === primaryEndpoint) return result;

  var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var fallbackWarnings = myPortfolioUniqueStrings_(
    (result.warnings || []).concat([
      'Fallback endpoint used: ' + result.endpointUsed
    ])
  );

  writePageStatus_(MY_PORTFOLIO_PAGE_, {
    status: result.partial ? 'PARTIAL' : 'SUCCESS',
    message: 'Fallback endpoint used for My_Portfolio: ' + result.endpointUsed,
    endpoint: result.endpointUsed,
    httpCode: '',
    rows: result.rowCount || '',
    columns: headers.length || '',
    durationMs: '',
    warnings: fallbackWarnings
  });

  logRun_(
    'WARN',
    'refreshMyPortfolioFallback',
    MY_PORTFOLIO_PAGE_,
    'Fallback endpoint was used for My_Portfolio: ' + result.endpointUsed,
    {
      status: 'WARN',
      endpoint: result.endpointUsed,
      warnings: fallbackWarnings,
      primaryEndpoint: primaryEndpoint
    }
  );

  result.warnings = fallbackWarnings;
  result.usedFallback = true;
  result.fallbackEndpoint = result.endpointUsed;
  result.primaryEndpoint = primaryEndpoint;

  return result;
}

/* =========================================================
 * Header diagnostic / non-destructive merge entry points
 * ========================================================= */

function mergeMyPortfolioHeaders_(options) {
  if (typeof mergeBackendHeadersIntoSheet_ !== 'function') {
    throw new Error(
      'mergeMyPortfolioHeaders_ requires 03_Schema.gs v2.5.0 or later. '
      + 'Update 03_Schema.gs first, then re-run this command.'
    );
  }

  options = options || {};

  if (options.force !== false) {
    options.force = true;
  }

  return mergeBackendHeadersIntoSheet_(MY_PORTFOLIO_PAGE_, options);
}

function proposeMyPortfolioHeaderUpgrades_() {
  if (typeof proposeHeaderUpgrades_ !== 'function') {
    throw new Error(
      'proposeMyPortfolioHeaderUpgrades_ requires 03_Schema.gs v2.5.0 or later.'
    );
  }

  return proposeHeaderUpgrades_(MY_PORTFOLIO_PAGE_);
}

function diagnoseMyPortfolio_() {
  var page = getPageConfig(MY_PORTFOLIO_PAGE_);
  var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var headerMap = getHeaderMapMyPortfolio_(headers);

  var expectedWidth = Number(page.expectedColumnCount || MY_PORTFOLIO_EXPECTED_COLUMNS_);
  var preserveColumns = getMyPortfolioPreserveColumns_() || [];
  var missingBusinessHeaders = getMissingMyPortfolioBusinessHeaders_(headerMap);
  var missingPreserveColumns = preserveColumns.filter(function (h) {
    return !myPortfolioResolveHeaderColumn_(headerMap, h);
  });
  var missingGateHeaders = getMissingMyPortfolioInvestmentGateHeaders_(headerMap);
  var missingDecisionHeaders = getMissingMyPortfolioDecisionHeaders_(headerMap);
  var symbols = getMyPortfolioSymbols_();
  var sortPlan = resolveMyPortfolioSortPlan_(page, headerMap);

  var coverage = null;
  if (typeof getMappedHeaderCoverage_ === 'function') {
    try {
      coverage = getMappedHeaderCoverage_(MY_PORTFOLIO_PAGE_);
    } catch (e) {
      coverage = null;
    }
  }

  var ok = headers.length === expectedWidth &&
    missingBusinessHeaders.length === 0 &&
    missingGateHeaders.length === 0 &&
    missingDecisionHeaders.length === 0 &&
    (!coverage || coverage.unmapped === 0);

  var report = {
    ok: ok,
    pageName: MY_PORTFOLIO_PAGE_,
    expectedColumnCount: expectedWidth,
    headerCount: headers.length,
    rowCount: Math.max(0, sheet.getLastRow() - 1),
    inferredLayout: inferMyPortfolioLayout_(headerMap),
    missingBusinessHeaders: missingBusinessHeaders,
    missingPreserveColumns: missingPreserveColumns,
    preserveColumnCount: preserveColumns.length,
    missingGateHeaders: missingGateHeaders,
    missingDecisionHeaders: missingDecisionHeaders,
    gateCoverage: getMyPortfolioInvestmentGateCoverage_(headerMap),
    decisionCoverage: getMyPortfolioDecisionCoverage_(headerMap),
    strictApprovedRows: getMyPortfolioStrictApprovedRows_(),
    symbolsCount: symbols.length,
    sortField: sortPlan ? sortPlan.field : '',
    sortAscending: sortPlan ? sortPlan.ascending : null,
    coverage: coverage
  };

  logRun_(
    ok ? 'INFO' : 'WARN',
    'diagnoseMyPortfolio',
    MY_PORTFOLIO_PAGE_,
    ok ? 'My_Portfolio diagnostic passed.' : 'My_Portfolio diagnostic flagged issues.',
    {
      status: ok ? 'OK' : 'WARN',
      details: report
    }
  );

  return report;
}

/* =========================================================
 * Row-level diagnostics
 * ========================================================= */

function debugMyPortfolioInvestmentGate_(optSymbol) {
  var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var headerMap = getHeaderMapMyPortfolio_(headers);
  var lastRow = sheet.getLastRow();

  if (lastRow < 2 || headers.length === 0) {
    var emptyMsg = 'My_Portfolio has no data — run buildMyPortfolio_() first.';
    Logger.log('[v1.4.0 GATE DIAG] ' + emptyMsg);
    return { ok: false, message: emptyMsg };
  }

  var symbolCol = myPortfolioResolveHeaderColumn_(headerMap, 'Symbol');
  if (!symbolCol) {
    var noSymMsg = 'My_Portfolio has no Symbol column.';
    Logger.log('[v1.4.0 GATE DIAG] ' + noSymMsg);
    return { ok: false, message: noSymMsg };
  }

  var target = resolveMyPortfolioTargetRow_(sheet, symbolCol, optSymbol);
  if (!target.ok) {
    Logger.log('[v1.4.0 GATE DIAG] ' + target.message);
    return target;
  }

  var rowValues = sheet.getRange(target.row, 1, 1, Math.max(headers.length, sheet.getLastColumn())).getValues()[0];

  var fields = MY_PORTFOLIO_INVESTMENT_GATE_HEADERS_.concat([
    'Current Price',
    'Risk Bucket',
    'Expected ROI 3M',
    'Expected ROI 12M',
    'Recommendation',
    'Recommendation Detail',
    'Rebalance Action',
    'Investor Decision',
    'Warnings'
  ]);

  var fieldReport = {};
  var missingColumns = [];
  var blankFields = [];

  fields.forEach(function (field) {
    var col = myPortfolioResolveHeaderColumn_(headerMap, field);

    if (!col) {
      missingColumns.push(field);
      fieldReport[field] = {
        present: false,
        blank: true,
        value: null
      };
      return;
    }

    var value = rowValues[col - 1];
    var blank = myPortfolioIsBlank_(value);

    if (blank) {
      blankFields.push(field);
    }

    fieldReport[field] = {
      present: true,
      blank: blank,
      value: value
    };
  });

  var ok = missingColumns.length === 0 &&
    blankFields.indexOf('Final Action') === -1 &&
    blankFields.indexOf('Investability Status') === -1;

  Logger.log('[v1.4.0 GATE DIAG] ' +
    (ok ? 'OK' : 'WARN') +
    ' symbol=' + target.symbol +
    ' row=' + target.row +
    ' missingColumns=' + missingColumns.length +
    ' blankFields=' + blankFields.length);

  return {
    ok: ok,
    symbol: target.symbol,
    row: target.row,
    missingColumns: missingColumns,
    blankFields: blankFields,
    fields: fieldReport
  };
}


/* =========================================================
 * Portfolio manual-preserve diagnostics
 * ========================================================= */

function getMyPortfolioPreserveColumns_() {
  return getPreserveManualColumns(MY_PORTFOLIO_PAGE_);
}

function debugMyPortfolioPreserve_(optSymbol) {
  var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  var headerMap = getHeaderMapMyPortfolio_(headers);
  var preserveColumns = getMyPortfolioPreserveColumns_() || [];
  var lastRow = sheet.getLastRow();

  if (lastRow < 2 || headers.length === 0) {
    var emptyMsg = 'My_Portfolio has no data — run buildMyPortfolio_() first.';
    Logger.log('[v1.4.0 PRESERVE DIAG] ' + emptyMsg);
    return { ok: false, message: emptyMsg };
  }

  var symbolColIdx = myPortfolioResolveHeaderColumn_(headerMap, 'Symbol');
  if (!symbolColIdx) {
    var noSymMsg = 'My_Portfolio has no Symbol column.';
    Logger.log('[v1.4.0 PRESERVE DIAG] ' + noSymMsg);
    return { ok: false, message: noSymMsg };
  }

  var target = resolveMyPortfolioTargetRow_(sheet, symbolColIdx, optSymbol);
  if (!target.ok) {
    Logger.log('[v1.4.0 PRESERVE DIAG] ' + target.message);
    return target;
  }

  var rowValues = sheet.getRange(target.row, 1, 1, Math.max(headers.length, sheet.getLastColumn())).getValues()[0];
  var preserveValues = [];

  Logger.log('[v1.4.0 PRESERVE DIAG] symbol=' + target.symbol + ' row=' + target.row);

  for (var p = 0; p < preserveColumns.length; p++) {
    var colName = preserveColumns[p];
    var col = myPortfolioResolveHeaderColumn_(headerMap, colName);
    var value = col ? rowValues[col - 1] : null;

    preserveValues.push({
      name: colName,
      present: !!col,
      value: value
    });

    Logger.log('[v1.4.0 PRESERVE DIAG]   ' + colName +
      ': present=' + !!col +
      ' value=' + JSON.stringify(value));
  }

  return {
    ok: true,
    symbol: target.symbol,
    row: target.row,
    preserveColumns: preserveValues,
    preserveColumnCount: preserveColumns.length
  };
}

function preservePortfolioInputs_(oldSheetData, newRows, headers) {
  var safeOldData = Array.isArray(oldSheetData) ? oldSheetData : [];
  var safeNewRows = Array.isArray(newRows) ? newRows : [];
  var safeHeaders = Array.isArray(headers) ? headers : [];
  var preserveColumns = getMyPortfolioPreserveColumns_() || [];
  var oldMap = _mpMapBySymbol_(safeOldData, safeHeaders);
  var symbolColumnName = _mpFindSymbolHeader_(safeHeaders);
  var symbolIndex = symbolColumnName ? safeHeaders.indexOf(symbolColumnName) : -1;

  var snapshot = {
    preserveColumns: preserveColumns.slice(),
    symbolsFound: Object.keys(oldMap),
    mergedRowsPreviewCount: 0
  };

  if (symbolIndex < 0 || !safeNewRows.length) {
    return snapshot;
  }

  var mergedPreview = 0;
  for (var i = 0; i < safeNewRows.length; i++) {
    var row = safeNewRows[i];
    if (!Array.isArray(row)) continue;
    var symbol = String(row[symbolIndex] == null ? '' : row[symbolIndex]).trim().toUpperCase();
    if (symbol && oldMap[symbol]) mergedPreview++;
  }

  snapshot.mergedRowsPreviewCount = mergedPreview;
  return snapshot;
}

function _mpMapBySymbol_(rows, headers) {
  var map = {};
  if (!Array.isArray(rows) || rows.length === 0) return map;

  var first = rows[0];
  if (first && !Array.isArray(first) && typeof first === 'object') {
    var symbolKey = _mpFindSymbolHeader_(Object.keys(first));
    if (!symbolKey) return map;

    for (var i = 0; i < rows.length; i++) {
      var rec = rows[i];
      if (!rec || typeof rec !== 'object') continue;
      var sym = String(rec[symbolKey] == null ? '' : rec[symbolKey]).trim().toUpperCase();
      if (sym) map[sym] = rec;
    }
    return map;
  }

  var headerSymbolName = _mpFindSymbolHeader_(headers);
  var symbolIndex = headerSymbolName && Array.isArray(headers) ? headers.indexOf(headerSymbolName) : -1;
  if (symbolIndex < 0) return map;

  for (var j = 0; j < rows.length; j++) {
    var row = rows[j];
    if (!Array.isArray(row)) continue;
    var sym2 = String(row[symbolIndex] == null ? '' : row[symbolIndex]).trim().toUpperCase();
    if (sym2) map[sym2] = row;
  }

  return map;
}

function _mpFindSymbolHeader_(headers) {
  if (!Array.isArray(headers)) return null;

  var candidates = ['Symbol', 'Ticker', 'symbol', 'ticker'];
  for (var i = 0; i < headers.length; i++) {
    var h = String(headers[i] == null ? '' : headers[i]).trim();
    if (!h) continue;
    for (var j = 0; j < candidates.length; j++) {
      if (h === candidates[j] || h.toLowerCase() === candidates[j].toLowerCase()) {
        return headers[i];
      }
    }
  }

  return null;
}

/* =========================================================
 * Helpers — local gate audit
 * ========================================================= */

function validateMyPortfolioGateLocally_(sheet, headers) {
  var result = {
    ok: true,
    pageName: MY_PORTFOLIO_PAGE_,
    checkedRows: 0,
    investRows: 0,
    warnings: [],
    investWithBlankPrice: [],
    investWithNegativeRoi3m: [],
    investWithNegativeRoi12m: [],
    investWithHighRisk: [],
    investWithConflict: [],
    investWithBlockReason: [],
    investWithLowDataQuality: [],
    investWithLowReliability: []
  };

  headers = headers || readCurrentSheetHeaders_(sheet);

  if (!headers.length || sheet.getLastRow() < 2) {
    result.ok = false;
    result.warnings.push('My_Portfolio has no data rows.');
    return result;
  }

  var headerMap = getHeaderMapMyPortfolio_(headers);

  var cols = {
    symbol: myPortfolioResolveHeaderColumn_(headerMap, 'Symbol'),
    price: myPortfolioResolveHeaderColumn_(headerMap, 'Current Price'),
    finalAction: myPortfolioResolveHeaderColumn_(headerMap, 'Final Action'),
    investability: myPortfolioResolveHeaderColumn_(headerMap, 'Investability Status'),
    risk: myPortfolioResolveHeaderColumn_(headerMap, 'Risk Bucket'),
    roi3m: myPortfolioResolveHeaderColumn_(headerMap, 'Expected ROI 3M'),
    roi12m: myPortfolioResolveHeaderColumn_(headerMap, 'Expected ROI 12M'),
    dq: myPortfolioResolveHeaderColumn_(headerMap, 'Data Quality Score'),
    rel: myPortfolioResolveHeaderColumn_(headerMap, 'Forecast Reliability Score'),
    conflict: myPortfolioResolveHeaderColumn_(headerMap, 'Provider/Engine Conflict'),
    blockReason: myPortfolioResolveHeaderColumn_(headerMap, 'Block Reason')
  };

  if (!cols.symbol || !cols.finalAction) {
    result.ok = false;
    result.warnings.push('Local gate validation cannot run because Symbol or Final Action column is missing.');
    return result;
  }

  var dqMin = getMyPortfolioStrictThreshold_('TFB_STRICT_INVEST_DQ_MIN', 80);
  var relMin = getMyPortfolioStrictThreshold_('TFB_STRICT_INVEST_RELIABILITY_MIN', 70);

  var values = sheet.getRange(2, 1, sheet.getLastRow() - 1, Math.max(headers.length, sheet.getLastColumn())).getValues();

  for (var i = 0; i < values.length; i++) {
    var row = values[i];
    var rowNum = i + 2;
    var symbol = String(row[cols.symbol - 1] || '').trim();

    if (!symbol) continue;

    result.checkedRows++;

    var finalAction = String(row[cols.finalAction - 1] || '').trim().toUpperCase();
    if (finalAction !== 'INVEST') continue;

    result.investRows++;

    var tag = symbol + '@R' + rowNum;

    if (cols.price && myPortfolioIsBlank_(row[cols.price - 1])) {
      result.investWithBlankPrice.push(tag);
    }

    if (cols.roi3m) {
      var roi3m = myPortfolioNumber_(row[cols.roi3m - 1], null);
      if (roi3m !== null && roi3m <= 0) result.investWithNegativeRoi3m.push(tag + '=' + roi3m);
    }

    if (cols.roi12m) {
      var roi12m = myPortfolioNumber_(row[cols.roi12m - 1], null);
      if (roi12m !== null && roi12m <= 0) result.investWithNegativeRoi12m.push(tag + '=' + roi12m);
    }

    if (cols.risk) {
      var risk = String(row[cols.risk - 1] || '').trim().toUpperCase();
      if (risk === 'HIGH') result.investWithHighRisk.push(tag);
    }

    if (cols.conflict) {
      var conflict = myPortfolioBoolean_(row[cols.conflict - 1], false);
      if (conflict) result.investWithConflict.push(tag);
    }

    if (cols.blockReason) {
      var blockReason = String(row[cols.blockReason - 1] || '').trim();
      if (blockReason) result.investWithBlockReason.push(tag);
    }

    if (cols.dq) {
      var dq = myPortfolioNumber_(row[cols.dq - 1], null);
      if (dq !== null && dq < dqMin) result.investWithLowDataQuality.push(tag + '=' + dq);
    }

    if (cols.rel) {
      var rel = myPortfolioNumber_(row[cols.rel - 1], null);
      if (rel !== null && rel < relMin) result.investWithLowReliability.push(tag + '=' + rel);
    }
  }

  myPortfolioPushWarning_(result.warnings, 'INVEST with blank Current Price', result.investWithBlankPrice);
  myPortfolioPushWarning_(result.warnings, 'INVEST with Expected ROI 3M <= 0', result.investWithNegativeRoi3m);
  myPortfolioPushWarning_(result.warnings, 'INVEST with Expected ROI 12M <= 0', result.investWithNegativeRoi12m);
  myPortfolioPushWarning_(result.warnings, 'INVEST with HIGH risk', result.investWithHighRisk);
  myPortfolioPushWarning_(result.warnings, 'INVEST with Provider/Engine Conflict', result.investWithConflict);
  myPortfolioPushWarning_(result.warnings, 'INVEST with nonblank Block Reason', result.investWithBlockReason);
  myPortfolioPushWarning_(result.warnings, 'INVEST with Data Quality below ' + dqMin, result.investWithLowDataQuality);
  myPortfolioPushWarning_(result.warnings, 'INVEST with Forecast Reliability below ' + relMin, result.investWithLowReliability);

  result.ok = result.warnings.length === 0;
  return result;
}

function getMyPortfolioStrictApprovedRows_() {
  var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);

  if (!headers.length || sheet.getLastRow() < 2) {
    return [];
  }

  var headerMap = getHeaderMapMyPortfolio_(headers);

  var cols = {
    symbol: myPortfolioResolveHeaderColumn_(headerMap, 'Symbol'),
    recommendation: myPortfolioResolveHeaderColumn_(headerMap, 'Recommendation'),
    finalAction: myPortfolioResolveHeaderColumn_(headerMap, 'Final Action'),
    investability: myPortfolioResolveHeaderColumn_(headerMap, 'Investability Status'),
    price: myPortfolioResolveHeaderColumn_(headerMap, 'Current Price'),
    dq: myPortfolioResolveHeaderColumn_(headerMap, 'Data Quality Score'),
    rel: myPortfolioResolveHeaderColumn_(headerMap, 'Forecast Reliability Score'),
    conflict: myPortfolioResolveHeaderColumn_(headerMap, 'Provider/Engine Conflict'),
    risk: myPortfolioResolveHeaderColumn_(headerMap, 'Risk Bucket'),
    roi3m: myPortfolioResolveHeaderColumn_(headerMap, 'Expected ROI 3M'),
    roi12m: myPortfolioResolveHeaderColumn_(headerMap, 'Expected ROI 12M'),
    blockReason: myPortfolioResolveHeaderColumn_(headerMap, 'Block Reason')
  };

  if (!cols.symbol || !cols.finalAction || !cols.investability) {
    return [];
  }

  var dqMin = getMyPortfolioStrictThreshold_('TFB_STRICT_INVEST_DQ_MIN', 80);
  var relMin = getMyPortfolioStrictThreshold_('TFB_STRICT_INVEST_RELIABILITY_MIN', 70);

  var values = sheet.getRange(2, 1, sheet.getLastRow() - 1, Math.max(headers.length, sheet.getLastColumn())).getValues();
  var out = [];

  values.forEach(function (row, i) {
    var symbol = String(row[cols.symbol - 1] || '').trim();
    if (!symbol) return;

    var finalAction = String(row[cols.finalAction - 1] || '').trim().toUpperCase();
    var investability = String(row[cols.investability - 1] || '').trim().toUpperCase();
    var price = cols.price ? row[cols.price - 1] : '';
    var dq = cols.dq ? myPortfolioNumber_(row[cols.dq - 1], null) : null;
    var rel = cols.rel ? myPortfolioNumber_(row[cols.rel - 1], null) : null;
    var conflict = cols.conflict ? myPortfolioBoolean_(row[cols.conflict - 1], false) : false;
    var risk = cols.risk ? String(row[cols.risk - 1] || '').trim().toUpperCase() : '';
    var roi3m = cols.roi3m ? myPortfolioNumber_(row[cols.roi3m - 1], null) : null;
    var roi12m = cols.roi12m ? myPortfolioNumber_(row[cols.roi12m - 1], null) : null;
    var blockReason = cols.blockReason ? String(row[cols.blockReason - 1] || '').trim() : '';

    if (
      finalAction === 'INVEST' &&
      investability === 'INVESTABLE' &&
      !myPortfolioIsBlank_(price) &&
      dq !== null && dq >= dqMin &&
      rel !== null && rel >= relMin &&
      conflict === false &&
      risk !== 'HIGH' &&
      (roi3m === null || roi3m > 0) &&
      (roi12m === null || roi12m > 0) &&
      !blockReason
    ) {
      out.push({
        row: i + 2,
        symbol: symbol,
        recommendation: cols.recommendation ? String(row[cols.recommendation - 1] || '').trim() : '',
        finalAction: finalAction,
        investabilityStatus: investability,
        dataQualityScore: dq,
        forecastReliabilityScore: rel,
        expectedRoi3m: roi3m,
        expectedRoi12m: roi12m,
        riskBucket: risk
      });
    }
  });

  return out;
}

/* =========================================================
 * Helpers — symbols
 * ========================================================= */

function getMyPortfolioSymbols_() {
  var page = getPageConfig(MY_PORTFOLIO_PAGE_);
  var working = getWorkingSymbolsForPage_(page.pageName) || [];

  /* v1.5.3 COST-BASIS UNIVERSE UNION: the My_Portfolio symbol universe is the
   * UNION of the page working list and the _Portfolio_CostBasis symbols, so a
   * holding added to _Portfolio_CostBasis automatically gets a My_Portfolio row
   * (then seeds + computes + renders). Previously cost-basis symbols were used
   * ONLY when the working list was empty (v1.5.1 wipe-guard fallback), so a new
   * cost-basis holding that was not already in the working list never appeared.
   * normalizeMyPortfolioSymbols_ de-duplicates, so overlap is harmless.
   *
   * v1.5.1 WIPE-GUARD still holds: when BOTH lists are empty the result is empty
   * and the refresh entry points abort rather than fall back to default symbols
   * (which would replace real holdings). */
  var costBasis = _myPortfolioCostBasisSymbols_() || [];

  var merged = [];
  var i;
  for (i = 0; i < working.length; i++) { merged.push(working[i]); }
  for (i = 0; i < costBasis.length; i++) { merged.push(costBasis[i]); }

  var normalized = normalizeMyPortfolioSymbols_(merged);

  /* v1.5.6 HIDE-UNHELD: restrict the universe to held (cost-basis) symbols so
   * target-only / watch symbols (no quantity) do not surface as BLOCK rows.
   * Applied ONLY when cost-basis is non-empty, preserving the v1.5.1 WIPE-GUARD:
   * a transient empty cost-basis read leaves the union untouched rather than
   * blanking the page. */
  if (MY_PORTFOLIO_HIDE_UNHELD_ && costBasis.length > 0) {
    normalized = _filterToHeldSymbols_(normalized, costBasis);
  }

  return normalized;
}

/**
 * v1.5.6 — keep only symbols that have a position of record in
 * _Portfolio_CostBasis. Membership is compared on the normalized (trimmed,
 * upper-cased) ticker so it matches normalizeMyPortfolioSymbols_ output.
 * Returns the held subset of `symbols`, preserving their order. Never throws.
 */
function _filterToHeldSymbols_(symbols, costBasisSymbols) {
  var held = {};
  var i;
  var key;
  var cb = Array.isArray(costBasisSymbols) ? costBasisSymbols : [];
  for (i = 0; i < cb.length; i++) {
    key = String(cb[i] || '').trim().toUpperCase();
    if (key) { held[key] = true; }
  }

  var src = Array.isArray(symbols) ? symbols : [];
  var out = [];
  for (i = 0; i < src.length; i++) {
    key = String(src[i] || '').trim().toUpperCase();
    if (key && held.hasOwnProperty(key)) { out.push(src[i]); }
  }
  return out;
}

/**
 * v1.5.1 — symbols of record from _Portfolio_CostBasis. Prefers
 * 14_Portfolio_PnL.gs readCostBasisMap_ (typeof-guarded, one-file-per-
 * delivery); falls back to a direct sheet read. Never throws; returns []
 * when the sheet is absent or empty.
 */
function _myPortfolioCostBasisSymbols_() {
  /* v1.5.9 LEDGER-V2: when _Portfolio_CostBasis carries the 21_Portfolio_
   * Ledger v2 layout (header at row 4), the position of record is the set of
   * ACTIVE-lot symbols — Inactive (sold/closed) lots are deliberately
   * excluded (FEEDER RULE: My_Portfolio reads ACTIVE lots only). The legacy
   * chain below reads header row 1 and would silently return [] against a
   * migrated sheet. Once v2 is detected the legacy chain is never consulted;
   * a v2 read failure returns isV2=false and falls through safely. */
  try {
    var lm0 = _myPortfolioLedgerMap_();
    if (lm0) {
      var out0 = [];
      for (var lk0 in lm0) {
        if (Object.prototype.hasOwnProperty.call(lm0, lk0)) { out0.push(lk0); }
      }
      return out0;
    }
  } catch (e0) { /* never let the v2 probe break the legacy chain */ }
  try {
    if (typeof readCostBasisMap_ === 'function') {
      var map = readCostBasisMap_() || {};
      var out = [];
      for (var k in map) {
        if (Object.prototype.hasOwnProperty.call(map, k)) { out.push(k); }
      }
      return out;
    }
  } catch (e1) {
    /* fall through to direct read */
  }
  try {
    var sh = SpreadsheetApp.getActive().getSheetByName('_Portfolio_CostBasis');
    if (!sh) { return []; }
    var lastRow = sh.getLastRow();
    var lastCol = sh.getLastColumn();
    if (lastRow < 2 || lastCol < 1) { return []; }
    var hdr = sh.getRange(1, 1, 1, lastCol).getValues()[0];
    var symCol = -1;
    for (var i = 0; i < hdr.length; i++) {
      if (String(hdr[i] || '').replace(/^\s+|\s+$/g, '') === 'Symbol') {
        symCol = i + 1;
        break;
      }
    }
    if (symCol < 1) { return []; }
    var vals = sh.getRange(2, symCol, lastRow - 1, 1).getValues();
    var syms = [];
    for (var r = 0; r < vals.length; r++) {
      var s = String(vals[r][0] || '').replace(/^\s+|\s+$/g, '');
      if (s) { syms.push(s); }
    }
    return syms;
  } catch (e2) {
    return [];
  }
}

/**
 * v1.5.9 — the 21_Portfolio_Ledger (v2) ACTIVE-lot cost-basis reader.
 * Detects the v2 layout by the row-4 fingerprint (A4 === 'Symbol' after
 * trim — the same fingerprint 18_Decision_Diagnostics v1.3.0 checks; a v1
 * sheet has data or a title banner there, never the literal 'Symbol'),
 * locates Symbol / Status / Buy Date / Buy Price / Shares / Buy Fees BY
 * HEADER NAME on row 4 ('Quantity' accepted as a defensive Shares alias),
 * and aggregates ACTIVE lots per symbol:
 *   qty      = sum of Shares across active lots;
 *   buyPrice = shares-weighted average cost INCLUDING Buy Fees, computed
 *              only over lots that carry BOTH shares and price (nothing is
 *              fabricated when either is missing), deliberately UNROUNDED
 *              — numerically identical to 21's syncLedgerToPortfolio and
 *              14 v2.5.0's pfReadCostBasisV2_, so the feeders can never
 *              oscillate the Avg Cost cell between runs;
 *   buyDate  = earliest lot date.
 * A lot is EXCLUDED when Status trims to 'inactive', 'closed' or 'sold'
 * (case-insensitive; v1.5.14 added closed/sold to mirror the Python
 * ledger readers); blank status counts as active, matching the 21 dropdown
 * default and the diagnostics lot counting. Returns the {SYM: {qty,
 * buyPrice, buyDate, lots}} map (possibly empty — v2 with zero active
 * lots), keyed by trimmed upper-cased symbol, the same {qty, buyPrice}
 * shape readCostBasisMap_ consumers already expect. Returns NULL when the
 * sheet is absent, still v1, or ANY read fails — so every caller falls
 * through to the legacy chain and a transient ledger problem can never
 * blank the page (v1.5.1 wipe-guard preserved). Never throws.
 */
function _myPortfolioLedgerMap_() {
  try {
    var sh = SpreadsheetApp.getActive().getSheetByName('_Portfolio_CostBasis');
    if (!sh) { return null; }
    var lastRow = sh.getLastRow();
    if (lastRow < 4 || sh.getLastColumn() < 1) { return null; }
    var a4 = String(sh.getRange(4, 1).getValue() == null ? ''
        : sh.getRange(4, 1).getValue()).replace(/^\s+|\s+$/g, '');
    if (a4 !== 'Symbol') { return null; }
    var lastCol = Math.max(1, sh.getLastColumn());
    var hdr = sh.getRange(4, 1, 1, lastCol).getValues()[0];
    var col = { symbol: 0, status: 0, buyDate: 0, buyPrice: 0, shares: 0,
                buyFees: 0, divRecv: 0 };   // v1.5.21 [DIV-BASIS]
    for (var i = 0; i < hdr.length; i++) {
      var hName = String(hdr[i] == null ? '' : hdr[i])
          .replace(/^\s+|\s+$/g, '');
      if (!hName) { continue; }
      if (hName === 'Symbol' && !col.symbol) { col.symbol = i + 1; }
      else if (hName === 'Status' && !col.status) { col.status = i + 1; }
      else if (hName === 'Buy Date' && !col.buyDate) { col.buyDate = i + 1; }
      else if (hName === 'Buy Price' && !col.buyPrice) { col.buyPrice = i + 1; }
      else if ((hName === 'Shares' || hName === 'Quantity') && !col.shares) {
        col.shares = i + 1;
      }
      else if (hName === 'Buy Fees' && !col.buyFees) { col.buyFees = i + 1; }
      else if (hName === 'Dividends Recv' && !col.divRecv) {   // v1.5.21
        col.divRecv = i + 1;
      }
    }
    if (!col.symbol) { return null; }
    var map = {};
    if (lastRow < 5) { return map; }
    var vals = sh.getRange(5, 1, lastRow - 4, lastCol).getValues();
    var wSum = {};
    var wQty = {};
    for (var r = 0; r < vals.length; r++) {
      var row = vals[r];
      var sym = String(row[col.symbol - 1] == null ? '' : row[col.symbol - 1])
          .replace(/^\s+|\s+$/g, '').toUpperCase();
      if (!sym) { continue; }
      var status = col.status
          ? String(row[col.status - 1] == null ? '' : row[col.status - 1])
              .replace(/^\s+|\s+$/g, '').toLowerCase()
          : '';
      if (status === 'inactive' || status === 'closed' ||
          status === 'sold') { continue; }        // v1.5.14
      if (!Object.prototype.hasOwnProperty.call(map, sym)) {
        map[sym] = { qty: null, buyPrice: null, buyDate: null, lots: 0 };
        wSum[sym] = 0;
        wQty[sym] = 0;
      }
      var agg = map[sym];
      agg.lots = agg.lots + 1;
      var qty = col.shares ? myPortfolioNumber_(row[col.shares - 1], null) : null;
      var price = col.buyPrice
          ? myPortfolioNumber_(row[col.buyPrice - 1], null) : null;
      var fees = col.buyFees
          ? myPortfolioNumber_(row[col.buyFees - 1], null) : null;
      if (qty !== null && qty > 0) {
        agg.qty = (agg.qty === null ? 0 : agg.qty) + qty;
        if (price !== null && price > 0) {
          wSum[sym] = wSum[sym] + qty * price +
              (fees !== null && fees > 0 ? fees : 0);
          wQty[sym] = wQty[sym] + qty;
        }
        /* v1.5.21 [DIV-BASIS]: this ACTIVE lot's dividends received (own
         * currency, a tax row already counted as its negative amount). */
        var dv = col.divRecv
            ? myPortfolioNumber_(row[col.divRecv - 1], null) : null;
        if (dv !== null && isFinite(dv) && dv !== 0) {
          agg.divSum = (agg.divSum || 0) + dv;
        }
      }
      var d = col.buyDate ? row[col.buyDate - 1] : null;
      if (d instanceof Date && !isNaN(d.getTime())) {
        if (!(agg.buyDate instanceof Date) ||
            d.getTime() < agg.buyDate.getTime()) {
          agg.buyDate = d;
        }
      }
    }
    for (var k in map) {
      if (Object.prototype.hasOwnProperty.call(map, k) && wQty[k] > 0) {
        map[k].buyPrice = wSum[k] / wQty[k];
      }
      /* v1.5.21 [DIV-BASIS]: only a net amount above zero is kept, so an
       * entry without dividends is the v1.5.20 entry key for key. */
      if (Object.prototype.hasOwnProperty.call(map, k)) {
        var ds = map[k].divSum;
        delete map[k].divSum;
        if (typeof ds === 'number' && isFinite(ds) && ds > 0) {
          map[k].divRecv = ds;
        }
      }
    }
    return map;
  } catch (e) {
    return null;
  }
}

/**
 * v1.5.9 — shared ledger-feeder preference for the seed/reseed hooks.
 * Returns NULL when 21_Portfolio_Ledger's syncLedgerToPortfolio is not
 * installed (caller falls through to the 14_Portfolio_PnL seeder branch,
 * behaviour unchanged from v1.5.8). When present it is CALLED and owns the
 * My_Portfolio input columns (ACTIVE-lot qty per symbol, fee-inclusive
 * weighted avg cost, unheld rows pruned). On feeder failure this WARNs and
 * returns {ok:false} — it deliberately does NOT fall back to the v1
 * seeder, which would reintroduce the dual-writer this revision removes.
 * Never throws.
 */
function _myPortfolioLedgerSeed_(actionName, okMessage) {
  if (typeof syncLedgerToPortfolio !== 'function') { return null; }
  try {
    var ledgerResult = syncLedgerToPortfolio() || { ok: true };
    logRun_('INFO', actionName, MY_PORTFOLIO_PAGE_, okMessage, {
      status: 'OK',
      details: ledgerResult
    });
    return ledgerResult;
  } catch (eLedger) {
    var msg = eLedger && eLedger.message ? eLedger.message : String(eLedger);
    logRun_('WARN', actionName, MY_PORTFOLIO_PAGE_,
        'Ledger feeder failed (non-fatal): ' + msg, { status: 'WARN' });
    return { ok: false, error: msg };
  }
}

/**
 * v1.5.1 — abort result for a symbol-less My_Portfolio refresh. Logged
 * and toasted; shaped so callers and menu wrappers surface it cleanly.
 */
function _myPortfolioAbortNoSymbols_() {
  var msg = 'My_Portfolio refresh ABORTED: no symbols available (page ' +
      'working list empty AND _Portfolio_CostBasis empty). Refusing to ' +
      'refresh with default symbols — that would replace your holdings. ' +
      'Fill _Portfolio_CostBasis (or the page symbol list) and retry.';
  Logger.log('[v1.5.1 WIPE-GUARD] ' + msg);
  try {
    SpreadsheetApp.getActive().toast(msg, 'TFB My_Portfolio', 8);
  } catch (e) { /* toast unavailable in some contexts */ }
  return { ok: false, aborted: true, reason: 'no_symbols', message: msg };
}

function normalizeMyPortfolioSymbols_(symbols) {
  var safeInput = Array.isArray(symbols) ? symbols : [];

  return myPortfolioUniqueStrings_(
    safeInput
      .map(function (x) {
        return String(x || '').trim().toUpperCase();
      })
      .filter(function (x) {
        return !!x;
      })
  );
}

/* =========================================================
 * Helpers — headers and layout
 * ========================================================= */

function getHeaderMapMyPortfolio_(headers) {
  var safeHeaders = Array.isArray(headers) ? headers : [];
  var map = {};

  for (var i = 0; i < safeHeaders.length; i++) {
    var raw = String(safeHeaders[i] == null ? '' : safeHeaders[i]);
    var trimmed = raw.trim();
    var normalized = myPortfolioNormalizeHeader_(raw);
    var col = i + 1;

    if (raw && map[raw] === undefined) {
      map[raw] = col;
    }

    if (trimmed && map[trimmed] === undefined) {
      map[trimmed] = col;
    }

    if (normalized && map[normalized] === undefined) {
      map[normalized] = col;
    }

    if (normalized && map[String(normalized).toLowerCase()] === undefined) {
      map[String(normalized).toLowerCase()] = col;
    }
  }

  return map;
}

function myPortfolioNormalizeHeader_(text) {
  if (text === null || text === undefined) return '';

  if (typeof _normalizeHeaderText_ === 'function') {
    return _normalizeHeaderText_(text);
  }

  var s = String(text);
  s = s.replace(/[\u200B\u200C\u200D\uFEFF]/g, '');
  s = s.replace(/[\s\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000]+/g, ' ');
  return s.trim();
}

function myPortfolioResolveHeaderColumn_(headerMap, headerName) {
  if (!headerMap || !headerName) return null;

  var raw = String(headerName);
  var trimmed = raw.trim();
  var normalized = myPortfolioNormalizeHeader_(raw);

  return headerMap[raw] ||
         headerMap[trimmed] ||
         headerMap[normalized] ||
         headerMap[String(normalized).toLowerCase()] ||
         null;
}

function getMissingMyPortfolioBusinessHeaders_(headerMap) {
  var missing = [];

  MY_PORTFOLIO_REQUIRED_BUSINESS_HEADERS_.forEach(function (h) {
    if (!myPortfolioResolveHeaderColumn_(headerMap, h)) {
      missing.push(h);
    }
  });

  return missing;
}

function getMissingMyPortfolioInvestmentGateHeaders_(headerMap) {
  var missing = [];

  MY_PORTFOLIO_INVESTMENT_GATE_HEADERS_.forEach(function (h) {
    if (!myPortfolioResolveHeaderColumn_(headerMap, h)) {
      missing.push(h);
    }
  });

  return missing;
}

function getMyPortfolioInvestmentGateCoverage_(headerMap) {
  var present = [];
  var missing = [];

  MY_PORTFOLIO_INVESTMENT_GATE_HEADERS_.forEach(function (h) {
    if (myPortfolioResolveHeaderColumn_(headerMap, h)) {
      present.push(h);
    } else {
      missing.push(h);
    }
  });

  return {
    total: MY_PORTFOLIO_INVESTMENT_GATE_HEADERS_.length,
    presentCount: present.length,
    missingCount: missing.length,
    present: present,
    missing: missing,
    complete: missing.length === 0
  };
}

function getMissingMyPortfolioDecisionHeaders_(headerMap) {
  var missing = [];

  MY_PORTFOLIO_PORTFOLIO_DECISION_HEADERS_.forEach(function (h) {
    if (!myPortfolioResolveHeaderColumn_(headerMap, h)) {
      missing.push(h);
    }
  });

  return missing;
}

function getMyPortfolioDecisionCoverage_(headerMap) {
  var present = [];
  var missing = [];

  MY_PORTFOLIO_PORTFOLIO_DECISION_HEADERS_.forEach(function (h) {
    if (myPortfolioResolveHeaderColumn_(headerMap, h)) {
      present.push(h);
    } else {
      missing.push(h);
    }
  });

  return {
    total: MY_PORTFOLIO_PORTFOLIO_DECISION_HEADERS_.length,
    presentCount: present.length,
    missingCount: missing.length,
    present: present,
    missing: missing,
    complete: missing.length === 0
  };
}

function inferMyPortfolioLayout_(headerMap) {
  var hasFinalAction = !!myPortfolioResolveHeaderColumn_(headerMap, 'Final Action');
  var hasBlockReason = !!myPortfolioResolveHeaderColumn_(headerMap, 'Block Reason');
  var hasDataQuality = !!myPortfolioResolveHeaderColumn_(headerMap, 'Data Quality Score');
  var hasForecastReliability = !!myPortfolioResolveHeaderColumn_(headerMap, 'Forecast Reliability Score');
  var gateComplete = hasFinalAction && hasBlockReason && hasDataQuality && hasForecastReliability;
  var decisionComplete = getMissingMyPortfolioDecisionHeaders_(headerMap).length === 0;

  if (gateComplete && decisionComplete) {
    return 'full_122_investment_schema';
  }

  if (gateComplete) {
    return 'gate_complete_missing_decision_columns';
  }

  if (
    myPortfolioResolveHeaderColumn_(headerMap, 'Rank (Overall)') ||
    myPortfolioResolveHeaderColumn_(headerMap, 'Opportunity Score') ||
    myPortfolioResolveHeaderColumn_(headerMap, 'Percent Change')
  ) {
    return 'partial_canonical_schema_missing_gate';
  }

  return 'unknown_or_minimal_schema';
}

function resolveMyPortfolioSortPlan_(page, headerMap) {
  var configured = page && page.sort ? page.sort.activeField : '';
  var configuredCol = configured ? myPortfolioResolveHeaderColumn_(headerMap, configured) : null;

  if (configured && configuredCol) {
    return {
      field: configured,
      column: configuredCol,
      ascending: !!(page.sort && page.sort.ascending)
    };
  }

  var rankCol = myPortfolioResolveHeaderColumn_(headerMap, 'Rank (Overall)');
  if (rankCol) {
    return {
      field: 'Rank (Overall)',
      column: rankCol,
      ascending: true
    };
  }

  var roi12mCol = myPortfolioResolveHeaderColumn_(headerMap, 'Expected ROI 12M');
  if (roi12mCol) {
    return {
      field: 'Expected ROI 12M',
      column: roi12mCol,
      ascending: false
    };
  }

  var opportunityCol = myPortfolioResolveHeaderColumn_(headerMap, 'Opportunity Score');
  if (opportunityCol) {
    return {
      field: 'Opportunity Score',
      column: opportunityCol,
      ascending: false
    };
  }

  var pnlPctCol = myPortfolioResolveHeaderColumn_(headerMap, 'Unrealized P/L %');
  if (pnlPctCol) {
    return {
      field: 'Unrealized P/L %',
      column: pnlPctCol,
      ascending: false
    };
  }

  var overallCol = myPortfolioResolveHeaderColumn_(headerMap, 'Overall Score');
  if (overallCol) {
    return {
      field: 'Overall Score',
      column: overallCol,
      ascending: false
    };
  }

  return null;
}

function resolveMyPortfolioTargetRow_(sheet, symbolCol, optSymbol) {
  var lastRow = sheet.getLastRow();
  var targetSymbol = optSymbol ? String(optSymbol).trim().toUpperCase() : '';
  var targetRow = 0;
  var resolvedSymbol = '';

  if (targetSymbol) {
    var symbolValues = sheet.getRange(2, symbolCol, lastRow - 1, 1).getValues();

    for (var i = 0; i < symbolValues.length; i++) {
      if (String(symbolValues[i][0] || '').trim().toUpperCase() === targetSymbol) {
        targetRow = i + 2;
        resolvedSymbol = targetSymbol;
        break;
      }
    }

    if (!targetRow) {
      return {
        ok: false,
        message: 'Symbol "' + targetSymbol + '" not found in My_Portfolio.',
        requestedSymbol: targetSymbol
      };
    }
  } else {
    targetRow = 2;
    resolvedSymbol = String(sheet.getRange(2, symbolCol).getValue() || '').trim().toUpperCase();

    if (!resolvedSymbol) {
      return {
        ok: false,
        message: 'First data row has no Symbol value.'
      };
    }
  }

  return {
    ok: true,
    row: targetRow,
    symbol: resolvedSymbol
  };
}

/* =========================================================
 * Helpers — small utilities
 * ========================================================= */

function myPortfolioPushWarning_(warnings, label, items) {
  if (!items || !items.length) return;
  warnings.push(label + ': ' + items.slice(0, 15).join(', ') + (items.length > 15 ? ' ...(+' + (items.length - 15) + ')' : ''));
}

function myPortfolioIsBlank_(value) {
  return value === null || value === undefined || String(value).trim() === '';
}

function myPortfolioNumber_(value, fallback) {
  if (value === null || value === undefined || value === '') return fallback;

  if (typeof value === 'number') {
    if (!isFinite(value) || isNaN(value)) return fallback;
    return value;
  }

  var s = String(value).trim();
  if (!s) return fallback;

  var isPercent = s.indexOf('%') >= 0;
  s = s.replace(/,/g, '').replace(/%/g, '');

  var n = Number(s);
  if (!isFinite(n) || isNaN(n)) return fallback;

  if (isPercent) return n / 100;
  return n;
}

function myPortfolioBoolean_(value, fallback) {
  if (value === null || value === undefined || value === '') return !!fallback;
  if (typeof value === 'boolean') return value;

  var s = String(value).trim().toLowerCase();

  if (['1', 'true', 'yes', 'y', 'on', 't', 'enabled', 'enable'].indexOf(s) >= 0) return true;
  if (['0', 'false', 'no', 'n', 'off', 'f', 'disabled', 'disable'].indexOf(s) >= 0) return false;

  return !!fallback;
}

function myPortfolioUniqueStrings_(arr) {
  if (typeof uniqueStrings_ === 'function') {
    return uniqueStrings_(arr);
  }

  var seen = {};
  var out = [];
  var safe = Array.isArray(arr) ? arr : [];

  for (var i = 0; i < safe.length; i++) {
    var s = String(safe[i] || '').trim();
    if (!s) continue;
    if (seen[s]) continue;
    seen[s] = true;
    out.push(s);
  }

  return out;
}

function getMyPortfolioStrictThreshold_(propertyName, fallback) {
  try {
    var props = PropertiesService.getScriptProperties();
    var raw = props.getProperty(propertyName);
    if (raw === null || raw === undefined || raw === '') return fallback;
    var n = Number(raw);
    return isNaN(n) || !isFinite(n) ? fallback : n;
  } catch (e) {
    return fallback;
  }
}

/* =========================================================================
 * v1.5.0 — PORTFOLIO DECISION LAYER (Plan v5.0 P6 / M2)
 * Renders core/analysis/portfolio_actions v1.0.0 output on the
 * 'Portfolio_Decision' sheet. Render-only: no action logic in GAS (§8).
 * ========================================================================= */

var PD_VERSION = '1.5.23';
var PD_SHEET = 'Portfolio_Decision';
var PD_ENDPOINT = '/sheet-rows/portfolio-actions';
var PD_DEFAULT_BACKEND = 'https://tadawul-fast-bridge.onrender.com';
var PD_LAST_COL = 26;

var PD_ROW_TITLE = 1;
var PD_ROW_STATUS = 2;
var PD_ROW_PANEL_HEAD = 4;
var PD_ROW_PANEL_FIRST = 5;
var PD_PANEL_ROWS = 3;            // 7 inputs / 3 per row
var PD_ROW_KPI_HEAD = 9;
var PD_ROW_KPI_LABELS = 10;
var PD_ROW_KPI_VALUES = 11;
var PD_ZONES_START = 13;

/* §3.4 token fallbacks — RESKINNED v1.5.8 to the TFB_Final_Proposal navy/gold
 * cockpit palette (matches 16_Decision_Top10.gs DT10_FALLBACK_TOKENS). Renderers
 * read these HEADER / VERDICT_* / OPERATOR_INPUT keys directly; the design-token
 * named range only publishes COLOR_* keys, so editing this map reskins on the
 * next Build + Refresh without reopening the schema contract. */
var PD_FALLBACK_TOKENS = {
  VERDICT_POSITIVE: { fg: '#146C43', bg: '#E6F4EA' },   // ADD  (was #137333/#E6F4EA)
  VERDICT_WATCH:    { fg: '#9A6700', bg: '#FFF3CD' },   // TRIM (was #B45309/#FEF3C7)
  VERDICT_NEGATIVE: { fg: '#B3261E', bg: '#FBE4E2' },   // EXIT (was #B91C1C/#FDE8E8)
  VERDICT_BLOCK:    { fg: '#5B6470', bg: '#ECEEF1' },   // BLOCK(was #5F6368/#F1F3F4)
  HEADER:           { fg: '#FFFFFF', bg: '#1F3A5F' },   // navy (was #FFFFFF/#1F2937)
  OPERATOR_INPUT:   { fg: '#1A57C2', bg: '#E8F0FE' }    // op   (was #1A73E8/#E8F0FE)
};
/* Proposal cockpit constants (presentation only — no data column maps to gold). */
var PD_NAVY = '#1F3A5F';
var PD_NAVY_SUB = '#2C4A70';
var PD_TINT = '#EEF2F7';
var PD_ACCENT_GOLD = '#C8A04B';
var PD_GOLD_TEXT = '#4A3A12';
var PD_GOLD_FILL = '#F3F1EC';
var PD_INK = '#1A2433';
var PD_BORDER = '#D6DEE8';   // was #E0E0E0
var PD_ZEBRA = '#F5F7FA';    // was #FAFAFA
var PD_MUTED = '#6B7280';    // was #5F6368
var PD_FMT_SAR = '#,##0 "SAR"';
var PD_FMT_PRICE = '#,##0.00';
var PD_FMT_PCT = '0.0"%"';
var PD_FMT_INT = '#,##0';

/* §3.2 PF panel — labels verbatim (TFB_PANEL_DEFAULTS / route alias map). */
var PD_PANEL = [
  { label: 'PF: Cash Available SAR', def: 0, kind: 'sar' },
  { label: 'PF: Target Cash %', def: 10, kind: 'num' },
  { label: 'PF: Max Position %', def: 15, kind: 'num' },
  { label: 'PF: Max Sector %', def: 30, kind: 'num' },
  { label: 'PF: Min Reliability to Add', def: 70, kind: 'num' },
  { label: 'PF: Min DQ to Add', def: 80, kind: 'num' },
  { label: 'PF: Rebalance Mode', def: 'Advisory Only', kind: 'text' }
];

/*
 * Holdings field specs: `send` keys hit portfolio_actions/opportunity_builder
 * aliases after normalization ('Position Qty' -> 'Quantity' is the explicit
 * remap; the average cost is sent under BOTH 'Buy Price' (the proven/
 * documented cost-basis key, v1.5.2) AND 'Avg Cost' (back-compat), each
 * reading the same My_Portfolio column, so the cost-basis parser receives the
 * value regardless of which alias it reads). `match` lists My_Portfolio header
 * candidates (resolved via the v1.4.0 header machinery, so unicode/space
 * variants are handled).
 */
var PD_HOLDING_FIELDS = [
  { send: 'Symbol', match: ['Symbol'] },
  { send: 'Name', match: ['Name'] },
  { send: 'Sector', match: ['Sector'] },
  { send: 'Exchange', match: ['Exchange'] },
  { send: 'Currency', match: ['Currency'] },
  { send: 'Quantity', match: ['Position Qty', 'Quantity'] },
  { send: 'Buy Price', match: ['Avg Cost', 'Buy Price'] },
  { send: 'Avg Cost', match: ['Avg Cost', 'Buy Price'] },
  { send: 'Current Price', match: ['Current Price'] },
  { send: 'Target Price', match: ['Price Target', 'Target Price'] },
  { send: 'Intrinsic Value', match: ['Intrinsic Value', 'Fair Value'] },
  { send: 'Expected ROI 12M', match: ['Expected ROI 12M'] },
  { send: 'Forecast Reliability Score',
    match: ['Forecast Reliability Score'] },
  { send: 'Data Quality Score', match: ['Data Quality Score'] },
  { send: 'Risk Bucket', match: ['Risk Bucket', 'Risk Level'] },
  { send: 'Provider/Engine Conflict', match: ['Provider/Engine Conflict'] },
  { send: 'Volatility 30D', match: ['Volatility 30D'] },
  { send: 'Avg Volume 30D', match: ['Avg Volume 30D'] },
  { send: 'Recommendation Detail', match: ['Recommendation Detail'] },
  { send: 'Investability Status', match: ['Investability Status'] },
  { send: 'Block Reason', match: ['Block Reason'] }
];

/* ----- pure helpers (node-testable) -------------------------------------- */

function pdHasValue_(v) {
  if (v === null || v === undefined) return false;
  if (typeof v === 'number') return isFinite(v);
  if (typeof v === 'boolean') return true;
  var s = String(v).trim();
  if (!s) return false;
  var low = s.toLowerCase();
  return !(low === '-' || low === '\u2014' || low === 'n/a' || low === 'na' ||
           low === 'none' || low === 'null' || low === 'nan' ||
           low === '#n/a' || low === 'no data');
}

function pdCell_(v) {
  return (v === null || v === undefined) ? '' : v;
}

var PD_ACTION_HEADERS = ['Action', 'Symbol', 'Name', 'Sector', 'Ccy', 'Qty',
  'Avg Cost', 'Price', 'Price SAR', 'MV SAR', 'Cost SAR', 'P&L SAR', 'P&L %',
  'Weight %', '\u0394 SAR', '\u0394 Shares', 'Funds From', 'Stop SAR',
  'TP1 SAR', 'TP2 SAR', 'ROI %', 'Engine ROI %', 'Rel', 'DQ', 'Conf',
  'Advisor Note'];

/* v1.5.22 [TOTAL-RETURN] PURE: the backend's total (price change plus dividends
 * received) when it is a finite number, else the price-only figure. */
function pdTotalOr_(total, price) {
  if (total === null || total === undefined || total === '' || typeof total === 'boolean') return price;
  var n = Number(total);
  return isFinite(n) ? n : price;
}

/* v1.5.22 [TOTAL-RETURN] PURE: the Advisor Note, plus what the P&L columns
 * count when the row carries a total. */
function pdTotalNote_(a) {
  var note = (a && a.advisor_note !== null && a.advisor_note !== undefined) ? String(a.advisor_note) : '';
  if (!a || pdTotalOr_(a.total_pnl_pct, null) === null) return note;
  var div = pdTotalOr_(a.dividends_sar, null);
  var price = pdTotalOr_(a.pnl_pct, null);
  var tail = 'P&L counts dividends received' + (div !== null ? ' ' + Math.round(div) + ' SAR' : '') +
      (price !== null ? ' (price only ' + price + '%)' : '');
  return note ? note + ' | ' + tail : tail;
}

function pdActionToRow_(a) {
  var delta = '';
  if (a.action === 'ADD') {
    delta = pdCell_(a.suggested_delta_sar);
  } else if (a.action === 'TRIM' || a.action === 'EXIT') {
    delta = (a.proceeds_sar !== null && a.proceeds_sar !== undefined)
        ? -a.proceeds_sar : '';
  }
  return [pdCell_(a.action), pdCell_(a.symbol), pdCell_(a.name),
          pdCell_(a.sector), pdCell_(a.currency), pdCell_(a.quantity),
          pdCell_(a.avg_cost), pdCell_(a.price), pdCell_(a.price_sar),
          pdCell_(a.market_value_sar), pdCell_(a.cost_sar),
          pdCell_(pdTotalOr_(a.total_pnl_sar, a.pnl_sar)),
          pdCell_(pdTotalOr_(a.total_pnl_pct, a.pnl_pct)), pdCell_(a.weight_pct),
          delta,
          pdCell_(a.suggested_delta_shares),
          pdCell_(a.funds_from), pdCell_(a.stop_sar), pdCell_(a.tp1_sar),
          pdCell_(a.tp2_sar), pdCell_(a.roi_pct), pdCell_(a.engine_roi_pct),
          pdCell_(a.reliability),
          pdCell_(a.dq), pdCell_(a.confidence_band),
          pdCell_(pdTotalNote_(a))];
}

var PD_SECTOR_HEADERS = ['Sector', 'Value SAR', 'Weight %', 'Cap %',
  'Over Cap', 'Positions'];

function pdSectorToRow_(s) {
  return [pdCell_(s.sector), pdCell_(s.value_sar), pdCell_(s.weight_pct),
          pdCell_(s.cap_pct), s.over_cap === true ? 'Yes' : 'No',
          pdCell_(s.positions)];
}

var PD_ALERT_HEADERS = ['Type', 'Count', 'Required Action'];

function pdAlertToRow_(a) {
  return [pdCell_(a.type), pdCell_(a.count), pdCell_(a.required_action)];
}

var PD_KPI_LABELS = ['Portfolio (SAR)', 'Holdings (SAR)', 'Cash (SAR)',
  'Cash %', 'P&L (SAR)', 'P&L %', 'Deployable (SAR)', 'Adds Funded (SAR)',
  'Unallocated (SAR)', 'Actions A/H/T/E/B'];

function pdKpiValues_(k) {
  k = k || {};
  var c = k.action_counts || {};
  var actions = [pdCell_(c.ADD), pdCell_(c.HOLD), pdCell_(c.TRIM),
                 pdCell_(c.EXIT), pdCell_(c.BLOCK)].join(' / ');
  return [pdCell_(k.portfolio_value_sar), pdCell_(k.holdings_value_sar),
          pdCell_(k.cash_sar), pdCell_(k.cash_pct),
          pdCell_(pdTotalOr_(k.total_pnl_sar, k.pnl_sar)),
          pdCell_(pdTotalOr_(k.total_pnl_pct, k.pnl_pct)), pdCell_(k.deployable_sar),
          pdCell_(k.adds_funded_sar), pdCell_(k.capital_unallocated_sar),
          actions];
}

function pdMetaLine_(meta) {
  meta = meta || {};
  var route = meta.route || {};
  var versions = meta.versions || {};
  var parts = [];
  parts.push('route v' + pdCell_(route.version));
  parts.push('actions v' + pdCell_(versions.portfolio_actions ||
             route.portfolio_actions_version));
  parts.push('builder v' + pdCell_(versions.opportunity_builder));
  if (route.holdings && route.holdings.count !== undefined) {
    parts.push('holdings=' + route.holdings.count);
  }
  if (meta.cash_floor_sar !== undefined && meta.cash_floor_sar !== null) {
    parts.push('cash_floor=' + meta.cash_floor_sar);
  }
  if (route.duration_ms !== undefined && route.duration_ms !== null) {
    parts.push(Math.round(route.duration_ms) + 'ms');
  }
  if (route.request_id) parts.push('req ' + route.request_id);
  /* v1.5.17 [D1b/D1c]: guard read-back, only when the backend reports the
   * guard armed (absent blocks -> the v1.5.16 line). */
  var pg = meta.post_earn_guard;
  if (pg && typeof pg === 'object') {
    parts.push('post-earn ' + pdCell_(pg.mode) + ' (' +
               pdCell_(pg.input_status) + '; held ' + pdCell_(pg.held) +
               (pg.mode === 'observe' ? '; would ' + pdCell_(pg.would_hold) : '') +
               ')');
  }
  var tc = meta.ticket_cap;
  if (tc && typeof tc === 'object') {
    parts.push('tickets ' + pdCell_(tc.open_tickets) + '/' + pdCell_(tc.cap) +
               ' ' + pdCell_(tc.mode) + ' (held ' + pdCell_(tc.held) +
               (tc.mode === 'observe' ? '; would ' + pdCell_(tc.would_hold) : '') +
               ')');
  }
  return parts.join(' | ');
}

function pdStatusLine_(status, extra) {
  var stamp = '';
  try {
    stamp = Utilities.formatDate(new Date(),
        Session.getScriptTimeZone() || 'Asia/Riyadh', 'yyyy-MM-dd HH:mm:ss');
  } catch (e) {
    stamp = new Date().toString();
  }
  return 'Last run ' + stamp + ' | status: ' + status +
         (extra ? ' | ' + extra : '');
}

/* ----- config / named-range readers --------------------------------------- */

function pdBackendUrl_() {
  try {
    if (typeof getBackendUrl_ === 'function') {
      var u = getBackendUrl_();
      if (u) return String(u).replace(/\/+$/, '');
    }
  } catch (e1) {}
  try {
    var props = PropertiesService.getScriptProperties();
    var keys = ['BACKEND_URL', 'TFB_BACKEND_URL', 'BACKEND_BASE_URL'];
    for (var i = 0; i < keys.length; i++) {
      var v = props.getProperty(keys[i]);
      if (v) return String(v).replace(/\/+$/, '');
    }
  } catch (e2) {}
  return PD_DEFAULT_BACKEND;
}

function pdAppToken_() {
  try {
    if (typeof getAppToken_ === 'function') {
      var t = getAppToken_();
      if (t) return String(t);
    }
  } catch (e1) {}
  try {
    var props = PropertiesService.getScriptProperties();
    var keys = ['APP_TOKEN', 'TFB_APP_TOKEN', 'X_APP_TOKEN'];
    for (var i = 0; i < keys.length; i++) {
      var v = props.getProperty(keys[i]);
      if (v) return String(v);
    }
  } catch (e2) {}
  return '';
}

/* ----- v1.5.11 source receipt + reconciliation evidence ------------------- */

var PD_RECEIPT_MODE_PROP = 'PD_SOURCE_RECEIPT';  /* off (default) | observe | enforce */
var PD_EVIDENCE_PROP = 'TFB_PORTFOLIO_RECONCILIATION_EVIDENCE_V1';
var PD_EVIDENCE_MAX_CHARS = 9000;
var PD_SRC_PAGE = 'My_Portfolio';
var PD_SRC_MAX_AGE_MS = 8 * 3600000;    /* final audit: My_Portfolio <= 8 h */
var PD_SRC_STATUS_MAX_ROWS = 1000;

function pdReceiptMode_() {
  try {
    var raw = PropertiesService.getScriptProperties()
        .getProperty(PD_RECEIPT_MODE_PROP);
    var v = String(raw === null || raw === undefined ? '' : raw)
        .replace(/^\s+|\s+$/g, '').toLowerCase();
    return (v === 'observe' || v === 'enforce') ? v : 'off';
  } catch (e) {
    return 'off';
  }
}

/** Private declared evidence; same document property and limits as
 * 16_Decision_Top10 dt10ReconciliationEvidence_. Missing, unavailable,
 * malformed or oversized -> null. Never logged or rendered. */
function pdEvidencePacket_() {
  try {
    var props = PropertiesService.getDocumentProperties();
    if (!props) return null;
    var raw = props.getProperty(PD_EVIDENCE_PROP);
    if (typeof raw !== 'string' || !raw || raw.length > PD_EVIDENCE_MAX_CHARS) {
      return null;
    }
    var packet = JSON.parse(raw);
    if (!packet || Object.prototype.toString.call(packet) !== '[object Object]' ||
        packet.schema_version !== 1) return null;
    return packet;
  } catch (e) {
    return null;
  }
}

function pdSrcNormToken_(v) {
  return String(v === null || v === undefined ? '' : v).toLowerCase()
      .replace(/[^a-z0-9]/g, '');
}

/** _Status clock (port of dt10SourceStampMs_): a Date keeps its instant, a
 * naive string is Riyadh wall time, an explicit offset is honoured;
 * date-only, malformed or impossible values -> null. */
function pdSrcStampMs_(value) {
  if (Object.prototype.toString.call(value) === '[object Date]') {
    var dateMs = value.getTime();
    return isFinite(dateMs) ? dateMs : null;
  }
  var m = String(value === null || value === undefined ? '' : value)
      .replace(/^\s+|\s+$/g, '')
      .match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?(Z|[+-]\d{2}:?\d{2})?$/);
  if (!m) return null;
  var year = +m[1], month = +m[2], day = +m[3];
  var hour = +m[4], minute = +m[5], second = +m[6];
  if (year < 1900 || month < 1 || month > 12 || day < 1 || day > 31 ||
      hour > 23 || minute > 59 || second > 59) return null;
  var utc = Date.UTC(year, month - 1, day, hour, minute, second,
      m[7] ? Number((m[7] + '00').slice(0, 3)) : 0);
  var check = new Date(utc);
  if (check.getUTCFullYear() !== year || check.getUTCMonth() !== month - 1 ||
      check.getUTCDate() !== day) return null;
  var offset = 180;  /* _Status naive Last Updated is Riyadh, never UTC */
  if (m[8] === 'Z') {
    offset = 0;
  } else if (m[8]) {
    var parts = m[8].match(/^([+-])(\d{2}):?(\d{2})$/);
    if (+parts[2] > 23 || +parts[3] > 59) return null;
    offset = (+parts[2] * 60 + +parts[3]) * (parts[1] === '-' ? -1 : 1);
  }
  return utc - offset * 60000;
}

/** Exactly one name=value token, or '' (absent or repeated). */
function pdSrcToken_(message, name) {
  var text = String(message === null || message === undefined ? '' : message);
  var re = new RegExp('(?:^|[\\s|])' + name + '=([^\\s|]+)', 'gi');
  var first = re.exec(text);
  return first && !re.exec(text) ? first[1] : '';
}

function pdSrcCount_(value) {
  if (typeof value === 'boolean' || value === null || value === undefined ||
      String(value).replace(/^\s+|\s+$/g, '') === '') return null;
  var n = Number(String(value).replace(/,/g, ''));
  return isFinite(n) && n >= 0 && n <= 9007199254740991 && Math.floor(n) === n
      ? n : null;
}

/** PURE readiness of the My_Portfolio publication this decision consumed.
 * ctx = the pre-read capture (or null); consumedRows = holdings sent (or
 * null). Reasons never contain the receipt phrase itself. */
function pdSrcReadinessCore_(grid, nowMs, ctx, consumedRows) {
  var out = {ready: false, reason: '', issues: [], generation: '', cohort: ''};
  function issue(text) { out.issues.push(text); }
  var header = (grid && grid[0]) || [];
  var index = {};
  for (var h = 0; h < header.length; h++) {
    var tok = pdSrcNormToken_(header[h]);
    if (!tok) continue;
    if (index.hasOwnProperty(tok)) issue('duplicate _Status header ' + tok);
    else index[tok] = h;
  }
  var need = ['page', 'lastupdated', 'status', 'message', 'rows'];
  for (var k = 0; k < need.length; k++) {
    if (!index.hasOwnProperty(need[k])) issue('_Status missing ' + need[k]);
  }
  if (typeof nowMs !== 'number' || !isFinite(nowMs)) issue('decision clock invalid');
  if (out.issues.length) { out.reason = out.issues.join('; '); return out; }
  var row = null, seen = 0;
  for (var r = 1; r < grid.length; r++) {
    var g = grid[r] || [];
    var page = String(g[index.page] === null || g[index.page] === undefined
        ? '' : g[index.page]).replace(/^\s+|\s+$/g, '');
    if (page === PD_SRC_PAGE) { seen++; row = g; }
  }
  if (seen !== 1) {
    issue(PD_SRC_PAGE + (seen ? ' status row repeated' : ' status row missing'));
    out.reason = out.issues.join('; ');
    return out;
  }
  var state = String(row[index.status] === null || row[index.status] === undefined
      ? '' : row[index.status]).replace(/^\s+|\s+$/g, '').toUpperCase();
  var message = String(row[index.message] === null || row[index.message] === undefined
      ? '' : row[index.message]);
  var stamp = pdSrcStampMs_(row[index.lastupdated]);
  out.stamp_ms = stamp;   /* v1.5.13: binding window */
  var count = pdSrcCount_(row[index.rows]);
  out.generation = JSON.stringify([String(row[index.lastupdated]), state, message, count]);
  var run = pdSrcToken_(message, 'run');
  if (!/^[1-9]\d*$/.test(run)) issue('publication run unverified');
  else out.cohort = run;
  if (!/^(OK|SUCCESS|VALID|PASS|COMPLETE)$/.test(state)) {
    issue('status=' + (state || 'unknown'));
  }
  if (stamp === null) issue('publication timestamp unverified');
  else if (stamp > nowMs) issue('publication is in the future');
  else if (nowMs - stamp > PD_SRC_MAX_AGE_MS) issue('publication stale (>8h)');
  if (count === null || count < 1) {
    issue('rows ' + (count === null ? 'unknown' : count) + ' below floor 1');
  }
  var acq = pdSrcToken_(message, 'acquired').match(/^(\d+)\/(\d+)$/);
  var fresh = acq ? Number(acq[1]) : null;
  var requested = acq ? Number(acq[2]) : null;
  if (fresh === null || requested === null || !isFinite(fresh) || !isFinite(requested) ||
      requested <= 0 || requested > 9007199254740991 || fresh > requested) {
    issue('acquisition receipt unknown/invalid');
  } else if (fresh !== requested) {
    issue('acquired ' + fresh + '/' + requested + ' below 100%');
  }
  if (pdSrcToken_(message, 'acquisition').toUpperCase() !== 'COMPLETE') {
    issue('acquisition not COMPLETE');
  }
  if (pdSrcToken_(message, 'data').toUpperCase() !== 'COMPLETE') issue('data not COMPLETE');
  var effective = pdSrcToken_(message, 'fetchfail_effective').toLowerCase();
  if (effective === 'error') issue('acquisition policy error');
  else if (!/^(off|observe|enforce)$/.test(effective)) {
    issue('acquisition policy unknown/ambiguous');
  }
  if (consumedRows !== null && consumedRows !== undefined && count !== null &&
      consumedRows !== count) {
    issue('consumed ' + consumedRows + ' holdings vs ' + count + ' published rows');
  }
  if (ctx) {
    if (ctx.initial_ready !== true) {
      issue('publication not ready before the holdings read (' +
            (ctx.reason || 'unknown') + ')');
    }
    if (ctx.generation !== out.generation) issue('publication changed during the decision');
    if (stamp !== null && typeof ctx.captured_at_ms === 'number' &&
        stamp > ctx.captured_at_ms) issue('publication newer than the holdings read');
  }
  out.ready = out.issues.length === 0;
  out.reason = out.issues.join('; ');
  return out;
}

/** Bounded _Status read (A1:J); never writes. Any failure -> not ready. */
function pdSrcReadiness_(ss, ctx, consumedRows) {
  try {
    var sheet = ss.getSheetByName('_Status');
    if (!sheet) throw new Error('_Status missing');
    var rows = sheet.getLastRow(), cols = sheet.getLastColumn();
    if (!(rows >= 2) || rows > PD_SRC_STATUS_MAX_ROWS || !(cols >= 7)) {
      throw new Error('_Status dimensions invalid');
    }
    var values = sheet.getRange(1, 1, rows, Math.min(cols, 10)).getValues();
    return pdSrcReadinessCore_(values, Date.now(), ctx, consumedRows);
  } catch (e) {
    return {ready: false, reason: 'publication status unavailable',
            issues: ['publication status unavailable'], generation: '', cohort: ''};
  }
}

/** Taken immediately BEFORE the holdings read. */
function pdSrcCapture_(ss) {
  var captured = Date.now();
  var source = pdSrcReadiness_(ss, null, null);
  return {captured_at_ms: captured, initial_ready: source.ready,
          generation: source.generation, cohort: source.cohort || '',
          reason: source.reason || ''};
}

/** v1.5.13: 'Last Updated (UTC)' cell -> instant. A Date keeps its instant;
 * text needs a full time; a naive time in this UTC column is UTC. */
function pdSrcUtcMs_(value) {
  if (Object.prototype.toString.call(value) === '[object Date]') {
    var t = value.getTime();
    return isFinite(t) ? t : null;
  }
  var text = String(value === null || value === undefined ? '' : value)
      .replace(/^\s+|\s+$/g, '');
  if (!text) return null;
  if (!/(Z|[+-]\d{2}:?\d{2})$/.test(text)) text = text + 'Z';
  return pdSrcStampMs_(text);
}

var PD_SRC_BIND_EARLY_MS = 3 * 3600000;   /* rows the run did not rewrite */
var PD_SRC_BIND_LATE_MS = 120000;         /* clock tolerance after the stamp */

/** PURE v1.5.13: bind the consumed rows ([[SYMBOL, ms]...]) to the
 * publication instant. Every row must lie in [stamp - 3 h, stamp + 2 min]
 * and the post-decision re-read must equal the rows consumed. */
function pdSrcBindingCore_(pre, post, stampMs) {
  var isArr = function (v) {
    return Object.prototype.toString.call(v) === '[object Array]';
  };
  if (!isArr(pre) || !pre.length) {
    return {ok: false, reason: 'holdings timestamps unavailable'};
  }
  if (typeof stampMs !== 'number' || !isFinite(stampMs)) {
    return {ok: false, reason: 'publication timestamp unverified'};
  }
  var newest = null, oldest = null;
  for (var i = 0; i < pre.length; i++) {
    var ms = pre[i] ? pre[i][1] : null;
    if (typeof ms !== 'number' || !isFinite(ms)) {
      return {ok: false, reason: 'holding timestamp unverified (' +
          String((pre[i] && pre[i][0]) || '?').slice(0, 24) + ')'};
    }
    if (newest === null || ms > newest) newest = ms;
    if (oldest === null || ms < oldest) oldest = ms;
  }
  if (newest > stampMs + PD_SRC_BIND_LATE_MS) {
    return {ok: false, reason: 'holdings refreshed after the publication (' +
        pdIbkrRiyadh_(newest) + ' > ' + pdIbkrRiyadh_(stampMs) + ' Riyadh)'};
  }
  if (oldest < stampMs - PD_SRC_BIND_EARLY_MS) {
    return {ok: false, reason: 'holdings older than the publication'};
  }
  if (!isArr(post)) return {ok: false, reason: 'holdings re-read failed'};
  if (JSON.stringify(post) !== JSON.stringify(pre)) {
    return {ok: false, reason: 'holdings changed during the decision'};
  }
  return {ok: true, reason: ''};
}

/** Status-line fragment. off -> '' (v1.5.10 byte-identical); observe -> a
 * tag the final audit does not parse; enforce -> exactly one receipt. */
function pdReceiptNote_(mode, ss, ctx, consumedRows, payload, binding, allCash) {
  if (mode !== 'observe' && mode !== 'enforce') return '';
  var src;
  try {
    src = pdSrcReadiness_(ss, ctx, consumedRows);
    var st = (payload && payload.status !== null && payload.status !== undefined)
        ? String(payload.status).toLowerCase() : '';
    /* v1.5.15: a broker-proven all-cash book ('empty' + IBKR 0 positions,
     * 0 links) is a decided state; every other check here is unchanged. */
    var stOk = st === 'ok' || (allCash === true && st === 'empty');
    if (src.ready && !stOk) {
      src = {ready: false, reason: 'decision status ' + (st || 'unknown'), cohort: ''};
    }
    if (src.ready && binding) {
      var bound = pdSrcBindingCore_(binding.pre, binding.post, src.stamp_ms);
      if (!bound.ok) src = {ready: false, reason: bound.reason, cohort: ''};
    }
  } catch (e) {
    src = {ready: false, reason: 'receipt check failed', cohort: ''};
  }
  var why = String(src.reason || 'unknown')
      .replace(/source\s+readiness/gi, 'source check').slice(0, 240);
  var verdict = src.ready ? 'VERIFIED (run ' + src.cohort + ')' : 'WITHHELD: ' + why;
  return mode === 'observe'
      ? ' | [receipt-observe] would publish ' + verdict
      : ' | source readiness ' + verdict;
}

/* ----- v1.5.15 PD-ALLCASH: a broker-proven all-cash book -------------------- */

var PD_ALLCASH_PROP = 'PD_ALLCASH_OK';   /* enforce (default) | off */
var PD_ALLCASH_TOKEN = 'book all-cash (broker 0 positions, decisions 0)';

/** 'off' only when the property says so; anything else (unset, blank,
 * unreadable, any other text) is 'enforce' (owner decision 2026-10-24). */
function pdAllCashMode_() {
  try {
    var raw = PropertiesService.getScriptProperties()
        .getProperty(PD_ALLCASH_PROP);
    var v = String(raw === null || raw === undefined ? '' : raw)
        .replace(/^\s+|\s+$/g, '').toLowerCase();
    return v === 'off' ? 'off' : 'enforce';
  } catch (e) {
    return 'enforce';
  }
}

/** PURE, fail-closed: true only when the decision status is 'empty' with
 * no actions AND this run's IBKR evidence was SENT (pdIbkrApply_ result:
 * enforce, capture inside PD_IBKR_SEND_MAX_AGE_MS) AND that capture holds
 * 0 positions and 0 links. Any missing or unknown value -> false. */
function pdAllCashProof_(payload, ibkr) {
  if (!payload || payload.status === null || payload.status === undefined) {
    return false;
  }
  if (String(payload.status).toLowerCase() !== 'empty') return false;
  var acts = payload.actions;
  if (Object.prototype.toString.call(acts) !== '[object Array]' ||
      acts.length !== 0) return false;
  if (!ibkr || ibkr.sent !== true) return false;
  if (String(ibkr.note || '').indexOf('ibkr evidence SENT') < 0) return false;
  if (typeof ibkr.ageMs !== 'number' || !isFinite(ibkr.ageMs) ||
      ibkr.ageMs < 0 || ibkr.ageMs > PD_IBKR_SEND_MAX_AGE_MS) return false;
  if (ibkr.positions !== 0 || ibkr.linked !== 0) return false;
  return true;
}

/* ----- v1.5.12 IBKR capture evidence + execution scope ---------------------- */

var PD_IBKR_MODE_PROP = 'PD_IBKR_EVIDENCE';       /* off (default) | observe | enforce */
var PD_IBKR_FOLDER_PROP = 'PD_IBKR_CAPTURE_FOLDER_ID';
var PD_IBKR_EXCLUDE_PROP = 'PD_EXECUTION_EXCLUDE'; /* comma list, e.g. 5023.SR */
var PD_IBKR_WINDOW_PROP = 'PD_IBKR_WATCH_WINDOW';  /* HH:MM-HH:MM Riyadh | always */
var PD_IBKR_LAST_PROP = 'PD_IBKR_LAST_PROCESSED';
var PD_IBKR_WINDOW_DEFAULT = '08:30-10:30';
var PD_IBKR_SCHEMA = 'tfb.ibkr-capture/v1';
var PD_IBKR_NAME_PREFIX = 'TFB_IBKR_Capture_';
var PD_IBKR_SEND_MAX_AGE_MS = 840000;   /* backend 900 s less a 60 s request margin */
var PD_IBKR_WATCH_MAX_AGE_MS = 600000;  /* the watcher acts on captures <= 10 min */
var PD_IBKR_CREATED_SKEW_MS = 600000;   /* captured_at vs Drive creation time */
var PD_IBKR_FUTURE_SKEW_MS = 120000;
var PD_IBKR_LOOKBACK_MS = 36 * 3600000;
var PD_IBKR_MAX_CHARS = 200000;
var PD_IBKR_MAX_ITEMS = 500;
var PD_IBKR_CASH_LABEL = 'PF: Cash Available SAR';
var PD_IBKR_USD_PEG = 3.75;
var PD_IBKR_USD_PEG_TEXT = '3.75';
var PD_IBKR_RATE_X100 = {USD: 375, SAR: 100};   /* exact SAR rate x 100 */
var PD_IBKR_FX_SOURCE = 'policy://sama-usd-peg-3.75';
var PD_IBKR_WATCH_HANDLER = 'pdIbkrCaptureWatch';
var PD_IBKR_WATCH_EVERY_MIN = 5;
/* v1.5.16: publish the SENT packet for 16_Decision_Top10 + one follow-up render */
var PD_IBKR_PUBLISH_PROP = 'PD_IBKR_EVIDENCE_PUBLISH';   /* off (default) | on */
var PD_IBKR_FOLLOWUP_HANDLER = 'pdIbkrEvidenceFollowUp';
var PD_IBKR_FOLLOWUP_DELAY_MS = 60000;
var PD_IBKR_FOLLOWUP_MAX_AGE_MS = 840000;   /* the packet's own acceptance window */
var PD_IBKR_PUBLISHED_RUN_ = null;          /* set by pdIbkrPublish_ in this execution */
var PD_IBKR_SAFE = 9007199254740991;
var PD_IBKR_PROVENANCE_FIELDS = [
  { send: 'Data Provider', match: ['Data Provider'] },
  { send: 'Warnings', match: ['Warnings'] },
  { send: 'Last Updated (UTC)', match: ['Last Updated (UTC)'] }
];
var PD_IBKR_DONE_STATES = {FILLED: true, CANCELLED: true, CANCELED: true,
                           INACTIVE: true, EXPIRED: true, REJECTED: true};
var PD_SCOPE_HEADERS = ['Symbol', 'Name', 'Ccy', 'Qty', 'Avg Cost', 'Price',
  'Scope'];

function pdIbkrMode_() {
  try {
    var raw = PropertiesService.getScriptProperties()
        .getProperty(PD_IBKR_MODE_PROP);
    var v = String(raw === null || raw === undefined ? '' : raw)
        .replace(/^\s+|\s+$/g, '').toLowerCase();
    return (v === 'observe' || v === 'enforce') ? v : 'off';
  } catch (e) {
    return 'off';
  }
}

function pdIbkrProp_(name) {
  try {
    var v = PropertiesService.getScriptProperties().getProperty(name);
    return String(v === null || v === undefined ? '' : v)
        .replace(/^\s+|\s+$/g, '');
  } catch (e) {
    return '';
  }
}

function pdIbkrSym_(v) {
  return String(v === null || v === undefined ? '' : v)
      .replace(/^\s+|\s+$/g, '').toUpperCase();
}

/** PURE: 'a, B;c' -> ['A', 'B', 'C'] (trimmed, upper, unique). */
function pdIbkrExcludeList_(raw) {
  var out = [], seen = {};
  var parts = String(raw === null || raw === undefined ? '' : raw)
      .split(/[,;\s]+/);
  for (var i = 0; i < parts.length; i++) {
    var s = parts[i].toUpperCase();
    if (s && !seen.hasOwnProperty(s)) { seen[s] = true; out.push(s); }
  }
  return out;
}

/** PURE: rows split by the exclusion list on Symbol (trimmed, upper). */
function pdIbkrSplitRows_(rows, exclude) {
  var set = {};
  for (var i = 0; i < (exclude || []).length; i++) set[exclude[i]] = true;
  var kept = [], excluded = [];
  for (var r = 0; r < (rows || []).length; r++) {
    var s = pdIbkrSym_(rows[r] ? rows[r]['Symbol'] : '');
    if (s && set.hasOwnProperty(s)) excluded.push(rows[r]);
    else kept.push(rows[r]);
  }
  return {kept: kept, excluded: excluded};
}

/** PURE: a copy of the caller FX with USD at the 3.75 peg. */
function pdIbkrPegRates_(rates) {
  var out = {};
  for (var k in rates) {
    if (rates.hasOwnProperty(k)) out[k] = rates[k];
  }
  out.USD = PD_IBKR_USD_PEG;
  return out;
}

/** PURE: a plain decimal (text exactly; a number via toFixed(scale), which
 * absorbs binary float noise) -> integer units of 10^-scale, or null when
 * malformed, finer than the scale, or not exactly representable. */
function pdIbkrUnits_(value, scale) {
  if (typeof value === 'boolean' || value === null || value === undefined) return null;
  var text;
  if (typeof value === 'number') {
    if (!isFinite(value) || Math.abs(value) >= 1e15) return null;
    text = value.toFixed(scale);
  } else {
    text = String(value).replace(/^\s+|\s+$/g, '');
  }
  var m = text.match(/^(-)?(\d+)(?:\.(\d+))?$/);
  if (!m) return null;
  var frac = m[3] || '';
  if (frac.length > scale) {
    if (/[^0]/.test(frac.slice(scale))) return null;
    frac = frac.slice(0, scale);
  }
  while (frac.length < scale) frac += '0';
  var digits = (m[2] + frac).replace(/^0+(?=\d)/, '');
  if (digits.length > 15) return null;
  var n = Number(digits);
  return (m[1] && n !== 0) ? -n : n;
}

/** PURE: integer units -> plain decimal text ('12345.67', '0', '40'). */
function pdIbkrUnitsText_(units, scale) {
  var neg = units < 0;
  var s = String(Math.abs(units));
  while (s.length <= scale) s = '0' + s;
  var whole = s.slice(0, s.length - scale);
  var frac = s.slice(s.length - scale).replace(/0+$/, '');
  return (neg ? '-' : '') + whole + (frac ? '.' + frac : '');
}

/** PURE: exact integer division of safe integers; mode 'up' (ceiling) or
 * 'even' (round half to even, Python's Decimal default). */
function pdIbkrDiv_(num, div, mode) {
  var q = Math.floor(num / div);
  var r = num - q * div;
  while (r < 0) { q -= 1; r += div; }
  while (r >= div) { q += 1; r -= div; }
  if (r === 0) return q;
  if (mode === 'up') return q + 1;
  if (r * 2 > div) return q + 1;
  if (r * 2 < div) return q;
  return q % 2 === 0 ? q : q + 1;
}

/** PURE: cents -> '46296.26'. */
function pdIbkrCentsText_(cents) {
  var a = Math.abs(cents), c = a % 100;
  return (cents < 0 ? '-' : '') + Math.floor(a / 100) + '.' + (c < 10 ? '0' : '') + c;
}

/** PURE: the decision Symbol an IBKR position stands for: a USD stock is
 * SYMBOL.US (IBKR 'BRK B' -> 'BRK-B.US'); anything else links nothing. */
function pdIbkrNative_(symbol, currency, assetClass) {
  /* v1.5.23: a missing asset class reads as STK for a plain ticker (no space: an option or a class-share
     description is never read without its class); a present class that is not STK gets no native name */
  if ((assetClass && assetClass !== 'STK') || currency !== 'USD') return '';
  if (!assetClass && /\s/.test(String(symbol || ''))) return '';
  var s = String(symbol || '').replace(/\s+/g, '-');
  return /^[A-Z0-9][A-Z0-9.\-]{0,15}$/.test(s) ? s + '.US' : '';
}

/** captured_at must carry a full time and an explicit offset (Z or +HH:MM). */
function pdIbkrStampMs_(value) {
  if (typeof value !== 'string') return null;
  var text = value.replace(/^\s+|\s+$/g, '');
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/
      .test(text)) return null;
  return pdSrcStampMs_(text);
}

function pdIbkrList_(value, key) {
  var isArr = function (v) {
    return Object.prototype.toString.call(v) === '[object Array]';
  };
  var list = isArr(value) ? value : ((value && isArr(value[key])) ? value[key] : null);
  return (list && list.length <= PD_IBKR_MAX_ITEMS) ? list : null;
}

function pdIbkrAge_(ms) {
  var m = Math.max(0, Math.round(ms / 60000));
  if (m < 60) return m + 'm';
  var h = Math.floor(m / 60);
  if (h < 48) return h + 'h' + (m % 60 ? (m % 60) + 'm' : '');
  return Math.floor(h / 24) + 'd' + (h % 24 ? (h % 24) + 'h' : '');
}

/** Riyadh wall clock HH:MM (UTC+3, no DST). */
function pdIbkrRiyadh_(ms) {
  return new Date(ms + 3 * 3600000).toISOString().slice(11, 16);
}

/** PURE: a parsed capture + the rows that WILL be sent -> the evidence plan.
 * Bad input never throws: {ok: false, reason}. The packet carries nothing
 * that is not in the capture except the declared USD peg proof. */
function pdIbkrPlan_(cap, rows, nowMs, createdMs, sourceRef) {
  var out = {ok: false, reason: '', packet: null, cashCents: null, cashNote: '',
             capturedMs: null, ageMs: null, positions: 0, linked: 0,
             rows: (rows || []).length, unlinked: [], unrepresented: []};
  function fail(why) {
    out.ok = false; out.reason = why; out.packet = null; out.cashCents = null;
    return out;
  }
  if (!cap || typeof cap !== 'object' || cap.schema !== PD_IBKR_SCHEMA) {
    return fail('capture schema unsupported');
  }
  var capMs = pdIbkrStampMs_(cap.captured_at);
  if (capMs === null) return fail('captured_at needs a full timestamp with offset');
  out.capturedMs = capMs;
  out.ageMs = nowMs - capMs;
  if (capMs - nowMs > PD_IBKR_FUTURE_SKEW_MS) return fail('capture is in the future');
  if (typeof createdMs === 'number' && isFinite(createdMs) &&
      (createdMs - capMs > PD_IBKR_CREATED_SKEW_MS ||
       capMs - createdMs > PD_IBKR_FUTURE_SKEW_MS)) {
    return fail('captured_at disagrees with the Drive file time');
  }
  var alias = typeof cap.account_alias === 'string' ? cap.account_alias : '';
  if (!/^[A-Za-z0-9._-]{1,64}$/.test(alias)) return fail('account alias invalid');
  var rawPos = pdIbkrList_(cap.positions, 'positions');
  var rawBal = pdIbkrList_(cap.balances, 'balances');
  var rawOrd = pdIbkrList_(cap.orders, 'orders');
  if (!rawPos) return fail('positions read missing');
  if (!rawBal) return fail('balances read missing');
  if (!rawOrd) return fail('orders read missing');

  var positions = [], seen = {};
  for (var p = 0; p < rawPos.length; p++) {
    var pos = rawPos[p] || {};
    var cid = pos.contract_id;
    var id = (typeof cid === 'number' && isFinite(cid) && cid > 0 &&
              Math.floor(cid) === cid) ? String(cid)
        : ((typeof cid === 'string' && /^\d{1,20}$/.test(cid)) ? cid : '');
    var sym = pdIbkrSym_(pos.contract_description);
    var ccy = pdIbkrSym_(pos.currency);
    var qty = pdIbkrUnits_(pos.position, 6);
    if (!id || !sym || sym.length > 32) return fail('position identity invalid');
    if (seen.hasOwnProperty(id)) return fail('position repeated (' + sym + ')');
    seen[id] = true;
    if (!/^[A-Z]{3}$/.test(ccy)) return fail('position currency invalid (' + sym + ')');
    if (qty === null || qty < 0) return fail('position quantity invalid (' + sym + ')');
    positions.push({id: id, symbol: sym, currency: ccy,
                    quantity: pdIbkrUnitsText_(qty, 6), positive: qty > 0,
                    native: pdIbkrNative_(sym, ccy, pdIbkrSym_(pos.asset_class))});
    if (qty > 0) out.positions++;
  }

  var cash = [], ccySeen = {};
  for (var b = 0; b < rawBal.length; b++) {
    var bal = rawBal[b] || {};
    var bc = pdIbkrSym_(bal.currency);
    if (bc === 'BASE') continue;
    if (!/^[A-Z]{3}$/.test(bc)) return fail('balance currency invalid');
    if (ccySeen.hasOwnProperty(bc)) return fail('balance repeated (' + bc + ')');
    ccySeen[bc] = true;
    var settled = pdIbkrUnits_(bal.settled_cash, 6);
    if (settled === null) return fail('settled cash unreadable (' + bc + ')');
    if (settled < 0) return fail('settled cash negative (' + bc + ')');
    if (!PD_IBKR_RATE_X100.hasOwnProperty(bc)) {
      if (settled === 0) continue;
      return fail('cash in ' + bc + ' has no FX proof');
    }
    cash.push({currency: bc, settled: settled, reserved: 0});
  }
  if (!cash.length) return fail('no cash balance in the capture');

  var complete = true, why = '';
  for (var o = 0; o < rawOrd.length; o++) {
    var ord = rawOrd[o] || {};
    if (PD_IBKR_DONE_STATES.hasOwnProperty(pdIbkrSym_(ord.order_status))) continue;
    var side = pdIbkrSym_(ord.side);
    if (side === 'SELL') continue;
    if (side !== 'BUY') { complete = false; why = 'order side unknown'; continue; }
    var limit = pdIbkrUnits_(ord.limit_price, 4);
    var left = pdIbkrUnits_(ord.remaining_shares_qty, 4);
    if (limit === null || limit <= 0 || left === null || left < 0) {
      complete = false; why = 'BUY order without a limit price'; continue;
    }
    if (cash.length !== 1) {
      complete = false; why = 'BUY order currency ambiguous'; continue;
    }
    if (left > 0 && limit > Math.floor(PD_IBKR_SAFE / left)) {
      complete = false; why = 'BUY order too large to reserve exactly'; continue;
    }
    /* qty x limit at 10^-8 -> cents, rounded up -> 10^-6 units */
    cash[0].reserved += pdIbkrDiv_(left * limit, 1000000, 'up') * 10000;
  }

  if (!complete) {
    out.cashNote = 'reservations incomplete (' + why + ')';
  } else {
    var total = 0, exact = true;
    for (var c = 0; c < cash.length; c++) {
      var net = cash[c].settled - cash[c].reserved;
      var rate = PD_IBKR_RATE_X100[cash[c].currency];
      if (net < 0) { exact = false; out.cashNote = 'cash over-reserved'; break; }
      if (net > Math.floor(PD_IBKR_SAFE / rate) || total > PD_IBKR_SAFE - net * rate) {
        exact = false; out.cashNote = 'cash too large for an exact check'; break;
      }
      total += net * rate;           /* SAR at 10^-8 */
    }
    if (exact) out.cashCents = pdIbkrDiv_(total, 1000000, 'even');
  }

  var links = [], used = {};
  for (var i = 0; i < out.rows; i++) {
    var row = rows[i] || {};
    var rs = pdIbkrSym_(row['Symbol']);
    var rc = pdIbkrSym_(row['Currency']);
    var hit = null, hits = 0;
    for (var q = 0; q < positions.length; q++) {
      if (positions[q].native && positions[q].native === rs &&
          positions[q].currency === rc) { hit = positions[q]; hits++; }
    }
    if (hits === 1 && !used.hasOwnProperty(hit.id)) {
      used[hit.id] = true;
      links.push({row_index: i, account_id: alias, instrument_id: hit.id,
                  position_symbol: hit.symbol, symbol: rs, currency: rc});
    } else {
      out.unlinked.push(rs || '?');
    }
  }
  for (var u = 0; u < positions.length; u++) {
    if (positions[u].positive && !used.hasOwnProperty(positions[u].id)) {
      out.unrepresented.push(positions[u].symbol);
    }
  }
  out.linked = links.length;

  var iso = new Date(capMs).toISOString();
  var posRows = [], cashRows = [];
  for (var w = 0; w < positions.length; w++) {
    posRows.push({instrument_id: positions[w].id, symbol: positions[w].symbol,
                  currency: positions[w].currency, quantity: positions[w].quantity});
  }
  for (var k = 0; k < cash.length; k++) {
    cashRows.push({currency: cash[k].currency,
                   settled_cash: pdIbkrUnitsText_(cash[k].settled, 6),
                   reserved_cash: pdIbkrUnitsText_(cash[k].reserved, 6),
                   reservations_complete: complete});
  }
  out.packet = {
    schema_version: 1,
    source_ref: String(sourceRef || 'ibkr-capture'),
    captured_at: iso,
    accounts: [{account_id: alias, positions_asof: iso, positions_complete: true,
                positions: posRows, cash_asof: iso, cash_complete: true,
                cash: cashRows}],
    holding_links: links,
    funding_accounts: [alias],
    fx_rates: [{currency: 'USD', rate_to_sar: PD_IBKR_USD_PEG_TEXT, asof: iso,
                source_ref: PD_IBKR_FX_SOURCE}]
  };
  out.ok = true;
  return out;
}

/* ----- v1.5.19 [PLAIN-BLOCK] ---------------------------------------------- */
var PD_PLAIN_PROP = 'PD_PLAIN_REASONS';
/* Plain clauses for the reconciliation codes (core/portfolio_reconciliation
 * statuses and reasons, portfolio_actions certification reasons). Never the
 * words 'action' or 'symbol' (the ACTIONS header is found by substring). */
var PD_PLAIN_TEXT = {
  custody_unknown: 'a My_Portfolio row has no matching IBKR position (ticker or currency differ)',
  unrepresented_positions: 'IBKR holds a position that is not on My_Portfolio',
  position_missing: 'a linked IBKR position is missing from the capture',
  position_identity_mismatch: 'a row and its IBKR position carry different tickers or currencies',
  quantity_mismatch: 'a row\'s share count differs from IBKR',
  position_closed: 'IBKR shows a held row as closed (0 shares)',
  inactive_zero: 'a row carries 0 shares',
  holding_quote_unverified: 'a holding has no current price (no fresh market quote)',
  holding_fx_mismatch: 'a holding\'s FX rate disagrees with the proof',
  missing_evidence: 'no fresh IBKR capture went with this request (captures are hourly; each is valid for 14 minutes)',
  invalid_evidence: 'the IBKR capture could not be verified',
  fx_unverified: 'a currency has no FX proof',
  portfolio_inputs_unverified: 'the portfolio inputs are not verified'
};

/** 'on' only when PD_PLAIN_REASONS is exactly 'on' (trimmed, any case);
 * anything else, or a property fault, is 'off'. */
function pdPlainMode_() {
  return pdIbkrProp_(PD_PLAIN_PROP).toLowerCase() === 'on' ? 'on' : 'off';
}

/** PURE: likely ticker changes in a VALID plan -- a page row that links to
 * no IBKR position and a positive position no row represents, paired one to
 * one by an equal share count (any second candidate on either side = no
 * pair). -> [{row, position, quantity}]. Never throws. */
function pdIbkrDrift_(plan, rows) {
  var out = [];
  try {
    if (!plan || plan.ok !== true || !plan.packet || !plan.unlinked.length ||
        !plan.unrepresented.length) return out;
    var acct = (plan.packet.accounts || [])[0] || {};
    var pos = acct.positions || [], linked = {}, l, i, j;
    for (l = 0; l < (plan.packet.holding_links || []).length; l++) {
      linked[plan.packet.holding_links[l].row_index] = true;
    }
    var free = [];   /* unrepresented positive positions with their counts */
    for (i = 0; i < pos.length; i++) {
      if (plan.unrepresented.indexOf(pos[i].symbol) < 0) continue;
      var pq = Number(pos[i].quantity);
      if (isFinite(pq) && pq > 0) free.push({symbol: pos[i].symbol, qty: pq});
    }
    var lone = [];   /* unlinked page rows with their counts */
    for (j = 0; j < (rows || []).length; j++) {
      if (linked[j]) continue;
      var rq = Number(rows[j] ? rows[j]['Quantity'] : NaN);
      var rs = pdIbkrSym_(rows[j] ? rows[j]['Symbol'] : '');
      if (rs && isFinite(rq) && rq > 0) lone.push({symbol: rs, qty: rq});
    }
    for (i = 0; i < lone.length; i++) {
      var hit = -1, nHit = 0, nTwin = 0;
      for (j = 0; j < free.length; j++) if (free[j].qty === lone[i].qty) { hit = j; nHit++; }
      for (j = 0; j < lone.length; j++) if (lone[j].qty === lone[i].qty) nTwin++;
      if (nHit === 1 && nTwin === 1) {
        out.push({row: lone[i].symbol, position: free[hit].symbol,
                  quantity: String(lone[i].qty)});
      }
    }
  } catch (eDr) {
    return [];
  }
  return out;
}

/** PURE: the reconciliation codes of the BLOCK rows, sorted and unique, and
 * the counts {codes, blocked, other, total}: blocked = BLOCK rows carrying a
 * reconciliation code, other = BLOCK rows from the other gates (cost basis,
 * thin data, identity: detail.reconciliation_status 'matched', no code --
 * review fix, Codex P2 on #908), total = every row. */
function pdPlainCodes_(actions) {
  var seen = {}, codes = [], blocked = 0, other = 0, list = actions || [];
  function add(c) {
    c = String(c || '').replace(/^\s+|\s+$/g, '').toLowerCase();
    if (!/^[a-z0-9_]{1,64}$/.test(c) || c === 'matched') return false;
    if (!seen.hasOwnProperty(c)) { seen[c] = true; codes.push(c); }
    return true;
  }
  for (var i = 0; i < list.length; i++) {
    var a = list[i] || {}, coded = false;
    if (String(a.action || '').toUpperCase() !== 'BLOCK') continue;
    var m = /RECONCILIATION_REQUIRED:\s*([A-Za-z0-9_]+(?:\s*,\s*[A-Za-z0-9_]+)*)/
        .exec(String(a.advisor_note || ''));
    if (m) {
      var parts = m[1].split(',');
      for (var p = 0; p < parts.length; p++) coded = add(parts[p]) || coded;
    }
    if (a.detail && typeof a.detail.reconciliation_status === 'string') {
      coded = add(a.detail.reconciliation_status) || coded;
    }
    if (coded) blocked++; else other++;
  }
  codes.sort();
  return {codes: codes, blocked: blocked, other: other, total: list.length};
}

/** PURE: the plain clause of one code (the code itself when unknown). */
function pdPlainClause_(code) {
  if (PD_PLAIN_TEXT.hasOwnProperty(code)) return PD_PLAIN_TEXT[code];
  if (/^stale_/.test(code)) return 'the IBKR capture is too old';
  if (/^future_/.test(code)) return 'the IBKR capture time is ahead of this clock';
  if (/cash|reserv|fx/.test(code)) return 'cash could not be certified';
  return code.replace(/_/g, ' ');
}

/** PURE: '' when no BLOCK row carries a reconciliation code (the other
 * gates explain themselves in each row's Advisor Note); else the one plain
 * line (ASCII): 'WHY BLOCKED (n of m holdings): <clause> (<code>); ...
 * NEXT: <step>.' + a count of the other BLOCK rows. */
function pdPlainLine_(info, drift) {
  if (!info || !info.blocked) return '';
  var why = [], has = {}, i;
  for (i = 0; i < info.codes.length; i++) {
    has[info.codes[i]] = true;
    why.push(pdPlainClause_(info.codes[i]) + ' (' + info.codes[i] + ')');
  }
  function any(list) {
    for (var k = 0; k < list.length; k++) if (has[list[k]]) return true;
    return false;
  }
  function anyRe(re) {
    for (var k = 0; k < info.codes.length; k++) if (re.test(info.codes[k])) return true;
    return false;
  }
  var pairs = [];
  for (i = 0; i < (drift || []).length; i++) {
    pairs.push('IBKR lists ' + drift[i].position + ' where My_Portfolio has ' +
               drift[i].row + ' (same ' + drift[i].quantity + ' shares)');
  }
  var next;
  if (pairs.length) {
    next = pairs.join('; ') + ' -- likely a ticker change (merger or rename): put the new ' +
        'ticker on that row in _Portfolio_CostBasis, then refresh';
  } else if (any(['quantity_mismatch', 'position_closed', 'inactive_zero'])) {
    next = 'make the share counts in _Portfolio_CostBasis match IBKR, then refresh';
  } else if (any(['custody_unknown', 'unrepresented_positions', 'position_identity_mismatch',
                  'position_missing'])) {
    next = 'make every My_Portfolio row match one IBKR position (same ticker, currency and ' +
        'shares) in _Portfolio_CostBasis, then refresh';
  } else if (has.holding_quote_unverified) {
    next = 'wait for a fresh price on every holding (a renamed or delisted listing keeps an ' +
        'old price until the feed switches); funding stays withheld until then';
  } else if (anyRe(/^(missing_evidence|invalid_evidence|stale_|future_)/)) {
    next = 'refresh within 14 minutes of the next IBKR capture (about :05 past each hour)';
  } else if (anyRe(/cash|reserv|fx/)) {
    next = 'check the cash and the working BUY orders in the IBKR capture, then refresh ' +
        'after the next capture';
  } else {
    next = 'read each row\'s Advisor Note for the cause';
  }
  var other = info.other > 0 ? ' ' + info.other + ' more BLOCK row' +
      (info.other === 1 ? ' carries' : 's carry') + ' another reason (see its Advisor Note).' : '';
  return 'WHY BLOCKED (' + info.blocked + ' of ' + info.total + ' holdings): ' +
      (why.length ? why.join('; ') : 'no reason code on the rows') + '. NEXT: ' + next + '.' +
      other;
}

/** v1.5.19: the plain line, merged across the page and wrapped. */
/* ----- v1.5.20 [EXIT-PLAN-STOP] ------------------------------------------ */
var PD_EXIT_STOP_PROP = 'PD_EXIT_PLAN_STOP';   // 0 / off / false / no = the engine's stop (v1.5.19); default on
var PD_EXIT_STOP_SHEET = '_Exit_Plan';
var PD_EXIT_STOP_MAX_DAYS = 4;

/** On unless PD_EXIT_PLAN_STOP is 0 / off / false / no (trimmed, any case).
 * A property fault reads on: the overlay itself fails soft. Never throws. */
function pdExitStopOn_() {
  try {
    return !/^(0|off|false|no)$/i.test(String(PropertiesService.getScriptProperties()
        .getProperty(PD_EXIT_STOP_PROP) || '').replace(/^\s+|\s+$/g, ''));
  } catch (eEo) {}
  return true;
}

/** PURE: a ledger Date cell -> 'yyyy-MM-dd' ('' when it is not a day). A
 * Date object is a Riyadh (UTC+3) day; text starts with the day. */
function pdExitStopDay_(v) {
  if (v && typeof v === 'object' && typeof v.getTime === 'function') {
    var ms = v.getTime();
    return isFinite(ms) ? new Date(ms + 3 * 3600000).toISOString().slice(0, 10) : '';
  }
  var m = /^(\d{4}-\d{2}-\d{2})/.exec(String(v === null || v === undefined ? '' : v).replace(/^\s+/, ''));
  return m ? m[1] : '';
}

/** PURE: the _Exit_Plan ledger values -> {SYMBOL: {stop, day}}: each symbol's
 * newest day, at most maxDays before todayIso and never after it; a symbol
 * whose rows of that day carry different stops (lots) is left out. */
function pdExitStopsFromValues_(values, todayIso, maxDays) {
  var out = {}, hdr = -1, cD = -1, cS = -1, cP = -1, r, c;
  values = values || [];
  for (r = 0; r < values.length && hdr < 0; r++) {
    var names = {};
    for (c = 0; c < (values[r] || []).length; c++) names[String(values[r][c]).replace(/^\s+|\s+$/g, '')] = c;
    if (names.hasOwnProperty('Date') && names.hasOwnProperty('Symbol') && names.hasOwnProperty('Stop')) {
      hdr = r; cD = names['Date']; cS = names['Symbol']; cP = names['Stop'];
    }
  }
  var t0 = Date.parse(String(todayIso) + 'T00:00:00Z');
  if (hdr < 0 || !isFinite(t0)) return out;
  var by = {};
  for (r = hdr + 1; r < values.length; r++) {
    var row = values[r] || [];
    var sym = String(row[cS] === null || row[cS] === undefined ? '' : row[cS]).replace(/^\s+|\s+$/g, '').toUpperCase();
    var day = pdExitStopDay_(row[cD]);
    var stop = (row[cP] === '' || row[cP] === null || row[cP] === undefined) ? NaN : Number(row[cP]);
    if (!sym || !day || !isFinite(stop) || stop <= 0) continue;
    if (!by[sym] || day > by[sym].day) by[sym] = { day: day, stops: [stop] };
    else if (day === by[sym].day) by[sym].stops.push(stop);
  }
  for (var k in by) {
    if (!by.hasOwnProperty(k)) continue;
    var age = Math.round((t0 - Date.parse(by[k].day + 'T00:00:00Z')) / 86400000);
    if (!(age >= 0 && age <= maxDays)) continue;
    var same = true;
    for (var i = 1; i < by[k].stops.length; i++) if (Math.abs(by[k].stops[i] - by[k].stops[0]) > 0.00005) same = false;
    if (same) out[k] = { stop: by[k].stops[0], day: by[k].day };
  }
  return out;
}

/** PURE: put the Exit Plan's stop on the rendered ACTIONS rows (in place).
 * -> {applied, of}. A row without an entry or a usable rate is unchanged. */
function pdExitStopsApply_(rows, stops) {
  var iSym = PD_ACTION_HEADERS.indexOf('Symbol'), iCcy = PD_ACTION_HEADERS.indexOf('Ccy'),
      iPx = PD_ACTION_HEADERS.indexOf('Price'), iPxS = PD_ACTION_HEADERS.indexOf('Price SAR'),
      iStop = PD_ACTION_HEADERS.indexOf('Stop SAR'), iNote = PD_ACTION_HEADERS.indexOf('Advisor Note');
  var res = { applied: 0, of: (rows || []).length };
  stops = stops || {};
  for (var r = 0; r < (rows || []).length; r++) {
    var row = rows[r];
    var sym = String(row[iSym] === null || row[iSym] === undefined ? '' : row[iSym]).replace(/^\s+|\s+$/g, '').toUpperCase();
    if (!sym || !stops.hasOwnProperty(sym)) continue;
    var px = Number(row[iPx]), pxs = Number(row[iPxS]), ccy = String(row[iCcy] || '').toUpperCase();
    var rate = (row[iPx] !== '' && row[iPxS] !== '' && px > 0 && pxs > 0) ? pxs / px : (ccy === 'SAR' ? 1 : null);
    if (rate === null || !isFinite(rate)) continue;
    var e = stops[sym], was = row[iStop];
    row[iStop] = Math.round(e.stop * rate * 100) / 100;
    var note = 'Stop SAR: Exit Plan ' + (Math.round(e.stop * 100) / 100).toFixed(2) + (ccy ? ' ' + ccy : '') + ' of ' + e.day +
        ((was !== '' && was !== null && was !== undefined && isFinite(Number(was))) ? '; engine stop ' + (Math.round(Number(was) * 100) / 100).toFixed(2) + ' SAR' : '');
    row[iNote] = (row[iNote] !== '' && row[iNote] !== null && row[iNote] !== undefined) ? String(row[iNote]) + ' | ' + note : note;
    res.applied++;
  }
  return res;
}

/** I/O: the newest rows of the _Exit_Plan ledger as a stop map ({} on any
 * fault: the engine's stops stay). Never throws. */
function pdExitStopsRead_(ss) {
  try {
    var sh = ss.getSheetByName(PD_EXIT_STOP_SHEET);
    if (!sh) return {};
    var last = sh.getLastRow(), cols = Math.min(Math.max(sh.getLastColumn(), 1), 20);
    if (last < 2) return {};
    var n = Math.min(last - 1, 400);
    var vals = sh.getRange(1, 1, 1, cols).getValues().concat(sh.getRange(last - n + 1, 1, n, cols).getValues());
    var today = String(Utilities.formatDate(new Date(), 'Asia/Riyadh', 'yyyy-MM-dd')).slice(0, 10);
    return pdExitStopsFromValues_(vals, today, PD_EXIT_STOP_MAX_DAYS);
  } catch (eEr) {}
  return {};
}

/** PURE battery for pdSelfTest (invented figures). */
function pdExitStopCoreOk_() {
  try {
    var v = [['Date', 'Run At (Riyadh)', 'Symbol', 'Lot', 'Stop'],
             ['2026-11-13', 'x', 'AAA.US', '', 9.2], ['2026-11-16', 'y', 'AAA.US', '', 9.5],
             ['2026-11-16', 'y', 'BBB.US', 'a', 5], ['2026-11-16', 'y', 'BBB.US', 'b', 6],
             ['2026-11-01', 'z', 'OLD.US', '', 3], ['2026-11-16', 'y', '1111.SR', '', 20]];
    var m = pdExitStopsFromValues_(v, '2026-11-16', 4);
    var row = function (sym, ccy, px, pxs, stop, note) {
      var r = []; for (var i = 0; i < PD_ACTION_HEADERS.length; i++) r.push('');
      r[1] = sym; r[4] = ccy; r[7] = px; r[8] = pxs; r[17] = stop; r[25] = note; return r;
    };
    var rows = [row('AAA.US', 'USD', 10, 37.5, 33.75, 'n'), row('BBB.US', 'USD', 10, 37.5, 30, ''),
                row('1111.SR', 'SAR', '', '', '', ''), row('ZZZ.US', 'USD', '', '', 1, 'k')];
    var res = pdExitStopsApply_(rows, m);
    return m['AAA.US'].stop === 9.5 && m['AAA.US'].day === '2026-11-16' && !m.hasOwnProperty('BBB.US') &&
        !m.hasOwnProperty('OLD.US') && res.applied === 2 && res.of === 4 && rows[0][17] === 35.63 &&
        rows[0][25] === 'n | Stop SAR: Exit Plan 9.50 USD of 2026-11-16; engine stop 33.75 SAR' &&
        rows[1][17] === 30 && rows[1][25] === '' && rows[2][17] === 20 &&
        rows[2][25] === 'Stop SAR: Exit Plan 20.00 SAR of 2026-11-16' && rows[3][17] === 1 &&
        pdExitStopDay_(new Date(Date.UTC(2026, 10, 15, 21, 0, 0))) === '2026-11-16' && pdExitStopDay_('n/a') === '';
  } catch (eEc) { return false; }
}

function pdWritePlainLine_(sheet, row, text) {
  sheet.getRange(row, 1, 1, PD_LAST_COL).merge().setValue(text)
      .setWrap(true).setFontSize(9).setFontWeight('bold')
      .setFontColor(PD_GOLD_TEXT).setBackground(PD_GOLD_FILL);
  return row + 1;
}

/** v1.5.19 PURE battery for pdSelfTest (the 3 Nov shapes): the codes of a
 * BLOCK note, the INDV.US -> SUPN pair (95 shares, one to one), a twin count
 * gives no pair, a clean board gives no line, and the line never carries the
 * ACTIONS-header words. */
function pdPlainCoreOk_() {
  try {
    var acts = [{action: 'BLOCK', advisor_note: 'BLOCKED; RECONCILIATION_REQUIRED: ' +
                 'custody_unknown, unrepresented_positions | [custody-unverified]'},
                {action: 'BLOCK', advisor_note: 'BLOCKED; RECONCILIATION_REQUIRED: custody_unknown',
                 detail: {reconciliation_status: 'custody_unknown'}}];
    var info = pdPlainCodes_(acts);
    var plan = {ok: true, unlinked: ['INDV.US'], unrepresented: ['SUPN'],
                packet: {holding_links: [{row_index: 0}],
                         accounts: [{positions: [{symbol: 'FRST', quantity: '174'},
                                                 {symbol: 'SUPN', quantity: '95'}]}]}};
    var rows = [{Symbol: 'FRST.US', Quantity: 174}, {Symbol: 'INDV.US', Quantity: 95}];
    var drift = pdIbkrDrift_(plan, rows);
    var line = pdPlainLine_(info, drift);
    var twin = pdIbkrDrift_(plan, rows.concat([{Symbol: 'X.US', Quantity: 95}]));
    return info.codes.join(',') === 'custody_unknown,unrepresented_positions' &&
        info.blocked === 2 && drift.length === 1 && drift[0].row === 'INDV.US' &&
        drift[0].position === 'SUPN' && drift[0].quantity === '95' && twin.length === 0 &&
        line.indexOf('IBKR lists SUPN where My_Portfolio has INDV.US (same 95 shares)') > 0 &&
        !/action|symbol/i.test(line) &&
        pdPlainLine_(pdPlainCodes_([{action: 'HOLD'}]), []) === '' &&
        pdPlainLine_(pdPlainCodes_([{action: 'BLOCK', advisor_note: 'BLOCKED; missing quantity',
                                     detail: {reconciliation_status: 'matched'}}]), []) === '';
  } catch (ePc) {
    return false;
  }
}

/** PURE: the status-line fragment (never the receipt phrase, never the
 * packet; the certified cash is shown because it replaces the panel's). */
function pdIbkrNote_(mode, plan, fresh, excluded) {
  var ex = [];
  for (var i = 0; i < (excluded || []).length; i++) {
    ex.push(pdIbkrSym_(excluded[i] ? excluded[i]['Symbol'] : '') || '?');
  }
  var detail = [];
  if (plan && plan.ok) {
    detail.push('capture ' + pdIbkrRiyadh_(plan.capturedMs) + ' age ' +
                pdIbkrAge_(plan.ageMs));
    detail.push('linked ' + plan.linked + '/' + plan.rows);
    if (plan.unrepresented.length) {
      detail.push('IBKR not on page: ' + plan.unrepresented.join(','));
    }
    detail.push(plan.cashCents !== null
        ? 'cash ' + pdIbkrCentsText_(plan.cashCents) + ' SAR'
        : (plan.cashNote || 'cash withheld'));
  }
  var why;
  if (!(plan && plan.ok)) why = String((plan && plan.reason) || 'no capture');
  else if (plan.ageMs < 0) why = 'capture time is ahead of this clock';
  else {
    why = 'capture ' + pdIbkrRiyadh_(plan.capturedMs) + ' is ' +
        pdIbkrAge_(plan.ageMs) + ' old (limit 14m)';
  }
  var scope = ex.length ? (mode === 'enforce' ? 'excluded ' : 'would exclude ') +
      ex.join(',') : '';
  var text;
  if (mode === 'enforce') {
    text = fresh
        ? ' | ibkr evidence SENT (' + detail.join('; ') + '; USD 3.75' +
          (scope ? '; ' + scope : '') + ')'
        : ' | ibkr evidence NOT SENT: ' + why + '; USD 3.75' +
          (scope ? '; ' + scope : '');
  } else {
    text = fresh
        ? ' | [ibkr-observe] would send (' + detail.join('; ') +
          (scope ? '; ' + scope : '') + '; USD 3.75)'
        : ' | [ibkr-observe] would not send: ' + why + (scope ? '; ' + scope : '');
  }
  return text.replace(/source\s+readiness/gi, 'source check').slice(0, 400);
}

/** Newest capture file in the configured folder (bounded Drive search).
 * Never throws: {ok, reason, id, name, createdMs, json}. */
function pdIbkrLatestCapture_(nowMs) {
  var res = {ok: false, reason: '', id: '', name: '', createdMs: null, json: null};
  var folderId = pdIbkrProp_(PD_IBKR_FOLDER_PROP);
  if (!folderId) {
    res.reason = 'capture folder not set (' + PD_IBKR_FOLDER_PROP + ')';
    return res;
  }
  if (!/^[A-Za-z0-9_-]{10,200}$/.test(folderId)) {
    res.reason = 'capture folder id invalid';
    return res;
  }
  try {
    var since = new Date(nowMs - PD_IBKR_LOOKBACK_MS).toISOString().slice(0, 19);
    var files = DriveApp.searchFiles("'" + folderId + "' in parents and " +
        "trashed = false and title contains '" + PD_IBKR_NAME_PREFIX +
        "' and modifiedDate > '" + since + "'");
    var best = null, scanned = 0;
    while (files.hasNext() && scanned < 100) {
      var f = files.next();
      scanned++;
      var name = String(f.getName() || '');
      if (name.indexOf(PD_IBKR_NAME_PREFIX) !== 0 || !/\.json$/i.test(name)) continue;
      var created = f.getDateCreated().getTime();
      if (!best || created > best.created) best = {file: f, name: name, created: created};
    }
    if (!best) { res.reason = 'no capture in the last 36h'; return res; }
    var text = best.file.getBlob().getDataAsString('UTF-8');
    if (!text || text.length > PD_IBKR_MAX_CHARS) {
      res.reason = 'capture size invalid';
      return res;
    }
    var parsed;
    try {
      parsed = JSON.parse(text);
    } catch (eJ) {
      res.reason = 'capture is not JSON';
      return res;
    }
    res.ok = true;
    res.id = String(best.file.getId());
    res.name = best.name;
    res.createdMs = best.created;
    res.json = parsed;
    return res;
  } catch (e) {
    var msg = String(e && e.message ? e.message : e);
    res.reason = /permission|authori[sz]/i.test(msg)
        ? 'Drive not authorized (run pdSelfTest from the editor)'
        : 'capture read failed';
    return res;
  }
}

/** v1.5.12: apply the observe/enforce mode to the request body IN PLACE.
 * Returns {note, excluded, controls, sent} plus, from v1.5.15, the plan's
 * {positions, linked, ageMs} (null without a valid capture). Never throws. */
function pdIbkrApply_(mode, body) {
  var res = {note: '', excluded: [], controls: null, sent: false,
             positions: null, linked: null, ageMs: null};   /* v1.5.15 */
  try {
    var nowMs = Date.now();
    var split = pdIbkrSplitRows_(body.rows,
        pdIbkrExcludeList_(pdIbkrProp_(PD_IBKR_EXCLUDE_PROP)));
    var cap = pdIbkrLatestCapture_(nowMs);
    var plan = cap.ok
        ? pdIbkrPlan_(cap.json, split.kept, nowMs, cap.createdMs,
                      'ibkr-capture:' + cap.name)
        : {ok: false, reason: cap.reason};
    var fresh = plan.ok === true && plan.ageMs >= 0 &&
        plan.ageMs <= PD_IBKR_SEND_MAX_AGE_MS;
    if (plan.ok === true) {   /* v1.5.15: counts for the all-cash proof */
      res.positions = plan.positions;
      res.linked = plan.linked;
      res.ageMs = plan.ageMs;
      /* v1.5.19: the likely ticker changes, for the plain line only; never
       * sent, and non-enumerable so the result's keys stay the v1.5.18 ones.
       * Review fix (Codex P2 on #908): only from a FRESH capture -- a stale
       * one may predate the rename and would point the hint backwards. */
      if (fresh) {
        Object.defineProperty(res, 'drift', {value: pdIbkrDrift_(plan, split.kept),
                                             enumerable: false});
      }
    }
    if (mode === 'enforce') {
      var rates = pdIbkrPegRates_(body.fx_rates);
      var controls = null;
      if (fresh && plan.cashCents !== null) {
        controls = {};
        for (var k in body.controls) {
          if (body.controls.hasOwnProperty(k)) controls[k] = body.controls[k];
        }
        controls[PD_IBKR_CASH_LABEL] = plan.cashCents / 100;
      }
      body.rows = split.kept;
      body.fx_rates = rates;
      delete body.reconciliation_evidence;     /* enforce: the capture only */
      if (fresh) body.reconciliation_evidence = plan.packet;
      /* v1.5.16: the same packet becomes the Top_10 cockpit's funding
       * evidence (document property); off -> nothing written. */
      if (fresh && pdIbkrPublishMode_() === 'on') {
        var pub = pdIbkrPublish_(plan.packet, nowMs);
        res.published = pub.published;
        res.publishNote = pub.published ? ' | evidence published'
                                        : ' | evidence NOT published: ' + pub.reason;
      }
      if (controls) {
        body.controls = controls;
        res.controls = controls;
      }
      res.excluded = split.excluded;
      res.sent = fresh;
    }
    /* v1.5.18: one certifiable settled-cash row per Riyadh day in
     * _Cash_Snapshot, or the last-known token on a stale render
     * (PD_CASH_SNAPSHOT_WRITE); off -> no sheet access and no token. The
     * controls, the packet and res.sent above are already final. */
    var snapMode = pdCashSnapMode_();
    if (snapMode !== 'off') {
      res.cashSnapNote = pdCashSnapApply_(snapMode, plan, fresh, cap.name, nowMs).note;
    }
    res.note = pdIbkrNote_(mode, plan, fresh, split.excluded) + (res.publishNote || '');
    res.note += res.cashSnapNote || '';   /* v1.5.18 */
  } catch (e) {
    res.note = ' | ibkr evidence ERROR (' +
        String(e && e.message ? e.message : e).slice(0, 80) + ')';
  }
  return res;
}

/** PURE: 'HH:MM-HH:MM' (Riyadh) or 'always'; blank/invalid -> the default. */
function pdIbkrWindow_(raw) {
  var text = String(raw === null || raw === undefined ? '' : raw)
      .replace(/\s+/g, '').toLowerCase();
  if (text === 'always') return {always: true, text: 'always'};
  var m = text.match(/^(\d{1,2}):(\d{2})-(\d{1,2}):(\d{2})$/);
  if (!m || +m[1] > 23 || +m[2] > 59 || +m[3] > 23 || +m[4] > 59) {
    m = PD_IBKR_WINDOW_DEFAULT.match(/^(\d{1,2}):(\d{2})-(\d{1,2}):(\d{2})$/);
  }
  var pad = function (n) { return (n < 10 ? '0' : '') + n; };
  return {always: false, from: +m[1] * 60 + +m[2], to: +m[3] * 60 + +m[4],
          text: pad(+m[1]) + ':' + m[2] + '-' + pad(+m[3]) + ':' + m[4]};
}

function pdIbkrWindowOpen_(win, nowMs) {
  if (win.always) return true;
  var d = new Date(nowMs + 3 * 3600000);
  var t = d.getUTCHours() * 60 + d.getUTCMinutes();
  return win.from <= win.to ? (t >= win.from && t < win.to)
                            : (t >= win.from || t < win.to);
}

/** Time-driven (pdInstallCaptureWatcher). One decision refresh per new
 * capture that is at most 10 minutes old; observe/enforce only. */
function pdIbkrCaptureWatch() {
  var mode = pdIbkrMode_();
  if (mode === 'off') return 'off';
  var nowMs = Date.now();
  if (!pdIbkrWindowOpen_(pdIbkrWindow_(pdIbkrProp_(PD_IBKR_WINDOW_PROP)), nowMs)) {
    return 'outside window';
  }
  var lock = null;
  try {
    lock = LockService.getScriptLock();
    if (!lock.tryLock(5000)) { lock = null; return 'busy'; }
  } catch (eL) {
    return 'lock unavailable';
  }
  try {
    var cap = pdIbkrLatestCapture_(nowMs);
    if (!cap.ok) return 'no capture: ' + cap.reason;
    var props = PropertiesService.getScriptProperties();
    if (props.getProperty(PD_IBKR_LAST_PROP) === cap.id) return 'already processed';
    var capMs = pdIbkrStampMs_(cap.json ? cap.json.captured_at : null);
    if (capMs !== null && capMs > nowMs) return 'capture time ahead of the clock';
    if (capMs === null || nowMs - capMs > PD_IBKR_WATCH_MAX_AGE_MS) {
      props.setProperty(PD_IBKR_LAST_PROP, cap.id);
      return 'capture not usable for a decision';
    }
    PD_IBKR_PUBLISHED_RUN_ = null;   /* v1.5.16 */
    var outcome = String(refreshPortfolioDecision() || '');
    if (/^(NETWORK ERROR|HTTP )/.test(outcome)) return 'refresh failed: ' + outcome;
    props.setProperty(PD_IBKR_LAST_PROP, cap.id);
    /* v1.5.16: Top_10 must render inside the packet's window -> one-off trigger */
    var armed = (PD_IBKR_PUBLISHED_RUN_ && pdIbkrPublishMode_() === 'on')
        ? pdIbkrArmFollowUp_() : '';
    Logger.log('[MP-DEC v' + PD_VERSION + '] capture watcher refreshed (' +
               mode + ', status ' + outcome + (armed ? ', ' + armed : '') + ')');
    return 'refreshed' + (armed ? '; ' + armed : '');
  } catch (e) {
    Logger.log('[MP-DEC v' + PD_VERSION + '] capture watcher error: ' +
               String(e && e.message ? e.message : e).slice(0, 120));
    return 'error';
  } finally {
    if (lock) {
      try { lock.releaseLock(); } catch (eR) {}
    }
  }
}

function pdRemoveCaptureWatcher_() {
  var n = 0;
  var all = ScriptApp.getProjectTriggers();
  for (var i = 0; i < all.length; i++) {
    if (all[i].getHandlerFunction() === PD_IBKR_WATCH_HANDLER) {
      ScriptApp.deleteTrigger(all[i]);
      n++;
    }
  }
  return n;
}

/** Operator: install (or replace) the 5-minute capture watcher. */
function pdInstallCaptureWatcher() {
  var replaced = pdRemoveCaptureWatcher_();
  ScriptApp.newTrigger(PD_IBKR_WATCH_HANDLER).timeBased()
      .everyMinutes(PD_IBKR_WATCH_EVERY_MIN).create();
  var msg = '[MP-DEC v' + PD_VERSION + '] capture watcher installed: every ' +
      PD_IBKR_WATCH_EVERY_MIN + ' min, window ' +
      pdIbkrWindow_(pdIbkrProp_(PD_IBKR_WINDOW_PROP)).text + ' Riyadh, mode ' +
      pdIbkrMode_() + (replaced ? ' (replaced ' + replaced + ')' : '');
  Logger.log(msg);
  try { SpreadsheetApp.getUi().alert(msg); } catch (e) {}
  return msg;
}

/** Operator: remove the capture watcher trigger(s). */
function pdRemoveCaptureWatcher() {
  var msg = '[MP-DEC v' + PD_VERSION + '] capture watcher removed: ' +
      pdRemoveCaptureWatcher_();
  Logger.log(msg);
  try { SpreadsheetApp.getUi().alert(msg); } catch (e) {}
  return msg;
}

function pdIbkrWatcherState_() {
  try {
    var n = 0;
    var all = ScriptApp.getProjectTriggers();
    for (var i = 0; i < all.length; i++) {
      if (all[i].getHandlerFunction() === PD_IBKR_WATCH_HANDLER) n++;
    }
    return n ? 'installed (' + n + ', every ' + PD_IBKR_WATCH_EVERY_MIN +
               ' min, window ' + pdIbkrWindow_(pdIbkrProp_(PD_IBKR_WINDOW_PROP)).text +
               ' Riyadh)'
             : 'not installed (run pdInstallCaptureWatcher)';
  } catch (e) {
    return 'unknown (' + String(e && e.message ? e.message : e).slice(0, 60) + ')';
  }
}

/* ----- v1.5.16 evidence publication + follow-up render ------------------- */

function pdIbkrPublishMode_() {
  return pdIbkrProp_(PD_IBKR_PUBLISH_PROP).toLowerCase() === 'on' ? 'on' : 'off';
}

/** The SENT packet -> document property TFB_PORTFOLIO_RECONCILIATION_EVIDENCE_V1
 * (the one 16_Decision_Top10 forwards; same 9,000-char limit). Records the
 * publication for this execution only. Never logs the packet. */
function pdIbkrPublish_(packet, nowMs) {
  var out = {published: false, reason: ''};
  try {
    var text = JSON.stringify(packet);
    if (!text || text.length > PD_EVIDENCE_MAX_CHARS) {
      out.reason = 'packet oversized';
      return out;
    }
    var props = PropertiesService.getDocumentProperties();
    if (!props) { out.reason = 'document properties unavailable'; return out; }
    props.setProperty(PD_EVIDENCE_PROP, text);
    PD_IBKR_PUBLISHED_RUN_ = {at_ms: nowMs,
                              captured_at: String(packet && packet.captured_at || '')};
    out.published = true;
  } catch (e) {
    out.reason = 'publish failed';
  }
  return out;
}

function pdIbkrRemoveFollowUp_() {
  var n = 0;
  try {
    var all = ScriptApp.getProjectTriggers();
    for (var i = 0; i < all.length; i++) {
      if (all[i].getHandlerFunction() === PD_IBKR_FOLLOWUP_HANDLER) {
        ScriptApp.deleteTrigger(all[i]);
        n++;
      }
    }
  } catch (e) {}
  return n;
}

/** One-off trigger: Top_10 renders ~1 min after the publication, inside the
 * packet's 14-minute acceptance window. Never throws. */
function pdIbkrArmFollowUp_() {
  try {
    pdIbkrRemoveFollowUp_();
    ScriptApp.newTrigger(PD_IBKR_FOLLOWUP_HANDLER).timeBased()
        .after(PD_IBKR_FOLLOWUP_DELAY_MS).create();
    return 'follow-up armed';
  } catch (e) {
    return 'follow-up not armed (' +
        String(e && e.message ? e.message : e).slice(0, 60) + ')';
  }
}

/** PURE: should the follow-up render Top_10 now? s = the Decision Chain's
 * read inputs (26_Decision_Chain tfbDcReadInputs_) or null. */
function pdIbkrFollowUpCore_(mode, packetAgeMs, hasTop10, s) {
  if (mode !== 'on') return {go: false, reason: 'publish off'};
  if (!hasTop10) return {go: false, reason: 'refreshDecisionTop10 unavailable'};
  if (packetAgeMs === null || packetAgeMs === undefined) {
    return {go: false, reason: 'no published packet'};
  }
  if (packetAgeMs < 0) return {go: false, reason: 'packet ahead of the clock'};
  if (packetAgeMs > PD_IBKR_FOLLOWUP_MAX_AGE_MS) {
    return {go: false, reason: 'packet too old (' + pdIbkrAge_(packetAgeMs) + ')'};
  }
  if (s) {
    if (s.automationAllowed === false) return {go: false, reason: 'automation paused'};
    if (s.inflight) return {go: false, reason: 'sync in flight'};
    if (s.cockpitRunning) return {go: false, reason: 'cockpit refresh in progress'};
    if (s.quiet) return {go: false, reason: 'quiet window'};
  }
  return {go: true, reason: 'packet age ' + pdIbkrAge_(packetAgeMs)};
}

/** One _Run_Log row (10-column house format). Never throws. v1.5.18: the
 * optional handler / page default to the follow-up's own, so every earlier
 * caller writes the same row. */
function pdIbkrRunLog_(level, status, message, ms, details, handler, page) {
  try {
    var sh = SpreadsheetApp.getActiveSpreadsheet().getSheetByName('_Run_Log');
    if (!sh) return false;
    var dj = '{}';
    try { dj = JSON.stringify(details || {}); } catch (eJ) {}
    sh.appendRow([new Date(), String(level || 'INFO'), String(handler || PD_IBKR_FOLLOWUP_HANDLER),
                  String(page || 'Top_10_Investments'), String(status || ''),
                  String(message || '').slice(0, 400), '', '',
                  ms === null || ms === undefined ? '' : String(ms), dj]);
    return true;
  } catch (e) { return false; }
}

/** Time-driven once (pdIbkrArmFollowUp_): render Top_10 while the published
 * packet is fresh, under the Decision Chain's guards when that file is
 * present. Clears its own trigger first. Never throws. */
function pdIbkrEvidenceFollowUp() {
  var removed = pdIbkrRemoveFollowUp_();
  var nowMs = Date.now();
  var packet = pdEvidencePacket_();
  var capMs = packet ? pdIbkrStampMs_(packet.captured_at) : null;
  var age = capMs === null ? null : nowMs - capMs;
  var s = null;
  try {
    if (typeof tfbDcReadInputs_ === 'function') {
      s = tfbDcReadInputs_(SpreadsheetApp.getActiveSpreadsheet(), 'on',
                           {pd: '', t10: '', claim: null, attempts: {}}, nowMs);
    }
  } catch (eS) { s = null; }
  var d = pdIbkrFollowUpCore_(pdIbkrPublishMode_(), age,
                              typeof refreshDecisionTop10 === 'function', s);
  var t0 = Date.now(), outcome;
  if (d.go) {
    try {
      refreshDecisionTop10();
      outcome = 'rendered';
    } catch (eR) {
      outcome = 'error: ' + String(eR && eR.message ? eR.message : eR).slice(0, 120);
    }
  } else {
    outcome = 'skipped: ' + d.reason;
  }
  /* v1.5.18: a retry run is marked; a cockpit collision on a first run may
   * arm ONE retry (PD_IBKR_FOLLOWUP_RETRY=on). Off, or any other skip, adds
   * nothing to the line, the row or the details. */
  var isRetry = PD_IBKR_RETRY_RUN_ !== null;
  if (isRetry && PD_IBKR_RETRY_RUN_.removed) removed = PD_IBKR_RETRY_RUN_.removed;
  var retry = d.go ? '' : pdIbkrRetryAfterSkip_(d.reason, age, isRetry);
  var line = '[MP-DEC v' + PD_VERSION + '] evidence follow-up' + (isRetry ? ' (retry)' : '') +
      ' -> ' + outcome +
      ' (' + d.reason + (removed ? '; trigger cleared' : '') + (retry ? '; ' + retry : '') + ')';
  try { Logger.log(line); } catch (eL) {}
  var details = {version: PD_VERSION, go: d.go};
  if (retry) details.retry = retry;
  pdIbkrRunLog_(outcome === 'rendered' || !d.go ? 'INFO' : 'ERROR',
                outcome === 'rendered' ? 'OK' : (d.go ? 'FAILED' : 'SKIPPED'),
                line, Date.now() - t0, details, isRetry ? PD_IBKR_RETRY_HANDLER : null);
  return outcome;
}

function pdIbkrFollowUpState_() {
  try {
    var n = 0;
    var all = ScriptApp.getProjectTriggers();
    for (var i = 0; i < all.length; i++) {
      if (all[i].getHandlerFunction() === PD_IBKR_FOLLOWUP_HANDLER) n++;
    }
    return n ? n + ' armed' : 'none armed';
  } catch (e) {
    return 'unknown';
  }
}

/* ----- v1.5.18 cash snapshot writer + last-known cash + follow-up retry -- */

var PD_CASH_SNAP_PROP = 'PD_CASH_SNAPSHOT_WRITE';    /* off (default) | observe | on */
var PD_CASH_SNAP_LAST_PROP = 'PD_CASH_SNAPSHOT_LAST'; /* Riyadh date of the last row written here */
var PD_CASH_SNAP_SHEET = '_Cash_Snapshot';
var PD_CASH_SNAP_TYPE = 'SNAPSHOT (IBKR capture)';
var PD_CASH_SNAP_BALANCE_TYPE = 'settled_cash';
var PD_CASH_SNAP_HANDLER = 'pdCashSnapApply_';
var PD_CASH_SNAP_SCAN_ROWS = 400;        /* tail rows read for the same-day check */
var PD_CASH_SNAP_MAX_COLS = 60;
var PD_CASH_SNAP_RIYADH_MS = 3 * 3600000;
var PD_CASH_SNAP_DAY_MS = 86400000;
/* The header names the export audit certifies (scripts/tfb_export_audit.py,
 * cash certification contract v1.1.1); the first alias found wins. */
var PD_CASH_SNAP_FIELDS = [
  {key: 'date', names: ['Date'], required: true},
  {key: 'time', names: ['Time'], required: true},
  {key: 'balance_sar', names: ['Balance SAR'], required: true},
  {key: 'account', names: ['Account', 'Account ID'], required: true},
  {key: 'currency', names: ['Currency', 'Ccy'], required: true},
  {key: 'balance_type', names: ['Balance Type'], required: true},
  {key: 'balance', names: ['Balance', 'Native Balance'], required: false},
  {key: 'fx', names: ['FX to SAR'], required: false},
  {key: 'fx_asof', names: ['FX As Of'], required: false},
  {key: 'asof', names: ['As Of', 'Timestamp'], required: false},
  {key: 'type', names: ['Type'], required: false},
  {key: 'amount_sar', names: ['Amount SAR'], required: false},
  {key: 'delta', names: ['Delta vs Prev'], required: false},
  {key: 'note', names: ['Note'], required: false},
  {key: 'source', names: ['Source Ref', 'Source', 'Evidence Ref'], required: false},
  {key: 'fx_source', names: ['FX Source'], required: false},
  {key: 'writer', names: ['Writer'], required: false}
];
var PD_CASH_SNAP_FOREIGN_KEYS = ['balance', 'fx', 'fx_asof'];   /* required for a non-SAR balance */
var PD_IBKR_RETRY_PROP = 'PD_IBKR_FOLLOWUP_RETRY';   /* off (default) | on */
var PD_IBKR_RETRY_HANDLER = 'pdIbkrEvidenceFollowUpRetry';
var PD_IBKR_RETRY_DELAY_MS = 180000;
var PD_IBKR_RETRY_REASON = 'cockpit refresh in progress';
var PD_IBKR_RETRY_RUN_ = null;   /* set by pdIbkrEvidenceFollowUpRetry for its own execution */

/** v1.5.18: observe | on when the property says so (trimmed, any case);
 * anything else, absent included, 'off'. Never throws. */
function pdCashSnapMode_() {
  var v = pdIbkrProp_(PD_CASH_SNAP_PROP).toLowerCase();
  return (v === 'observe' || v === 'on') ? v : 'off';
}

/** PURE: an instant -> its Riyadh calendar parts (UTC+3, no DST). */
function pdCashSnapRiyadh_(ms) {
  var iso = new Date(ms + PD_CASH_SNAP_RIYADH_MS).toISOString();
  var y = +iso.slice(0, 4), mo = +iso.slice(5, 7), d = +iso.slice(8, 10);
  return {date: iso.slice(0, 10), time: iso.slice(11, 19), hhmm: iso.slice(11, 16),
          iso: iso.slice(0, 19) + '+03:00',
          midnightMs: Date.UTC(y, mo - 1, d) - PD_CASH_SNAP_RIYADH_MS};
}

/** PURE: the header row -> {ok, reason, idx: {key: 0-based column}, width}.
 * idx is filled for every name found even when a required one is missing,
 * so a legacy header can still serve the last-known note. */
function pdCashSnapHeaderMap_(header) {
  var out = {ok: false, reason: '', idx: {}, width: 0};
  var names = [];
  for (var i = 0; i < (header || []).length; i++) {
    names.push(String(header[i] === null || header[i] === undefined ? '' : header[i])
        .replace(/^\s+|\s+$/g, ''));
  }
  out.width = names.length;
  if (!names.length || !names.join('')) {
    out.reason = 'header empty';
    return out;
  }
  var missing = [];
  for (var f = 0; f < PD_CASH_SNAP_FIELDS.length; f++) {
    var field = PD_CASH_SNAP_FIELDS[f], at = -1;
    for (var a = 0; a < field.names.length && at < 0; a++) {
      for (var c = 0; c < names.length; c++) {
        if (names[c] === field.names[a]) { at = c; break; }
      }
    }
    if (at >= 0) out.idx[field.key] = at;
    else if (field.required) missing.push(field.names[0]);
  }
  if (missing.length) {
    out.reason = 'header lacks ' + missing.join(', ');
    return out;
  }
  out.ok = true;
  return out;
}

/** PURE: a Balance SAR cell -> integer cents, or null (text with thousands
 * separators is accepted; anything that is not a plain amount is not). */
function pdCashSnapCents_(value) {
  if (typeof value === 'number') return pdIbkrUnits_(value, 2);
  if (typeof value === 'string') return pdIbkrUnits_(value.replace(/,/g, ''), 2);
  return null;
}

/** PURE: a row's Date / Time / As Of cells -> {ms, hasTime}. An As Of value
 * wins when it parses (a Date keeps its instant; a naive string is Riyadh);
 * else the Riyadh day of Date plus a Time cell (a Date's wall clock, a day
 * fraction, or 'HH:mm[:ss]'); a day without a time is its Riyadh midnight
 * with hasTime false; no day -> ms null. */
function pdCashSnapStampMs_(dateCell, timeCell, asofCell) {
  var out = {ms: null, hasTime: false};
  if (asofCell !== null && asofCell !== undefined && asofCell !== '') {
    var asMs = pdSrcStampMs_(asofCell);
    if (asMs !== null) { out.ms = asMs; out.hasTime = true; return out; }
  }
  var day = pdPostEarnRiyadhDay_(dateCell);
  if (day === null) return out;
  out.ms = day * PD_CASH_SNAP_DAY_MS - PD_CASH_SNAP_RIYADH_MS;
  var dayMs = null;
  if (Object.prototype.toString.call(timeCell) === '[object Date]') {
    if (isFinite(timeCell.getTime())) {
      dayMs = (timeCell.getTime() + PD_CASH_SNAP_RIYADH_MS) % PD_CASH_SNAP_DAY_MS;
      if (dayMs < 0) dayMs += PD_CASH_SNAP_DAY_MS;
    }
  } else if (typeof timeCell === 'number') {
    if (isFinite(timeCell) && timeCell >= 0 && timeCell < 1) {
      dayMs = Math.round(timeCell * PD_CASH_SNAP_DAY_MS);
    }
  } else if (typeof timeCell === 'string') {
    var m = timeCell.replace(/^\s+|\s+$/g, '').match(/^(\d{1,2}):(\d{2})(?::(\d{2}))?$/);
    if (m && +m[1] <= 23 && +m[2] <= 59 && (!m[3] || +m[3] <= 59)) {
      dayMs = ((+m[1]) * 3600 + (+m[2]) * 60 + (m[3] ? +m[3] : 0)) * 1000;
    }
  }
  if (dayMs !== null) { out.ms += dayMs; out.hasTime = true; }
  return out;
}

/** Bounded read of the tab: the header row (<= 60 columns) and the last
 * <= 400 data rows. {header, map, rows, lastRow, firstRow}. */
function pdCashSnapRead_(sh) {
  var out = {header: [], map: null, rows: [], lastRow: 0, firstRow: 0};
  var lastRow = sh.getLastRow(), lastCol = sh.getLastColumn();
  if (!(lastRow >= 1 && lastCol >= 1)) {
    out.map = pdCashSnapHeaderMap_([]);
    return out;
  }
  var width = Math.min(lastCol, PD_CASH_SNAP_MAX_COLS);
  out.header = sh.getRange(1, 1, 1, width).getValues()[0];
  out.map = pdCashSnapHeaderMap_(out.header);
  out.lastRow = lastRow;
  if (lastRow >= 2) {
    var from = Math.max(2, lastRow - PD_CASH_SNAP_SCAN_ROWS + 1);
    out.firstRow = from;
    out.rows = sh.getRange(from, 1, lastRow - from + 1, width).getValues();
  }
  return out;
}

/** PURE: the tail rows -> {exists: a row carries the Riyadh day dayInt (any
 * writer), prev: the newest numeric Balance SAR, newest: {balanceCents,
 * stampMs, hasTime}} -- the newest row is the last one with a numeric
 * Balance SAR, the row the export audit certifies. */
function pdCashSnapTailScan_(read, dayInt) {
  var out = {exists: false, prev: null, newest: null};
  var idx = read && read.map ? read.map.idx : {};
  var rows = read && read.rows ? read.rows : [];
  for (var r = rows.length - 1; r >= 0; r--) {
    var row = rows[r] || [];
    var dcell = idx.hasOwnProperty('date') ? row[idx.date] : null;
    if (dayInt !== null && !out.exists && pdPostEarnRiyadhDay_(dcell) === dayInt) {
      out.exists = true;
    }
    if (!out.newest && idx.hasOwnProperty('balance_sar')) {
      var cents = pdCashSnapCents_(row[idx.balance_sar]);
      if (cents !== null) {
        var st = pdCashSnapStampMs_(dcell,
            idx.hasOwnProperty('time') ? row[idx.time] : null,
            idx.hasOwnProperty('asof') ? row[idx.asof] : null);
        out.newest = {balanceCents: cents, stampMs: st.ms, hasTime: st.hasTime};
        out.prev = cents / 100;
      }
    }
    if (out.newest && (dayInt === null || out.exists)) break;
  }
  return out;
}

/** PURE: the _Cash_Snapshot row for a certifiable plan -> {ok, reason, row,
 * date, cells}. One cash currency only. Balance SAR is the plan's certified
 * cents (the figure the request carries); Balance is the native settled
 * cash less working-BUY reservations, the figure those cents are derived
 * from, so Balance SAR = Balance x FX within the audit's one halala. */
function pdCashSnapRow_(map, plan, capName, nowMs, prevBalance) {
  var out = {ok: false, reason: '', row: null, date: '', cells: null};
  if (!(map && map.ok)) { out.reason = map ? map.reason : 'header unknown'; return out; }
  if (!(plan && plan.ok === true && plan.packet)) { out.reason = 'no valid plan'; return out; }
  if (plan.cashCents === null || plan.cashCents === undefined) {
    out.reason = 'cash withheld (' + (plan.cashNote || 'not certifiable') + ')';
    return out;
  }
  var acct = plan.packet.accounts && plan.packet.accounts[0];
  var cashRows = (acct && acct.cash) ? acct.cash : [];
  if (cashRows.length !== 1) {
    var ccys = [];
    for (var i = 0; i < cashRows.length; i++) ccys.push(cashRows[i].currency);
    out.reason = 'several cash currencies (' + ccys.join(',') + '); one-currency rows only';
    return out;
  }
  var ccy = pdIbkrSym_(cashRows[0].currency);
  var settled = pdIbkrUnits_(cashRows[0].settled_cash, 6);
  var reserved = pdIbkrUnits_(cashRows[0].reserved_cash, 6);
  if (settled === null || reserved === null || !PD_IBKR_RATE_X100.hasOwnProperty(ccy)) {
    out.reason = 'native cash unreadable';
    return out;
  }
  if (ccy !== 'SAR') {
    var lacks = [];
    for (var k = 0; k < PD_CASH_SNAP_FOREIGN_KEYS.length; k++) {
      var key = PD_CASH_SNAP_FOREIGN_KEYS[k];
      if (!map.idx.hasOwnProperty(key)) {
        for (var f = 0; f < PD_CASH_SNAP_FIELDS.length; f++) {
          if (PD_CASH_SNAP_FIELDS[f].key === key) lacks.push(PD_CASH_SNAP_FIELDS[f].names[0]);
        }
      }
    }
    if (lacks.length) { out.reason = 'header lacks ' + lacks.join(', '); return out; }
  }
  var native = Number(pdIbkrUnitsText_(settled - reserved, 6));
  var rate = PD_IBKR_RATE_X100[ccy] / 100;
  var cap = pdCashSnapRiyadh_(plan.capturedMs);
  var now = pdCashSnapRiyadh_(nowMs);
  var balance = plan.cashCents / 100;
  var ref = 'ibkr-capture:' + String(capName || '');
  var writer = '10_My_Portfolio v' + PD_VERSION;
  var cells = {
    date: new Date(cap.midnightMs),
    time: cap.time,
    asof: cap.iso,
    type: PD_CASH_SNAP_TYPE,
    amount_sar: 0,
    balance_sar: balance,
    delta: (typeof prevBalance === 'number' && isFinite(prevBalance))
        ? Math.round((balance - prevBalance) * 100) / 100 : '',
    note: ref + '; captured_at ' + String(plan.packet.captured_at || '') +
        '; written ' + now.date + ' ' + now.hhmm + ' Riyadh, age ' + pdIbkrAge_(plan.ageMs) +
        '; settled ' + pdIbkrUnitsText_(settled, 6) + ' ' + ccy +
        ', reserved ' + pdIbkrUnitsText_(reserved, 6) + ' ' + ccy +
        '; FX ' + PD_IBKR_FX_SOURCE + ' @ ' + rate + '; writer ' + writer,
    account: 'IBKR (' + String(acct.account_id || '') + ')',
    currency: ccy,
    balance_type: PD_CASH_SNAP_BALANCE_TYPE,
    balance: native,
    fx: rate,
    fx_asof: cap.iso,
    source: ref,
    fx_source: PD_IBKR_FX_SOURCE,
    writer: writer
  };
  var row = [];
  for (var c = 0; c < map.width; c++) row.push('');
  for (var name in cells) {
    if (cells.hasOwnProperty(name) && map.idx.hasOwnProperty(name)) row[map.idx[name]] = cells[name];
  }
  out.ok = true;
  out.row = row;
  out.date = cap.date;
  out.cells = cells;
  return out;
}

/** PURE: the status-line token (never the receipt phrase; bounded). */
function pdCashSnapToken_(mode, ok, text) {
  var token;
  if (mode === 'observe') {
    token = ok ? ' | [cash-snapshot-observe] would append (' + text + ')'
               : ' | [cash-snapshot-observe] would not append: ' + text;
  } else {
    token = ok ? ' | cash snapshot appended (' + text + ')' : ' | cash snapshot ' + text;
  }
  return token.replace(/source\s+readiness/gi, 'source check').slice(0, 400);
}

/** The newest _Cash_Snapshot row (any writer) as a presentation-only token
 * for a render whose capture is not fresh. Never throws. */
function pdCashSnapLastKnownNote_(nowMs) {
  try {
    var sh = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(PD_CASH_SNAP_SHEET);
    if (!sh) return ' | last known cash unavailable (' + PD_CASH_SNAP_SHEET + ' missing)';
    var scan = pdCashSnapTailScan_(pdCashSnapRead_(sh), null);
    if (!scan.newest) return ' | last known cash unavailable (no Balance SAR row)';
    var n = scan.newest, when;
    if (n.stampMs === null) {
      when = 'date unknown';
    } else {
      var rp = pdCashSnapRiyadh_(n.stampMs);
      if (n.hasTime) {
        when = 'as of ' + rp.date + ' ' + rp.hhmm + ' Riyadh, ' + pdIbkrAge_(nowMs - n.stampMs) + ' old';
      } else {
        var endMs = n.stampMs + PD_CASH_SNAP_DAY_MS;
        when = 'as of ' + rp.date + ' (no time), ' +
            (nowMs >= endMs ? 'at least ' + pdIbkrAge_(nowMs - endMs) + ' old' : 'today');
      }
    }
    return (' | last known cash ' + pdIbkrCentsText_(n.balanceCents) + ' SAR (' + when +
            '; not applied to funding)').replace(/source\s+readiness/gi, 'source check');
  } catch (e) {
    return ' | last known cash unavailable (' +
        String(e && e.message ? e.message : e).slice(0, 60) + ')';
  }
}

/** v1.5.18: the gated writer. mode is observe | on; plan / fresh / capName
 * come from pdIbkrApply_. Not fresh -> the last-known token only. Fresh and
 * certifiable -> one row per Riyadh day, append-only, by header name;
 * observe -> the would-append line instead. Never throws; the funding path
 * never sees this result. Returns {note, written, reason, date}. */
function pdCashSnapApply_(mode, plan, fresh, capName, nowMs) {
  var out = {note: '', written: false, reason: '', date: ''};
  try {
    if (!fresh) {
      out.note = pdCashSnapLastKnownNote_(nowMs);
      return out;
    }
    if (!(plan && plan.ok === true)) { out.reason = 'no valid plan'; }
    else if (plan.cashCents === null || plan.cashCents === undefined) {
      out.reason = 'cash withheld (' + (plan.cashNote || 'not certifiable') + ')';
    }
    if (out.reason) {
      out.note = pdCashSnapToken_(mode, false, mode === 'on' ? 'NOT appended: ' + out.reason : out.reason);
      if (mode === 'on') {
        pdIbkrRunLog_('INFO', 'SKIPPED', '[MP-DEC v' + PD_VERSION + '] cash snapshot not appended: ' +
            out.reason, null, {version: PD_VERSION, mode: mode}, PD_CASH_SNAP_HANDLER, PD_CASH_SNAP_SHEET);
      }
      return out;
    }
    var day = pdCashSnapRiyadh_(plan.capturedMs).date;
    out.date = day;
    if (pdIbkrProp_(PD_CASH_SNAP_LAST_PROP) === day) {
      out.reason = 'row for ' + day + ' exists';
      out.note = pdCashSnapToken_(mode, false, mode === 'on' ? 'kept: ' + out.reason : out.reason);
      return out;
    }
    var sh = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(PD_CASH_SNAP_SHEET);
    var built = null;
    if (!sh) {
      out.reason = PD_CASH_SNAP_SHEET + ' missing';
    } else {
      var read = pdCashSnapRead_(sh);
      if (!read.map.ok) {
        out.reason = read.map.reason;
      } else {
        var scan = pdCashSnapTailScan_(read, pdPostEarnRiyadhDay_(day));
        if (scan.exists) {
          out.reason = 'row for ' + day + ' exists';
          out.note = pdCashSnapToken_(mode, false, mode === 'on' ? 'kept: ' + out.reason : out.reason);
          return out;
        }
        built = pdCashSnapRow_(read.map, plan, capName, nowMs, scan.prev);
        if (!built.ok) out.reason = built.reason;
      }
    }
    if (out.reason) {
      out.note = pdCashSnapToken_(mode, false, mode === 'on' ? 'NOT appended: ' + out.reason : out.reason);
      try {
        Logger.log('[MP-DEC v' + PD_VERSION + '] cash snapshot (' + mode + ') not written: ' + out.reason);
      } catch (eL1) {}
      if (mode === 'on') {
        pdIbkrRunLog_('INFO', 'SKIPPED', '[MP-DEC v' + PD_VERSION + '] cash snapshot not appended: ' +
            out.reason, null, {version: PD_VERSION, mode: mode}, PD_CASH_SNAP_HANDLER, PD_CASH_SNAP_SHEET);
      }
      return out;
    }
    var cells = built.cells;
    var sar = pdIbkrCentsText_(plan.cashCents);
    if (mode === 'observe') {
      out.note = pdCashSnapToken_(mode, true, day + ' ' + cells.time + ' Riyadh; ' + cells.account +
          '; ' + cells.currency + ' ' + cells.balance + ' ' + cells.balance_type + '; ' + sar +
          ' SAR; FX ' + cells.fx + ' ' + cells.fx_source + '; delta ' +
          (cells.delta === '' ? 'n/a' : cells.delta) + '; ' + cells.source);
      try {
        Logger.log('[MP-DEC v' + PD_VERSION + '] cash snapshot (observe) would append a row for ' +
                   day + ' (capture ' + cells.time + ' Riyadh, age ' + pdIbkrAge_(plan.ageMs) + ')');
      } catch (eL2) {}
      return out;
    }
    var props = PropertiesService.getScriptProperties();
    props.setProperty(PD_CASH_SNAP_LAST_PROP, day);
    try {
      sh.appendRow(built.row);
    } catch (eW) {
      try { props.deleteProperty(PD_CASH_SNAP_LAST_PROP); } catch (eD) {}
      throw eW;
    }
    out.written = true;
    out.note = pdCashSnapToken_(mode, true, day + ' ' + cells.time.slice(0, 5) + ' Riyadh; ' + sar +
        ' SAR; ' + cells.currency + ' ' + cells.balance + ' ' + cells.balance_type +
        '; FX ' + cells.fx);
    var line = '[MP-DEC v' + PD_VERSION + '] cash snapshot appended for ' + day + ' (capture ' +
        cells.time.slice(0, 5) + ' Riyadh, age ' + pdIbkrAge_(plan.ageMs) + ')';
    try { Logger.log(line); } catch (eL3) {}
    pdIbkrRunLog_('INFO', 'OK', line, null, {version: PD_VERSION, mode: mode, date: day,
                  age_ms: plan.ageMs}, PD_CASH_SNAP_HANDLER, PD_CASH_SNAP_SHEET);
  } catch (e) {
    out.note = ' | cash snapshot ERROR (' +
        String(e && e.message ? e.message : e).slice(0, 80) + ')';
    try {
      pdIbkrRunLog_('ERROR', 'FAILED', '[MP-DEC v' + PD_VERSION + '] cash snapshot write failed: ' +
          String(e && e.message ? e.message : e).slice(0, 120), null,
          {version: PD_VERSION, mode: mode}, PD_CASH_SNAP_HANDLER, PD_CASH_SNAP_SHEET);
    } catch (eR) {}
  }
  return out;
}

/** Self-test: the tab's header verdict and newest row day (never amounts). */
function pdCashSnapSheetState_() {
  try {
    var sh = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(PD_CASH_SNAP_SHEET);
    if (!sh) return PD_CASH_SNAP_SHEET + ': missing';
    var read = pdCashSnapRead_(sh);
    var scan = pdCashSnapTailScan_(read, null);
    var newest = 'none';
    if (scan.newest) {
      newest = scan.newest.stampMs === null ? 'date unknown'
          : pdCashSnapRiyadh_(scan.newest.stampMs).date + (scan.newest.hasTime ? '' : ' (no time)');
    }
    return PD_CASH_SNAP_SHEET + ': ' + (read.map.ok ? 'header ok (' + read.map.width + ' columns)'
                                                    : read.map.reason) +
        '; rows ' + Math.max(0, read.lastRow - 1) + '; newest row ' + newest;
  } catch (e) {
    return PD_CASH_SNAP_SHEET + ': unknown (' + String(e && e.message ? e.message : e).slice(0, 60) + ')';
  }
}

/** PURE self-check of the writer's core on synthetic values. */
function pdCashSnapCoreOk_() {
  try {
    var full = pdCashSnapHeaderMap_(['Date', 'Time', 'Type', 'Amount SAR', 'Balance SAR',
        'Delta vs Prev', 'Note', 'Account', 'Currency', 'Balance Type', 'Balance', 'FX to SAR',
        'FX As Of']);
    var legacy = pdCashSnapHeaderMap_(['Date', 'Time', 'Type', 'Amount SAR', 'Balance SAR',
        'Delta vs Prev', 'Note']);
    if (!full.ok || full.width !== 13 || legacy.ok ||
        legacy.reason !== 'header lacks Account, Currency, Balance Type') return false;
    if (pdCashSnapHeaderMap_([]).reason !== 'header empty') return false;
    var capMs = Date.UTC(2026, 10, 2, 7, 6, 12);
    var plan = {ok: true, cashCents: 7274700, cashNote: '', capturedMs: capMs, ageMs: 300000,
                packet: {captured_at: '2026-11-02T07:06:12.000Z', accounts: [{account_id: 'alias',
                         cash: [{currency: 'USD', settled_cash: '19399.2', reserved_cash: '0'}]}]}};
    var r = pdCashSnapRow_(full, plan, 'TFB_IBKR_Capture_selftest.json', capMs + 300000, 72000);
    if (!r.ok || r.date !== '2026-11-02' || r.row.length !== 13) return false;
    var c = r.cells;
    if (c.time !== '10:06:12' || c.asof !== '2026-11-02T10:06:12+03:00' ||
        c.balance_sar !== 72747 || c.balance !== 19399.2 || c.fx !== 3.75 ||
        c.currency !== 'USD' || c.balance_type !== 'settled_cash' || c.type !== PD_CASH_SNAP_TYPE ||
        c.account !== 'IBKR (alias)' || c.delta !== 747 || c.fx_asof !== c.asof ||
        Math.abs(c.balance * c.fx - c.balance_sar) > 0.01 ||
        r.row[4] !== 72747 || r.row[7] !== 'IBKR (alias)' || r.row[9] !== 'settled_cash') return false;
    if (pdCashSnapRow_(full, {ok: true, cashCents: null, cashNote: 'x', packet: {}}, 'f', 0, null)
        .reason !== 'cash withheld (x)') return false;
    if (pdCashSnapRow_(legacy, plan, 'f', 0, null).ok) return false;
    var tail = {map: full, rows: [
      [new Date(capMs - 2 * PD_CASH_SNAP_DAY_MS), '', 'SNAPSHOT', '', 72000, '', 'n'],
      [new Date(capMs), '10:06:12', 'SNAPSHOT', '', 72747, '', 'n']]};
    var scan = pdCashSnapTailScan_(tail, pdPostEarnRiyadhDay_('2026-11-02'));
    if (!scan.exists || scan.prev !== 72747 || !scan.newest.hasTime) return false;
    var other = pdCashSnapTailScan_(tail, pdPostEarnRiyadhDay_('2026-11-03'));
    if (other.exists) return false;
    var st = pdCashSnapStampMs_(new Date(capMs), null, null);
    if (st.hasTime || st.ms !== Date.UTC(2026, 10, 1, 21, 0, 0)) return false;
    return pdCashSnapMode_() === 'off' || pdCashSnapMode_() === 'observe' || pdCashSnapMode_() === 'on';
  } catch (e) {
    return false;
  }
}

/** v1.5.18: 'on' only when PD_IBKR_FOLLOWUP_RETRY says so. */
function pdIbkrRetryMode_() {
  return pdIbkrProp_(PD_IBKR_RETRY_PROP).toLowerCase() === 'on' ? 'on' : 'off';
}

/** PURE: arm ONE retry? Only on the first run, only after a cockpit
 * collision, only when the packet is still inside its window when the
 * retry fires. The retry run never re-arms. */
function pdIbkrRetryCore_(mode, reason, packetAgeMs, isRetry) {
  if (mode !== 'on') return {arm: false, reason: 'retry off'};
  if (isRetry) return {arm: false, reason: 'a retry never re-arms'};
  if (reason !== PD_IBKR_RETRY_REASON) return {arm: false, reason: 'not a cockpit collision'};
  if (typeof packetAgeMs !== 'number' || !isFinite(packetAgeMs) || packetAgeMs < 0) {
    return {arm: false, reason: 'packet age unknown'};
  }
  var then = packetAgeMs + PD_IBKR_RETRY_DELAY_MS;
  if (then > PD_IBKR_FOLLOWUP_MAX_AGE_MS) {
    return {arm: false, reason: 'packet would be ' + pdIbkrAge_(then) + ' old at the retry (limit 14m)'};
  }
  return {arm: true, reason: 'packet ' + pdIbkrAge_(then) + ' old at the retry'};
}

function pdIbkrRemoveRetry_() {
  var n = 0;
  try {
    var all = ScriptApp.getProjectTriggers();
    for (var i = 0; i < all.length; i++) {
      if (all[i].getHandlerFunction() === PD_IBKR_RETRY_HANDLER) {
        ScriptApp.deleteTrigger(all[i]);
        n++;
      }
    }
  } catch (e) {}
  return n;
}

/** One-off trigger: the retry fires 3 minutes later. Never throws. */
function pdIbkrArmRetry_() {
  try {
    pdIbkrRemoveRetry_();
    ScriptApp.newTrigger(PD_IBKR_RETRY_HANDLER).timeBased()
        .after(PD_IBKR_RETRY_DELAY_MS).create();
    return 'retry armed (+3m)';
  } catch (e) {
    return 'retry not armed (' + String(e && e.message ? e.message : e).slice(0, 60) + ')';
  }
}

/** After a skipped follow-up: the line token ('' when the gate is off or
 * the skip is not a cockpit collision on a first run). */
function pdIbkrRetryAfterSkip_(reason, packetAgeMs, isRetry) {
  if (!isRetry && reason !== PD_IBKR_RETRY_REASON) return '';
  var mode = pdIbkrRetryMode_();
  if (mode !== 'on') return '';
  var rc = pdIbkrRetryCore_(mode, reason, packetAgeMs, isRetry);
  return rc.arm ? pdIbkrArmRetry_() + ' (' + rc.reason + ')' : 'retry not armed: ' + rc.reason;
}

/** Time-driven once (pdIbkrArmRetry_): the one retry of the follow-up.
 * Clears its own trigger, marks the execution, runs the same guards and
 * render as pdIbkrEvidenceFollowUp, never re-arms. */
function pdIbkrEvidenceFollowUpRetry() {
  var removed = pdIbkrRemoveRetry_();
  PD_IBKR_RETRY_RUN_ = {removed: removed};
  try {
    return pdIbkrEvidenceFollowUp();
  } finally {
    PD_IBKR_RETRY_RUN_ = null;
  }
}

function pdIbkrRetryState_() {
  try {
    var n = 0;
    var all = ScriptApp.getProjectTriggers();
    for (var i = 0; i < all.length; i++) {
      if (all[i].getHandlerFunction() === PD_IBKR_RETRY_HANDLER) n++;
    }
    return n ? n + ' armed' : 'none armed';
  } catch (e) {
    return 'unknown';
  }
}

/** PURE: one OUTSIDE EXECUTION SCOPE display row. */
function pdScopeToRow_(r) {
  r = r || {};
  return [pdCell_(r['Symbol']), pdCell_(r['Name']), pdCell_(r['Currency']),
          pdCell_(r['Quantity']), pdCell_(r['Avg Cost']),
          pdCell_(r['Current Price']), 'outside execution scope'];
}

function pdTokens_(ss) {
  var out = {};
  for (var k in PD_FALLBACK_TOKENS) {
    if (PD_FALLBACK_TOKENS.hasOwnProperty(k)) {
      out[k] = { fg: PD_FALLBACK_TOKENS[k].fg, bg: PD_FALLBACK_TOKENS[k].bg };
    }
  }
  try {
    var rng = ss.getRangeByName('TFB_DESIGN_TOKENS');
    if (rng) {
      var vals = rng.getValues();
      for (var i = 0; i < vals.length; i++) {
        var name = String(vals[i][0] || '').trim();
        if (!name) continue;
        out[name] = { fg: String(vals[i][1] || '') || (out[name] || {}).fg,
                      bg: String(vals[i][2] || '') || (out[name] || {}).bg };
      }
    }
  } catch (e) {}
  return out;
}

function pdFxRates_(ss) {
  var out = {};
  try {
    var rng = ss.getRangeByName('TFB_FX_LOOKUP');
    if (!rng) return out;
    var vals = rng.getValues();
    for (var i = 0; i < vals.length; i++) {
      var ccy = String(vals[i][0] || '').trim();
      var eff = vals[i][3];
      if (ccy && typeof eff === 'number' && isFinite(eff) && eff > 0) {
        out[ccy] = eff;
      }
    }
  } catch (e) {}
  return out;
}

function pdPanelDefaults_(ss) {
  var out = {};
  try {
    var rng = ss.getRangeByName('TFB_PANEL_DEFAULTS');
    if (!rng) return out;
    var vals = rng.getValues();
    for (var i = 0; i < vals.length; i++) {
      var label = String(vals[i][0] || '').trim();
      if (label) out[label] = vals[i][1];
    }
  } catch (e) {}
  return out;
}

function pdPanelPos_(i) {
  var row = PD_ROW_PANEL_FIRST + Math.floor(i / 3);
  var slot = i % 3;
  var labelCol = 1 + slot * 3;
  return { row: row, labelCol: labelCol, valueCol: labelCol + 1 };
}

function pdReadPanel_(sheet, ss) {
  var defaults = pdPanelDefaults_(ss);
  var out = {};
  for (var i = 0; i < PD_PANEL.length; i++) {
    var item = PD_PANEL[i];
    var pos = pdPanelPos_(i);
    var v = sheet.getRange(pos.row, pos.valueCol).getValue();
    if (!pdHasValue_(v)) {
      v = defaults.hasOwnProperty(item.label) &&
          pdHasValue_(defaults[item.label]) ? defaults[item.label] : item.def;
    }
    out[item.label] = v;
  }
  return out;
}

/* ----- holdings pool (reads the 122-col My_Portfolio page) ----------------- */

/** v1.5.21 [DIV-BASIS] PURE: puts the position's dividends received (the
 * ledger's 'Dividends Recv' summed over its ACTIVE lots, in the instrument's
 * own currency, net of any tax row) on the row sent to the backend, so its
 * loss rules do not read a paid-out dividend as a loss. Only a finite amount
 * above zero on a position with a quantity above zero is sent. Returns true
 * when the field was set. */
function pdDivRecvApply_(obj, cbInfo) {
  if (!obj || !cbInfo) { return false; }
  var d = cbInfo.divRecv;
  var q = cbInfo.qty;
  if (typeof d !== 'number' || !isFinite(d) || d <= 0) { return false; }
  if (typeof q !== 'number' || !isFinite(q) || q <= 0) { return false; }
  obj['Dividends Recv'] = Math.round(d * 10000) / 10000;
  return true;
}

function pdCollectHoldings_(extraFields, wantStamps) {
  var sheet = ensureSheetExists_(MY_PORTFOLIO_PAGE_);
  var headers = readCurrentSheetHeaders_(sheet);
  if (!headers.length || sheet.getLastRow() < 2) {
    return { rows: [], reason: 'My_Portfolio has no data rows' };
  }
  var headerMap = getHeaderMapMyPortfolio_(headers);
  /* v1.5.12: optional extra send fields (enforce: quote provenance). */
  var fields = (extraFields && extraFields.length)
      ? PD_HOLDING_FIELDS.concat(extraFields) : PD_HOLDING_FIELDS;
  var colByField = {};
  for (var f = 0; f < fields.length; f++) {
    var spec = fields[f];
    var col = null;
    for (var m = 0; m < spec.match.length; m++) {
      col = myPortfolioResolveHeaderColumn_(headerMap, spec.match[m]);
      if (col) break;
    }
    colByField[spec.send] = col;
  }
  if (!colByField['Symbol']) {
    return { rows: [], reason: 'My_Portfolio has no Symbol column' };
  }
  /* v1.5.4: pull Quantity + cost DIRECTLY from _Portfolio_CostBasis (the
   * durable source of truth) and let it OVERRIDE My_Portfolio for the decision
   * POST. The engine BLOCKs a holding when quantity is missing; the manual
   * Position Qty / Avg Cost cells on My_Portfolio go blank whenever the engine
   * refresh does not preserve them after the pre-refresh seed writes them, so
   * the decision page could not see the quantity (every row -> "missing
   * quantity"). Reading cost basis here makes the decision layer independent of
   * that fragile hop. Cost is sent under BOTH 'Buy Price' (the proven backend
   * key) and 'Avg Cost'. readCostBasisMap_ is typeof-guarded (14_Portfolio_PnL
   * provides it); absent it we use whatever My_Portfolio holds.
   *
   * v1.5.9 LEDGER-V2: the v2 ledger ACTIVE-lot aggregate (qty = sum of
   * Shares, cost = weighted avg Buy Price) is preferred when the migrated
   * layout is detected — readCostBasisMap_ reads header row 1 and returns an
   * empty map against a v2 sheet, which would send every holding back to
   * BLOCK "missing quantity". Same {qty, buyPrice} shape either way. */
  /* v1.5.13: per-row Last Updated (UTC) for the receipt binding. */
  var stampCol = wantStamps
      ? myPortfolioResolveHeaderColumn_(headerMap, 'Last Updated (UTC)') : null;
  var stamps = [];
  var cb = null;
  try { cb = _myPortfolioLedgerMap_(); } catch (eLV) { cb = null; }
  if (!cb) {
    cb = {};
    try {
      if (typeof readCostBasisMap_ === 'function') { cb = readCostBasisMap_() || {}; }
    } catch (eCB) { cb = {}; }
  }

  var values = sheet.getRange(2, 1, sheet.getLastRow() - 1,
      Math.max(headers.length, sheet.getLastColumn())).getValues();
  var rows = [];
  var cbApplied = 0;
  for (var r = 0; r < values.length; r++) {
    var sym = values[r][colByField['Symbol'] - 1];
    if (!pdHasValue_(sym)) continue;
    var obj = {};
    for (var i = 0; i < fields.length; i++) {
      var send = fields[i].send;
      var c = colByField[send];
      if (!c) continue;
      var v = values[r][c - 1];
      if (pdHasValue_(v)) obj[send] = v;
    }

    var cbInfo = cb[String(sym).replace(/^\s+|\s+$/g, '').toUpperCase()];
    if (cbInfo) {
      var usedCb = false;
      if (cbInfo.qty !== null && cbInfo.qty !== undefined) {
        obj['Quantity'] = cbInfo.qty;
        usedCb = true;
      }
      if (cbInfo.buyPrice !== null && cbInfo.buyPrice !== undefined) {
        obj['Buy Price'] = cbInfo.buyPrice;
        obj['Avg Cost'] = cbInfo.buyPrice;
        usedCb = true;
      }
      pdDivRecvApply_(obj, cbInfo);   // v1.5.21 [DIV-BASIS]
      if (usedCb) { cbApplied = cbApplied + 1; }
    }

    rows.push(obj);
    if (wantStamps && stampCol) {
      stamps.push([pdIbkrSym_(sym), pdSrcUtcMs_(values[r][stampCol - 1])]);
    }
  }
  var collected = { rows: rows, reason: '', costBasisApplied: cbApplied };
  if (wantStamps) collected.stamps = stamps;
  return collected;
}

/* ----- HTTP ----------------------------------------------------------------- */

function pdPost_(body) {
  var url = pdBackendUrl_() + PD_ENDPOINT;
  var options = {
    method: 'post',
    contentType: 'application/json',
    payload: JSON.stringify(body),
    muteHttpExceptions: true,
    followRedirects: true,
    headers: {}
  };
  var token = pdAppToken_();
  if (token) options.headers['X-APP-TOKEN'] = token;
  var resp = UrlFetchApp.fetch(url, options);
  var text = resp.getContentText() || '';
  var json = null;
  try {
    json = JSON.parse(text);
  } catch (e) {}
  return { code: resp.getResponseCode(), json: json, text: text, url: url };
}

/* ----- layout builder -------------------------------------------------------- */

function buildPortfolioDecisionLayout() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(PD_SHEET);
  if (!sheet) sheet = ss.insertSheet(PD_SHEET);
  var tokens = pdTokens_(ss);
  var header = tokens.HEADER || PD_FALLBACK_TOKENS.HEADER;
  var op = tokens.OPERATOR_INPUT || PD_FALLBACK_TOKENS.OPERATOR_INPUT;

  sheet.clear();
  sheet.getRange(1, 1, sheet.getMaxRows(), sheet.getMaxColumns()).breakApart();
  if (sheet.getMaxColumns() < PD_LAST_COL) {
    sheet.insertColumnsAfter(sheet.getMaxColumns(),
        PD_LAST_COL - sheet.getMaxColumns());
  }

  var pdTitle = sheet.getRange(PD_ROW_TITLE, 1, 1, PD_LAST_COL).merge();
  pdTitle.setValue('MY PORTFOLIO \u2014 DECISION')
      .setBackground(header.bg).setFontColor(header.fg)
      .setFontWeight('bold').setFontSize(13).setHorizontalAlignment('left');
  /* v1.5.8: gold thick bottom-rule accent under the title banner. */
  pdTitle.setBorder(null, null, true, null, null, null, PD_ACCENT_GOLD,
                    SpreadsheetApp.BorderStyle.SOLID_THICK);
  sheet.getRange(PD_ROW_STATUS, 1).setValue('Status:')
      .setFontWeight('bold').setFontColor(PD_MUTED);
  sheet.getRange(PD_ROW_STATUS, 2, 1, PD_LAST_COL - 1).merge()
      .setValue('Never run \u2014 refresh My_Portfolio first, then run ' +
                'Refresh Portfolio Decision')
      .setFontColor(PD_MUTED);

  sheet.getRange(PD_ROW_PANEL_HEAD, 1, 1, PD_LAST_COL).merge()
      .setValue('CONTROL PANEL \u2014 blue cells are operator inputs (L14). ' +
                'Blanks re-seed from _Lists_Config defaults on run.')
      .setBackground(header.bg).setFontColor(header.fg).setFontWeight('bold');
  var defaults = pdPanelDefaults_(ss);
  for (var i = 0; i < PD_PANEL.length; i++) {
    var item = PD_PANEL[i];
    var pos = pdPanelPos_(i);
    sheet.getRange(pos.row, pos.labelCol).setValue(item.label)
        .setFontWeight('bold').setFontSize(9).setWrap(true)
        .setBackground(PD_TINT).setFontColor(PD_NAVY);
    var seed = defaults.hasOwnProperty(item.label) &&
               pdHasValue_(defaults[item.label]) ? defaults[item.label]
                                                 : item.def;
    var cell = sheet.getRange(pos.row, pos.valueCol);
    cell.setValue(seed).setBackground(op.bg).setFontColor(op.fg)
        .setFontWeight('bold');
    if (item.kind === 'sar') cell.setNumberFormat(PD_FMT_SAR);
    else if (item.kind === 'num') cell.setNumberFormat('0.0#');
  }
  sheet.getRange(PD_ROW_PANEL_FIRST, 1, PD_PANEL_ROWS, 8)
      .setBorder(true, true, true, true, true, true, PD_BORDER,
                 SpreadsheetApp.BorderStyle.SOLID);

  sheet.getRange(PD_ROW_KPI_HEAD, 1, 1, PD_LAST_COL).merge()
      .setValue('KPIs').setBackground(header.bg).setFontColor(header.fg)
      .setFontWeight('bold');
  sheet.getRange(PD_ROW_KPI_LABELS, 1, 1, PD_KPI_LABELS.length)
      .setValues([PD_KPI_LABELS]).setFontWeight('bold').setFontSize(9)
      .setWrap(true).setBackground(PD_TINT).setFontColor(PD_MUTED);
  var kpiVals = sheet.getRange(PD_ROW_KPI_VALUES, 1, 1, PD_KPI_LABELS.length);
  kpiVals.setValue('');
  kpiVals.setFontWeight('bold').setFontSize(11)
      .setBackground(PD_TINT).setFontColor(PD_NAVY);
  sheet.getRange(PD_ROW_KPI_LABELS, 1, 2, PD_KPI_LABELS.length)
      .setBorder(true, true, true, true, true, true, PD_BORDER,
                 SpreadsheetApp.BorderStyle.SOLID);

  sheet.setFrozenRows(PD_ROW_KPI_VALUES);
  sheet.setColumnWidths(1, PD_LAST_COL, 90);
  sheet.setColumnWidth(2, 110);
  sheet.setColumnWidth(3, 160);
  sheet.setColumnWidth(PD_LAST_COL, 380);
  Logger.log('[MP-DEC v' + PD_VERSION + '] layout built');
  return sheet;
}

/* ----- zone renderers ---------------------------------------------------------- */

function pdWriteSection_(sheet, row, title, tokens) {
  /* v1.5.8: tint band with navy text (proposal cockpit). `tokens` retained for
   * call-signature compatibility; section colour is now palette-fixed. */
  sheet.getRange(row, 1, 1, PD_LAST_COL).merge().setValue(title)
      .setBackground(PD_TINT).setFontColor(PD_NAVY)
      .setFontWeight('bold').setFontSize(11);
  return row + 1;
}

function pdWriteTable_(sheet, row, headers, dataRows, emptyText) {
  /* v1.5.8: navy column-header band with white text (was #F1F3F4). */
  sheet.getRange(row, 1, 1, headers.length).setValues([headers])
      .setFontWeight('bold').setFontSize(9).setWrap(true)
      .setFontColor('#FFFFFF').setBackground(PD_NAVY);
  row++;
  if (!dataRows.length) {
    sheet.getRange(row, 1, 1, PD_LAST_COL).merge().setValue(emptyText)
        .setFontStyle('italic').setFontColor(PD_MUTED);
    return { next: row + 1, firstDataRow: -1, count: 0 };
  }
  sheet.getRange(row, 1, dataRows.length, headers.length).setValues(dataRows)
      .setFontColor(PD_INK);
  for (var i = 0; i < dataRows.length; i += 2) {
    sheet.getRange(row + i, 1, 1, headers.length).setBackground(PD_ZEBRA);
  }
  sheet.getRange(row - 1, 1, dataRows.length + 1, headers.length)
      .setBorder(true, true, true, true, true, true, PD_BORDER,
                 SpreadsheetApp.BorderStyle.SOLID);
  return { next: row + dataRows.length, firstDataRow: row,
           count: dataRows.length };
}

function pdColorActions_(sheet, firstDataRow, count, col, tokens) {
  if (firstDataRow < 0 || !count) return;
  var vals = sheet.getRange(firstDataRow, col, count, 1).getValues();
  for (var i = 0; i < count; i++) {
    var v = String(vals[i][0] || '');
    var tok = null;
    if (v === 'ADD') tok = tokens.VERDICT_POSITIVE;
    else if (v === 'TRIM') tok = tokens.VERDICT_WATCH;
    else if (v === 'EXIT') tok = tokens.VERDICT_NEGATIVE;
    else if (v === 'BLOCK') tok = tokens.VERDICT_BLOCK;
    if (tok) {
      sheet.getRange(firstDataRow + i, col).setBackground(tok.bg)
          .setFontColor(tok.fg).setFontWeight('bold');
    }
  }
}

function pdApplyColFormats_(sheet, firstDataRow, count, fmtByCol) {
  if (firstDataRow < 0 || !count) return;
  for (var col in fmtByCol) {
    if (fmtByCol.hasOwnProperty(col)) {
      sheet.getRange(firstDataRow, parseInt(col, 10), count, 1)
          .setNumberFormat(fmtByCol[col]);
    }
  }
}

/* ----- main refresh --------------------------------------------------------------- */

/* ----- v1.5.17 [D1b POST-EARN]: Calendar_Events inputs for the backend
 * guard (portfolio_actions 1.17.0, Render TFB_PF_ADD_POST_EARN). ---------- */
var PD_POST_EARN_PROP = 'PD_POST_EARN';
var PD_POST_EARN_SCHEMA = 'tfb.pd-post-earnings/v1';
var PD_POST_EARN_STALE_DAYS = 7;

/** v1.5.17: 'on' when Script Property PD_POST_EARN is on (any case,
 * surrounding blanks ignored); anything else, absent included, 'off'. */
function pdPostEarnMode_() {
  var raw = '';
  try {
    raw = String(PropertiesService.getScriptProperties()
        .getProperty(PD_POST_EARN_PROP) || '');
  } catch (ePm) {
    raw = '';
  }
  raw = raw.replace(/^\s+|\s+$/g, '').toLowerCase();
  return raw === 'on' ? 'on' : 'off';
}

/** v1.5.17 PURE: integer day (UTC days since 1970) of a Riyadh calendar
 * date: a Date is shifted +3 h; a string must start 'YYYY-MM-DD'. Else
 * null. */
function pdPostEarnRiyadhDay_(value) {
  var text = '';
  if (Object.prototype.toString.call(value) === '[object Date]') {
    if (!isFinite(value.getTime())) return null;
    text = new Date(value.getTime() + 3 * 60 * 60 * 1000).toISOString().slice(0, 10);
  } else if (typeof value === 'string') {
    text = value.replace(/^\s+/, '').slice(0, 10);
  } else {
    return null;
  }
  if (!/^\d{4}-\d{2}-\d{2}$/.test(text)) return null;
  var ms = Date.parse(text + 'T00:00:00.000Z');
  if (!isFinite(ms) || new Date(ms).toISOString().slice(0, 10) !== text) return null;
  return Math.round(ms / 86400000);
}

/** v1.5.17 PURE: the body.post_earnings object from a Calendar_Events grid
 * (values; null when the sheet could not be read), the held symbols and the
 * run time. Report dates, sessions and surprises come from the Top-10's
 * reader dt10PostEarnMapFromValues_ (16_Decision_Top10 v1.18.0) so both
 * pages count the same sessions; without it -> 'unavailable'. A held name
 * whose Last or Next Earnings Date is today enters at 0 sessions (that
 * reader keeps strictly past reports only). The newest
 * 'Updated At (Riyadh)' day older than PD_POST_EARN_STALE_DAYS -> 'stale'.
 * Never throws. */
function pdPostEarnCore_(values, held, now) {
  var nowDate = (now && Object.prototype.toString.call(now) === '[object Date]' &&
                 isFinite(now.getTime())) ? now : new Date();
  var today = pdPostEarnRiyadhDay_(nowDate);
  var out = {schema: PD_POST_EARN_SCHEMA, status: 'unavailable',
             asof: today === null ? '' : new Date(today * 86400000).toISOString().slice(0, 10),
             updated: '', reports: 0, map: {}};
  try {
    if (typeof dt10PostEarnMapFromValues_ !== 'function') {
      out.reason = 'post-earnings parser missing (16_Decision_Top10 v1.18.0)';
      return out;
    }
    if (!values || !values.length) {
      out.reason = 'Calendar_Events not readable';
      return out;
    }
    var iSym = -1, iUpd = -1, iLast = -1, iNext = -1, iSur = -1, r, c, cells, tok;
    for (r = 0; r < values.length && r < 10 && iSym < 0; r++) {
      cells = values[r] || [];
      var s = -1, u = -1, l = -1, x = -1, p = -1;
      for (c = 0; c < cells.length; c++) {
        tok = String(cells[c] === null || cells[c] === undefined ? '' : cells[c])
            .toLowerCase().replace(/[^a-z0-9]/g, '');
        if (tok === 'symbol') s = c;
        else if (tok === 'updatedatriyadh' || tok === 'updatedat') u = c;
        else if (tok === 'lastearningsdate') l = c;
        else if (tok === 'nextearningsdate' || tok === 'earningsdate') x = c;
        else if (tok === 'epssurprise') p = c;
      }
      if (s >= 0 && (l >= 0 || x >= 0)) { iSym = s; iUpd = u; iLast = l; iNext = x; iSur = p; }
    }
    if (iSym < 0) {
      out.reason = 'Calendar_Events header not found';
      return out;
    }
    var firstBody = r;
    var newest = null;
    if (iUpd >= 0) {
      for (; r < values.length; r++) {
        var d = pdPostEarnRiyadhDay_((values[r] || [])[iUpd]);
        if (d !== null && (newest === null || d > newest)) newest = d;
      }
    }
    if (newest !== null) out.updated = new Date(newest * 86400000).toISOString().slice(0, 10);
    var full = dt10PostEarnMapFromValues_(values, nowDate) || {};
    var k, n = 0;
    for (k in full) {
      if (Object.prototype.hasOwnProperty.call(full, k)) n++;
    }
    out.reports = n;
    var map = {}, heldSet = {};
    for (var i = 0; i < (held || []).length; i++) {
      var sym = String(held[i] === null || held[i] === undefined ? '' : held[i])
          .replace(/^\s+|\s+$/g, '').toUpperCase();
      if (!sym) continue;
      heldSet[sym] = true;
      if (Object.prototype.hasOwnProperty.call(full, sym)) map[sym] = full[sym];
    }
    /* Review fix (Codex P1, PR #869): the Top-10 reader keeps strictly past
     * reports, so a held name that reports, or reported, TODAY was missing
     * and its ADD passed on the report day itself. Such a name enters at 0
     * sessions (inside every window); the surprise is read only from a Last
     * Earnings Date of today, as the Top-10 reader parses it. */
    var dayOf = (typeof dt10CalendarDay_ === 'function') ? dt10CalendarDay_ : pdPostEarnRiyadhDay_;
    for (var q = firstBody; today !== null && q < values.length; q++) {
      cells = values[q] || [];
      var hs = String(cells[iSym] === null || cells[iSym] === undefined ? '' : cells[iSym])
          .replace(/^\s+|\s+$/g, '').toUpperCase();
      if (!hs || !heldSet[hs] || Object.prototype.hasOwnProperty.call(map, hs)) continue;
      var lastDay = iLast >= 0 ? dayOf(cells[iLast]) : null;
      var nextDay = iNext >= 0 ? dayOf(cells[iNext]) : null;
      if (lastDay !== today && nextDay !== today) continue;
      var sur = null;
      if (lastDay === today && iSur >= 0) {
        var raw = cells[iSur];
        if (typeof raw === 'string') raw = raw.replace(/[,%\s]/g, '');
        if (typeof raw === 'number' && isFinite(raw)) {
          sur = raw;
        } else if (typeof raw === 'string' && /^[+-]?\d+(\.\d+)?$/.test(raw)) {
          sur = parseFloat(raw);
        }
        if (sur !== null && Math.abs(sur) > 999999) sur = sur > 0 ? 999999 : -999999;
      }
      map[hs] = {date: out.asof, sessions: 0, surprise: sur};
    }
    out.map = map;
    if (iUpd >= 0 && (newest === null || today === null ||
        today - newest > PD_POST_EARN_STALE_DAYS)) {
      out.status = 'stale';
      out.reason = newest === null ? 'no Updated At day' :
          'newest calendar update ' + out.updated;
      return out;
    }
    out.status = 'ok';
    return out;
  } catch (ePc) {
    out.status = 'unavailable';
    out.map = {};
    out.reason = 'Calendar_Events parse failed';
    return out;
  }
}

/** v1.5.17: live Calendar_Events read for pdPostEarnCore_; the held symbols
 * are the request rows' Symbol cells. Any failure -> 'unavailable'. Never
 * throws; never logged. */
function pdPostEarnBody_(ss, rows) {
  var now = new Date();
  var held = [];
  try {
    for (var i = 0; i < (rows || []).length; i++) {
      if (rows[i] && rows[i]['Symbol'] !== undefined) held.push(rows[i]['Symbol']);
    }
  } catch (eHs) {
    held = [];
  }
  var values = null;
  try {
    var sh = ss.getSheetByName('Calendar_Events');
    var maxRows = (typeof DT10_CALENDAR_MAX_ROWS === 'number') ? DT10_CALENDAR_MAX_ROWS : 5000;
    if (sh) {
      var nr = sh.getLastRow(), nc = Math.min(sh.getLastColumn(), 16);
      if (isFinite(nr) && isFinite(nc) && nr >= 2 && nc >= 2 && nr <= maxRows + 1) {
        values = sh.getRange(1, 1, nr, nc).getValues();
      }
    }
  } catch (eRd) {
    values = null;
  }
  return pdPostEarnCore_(values, held, now);
}

function refreshPortfolioDecision() {
  var t0 = new Date().getTime();
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var sheet = ss.getSheetByName(PD_SHEET);
  if (!sheet || sheet.getRange(PD_ROW_PANEL_HEAD, 1).getValue() === '') {
    sheet = buildPortfolioDecisionLayout();
  }
  var tokens = pdTokens_(ss);
  var statusCell = sheet.getRange(PD_ROW_STATUS, 2);
  statusCell.setValue(pdStatusLine_('running\u2026', ''));
  SpreadsheetApp.flush();

  var panel = pdReadPanel_(sheet, ss);
  /* v1.5.11 (A): capture the My_Portfolio publication BEFORE the holdings
   * read; off = no _Status read (the v1.5.10 path). */
  var receiptMode = pdReceiptMode_();
  var sourceCtx = receiptMode === 'off' ? null : pdSrcCapture_(ss);
  /* v1.5.12: enforce also sends the quote provenance columns. */
  var ibkrMode = pdIbkrMode_();
  var pool = pdCollectHoldings_(ibkrMode === 'enforce'
      ? PD_IBKR_PROVENANCE_FIELDS : null, receiptMode !== 'off');
  var poolNote = pool.rows.length
      ? 'holdings ' + pool.rows.length + ' rows from ' + MY_PORTFOLIO_PAGE_ +
        ' (qty/cost from cost-basis: ' + (pool.costBasisApplied || 0) + ')'
      : 'NO holdings (' + (pool.reason || 'empty') + ')';
  Logger.log('[MP-DEC v' + PD_VERSION + '] POST ' + PD_ENDPOINT + ' | ' +
             poolNote);

  var body = {
    rows: pool.rows,
    controls: panel,             // PF: labels verbatim; route maps them
    fx_rates: pdFxRates_(ss)
  };
  /* v1.5.11 (B): forward the private declared evidence when present
   * (absent -> request unchanged). Never logged. */
  var evidence = pdEvidencePacket_();
  if (evidence) body.reconciliation_evidence = evidence;
  /* v1.5.17 [D1b]: Calendar_Events post-earnings inputs for the backend
   * guard (portfolio_actions 1.17.0); off -> no read and the request is
   * unchanged. Never logged; the backend ignores it unless
   * TFB_PF_ADD_POST_EARN is armed. */
  if (pdPostEarnMode_() === 'on') body.post_earnings = pdPostEarnBody_(ss, pool.rows);
  /* v1.5.12: IBKR capture evidence + execution scope; off -> no Drive
   * read and the request is unchanged. Never logged. */
  var ibkr = ibkrMode === 'off' ? null : pdIbkrApply_(ibkrMode, body);

  var resp;
  try {
    resp = pdPost_(body);
  } catch (eNet) {
    statusCell.setValue(pdStatusLine_('NETWORK ERROR', String(eNet)));
    return 'NETWORK ERROR';
  }
  if (resp.code !== 200 || !resp.json) {
    statusCell.setValue(pdStatusLine_('HTTP ' + resp.code,
        (resp.text || '').slice(0, 180)));
    return 'HTTP ' + resp.code;
  }
  var payload = resp.json;
  /* v1.5.19 [PLAIN-BLOCK]: PD_PLAIN_REASONS = on -> one plain line above the
   * ACTIONS table when a holding is BLOCK; off -> '' = the v1.5.18 render. */
  var plainLine = pdPlainMode_() === 'on' ?
      pdPlainLine_(pdPlainCodes_(payload.actions), ibkr ? ibkr.drift : null) : '';
  pdRenderPayload_(sheet, payload, tokens, ibkr ? ibkr.excluded : null, plainLine);

  /* v1.5.9: append the just-rendered board to _Portfolio_Action_Log from
   * memory (16 v1.3.1 pattern). Never throws — failures become the note. */
  var logNote = pdAppendActionLog_(ss, payload.actions || [],
      pdMetaLine_(payload.meta), ibkr && ibkr.controls ? ibkr.controls : panel);

  var secs = Math.round((new Date().getTime() - t0) / 100) / 10;
  /* v1.5.11 (A): '' when off, so the line stays v1.5.10 byte-identical. */
  /* v1.5.13: bind the receipt to the rows consumed (re-read after). */
  var binding = null;
  if (receiptMode !== 'off') {
    var postStamps = null;
    try { postStamps = pdCollectHoldings_(null, true).stamps; } catch (eRb) {}
    binding = {pre: pool.stamps, post: postStamps};
  }
  /* v1.5.15 PD-ALLCASH: 'empty' with this run's IBKR evidence SENT at 0
   * positions / 0 links is a decided all-cash book; PD_ALLCASH_OK=off (or
   * a failed proof) keeps every v1.5.14 line byte-identical. */
  var allCash = pdAllCashMode_() === 'enforce' && pdAllCashProof_(payload, ibkr);
  var receiptNote = pdReceiptNote_(receiptMode, ss, sourceCtx,
      pool.rows.length, payload, binding, allCash);
  var statusLine = (allCash ? PD_ALLCASH_TOKEN + ' | ' : '') +
      poolNote + receiptNote + (ibkr ? ibkr.note : '') + ' | ' +
      pdMetaLine_(payload.meta) +
      ' | ' + secs + 's';
  statusCell.setValue(pdStatusLine_(allCash ? 'ok' : String(payload.status || '?'),
      logNote ? statusLine + ' | ' + logNote : statusLine));
  Logger.log('[MP-DEC v' + PD_VERSION + '] done status=' + payload.status +
             ' in ' + secs + 's' + (logNote ? ' | ' + logNote : ''));
  return String(payload.status || '?');
}

function pdRenderPayload_(sheet, payload, tokens, outOfScope, plainLine) {
  var lastRow = sheet.getMaxRows();
  if (lastRow >= PD_ZONES_START) {
    var zone = sheet.getRange(PD_ZONES_START, 1,
                              lastRow - PD_ZONES_START + 1,
                              sheet.getMaxColumns());
    zone.breakApart();
    zone.clear();
  }

  sheet.getRange(PD_ROW_KPI_VALUES, 1, 1, PD_KPI_LABELS.length)
      .setValues([pdKpiValues_(payload.kpis)]);
  var kpiFmts = [PD_FMT_SAR, PD_FMT_SAR, PD_FMT_SAR, PD_FMT_PCT, PD_FMT_SAR,
                 PD_FMT_PCT, PD_FMT_SAR, PD_FMT_SAR, PD_FMT_SAR, '@'];
  for (var kf = 0; kf < kpiFmts.length; kf++) {
    sheet.getRange(PD_ROW_KPI_VALUES, kf + 1).setNumberFormat(kpiFmts[kf]);
  }

  var row = PD_ZONES_START;
  var actions = payload.actions || [];
  var sectors = payload.sector_summary || [];
  var alerts = payload.alerts || [];

  row = pdWriteSection_(sheet, row,
      'ACTIONS \u2014 one per holding (' + actions.length + ')', tokens);
  if (plainLine) row = pdWritePlainLine_(sheet, row, plainLine);   /* v1.5.19 */
  var aRows = [];
  for (var a = 0; a < actions.length; a++) {
    aRows.push(pdActionToRow_(actions[a]));
  }
  if (pdExitStopOn_()) {   /* v1.5.20 [EXIT-PLAN-STOP]: the rendered rows only; the payload is untouched */
    try {
      var esRes = pdExitStopsApply_(aRows, pdExitStopsRead_(sheet.getParent()));
      Logger.log('[MP-DEC v' + PD_VERSION + '] exit plan stop on ' + esRes.applied + ' of ' + esRes.of + ' row(s)');
    } catch (eEs) {}
  }
  var aT = pdWriteTable_(sheet, row, PD_ACTION_HEADERS, aRows,
      'No holdings \u2014 refresh My_Portfolio first, or the portfolio is ' +
      'empty (an honest result, L13).');
  pdApplyColFormats_(sheet, aT.firstDataRow, aT.count, {
    6: PD_FMT_INT, 7: PD_FMT_PRICE, 8: PD_FMT_PRICE, 9: PD_FMT_PRICE,
    10: PD_FMT_SAR, 11: PD_FMT_SAR, 12: PD_FMT_SAR, 13: PD_FMT_PCT,
    14: PD_FMT_PCT, 15: PD_FMT_SAR, 16: PD_FMT_INT, 18: PD_FMT_PRICE,
    19: PD_FMT_PRICE, 20: PD_FMT_PRICE, 21: PD_FMT_PCT, 22: PD_FMT_PCT,
    23: '0.0', 24: '0.0'
  });
  pdColorActions_(sheet, aT.firstDataRow, aT.count, 1, tokens);
  if (aT.firstDataRow > 0) {
    sheet.getRange(aT.firstDataRow, PD_LAST_COL, aT.count, 1)
        .setWrap(true).setFontSize(9);
  }
  row = aT.next + 1;

  row = pdWriteSection_(sheet, row,
      'SECTOR SUMMARY (' + sectors.length + ')', tokens);
  var sRows = [];
  for (var s = 0; s < sectors.length; s++) {
    sRows.push(pdSectorToRow_(sectors[s]));
  }
  var sT = pdWriteTable_(sheet, row, PD_SECTOR_HEADERS, sRows,
      'No valued sectors.');
  pdApplyColFormats_(sheet, sT.firstDataRow, sT.count, {
    2: PD_FMT_SAR, 3: PD_FMT_PCT, 4: PD_FMT_PCT, 6: PD_FMT_INT
  });
  row = sT.next + 1;

  row = pdWriteSection_(sheet, row, 'ALERTS (' + alerts.length + ')', tokens);
  var alRows = [];
  for (var l = 0; l < alerts.length; l++) {
    alRows.push(pdAlertToRow_(alerts[l]));
  }
  var alT = pdWriteTable_(sheet, row, PD_ALERT_HEADERS, alRows,
      'None \u2014 no data or capital alerts raised.');
  row = alT.next + 1;

  /* v1.5.12: enforce-mode rows outside the execution scope (absent -> the
   * v1.5.11 render). Display only: never weighted, funded or actioned. */
  if (outOfScope && outOfScope.length) {
    row = pdWriteSection_(sheet, row, 'OUTSIDE EXECUTION SCOPE (' +
        outOfScope.length + ') \u2014 held, not weighted, funded or actioned ' +
        '(PD_EXECUTION_EXCLUDE)', tokens);
    var oRows = [];
    for (var o = 0; o < outOfScope.length; o++) {
      oRows.push(pdScopeToRow_(outOfScope[o]));
    }
    var oT = pdWriteTable_(sheet, row, PD_SCOPE_HEADERS, oRows, '');
    pdApplyColFormats_(sheet, oT.firstDataRow, oT.count, {
      4: PD_FMT_INT, 5: PD_FMT_PRICE, 6: PD_FMT_PRICE
    });
    row = oT.next + 1;
  }

  sheet.getRange(row, 1, 1, PD_LAST_COL).merge()
      .setValue(pdMetaLine_(payload.meta))
      .setFontColor(PD_MUTED).setFontSize(8).setFontStyle('italic');
}

/* =========================================================================
 * v1.5.9 — PORTFOLIO ACTION AUDIT TRAIL (17_Selection_Log port, item 12)
 * The cockpit owns its own log, same pattern as 16_Decision_Top10 v1.3.1:
 * after every successful render the IN-MEMORY actions are appended to
 * _Portfolio_Action_Log — no sheet-offset re-reads, so future layout
 * changes cannot break the trail (what broke 17 twice). Never throws: any
 * failure degrades to an 'ActLog: ERROR ...' tail on the status line.
 * ========================================================================= */

var PD_ACTLOG_SHEET = '_Portfolio_Action_Log';
var PD_ACTLOG_MODE_PROP = 'PD_ACTION_LOG';        /* 'off' | 'always' | unset */
var PD_ACTLOG_HOLDS_PROP = 'PD_ACTLOG_HOLDS';     /* '1' logs HOLD rows too   */
var PD_ACTLOG_STATE_PROP = 'PD_ACTLOG_STATE';     /* JSON {date, sig}         */

/* 17's documented schema preserved: [Logged At | Run Info | Source Page] +
 * the ACTIONS grid columns VERBATIM + [Panel Snapshot (JSON) | Outcome |
 * Review Notes]. Outcome / Review Notes are blank operator columns (L14)
 * for the tracking workflow. Width follows PD_ACTION_HEADERS (26) -> 32. */
var PD_ACTLOG_HEADERS = ['Logged At', 'Run Info', 'Source Page']
    .concat(PD_ACTION_HEADERS)
    .concat(['Panel Snapshot (JSON)', 'Outcome', 'Review Notes']);

/** Effective cadence mode from ScriptProperty PD_ACTION_LOG, trimmed and
 *  lower-cased: 'off' | 'always' | '' (default: daily + change). Never
 *  throws — a Properties failure reads as the default cadence. */
function pdActLogMode_() {
  try {
    var raw = PropertiesService.getScriptProperties()
        .getProperty(PD_ACTLOG_MODE_PROP);
    return String(raw == null ? '' : raw)
        .replace(/^\s+|\s+$/g, '').toLowerCase();
  } catch (e) {
    return '';
  }
}

/** Pure: today's UTC day key ('yyyy-mm-dd') — the once-per-day cadence
 *  anchor. UTC (not script TZ) so the key is stable across TZ edits. */
function pdActLogToday_() {
  var now = new Date();
  return now.getUTCFullYear() + '-' +
      ('0' + (now.getUTCMonth() + 1)).slice(-2) + '-' +
      ('0' + now.getUTCDate()).slice(-2);
}

/** Pure: order-independent identity of the LOGGED action set — sorted
 *  'Symbol|Action' join. An action flip (e.g. TRIM -> EXIT) changes the
 *  signature, so the default cadence re-logs it same-day. */
function pdActLogSignature_(actions) {
  var src = Array.isArray(actions) ? actions : [];
  var keys = [];
  for (var i = 0; i < src.length; i++) {
    var a = src[i] || {};
    var sym = a.symbol;
    if (sym === null || sym === undefined || String(sym) === '') { continue; }
    keys.push(String(sym) + '|' + String(a.action == null ? '' : a.action));
  }
  keys.sort();
  return keys.join(',');
}

/** Pure: one PD_ACTLOG_HEADERS-width row from an action. Reuses
 *  pdActionToRow_ VERBATIM so the log mirrors the rendered ACTIONS grid
 *  field-for-field. Outcome / Review Notes stay blank (operator columns). */
function pdActLogRowFromAction_(a, loggedAt, runInfo, panelJson) {
  return [loggedAt, runInfo, PD_SHEET]
      .concat(pdActionToRow_(a || {}))
      .concat([panelJson, '', '']);
}

function pdActLogStateLoad_() {
  var raw = '';
  try {
    raw = PropertiesService.getScriptProperties()
        .getProperty(PD_ACTLOG_STATE_PROP) || '';
  } catch (e) {}
  var st = { date: '', sig: '' };
  if (raw) {
    try {
      var parsed = JSON.parse(raw);
      if (parsed && typeof parsed === 'object') {
        st.date = String(parsed.date || '');
        st.sig = String(parsed.sig || '');
      }
    } catch (e2) {}
  }
  return st;
}

function pdActLogStateSave_(dateKey, sig) {
  try {
    PropertiesService.getScriptProperties().setProperty(
        PD_ACTLOG_STATE_PROP, JSON.stringify({ date: dateKey, sig: sig }));
  } catch (e) {}
}

/** Resolve/create the log sheet; self-heal the header.
 *  Fresh sheet -> full current header. A legacy 17-era sheet (25-col grid,
 *  no 'Engine ROI %') gets ONE column INSERTED right after the 'ROI %'
 *  header column and titled — historical rows keep their alignment and
 *  their new cell is honestly blank (engine ROI was not logged then).
 *  Blank header cells are stamped; non-blank cells are never overwritten. */
function pdActLogSheet_(ss) {
  var want = PD_ACTLOG_HEADERS.length;
  var sh = ss.getSheetByName(PD_ACTLOG_SHEET);
  if (!sh) {
    sh = ss.insertSheet(PD_ACTLOG_SHEET);
    sh.getRange(1, 1, 1, want).setValues([PD_ACTLOG_HEADERS])
        .setFontWeight('bold');
    sh.setFrozenRows(1);
    return sh;
  }
  var lastCol = Math.max(1, sh.getLastColumn());
  var hdr = sh.getRange(1, 1, 1, lastCol).getValues()[0];
  var first = String(hdr[0] == null ? '' : hdr[0]).replace(/^\s+|\s+$/g, '');
  if (!first) {
    if (sh.getMaxColumns() < want) {
      sh.insertColumnsAfter(sh.getMaxColumns(), want - sh.getMaxColumns());
    }
    sh.getRange(1, 1, 1, want).setValues([PD_ACTLOG_HEADERS])
        .setFontWeight('bold');
    return sh;
  }
  var hasEngine = false;
  var roiCol = 0;
  for (var i = 0; i < hdr.length; i++) {
    var h = String(hdr[i] == null ? '' : hdr[i]).replace(/^\s+|\s+$/g, '');
    if (h === 'Engine ROI %') { hasEngine = true; }
    if (h === 'ROI %' && !roiCol) { roiCol = i + 1; }
  }
  if (!hasEngine && roiCol) {
    sh.insertColumnAfter(roiCol);
    sh.getRange(1, roiCol + 1).setValue('Engine ROI %').setFontWeight('bold');
  }
  if (sh.getMaxColumns() < want) {
    sh.insertColumnsAfter(sh.getMaxColumns(), want - sh.getMaxColumns());
  }
  var hdr2 = sh.getRange(1, 1, 1, want).getValues()[0];
  for (var j = 0; j < want; j++) {
    if (String(hdr2[j] == null ? '' : hdr2[j])
        .replace(/^\s+|\s+$/g, '') === '') {
      sh.getRange(1, j + 1).setValue(PD_ACTLOG_HEADERS[j])
          .setFontWeight('bold');
    }
  }
  return sh;
}

/**
 * Append the rendered ACTIONS to _Portfolio_Action_Log. Modes (ScriptProperty
 * PD_ACTION_LOG): 'off' kill-switch; 'always' every run; unset = DEFAULT:
 * once per UTC day PLUS any run whose logged action set changed (a new
 * decision or an action flip re-logs same-day; identical re-runs do not
 * flood the trail). HOLD rows are skipped by default; ScriptProperty
 * PD_ACTLOG_HOLDS='1' captures them too. State (day + signature) is saved
 * ONLY when rows are actually appended, so a skipped/empty run can never
 * mask a later real change. NEVER THROWS — every failure becomes the
 * returned status-line note.
 */
function pdAppendActionLog_(ss, actions, runInfo, panel) {
  try {
    var mode = pdActLogMode_();
    if (mode === 'off') { return 'ActLog: off'; }

    var includeHolds = false;
    try {
      includeHolds = myPortfolioBoolean_(
          String(PropertiesService.getScriptProperties()
              .getProperty(PD_ACTLOG_HOLDS_PROP) || ''), false);
    } catch (eP) { includeHolds = false; }

    var src = Array.isArray(actions) ? actions : [];
    var logged = [];
    var holdSkipped = 0;
    for (var fi = 0; fi < src.length; fi++) {
      var fa = src[fi];
      if (!fa) { continue; }
      var fSym = fa.symbol;
      if (fSym === null || fSym === undefined ||
          String(fSym).replace(/^\s+|\s+$/g, '') === '') { continue; }
      var fAct = String(fa.action == null ? '' : fa.action)
          .replace(/^\s+|\s+$/g, '').toUpperCase();
      if (!includeHolds && fAct === 'HOLD') {
        holdSkipped = holdSkipped + 1;
        continue;
      }
      logged.push(fa);
    }
    if (!logged.length) {
      return holdSkipped
          ? 'ActLog: 0 to log (' + holdSkipped + ' HOLD skipped)'
          : 'ActLog: nothing to log';
    }

    var sig = pdActLogSignature_(logged);
    var now = new Date();
    var dateKey = pdActLogToday_();
    if (mode !== 'always') {
      var st = pdActLogStateLoad_();
      if (st.date === dateKey && st.sig === sig) {
        return 'ActLog: unchanged today (skipped)';
      }
    }

    var loggedAt = '';
    try {
      loggedAt = Utilities.formatDate(now,
          Session.getScriptTimeZone() || 'Asia/Riyadh', 'yyyy-MM-dd HH:mm:ss');
    } catch (eT) {
      loggedAt = String(now);
    }
    var panelJson = '';
    try { panelJson = JSON.stringify(panel || {}); } catch (eJ) { panelJson = ''; }

    var rows = [];
    for (var i = 0; i < logged.length; i++) {
      rows.push(pdActLogRowFromAction_(logged[i], loggedAt,
          String(runInfo == null ? '' : runInfo), panelJson));
    }

    var sh = pdActLogSheet_(ss);
    sh.getRange(sh.getLastRow() + 1, 1, rows.length,
        PD_ACTLOG_HEADERS.length).setValues(rows);
    pdActLogStateSave_(dateKey, sig);
    return 'ActLog: +' + rows.length +
        (holdSkipped ? ' (' + holdSkipped + ' HOLD skipped)' : '');
  } catch (e) {
    return 'ActLog: ERROR ' + (e && e.message ? e.message : String(e));
  }
}

/* ----- self-test --------------------------------------------------------------------- */

function pdSelfTest() {
  var ss = SpreadsheetApp.getActiveSpreadsheet();
  var report = [];
  report.push('[MP-DEC v' + PD_VERSION + '] self-test');
  report.push('backend: ' + pdBackendUrl_());
  report.push('token set: ' + (pdAppToken_() ? 'yes' : 'NO'));
  var fx = pdFxRates_(ss);
  var fxCount = 0;
  for (var k in fx) {
    if (fx.hasOwnProperty(k)) fxCount++;
  }
  report.push('fx rates from TFB_FX_LOOKUP: ' + fxCount);
  var defs = pdPanelDefaults_(ss);
  var pfDefs = 0;
  for (var d in defs) {
    if (defs.hasOwnProperty(d) && d.indexOf('PF: ') === 0) pfDefs++;
  }
  report.push('PF panel defaults found: ' + pfDefs + ' (expect 7)');
  var pool = pdCollectHoldings_();
  report.push('holdings sample: ' + pool.rows.length + ' rows' +
              (pool.reason ? ' (' + pool.reason + ')' : ''));
  if (pool.rows.length) {
    var first = pool.rows[0];
    report.push('first row Quantity=' + first['Quantity'] +
                ' BuyPrice=' + first['Buy Price'] +
                ' AvgCost=' + first['Avg Cost'] +
                ' keys=' + JSON.stringify(first).slice(0, 260));
  }
  /* v1.5.9: ledger map + action log dry checks (read-only). */
  var lm = _myPortfolioLedgerMap_();
  var lmN = 0;
  for (var lk in lm) { if (lm.hasOwnProperty(lk)) lmN++; }
  report.push('ledger map (ACTIVE cost basis): ' + lmN + ' symbol(s)');
  var alRow = pdActLogRowFromAction_({ action: 'ADD', symbol: 'TEST' },
      'stamp', 'run info', '{}');
  report.push('action log: headers=' + PD_ACTLOG_HEADERS.length +
              ' rowCells=' + alRow.length + ' mode=' +
              (pdActLogMode_() || 'daily+change'));
  /* v1.5.11: receipt mode, current publication verdict, evidence presence
   * (read-only; the evidence packet itself is never printed). */
  report.push('source receipt mode (PD_SOURCE_RECEIPT): ' + pdReceiptMode_());
  var srcNow = pdSrcReadiness_(ss, null, null);
  report.push('My_Portfolio publication: ' + (srcNow.ready
      ? 'ready, run ' + srcNow.cohort : 'not ready: ' + srcNow.reason));
  /* v1.5.13: would the rows on the page now bind to that publication? */
  if (srcNow.ready) {
    var bindRows = null;
    try { bindRows = pdCollectHoldings_(null, true).stamps; } catch (eBs) {}
    var bindNow = pdSrcBindingCore_(bindRows, bindRows, srcNow.stamp_ms);
    report.push('receipt binding (page rows vs run ' + srcNow.cohort + '): ' +
        (bindNow.ok ? 'inside the run window' : 'WITHHELD: ' + bindNow.reason));
  }
  report.push('reconciliation evidence property: ' +
      (pdEvidencePacket_() ? 'present (schema 1)' : 'absent'));
  /* v1.5.12: IBKR capture evidence (read-only; never amounts or the packet). */
  report.push('IBKR evidence mode (PD_IBKR_EVIDENCE): ' + pdIbkrMode_());
  /* v1.5.15: the all-cash gate (read-only). */
  report.push('all-cash gate (PD_ALLCASH_OK): ' + pdAllCashMode_());
  var ibEx = pdIbkrExcludeList_(pdIbkrProp_(PD_IBKR_EXCLUDE_PROP));
  report.push('execution scope exclusions (PD_EXECUTION_EXCLUDE): ' +
      (ibEx.length ? ibEx.join(', ') : 'none'));
  var ibNow = Date.now();
  var ibCap = pdIbkrLatestCapture_(ibNow);
  if (!ibCap.ok) {
    report.push('IBKR capture: ' + ibCap.reason);
  } else {
    var ibPlan = pdIbkrPlan_(ibCap.json, pdIbkrSplitRows_(pool.rows, ibEx).kept,
        ibNow, ibCap.createdMs, 'ibkr-capture:' + ibCap.name);
    report.push('IBKR capture: ' + ibCap.name + ' -> ' + (ibPlan.ok
        ? 'valid; captured ' + pdIbkrRiyadh_(ibPlan.capturedMs) + ' Riyadh, age ' +
          pdIbkrAge_(ibPlan.ageMs) + '; positions ' + ibPlan.positions +
          '; linked ' + ibPlan.linked + '/' + ibPlan.rows +
          (ibPlan.unrepresented.length
              ? '; IBKR not on page: ' + ibPlan.unrepresented.join(',') : '') +
          '; cash ' + (ibPlan.cashCents !== null ? 'certifiable'
                                                 : (ibPlan.cashNote || 'withheld'))
        : 'rejected: ' + ibPlan.reason));
  }
  report.push('capture watcher: ' + pdIbkrWatcherState_());
  /* v1.5.16: evidence publication (read-only; never the packet). */
  report.push('evidence publish (PD_IBKR_EVIDENCE_PUBLISH): ' + pdIbkrPublishMode_() +
      '; follow-up trigger: ' + pdIbkrFollowUpState_());
  var fuOk = pdIbkrFollowUpCore_('on', 300000, true,
      {automationAllowed: true, inflight: false, cockpitRunning: false, quiet: false}).go === true &&
      pdIbkrFollowUpCore_('on', 841000, true, null).go === false &&
      pdIbkrFollowUpCore_('on', 1000, true, {quiet: true}).go === false &&
      pdIbkrFollowUpCore_('off', 1000, true, null).go === false &&
      pdIbkrFollowUpCore_('on', null, true, null).go === false &&
      pdIbkrFollowUpCore_('on', 1000, false, null).go === false;
  report.push('follow-up core: ' + (fuOk ? 'ok' : 'FAIL'));
  /* v1.5.18: cash snapshot writer, last-known cash and the follow-up retry
   * (read-only; never amounts, the alias or the capture file name). */
  report.push('cash snapshot writer (PD_CASH_SNAPSHOT_WRITE): ' + pdCashSnapMode_() +
      '; last written here: ' + (pdIbkrProp_(PD_CASH_SNAP_LAST_PROP) || 'none') +
      '; ' + pdCashSnapSheetState_());
  report.push('cash snapshot core: ' + (pdCashSnapCoreOk_() ? 'ok' : 'FAIL'));
  /* v1.5.19 [PLAIN-BLOCK]: only while the gate is on (else the v1.5.18 report). */
  if (pdPlainMode_() === 'on') {
    report.push('plain block reasons (PD_PLAIN_REASONS): on | core: ' +
                (pdPlainCoreOk_() ? 'ok' : 'FAIL'));
  }
  /* v1.5.20 [EXIT-PLAN-STOP] */
  report.push('exit plan stop (PD_EXIT_PLAN_STOP): ' + (pdExitStopOn_() ? 'on' : 'off') +
      ' (the Stop SAR column shows the Exit Plan\'s stop; the engine\'s is in the Advisor Note) | core: ' +
      (pdExitStopCoreOk_() ? 'ok' : 'FAIL'));
  var rtOk = pdIbkrRetryCore_('on', PD_IBKR_RETRY_REASON, 300000, false).arm === true &&
      pdIbkrRetryCore_('on', PD_IBKR_RETRY_REASON, 660000, false).arm === true &&
      pdIbkrRetryCore_('on', PD_IBKR_RETRY_REASON, 660001, false).arm === false &&
      pdIbkrRetryCore_('on', PD_IBKR_RETRY_REASON, 300000, true).arm === false &&
      pdIbkrRetryCore_('on', 'quiet window', 300000, false).arm === false &&
      pdIbkrRetryCore_('off', PD_IBKR_RETRY_REASON, 300000, false).arm === false &&
      pdIbkrRetryCore_('on', PD_IBKR_RETRY_REASON, null, false).arm === false;
  report.push('follow-up retry (PD_IBKR_FOLLOWUP_RETRY): ' + pdIbkrRetryMode_() +
      '; retry trigger: ' + pdIbkrRetryState_() + '; retry core: ' + (rtOk ? 'ok' : 'FAIL'));
  /* v1.5.17 [D1b]: the post-earnings inputs the next run would send. */
  var peNow = pdPostEarnBody_(ss, pool.rows);
  var peList = [];
  for (var pk in peNow.map) {
    if (Object.prototype.hasOwnProperty.call(peNow.map, pk)) {
      var pe = peNow.map[pk];
      peList.push(pk + ' ' + pe.date + ' ' + pe.sessions + ' sess EPS ' +
                  (pe.surprise === null ? 'n/a' : pe.surprise));
    }
  }
  report.push('post-earnings inputs (PD_POST_EARN=' + pdPostEarnMode_() + '): ' + peNow.status +
      (peNow.reason ? ' (' + peNow.reason + ')' : '') + '; calendar updated ' +
      (peNow.updated || '-') + '; recent reports ' + peNow.reports +
      '; held with a report: ' + (peList.length ? peList.join(', ') : 'none'));
  var msg = report.join('\n');
  Logger.log(msg);
  try {
    SpreadsheetApp.getUi().alert(msg);
  } catch (e) {}
  return msg;
}