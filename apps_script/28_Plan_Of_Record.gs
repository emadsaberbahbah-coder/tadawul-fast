/**
 * 28_Plan_Of_Record.gs -- TFB Plan of Record v1.0.3 (2026-12-28)
 * ============================================================================
 * v1.0.3 (2026-12-28) -- [FEED-GUARD] AN ENGINE TICKET NEVER READS AS AN ORDER,
 * AND NO DECISION THAT IS NO LONGER TODAY'S IS SHOWN (POR_ONE_WORD, as v1.0.2).
 * WHY (owner, Mon 28 Dec 2026 10:37 Riyadh: "make any healthy check, audit,
 * scanning, review"; the reviewer's ruling of that day): that morning this page
 * listed the engine's sized ticket of a name with the status WAITING and the
 * cockpit's note 'INVEST ...' while the Today Action Plan held that name back;
 * and row 3 took a decision time ahead of the clock, or of yesterday evening,
 * for today's. WHAT (gate on):
 *  - the decisions are read once a refresh, to the last filled row. PURE
 *    porFeed_ calls them valid only when the table has at most 400 rows, every
 *    row carries a usable symbol, one of the plan's five words and one and the
 *    same Riyadh time to the minute, no stock stands twice under any spelling,
 *    no BUY or SELL says of itself that it is no real order or was withdrawn,
 *    the time is not ahead of the clock (2 minutes of grace), is of today's Riyadh day and younger than FDC_STALE_H (6 hours when not
 *    set: one limit for this page and 31_Final_Decision_Column 1.7.0; a test
 *    holds the two files to one verdict), and the workbook's own clock can be
 *    read. Anything else is DECISION UNAVAILABLE - CHECK ACTION PLAN.
 *  - the checked table is copied, as text, to a hidden tab of this file
 *    (_Plan_Of_Record_Check). One cell there compares the copy with
 *    Final_Decisions cell by cell, and NOW() with the end of the validity. The
 *    copy, its name and that end are one write, so two refreshes at the same
 *    time leave what now stands or nothing. A tab of that name that is not this
 *    file's own (its first cell is not the whole of POR_CHECK_MARK) is never
 *    touched: the page then says so and names no order.
 *  - row 3 is a formula that shows its orders only while that cell says CURRENT
 *    and the copy is the one the line was written from; so a purchase that the
 *    plan withdraws under its old time, any other change, and the end of the
 *    validity take the orders off the row with no script running. Until that
 *    formula stands, the row says that the page is being written. A paper
 *    purchase of the plan is named as what it is.
 *  - a new last column, PLAN'S DECISION, beside each ticket of the session of
 *    the decisions' day: the plan's own word for that name, by the same
 *    guarded lookup - 'PAPER PURCHASE - NO REAL ORDER - ...', 'RESEARCH ONLY
 *    - HELD BACK BY PLAN - <decision>: <reason>', the plan's BUY / SELL / HOLD
 *    in its own words, or DECISION UNAVAILABLE. A ticket that is EXECUTED or
 *    PARTIAL keeps the plan's plain word: its Status says what happened.
 * The ledger, the locks, every status and every one of the 18 columns of the
 * page are unchanged: the column and the formula are presentation.
 * Functions added: 19 (porStampMs_, porSecurity_, porFeed_, porCopy_, porId_, porQ_,
 * porEndMin_, porColLetter_, porBlock_, porCheckFormula_, porGuard_, porWhyNot_,
 * porOrdersOff_, porDecisionFormula_, porDecisionCells_, porShownNum_,
 * porStaleH_, porOwnTab_, porCheck_).
 * Changed: porReadFinal_ (to its end, as shown),
 * porOrdersLine_ (the feed's verdict), porRenderPage_ (row 3, the column).
 *
 * v1.0.2 (2026-11-29) -- [ONE-WORD] THIS PAGE NAMES ITSELF THE ENGINE'S LOCK
 * (POR_ONE_WORD, default on). WHY (owner, Sun 29 Nov 2026 14:50 Riyadh: "there
 * is recommdadtions of 2 investable symboles I need all pages to be
 * alinged"): that afternoon the Today Action Plan bought two US names (99 and
 * 71 shares), while this page was titled "TODAY'S PLAN OF RECORD - the plan you can
 * act on" and read "No locked plan in the last 36 hours". It locks only the
 * cockpit's own EXECUTABLE tickets; since 10 Nov the orders come from the
 * Daily Plan and the Today Action Plan, whose decisions are in the tab
 * Final_Decisions. WHAT (gate on): the title reads "ENGINE TICKET LOCK - the
 * engine's own tickets ... (research, not today's orders ...)"; a new third
 * row lists today's orders from Final_Decisions (each BUY and SELL in the
 * plan's own words, its 'Do today'; PURE porOrdersLine_) and says that an
 * empty lock means the engine sized nothing, not that there is no order; a
 * table with no decision time or older than POR_FINAL_MAX_H (6) hours is not
 * shown as today's orders (Codex P1 and P2 on #1121); the empty-lock line
 * says the same. The ledger, the locks, the statuses and every other row
 * are unchanged. Off (0 / off / false / no): the v1.0.1 page. Functions
 * added: 4 (porOneWordOn_, porRiyadhStampMs_, porOrdersLine_, porReadFinal_).
 * Changed:
 * porRenderPage_ (the title, the new row, the empty line).
 *
 * v1.0.1 (2026-11-05) -- YIELD TO THE DECISION RENDERS (TFB_RENDER_PRIORITY,
 * default off). WHY (Apps Script executions, Thu 5 Nov 2026, Riyadh): this
 * refresh runs every 15 minutes for 125-321 s; at 01:13:51 it ran beside the
 * decision chain's Top_10 render of 01:14:49, which was stopped at the Apps
 * Script 6-minute limit, and sync 41901407829 missed its final check.
 * WHAT (gate on only): porRefresh skips its refresh while the Top_10
 * cockpit's run marker (DT10_RUN_MARKER) is younger than 7 minutes or the
 * decision chain holds a claim younger than 7 minutes (PURE
 * porRenderBusyCore_): {skipped: 'a Top_10 / Portfolio_Decision render is
 * running'}; the next 15-minute tick refreshes. The run claim lives 360 s
 * instead of 240 s, because runs reach 321 s and the chain reads it
 * (26_Decision_Chain 1.0.5). The render check and the claim run under the
 * script lock tfbDecisionChainTick plans under (porPriorityGate_, tryLock
 * 5 s; Codex P2 on PR #918), so a chain tick never reads an empty
 * POR_RUNNING while this refresh sits between its check and its claim; the
 * lock is released before the refresh itself, and a busy lock skips with
 * 'the decision chain holds the script lock'. Off: one property read per
 * refresh; v1.0.0 otherwise. Functions added: 4 (porPriorityOn_,
 * porRenderBusyCore_, porRenderBusy_, porPriorityGate_). Changed: porRefresh
 * (the skip), porClaim_ (the TTL).
 *
 * One stable decision page: the plan you can act on for each market session,
 * locked from the cockpit's EXECUTABLE render, tracked to execution against
 * your IBKR holdings and working orders, and never silently replaced.
 *
 * WHY (owner review, Tue 3 Nov 2026 01:08 Riyadh, verbatim: "today morning
 * there was 6 symboles as quailifed for investing , but after that now no one
 * is qualified , I have make decision for investing as per quilifed and
 * allocation of cash now all change the program should show in consistance
 * beahviour and more stable recommdadtions"). Evidence, Mon 2 Nov
 * (_Selection_Log, _Status, Render logs, release runs, IBKR read-only):
 *  - 08:49 the cockpit rendered 6 EXECUTABLE tickets (ITRN 62, DDI 244,
 *    CRC 41, GLPI 83, EFC 268, INDV 93; release 41371798113, run
 *    41363258387). All six trade on NYSE/NASDAQ, which opened at 17:30. The
 *    feed expired at 10:42, seven hours before the market could fill them.
 *  - 17:30:23 the builder still qualified 26 names (pool 26); the 17:33
 *    release made run 41445971593 EXECUTABLE until 23:37; at 17:38:26 the
 *    builder qualified 2 (0440.HK, 0883.HK). The W-2 quote-freshness gate
 *    (opportunity_builder v1.4.0+, default on) rejects every quote older
 *    than 15 minutes while its venue trades, and the sheet's US prices dated
 *    from before the open. The 17:39 board: 0 executable, ITRN / DDI / CRC /
 *    INDV grace, GLPI / EFC / OLP hard exits. No render ever showed US
 *    tickets while the US market was open.
 *  - The owner bought ITRN 67, DDI 240, GLPI 79 and INDV 95 (17:30-18:01).
 *    Afterwards Top_10 shows them as grace seats, Portfolio_Decision as
 *    BLOCK (reconciliation evidence missing) and v2 as grace-held: three
 *    pages, three statuses, none of them "executed".
 *  - 23:31 the scheduled release re-verified and withdrew the feed
 *    (decision_failed); 00:55 refused (release_window_consumed).
 * The plan existed; the pages lost it. Nothing in the workbook records
 * "this was the plan for this session, and this is what happened to it".
 *
 * WHAT (new file; no other file changes; nothing audited is written):
 *  - Reads only: _Selection_Log (the cockpit's render log), Top_10_Investments
 *    (status line B2 and the ticket table: the board as rendered), My_Portfolio
 *    (holdings: Position Qty, Avg Cost, Buy Date), _Status L:M 'TFB Decision
 *    Feed', and the latest read-only IBKR capture through 10_My_Portfolio
 *    pdIbkrLatestCapture_ (working stop and limit orders). Never calls the
 *    backend, never calls the broker.
 *  - Writes only its own two sheets, _Plan_Of_Record (the ledger, hidden: the
 *    plan of record itself, carried forward on every refresh) and
 *    Plan_Of_Record (the page), and one Script Property,
 *    POR_HOLDINGS_SNAPSHOT (the holdings this refresh saw: the lock-time
 *    baseline of the next plan). Top_10_Investments, Portfolio_Decision,
 *    _Status and every audited surface are untouched, so no release audit,
 *    acceptance check or receipt can change because of this file.
 *  - RENDERS: the cockpit logs a render only when its seat signature changes
 *    (16_Decision_Top10 dt10AppendSelectionLog_ with DT10_SELECTION_LOG
 *    unset), and that signature leaves out shares, levels and the run. So
 *    each refresh also reads the board itself: when its status line does not
 *    say 'SelLog: +N' (the render was not logged), the board counts as one
 *    more render at its 'Last run' time.
 *  - LOCK RULE, per venue session: a plan is the tickets (Shares > 0) of an
 *    EXECUTABLE render. For each venue the plan session is the first regular
 *    session whose close is after the render. A newer EXECUTABLE render
 *    issued BEFORE that session opens replaces the plan (pre-open re-lock);
 *    once the session is open the plan is frozen until it closes: renders
 *    issued during the session never change it. A render issued during an
 *    open session locks only when no plan exists for that session yet.
 *    Plans are carried in the ledger, so a plan stays on record when its
 *    render leaves the log tail or the board (until 4 days after its session
 *    closed); a pre-open render first seen after the open still takes the
 *    place of an in-session lock or an earlier pre-open lock (it was the plan
 *    at the open; 'Replaced Lock' shows it).
 *  - STATUS per ticket, in order: EXECUTED (the holding grew by >= 90% of
 *    the plan's shares since the session's first lock; the baseline is the
 *    holdings snapshot of a refresh taken at or before the lock, at most 60
 *    minutes earlier; with no such snapshot, a holding bought on or after the
 *    lock date) / PARTIAL / INVALIDATED (release kill switch) / EXPIRED
 *    (session closed without a fill) / NOT EXECUTABLE (validity 'feed': the
 *    decision feed does not release this plan's run now) / WAITING (before
 *    the open) / OPEN (buy only inside the entry zone).
 *  - Protection: for executed shares, the IBKR working SELL stop (level and
 *    covered shares) against the plan stop; 'NO STOP AT IBKR' when none.
 *  - Live board: each ticket's state on the latest render (seat stability
 *    or exit), shown beside the plan so a re-ranking is visible and never
 *    mistaken for a change of plan.
 *
 * REVIEW (Codex on #898, before the first paste): (1) a feed cell is not
 * rewritten when the release expires, so 'feed' validity now applies the
 * cockpit's own clock (dt10UvParse_: 480 minutes from the first stamp, 15
 * minutes of skew) and the release's expires= token, whichever ends first;
 * (2) the lock-time quantity came from the first refresh after the lock, so
 * a fill in between read as the baseline (OPEN instead of EXECUTED, and no
 * missing-stop warning); it now comes only from a snapshot taken at or
 * before the lock; (3) the board capture and the carried ledger above
 * replace the assumption that _Selection_Log records every render.
 *
 * GATES (Script Properties, read on every run; no re-paste to change):
 *  POR_MODE     = off (default) | observe | on. Any other value is off.
 *                 off: porRefresh returns at once, nothing is read or written.
 *                 observe: the ledger _Plan_Of_Record (and the snapshot) are
 *                 written, no page.
 *                 on: ledger + the Plan_Of_Record page.
 *  POR_VALIDITY = feed (default) | session. Any other value is feed.
 *                 feed: an unexecuted ticket is OPEN only while the decision
 *                 feed releases the plan's own run and that release has not
 *                 expired (nothing becomes executable that the feed does not
 *                 release).
 *                 session: a plan stays OPEN through its venue session
 *                 (built on the last close, which the freshness gate itself
 *                 certifies while the venue is closed); the release kill
 *                 switch still invalidates it. An owner decision.
 *  POR_IBKR_ALIASES = '' (default) | 'INDV.US=SUPN, ...': the IBKR symbol of
 *                 a ticket whose ticker changed, for the stop / limit match.
 *
 * INSTALL (owner): paste this file as a new script file; run porSelfTest once
 * (authorizes Drive for the capture reader); set POR_MODE=observe; run
 * porInstallTrigger (every 15 minutes); after one day read _Plan_Of_Record,
 * then POR_MODE=on. Rollback: POR_MODE=off (or porRemoveTrigger), or delete
 * the file; the two sheets and POR_HOLDINGS_SNAPSHOT can then be deleted by
 * hand.
 *
 * KNOWN LIMITS: venue sessions are the regular hours of US, Tadawul, HKEX,
 * LSE, TSE and the main EU markets (time-zone aware, DST included); exchange
 * holidays and half days are not modelled (a ticket on a holiday expires at
 * that day's close without a fill). Tickets of other venues are listed with
 * 'venue calendar unknown' and follow the feed only. A US ticket is matched
 * to IBKR by its base symbol (ITRN.US <-> ITRN, or POR_IBKR_ALIASES); other
 * venues by base symbol without leading zeros. Holdings come from
 * My_Portfolio, so a fill shows after it reaches that page. Date cells are
 * read in the workbook's own time zone (getSpreadsheetTimeZone), so the
 * cockpit's Riyadh text keeps its meaning in any workbook. The board is
 * read every 15 minutes: an unlogged render that the cockpit replaces within
 * that window is not seen (the plan stays on its previous lock, and 'feed'
 * validity shows NOT EXECUTABLE when the release moved to a newer run).
 *
 * Not a licensed financial adviser; the owner decides and executes every
 * trade. ES5, ASCII. Functions: 62, all new (prefix por). Removed: 0.
 * (v1.0.1: 66 functions, 4 added, all prefixed por.)
 * (v1.0.2: 70 functions, 4 added, all prefixed por.)
 * (v1.0.3: 89 functions, 19 added, all prefixed por.)
 * ============================================================================
 */

var POR_VERSION = '1.0.3';
var POR_ONE_WORD_PROP = 'POR_ONE_WORD';   // v1.0.2: on (default) | 0 / off / false / no = the v1.0.1 page
var POR_FINAL_SHEET = 'Final_Decisions';  // v1.0.2: the Today Action Plan's one decision per stock
var POR_FINAL_MAX_H = 6;                  // v1.0.2: older decisions are not shown as today's orders (as FDC_STALE_H)
var POR_STALE_PROP = 'FDC_STALE_H';        // v1.0.3 [FEED-GUARD]: the one limit of both pages (31_Final_Decision_Column's property; POR_FINAL_MAX_H when not set)
var POR_FINAL_ROWS = 400;                 // v1.0.3: the decisions table is read to its end; a longer one is not shown
var POR_FINAL_COLS = 26;                  // v1.0.3: ($A:$Z)
var POR_DECISIONS = ['SELL', 'BUY', 'HOLD', 'WATCH', 'DO NOT INVEST'];   // v1.0.3: the plan's five words; another word is no decision
var POR_CHECK_SHEET = '_Plan_Of_Record_Check';   // v1.0.3: this file's own hidden tab: the decisions as the refresh checked them, and whether they still stand
// v1.0.3: the whole first cell of that tab: no other tab of that name is touched
var POR_CHECK_MARK = '28_Plan_Of_Record check tab [tfb-own-tab 28 9e3a60f7d18c] - Final_Decisions as the last refresh checked it. A2 says whether it still stands; Plan_Of_Record reads it from here. Not for editing.';
var POR_CHECK_TOP = 4;                    // v1.0.3: its row of the table's header (the table's row r is its row r + 3)
var POR_FUTURE_TOL_MIN = 2;               // v1.0.3: a time this far ahead of the clock is still the present minute
var POR_UNAVAILABLE = 'DECISION UNAVAILABLE \u2014 CHECK ACTION PLAN';
var POR_PAPER = 'PAPER PURCHASE \u2014 NO REAL ORDER';
var POR_RESEARCH = 'RESEARCH ONLY \u2014 HELD BACK BY PLAN';
var POR_PAPER_MARK = 'PAPER BUY - no real order';   // scripts/today_action_plan.py's own words in 'Do today'
var POR_OFF_MARK = 'No order';             // v1.0.3: how the plan's own words begin when a run has withdrawn an order
var POR_SUFFIXES = ' SR L DE PA AS BR MI MC LS IR SW CO ST HE OL VI AT WA PR IS HK SI AX NZ T KS KQ KL JK BK TW NS BO SS SZ TO V SA MX TA QA AE KW EG ';   // v1.0.3: one suffix a market
var POR_DECISION_HEAD = 'PLAN\'S DECISION';
var POR_MODE_PROP = 'POR_MODE';           // off (default) | observe | on
var POR_VALIDITY_PROP = 'POR_VALIDITY';   // feed (default) | session
var POR_ALIAS_PROP = 'POR_IBKR_ALIASES';  // 'INDV.US=SUPN, ...' (TFB symbol = IBKR symbol); empty default
var POR_SNAP_PROP = 'POR_HOLDINGS_SNAPSHOT';
var POR_HANDLER = 'porRefreshTrigger';
var POR_EVERY_MIN = 15;
var POR_TZ = 'Asia/Riyadh';
var POR_LOG_SHEET = '_Selection_Log';
var POR_BOARD_SHEET = 'Top_10_Investments';
var POR_PORTFOLIO_SHEET = 'My_Portfolio';
var POR_STATUS_SHEET = '_Status';
var POR_FEED_KEY = 'TFB Decision Feed';
var POR_LEDGER_SHEET = '_Plan_Of_Record';
var POR_PAGE_SHEET = 'Plan_Of_Record';
var POR_SCAN_ROWS = 1500;                 // tail of _Selection_Log (about 6 days of renders)
var POR_BOARD_ROWS = 200;                 // the board's ticket table sits in its first rows
var POR_LOOKBACK_MS = 4 * 86400000;       // renders older than this never lock; ledger plans drop 4 days after the close
var POR_PAGE_KEEP_MS = 36 * 3600000;      // the page shows sessions closed in the last 36 h
var POR_EXEC_FRACTION = 0.9;              // executed when >= 90% of the plan's shares were bought
var POR_SNAP_MAX_GAP_MS = 60 * 60000;     // the baseline snapshot is at most 60 min older than the lock
var POR_FEED_MAX_AGE_MIN = 480;           // = DT10_UV_MAX_AGE_MIN (16_Decision_Top10)
var POR_FEED_SKEW_MIN = 15;               // = DT10_UV_FUTURE_SKEW_MIN (16_Decision_Top10)
var POR_STOP_TOL = 0.01;                  // 1%: IBKR stop vs plan stop
var POR_RUN_KEY = 'POR_RUNNING';
var POR_RUN_TTL_S = 240;
var POR_PRIORITY_PROP = 'TFB_RENDER_PRIORITY';      // v1.0.1: off (default) | on
var POR_PRIORITY_TTL_S = 360;                       // v1.0.1: the run claim's life while on
var POR_RENDER_BUSY_MIN = 7;                        // v1.0.1: the cockpit marker / chain claim window
var POR_LOCK_WAIT_MS = 5000;                        // v1.0.1: the decision chain's own tryLock wait
var POR_SHEET_TZ = POR_TZ;                // the workbook's time zone, set at the start of each run

var POR_VENUES = {
  US: {label: 'NYSE/NASDAQ', tz: 'America/New_York', open: [9, 30], close: [16, 0], days: [1, 2, 3, 4, 5]},
  SR: {label: 'Tadawul', tz: 'Asia/Riyadh', open: [10, 0], close: [15, 0], days: [0, 1, 2, 3, 4]},
  HK: {label: 'HKEX', tz: 'Asia/Hong_Kong', open: [9, 30], close: [16, 0], days: [1, 2, 3, 4, 5]},
  L: {label: 'LSE', tz: 'Europe/London', open: [8, 0], close: [16, 30], days: [1, 2, 3, 4, 5]},
  T: {label: 'TSE', tz: 'Asia/Tokyo', open: [9, 0], close: [15, 30], days: [1, 2, 3, 4, 5]},
  EU: {label: 'EU main markets', tz: 'Europe/Paris', open: [9, 0], close: [17, 30], days: [1, 2, 3, 4, 5]}
};
var POR_EU_SUFFIXES = ',PA,AS,BR,DE,F,MI,MC,LS,SW,ST,CO,HE,OL,VI,IR,';

var POR_LEDGER_HEADER = ['Plan Key', 'Venue', 'Session Date', 'Session Open (Riyadh)',
  'Session Close (Riyadh)', 'Locked At (Riyadh)', 'Lock Rule', 'Replaced Lock', 'Lock Source', 'Source Run',
  'Rank', 'Symbol', 'Name', 'Ccy', 'FX to SAR', 'Ref Price', 'Entry Low', 'Entry High',
  'Shares', 'Ticket SAR', 'Stop', 'TP1', 'TP2', 'ROI % (TP1)', 'Engine ROI % (12M)', 'Conf',
  'Held At Lock', 'Status', 'Status Reason', 'Executed Qty', 'Avg Cost', 'IBKR Protection',
  'Live Board', 'Cockpit Note', 'Updated At (Riyadh)'];

var POR_PAGE_HEADER = ['Session', 'Market hours (Riyadh)', 'Locked', 'Rank', 'Symbol', 'Name',
  'Entry zone', 'Shares', 'Ticket SAR', 'Stop', 'TP1', 'TP2', 'Status', 'Why', 'Executed',
  'IBKR protection', 'Live board now', 'Cockpit note at lock'];

var POR_STATUS_COLORS = {
  'EXECUTED': '#d9ead3', 'PARTIAL': '#fff2cc', 'OPEN': '#cfe2f3', 'WAITING': '#eeeeee',
  'NOT EXECUTABLE': '#fce5cd', 'EXPIRED': '#efefef', 'INVALIDATED': '#f4cccc'
};

/* ------------------------------------------------------------------ gates */

/** PURE. 'observe' / 'on' (any case, trimmed), else 'off'. */
function porModeOf_(raw) {
  var v = String(raw === null || raw === undefined ? '' : raw).replace(/^\s+|\s+$/g, '').toLowerCase();
  return (v === 'observe' || v === 'on') ? v : 'off';
}

/** PURE. 'session' (any case, trimmed), else 'feed'. */
function porValidityOf_(raw) {
  var v = String(raw === null || raw === undefined ? '' : raw).replace(/^\s+|\s+$/g, '').toLowerCase();
  return v === 'session' ? 'session' : 'feed';
}

/** A Script Property, or null on any fault. */
function porProp_(name) {
  try {
    return PropertiesService.getScriptProperties().getProperty(name);
  } catch (e) {
    return null;
  }
}

function porNow_() {
  return new Date().getTime();
}

/* ------------------------------------------------------------- utilities */

function porStr_(v) {
  return String(v === null || v === undefined ? '' : v).replace(/^\s+|\s+$/g, '');
}

/** PURE. A number from a cell: numbers pass, text loses commas / SAR / %, '' and dashes are null. */
function porNum_(v) {
  if (typeof v === 'number') return isFinite(v) ? v : null;
  var s = porStr_(v).replace(/,/g, '').replace(/SAR|%/gi, '').replace(/^\s+|\s+$/g, '');
  if (!s || !/^[-+]?[0-9]*\.?[0-9]+$/.test(s)) return null;
  var n = parseFloat(s);
  return isFinite(n) ? n : null;
}

/** PURE. Header text -> lowercase letters and digits only ('FX->SAR' -> 'fxsar'). */
function porNorm_(h) {
  return porStr_(h).toLowerCase().replace(/[^a-z0-9]/g, '');
}

/** PURE. {normalized header: 0-based index} for the first occurrence of each header. */
function porHeaderMap_(row) {
  var out = {};
  for (var i = 0; i < row.length; i++) {
    var k = porNorm_(row[i]);
    if (k && !out.hasOwnProperty(k)) out[k] = i;
  }
  return out;
}

function porPad2_(n) {
  return (n < 10 ? '0' : '') + n;
}

/** PURE. A price as text with 2 decimals, '?' when unknown. */
function porFix2_(v) {
  return (v === null || v === undefined || !isFinite(v)) ? '?' : (+v).toFixed(2);
}

function porRound_(v, dp) {
  if (v === null || v === undefined || !isFinite(v)) return null;
  var f = Math.pow(10, dp);
  return Math.round(v * f) / f;
}

/** Wall-clock fields of an instant in a time zone (Utilities.formatDate). */
function porWall_(ms, tz) {
  var s = Utilities.formatDate(new Date(ms), tz, "yyyy-MM-dd'T'HH:mm:ss");
  var m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})$/.exec(String(s));
  if (!m) return null;
  return {y: +m[1], mo: +m[2], d: +m[3], h: +m[4], mi: +m[5], s: +m[6]};
}

/** The UTC instant of a wall-clock time in a time zone (DST aware, iterative). */
function porLocalToMs_(y, mo, d, h, mi, tz) {
  var target = Date.UTC(y, mo - 1, d, h, mi, 0);
  var guess = target;
  for (var k = 0; k < 4; k++) {
    var w = porWall_(guess, tz);
    if (!w) return null;
    var diff = target - Date.UTC(w.y, w.mo - 1, w.d, w.h, w.mi, w.s);
    if (diff === 0) break;
    guess += diff;
  }
  return guess;
}

function porRiyadh_(ms, fmt) {
  return ms === null || ms === undefined ? '' : Utilities.formatDate(new Date(ms), POR_TZ, fmt || 'yyyy-MM-dd HH:mm');
}

/** The workbook's time zone for this run (a Date cell shows its wall clock in it); Riyadh on any fault. */
function porUseSheetTz_(ss) {
  try {
    POR_SHEET_TZ = porStr_(ss.getSpreadsheetTimeZone()) || POR_TZ;
  } catch (e) {
    POR_SHEET_TZ = POR_TZ;
  }
  return POR_SHEET_TZ;
}

/** A 'Logged At' cell: a Date, or Riyadh text 'yyyy-MM-dd H:mm[:ss]'. null when unreadable. The cockpit
 * writes Riyadh text; when Sheets turned it into a Date, its wall clock in the workbook's time zone is that
 * Riyadh text, so a workbook outside Riyadh is read back without a shift. */
function porParseAt_(v) {
  if (v && typeof v.getTime === 'function') {
    var t = v.getTime();
    if (!isFinite(t)) return null;
    if (POR_SHEET_TZ === POR_TZ) return t;
    var w = porWall_(t, POR_SHEET_TZ);
    var ms = w ? porLocalToMs_(w.y, w.mo, w.d, w.h, w.mi, POR_TZ) : null;
    return ms === null ? null : ms + w.s * 1000;
  }
  var m = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{1,2}):(\d{2})(?::(\d{2}))?/.exec(porStr_(v));
  if (!m) return null;
  var ms = porLocalToMs_(+m[1], +m[2], +m[3], +m[4], +m[5], POR_TZ);
  return ms === null ? null : ms + (m[6] ? (+m[6]) * 1000 : 0);
}

/** A 'Buy Date' cell -> 'yyyy-MM-dd' (the date the cell shows) or ''. */
function porDateText_(v) {
  if (v && typeof v.getTime === 'function') return Utilities.formatDate(v, POR_SHEET_TZ, 'yyyy-MM-dd');
  var m = /^(\d{4})-(\d{2})-(\d{2})/.exec(porStr_(v));
  return m ? m[1] + '-' + m[2] + '-' + m[3] : '';
}

/* ---------------------------------------------------------------- venues */

/** PURE. Venue code of a TFB symbol ('ITRN.US' -> 'US', '1050.SR' -> 'SR'), or null. */
function porVenueOf_(symbol) {
  var s = porStr_(symbol).toUpperCase();
  if (!s) return null;
  var dot = s.lastIndexOf('.');
  var sfx = dot >= 0 ? s.slice(dot + 1) : 'US';
  if (sfx === 'US') return 'US';
  if (POR_VENUES.hasOwnProperty(sfx)) return sfx;
  if (POR_EU_SUFFIXES.indexOf(',' + sfx + ',') >= 0) return 'EU';
  return null;
}

/** The first regular session of a venue whose close is after atMs:
 * {venue, label, date, openMs, closeMs}, or null for an unknown venue. */
function porSessionFor_(venue, atMs) {
  var v = POR_VENUES[venue];
  if (!v) return null;
  var w = porWall_(atMs, v.tz);
  if (!w) return null;
  var base = Date.UTC(w.y, w.mo - 1, w.d);
  for (var k = 0; k < 10; k++) {
    var day = new Date(base + k * 86400000);
    var y = day.getUTCFullYear(), mo = day.getUTCMonth() + 1, d = day.getUTCDate();
    if (v.days.indexOf(day.getUTCDay()) < 0) continue;
    var openMs = porLocalToMs_(y, mo, d, v.open[0], v.open[1], v.tz);
    var closeMs = porLocalToMs_(y, mo, d, v.close[0], v.close[1], v.tz);
    if (openMs === null || closeMs === null) return null;
    if (closeMs > atMs) {
      return {venue: venue, label: v.label, date: y + '-' + porPad2_(mo) + '-' + porPad2_(d),
              openMs: openMs, closeMs: closeMs};
    }
  }
  return null;
}

/* ------------------------------------------------------------------ reads */

/** PURE. One render row from a _Selection_Log or board row, by normalized header (both names of a column). */
function porRenderRow_(r, hmap) {
  var col = function (keys) {
    for (var i = 0; i < keys.length; i++) {
      if (hmap.hasOwnProperty(keys[i])) return r[hmap[keys[i]]];
    }
    return '';
  };
  return {
    rank: porStr_(col(['rank'])), symbol: porStr_(col(['symbol'])).toUpperCase(), name: porStr_(col(['name'])),
    ccy: porStr_(col(['ccy'])).toUpperCase(), fx: porNum_(col(['fxsar'])),
    price: porNum_(col(['price'])), zone: porStr_(col(['entryzone'])),
    ticketSar: porNum_(col(['ticketsar'])), shares: porNum_(col(['shares'])),
    stopSar: porNum_(col(['stopsar'])), tp1Sar: porNum_(col(['tp1sar'])),
    tp2Sar: porNum_(col(['tp2sar'])), roi: porNum_(col(['roi', 'roitp1'])),
    eroi: porNum_(col(['engineroi', 'engineroi12m'])), conf: porStr_(col(['conf'])),
    note: porStr_(col(['advisornote'])), outcome: porStr_(col(['outcome'])),
    stability: porStr_(col(['stability']))
  };
}

/** PURE. 'output: X' and 'VERIFIED (run N)' of a cockpit status line (log Run Info or board B2). */
function porInfoOf_(text) {
  var info = porStr_(text);
  var mo = /output:\s*([A-Z_]+)/.exec(info);
  var mr = /VERIFIED \(run (\d+)\)/.exec(info);
  return {output: mo ? mo[1] : '', run: mr ? mr[1] : ''};
}

/** _Selection_Log tail -> {ok, reason, renders: [{atMs, output, run, rows, source}] ascending, latest}. */
function porReadLog_(ss, nowMs) {
  var res = {ok: false, reason: '', renders: [], latest: null};
  var sh = ss.getSheetByName(POR_LOG_SHEET);
  if (!sh) { res.reason = POR_LOG_SHEET + ' missing'; return res; }
  var last = sh.getLastRow(), ncol = sh.getLastColumn();
  if (last < 2 || ncol < 5) { res.reason = POR_LOG_SHEET + ' empty'; return res; }
  var hmap = porHeaderMap_(sh.getRange(1, 1, 1, ncol).getValues()[0]);
  var need = ['loggedat', 'runinfo', 'symbol', 'shares', 'entryzone', 'stopsar', 'tp1sar', 'fxsar'];
  for (var n = 0; n < need.length; n++) {
    if (!hmap.hasOwnProperty(need[n])) { res.reason = POR_LOG_SHEET + ' header lacks ' + need[n]; return res; }
  }
  var start = Math.max(2, last - POR_SCAN_ROWS + 1);
  var vals = sh.getRange(start, 1, last - start + 1, ncol).getValues();
  var byKey = {}, order = [];
  for (var i = 0; i < vals.length; i++) {
    var r = vals[i];
    var atMs = porParseAt_(r[hmap.loggedat]);
    if (atMs === null || atMs > nowMs + 60000 || atMs < nowMs - POR_LOOKBACK_MS) continue;
    var row = porRenderRow_(r, hmap);
    if (!row.symbol) continue;
    var key = String(atMs);
    if (!byKey.hasOwnProperty(key)) {
      var info = porInfoOf_(r[hmap.runinfo]);
      byKey[key] = {atMs: atMs, output: info.output, run: info.run, rows: [], source: 'log'};
      order.push(key);
    }
    byKey[key].rows.push(row);
  }
  order.sort(function (a, b) { return byKey[a].atMs - byKey[b].atMs; });
  for (var j = 0; j < order.length; j++) res.renders.push(byKey[order[j]]);
  res.latest = res.renders.length ? res.renders[res.renders.length - 1] : null;
  res.ok = true;
  return res;
}

/** PURE. The board page (values from row 1) -> {render, note}. render is null when the board render is in the
 * log already (its status line says 'SelLog: +N'), not newer than the newest logged render, or unreadable. */
function porBoardOf_(vals, latestLogMs) {
  var status = porStr_(vals.length > 1 && vals[1].length > 1 ? vals[1][1] : '');
  var m = /Last run (\d{4}-\d{2}-\d{2} \d{1,2}:\d{2}(?::\d{2})?)/.exec(status);
  var atMs = m ? porParseAt_(m[1]) : null;
  if (atMs === null) return {render: null, note: 'board time unreadable'};
  var at = porRiyadh_(atMs, 'MM-dd HH:mm');
  if (/SelLog: \+\d+/.test(status)) return {render: null, note: 'board ' + at + ' is in the log'};
  if (latestLogMs !== null && atMs <= latestLogMs) return {render: null, note: 'board ' + at + ' is not newer than the log'};
  var hr = -1;
  for (var i = 0; i < vals.length; i++) {
    if (porNorm_(vals[i][0]) === 'rank' && porNorm_(vals[i][1]) === 'symbol') { hr = i; break; }
  }
  if (hr < 0) return {render: null, note: 'board ' + at + ' has no ticket table'};
  var hmap = porHeaderMap_(vals[hr]);
  var need = ['symbol', 'shares', 'entryzone', 'stopsar', 'tp1sar', 'fxsar'];
  for (var n = 0; n < need.length; n++) {
    if (!hmap.hasOwnProperty(need[n])) return {render: null, note: 'board header lacks ' + need[n]};
  }
  var info = porInfoOf_(status);
  var render = {atMs: atMs, output: info.output, run: info.run, rows: [], source: 'board'};
  for (var r = hr + 1; r < vals.length; r++) {
    var row = porRenderRow_(vals[r], hmap);
    if (!row.symbol) break;
    render.rows.push(row);
  }
  return {render: render, note: 'board ' + at + ' captured (' + (info.output || '?') + ', not in the log)'};
}

/** Top_10_Investments as rendered -> porBoardOf_. A missing or empty board is a note, never an error. */
function porReadBoard_(ss, latestLogMs) {
  var sh = ss.getSheetByName(POR_BOARD_SHEET);
  if (!sh) return {render: null, note: POR_BOARD_SHEET + ' missing'};
  var last = Math.min(sh.getLastRow(), POR_BOARD_ROWS), ncol = sh.getLastColumn();
  if (last < 2 || ncol < 2) return {render: null, note: POR_BOARD_SHEET + ' empty'};
  return porBoardOf_(sh.getRange(1, 1, last, ncol).getValues(), latestLogMs);
}

/** My_Portfolio -> {ok, reason, map: {SYMBOL: {qty, avg, buyDate}}}. */
function porReadHoldings_(ss) {
  var res = {ok: false, reason: '', map: {}};
  var sh = ss.getSheetByName(POR_PORTFOLIO_SHEET);
  if (!sh) { res.reason = POR_PORTFOLIO_SHEET + ' missing'; return res; }
  var last = sh.getLastRow(), ncol = sh.getLastColumn();
  if (last < 1 || ncol < 2) { res.reason = POR_PORTFOLIO_SHEET + ' empty'; return res; }
  var vals = sh.getRange(1, 1, Math.min(last, 600), ncol).getValues();
  var hmap = porHeaderMap_(vals[0]);
  if (!hmap.hasOwnProperty('symbol') || !hmap.hasOwnProperty('positionqty')) {
    res.reason = POR_PORTFOLIO_SHEET + ' header lacks Symbol / Position Qty';
    return res;
  }
  for (var i = 1; i < vals.length; i++) {
    var sym = porStr_(vals[i][hmap.symbol]).toUpperCase();
    var qty = porNum_(vals[i][hmap.positionqty]);
    if (!sym || qty === null) continue;
    res.map[sym] = {
      qty: qty,
      avg: hmap.hasOwnProperty('avgcost') ? porNum_(vals[i][hmap.avgcost]) : null,
      buyDate: hmap.hasOwnProperty('buydate') ? porDateText_(vals[i][hmap.buydate]) : ''
    };
  }
  res.ok = true;
  return res;
}

/** PURE. Age in minutes of a feed value's first 'yyyy-MM-dd HH:mm:ss[+-HH:MM]' stamp, read exactly as the
 * cockpit reads it (16_Decision_Top10 dt10UvParse_: an explicit offset is exact; a naive stamp takes the smaller
 * plausible age of UTC and Riyadh). null when the value has no stamp. */
function porFeedAgeMin_(text, nowMs) {
  var ts = /(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})(?:([+-])(\d{2}):?(\d{2}))?/.exec(porStr_(text));
  if (!ts) return null;
  var utc = Date.UTC(+ts[1], +ts[2] - 1, +ts[3], +ts[4], +ts[5], +ts[6]);
  if (ts[7]) {
    var off = (+ts[8]) * 60 + (+ts[9]);
    if (ts[7] === '-') off = -off;
    return (nowMs - (utc - off * 60000)) / 60000;
  }
  var asUtc = (nowMs - utc) / 60000, asRiyadh = asUtc + 180, c = [];
  if (asRiyadh >= -POR_FEED_SKEW_MIN) c.push(asRiyadh);
  if (asUtc >= -POR_FEED_SKEW_MIN) c.push(asUtc);
  return c.length ? Math.min.apply(null, c) : Math.max(asRiyadh, asUtc);
}

/** PURE. The release's own 'expires=yyyy-MM-ddTHH:mm:ss(+HH:MM|Z)' instant, or null. */
function porFeedExpiresMs_(text) {
  var m = /expires=(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(Z|([+-])(\d{2}):?(\d{2}))/.exec(porStr_(text));
  if (!m) return null;
  var utc = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]);
  if (m[7] === 'Z') return utc;
  var off = (+m[9]) * 60 + (+m[10]);
  return utc - (m[8] === '-' ? -off : off) * 60000;
}

/** PURE. A 'TFB Decision Feed' value at nowMs -> {head, raw, run, killed, live, why, untilMs, text}.
 * live: EXECUTABLE and still valid by the cockpit's clock (480 minutes from its first stamp, 15 minutes of
 * skew) and by the release's expires= token, whichever ends first. */
function porFeedOf_(value, nowMs) {
  var text = porStr_(value);
  var first = porStr_(text.split('|')[0]), head = first.toUpperCase();
  var m = /run[=_ ]?(\d+)/i.exec(text);
  var token = first === 'EXECUTABLE' ? 'EXECUTABLE' :
      (head === 'EXECUTABLE' ? 'UNRECOGNISED' : (head ? head.replace(/\(.*$/, '') : 'MISSING'));
  var out = {head: token, raw: head, run: m ? m[1] : '', killed: /release_killed/i.test(text), live: false,
             why: '', untilMs: null, text: text};
  if (token !== 'EXECUTABLE') return out;
  var age = porFeedAgeMin_(text, nowMs), exp = porFeedExpiresMs_(text);
  if (age !== null) out.untilMs = Math.round(nowMs - age * 60000 + POR_FEED_MAX_AGE_MIN * 60000);
  if (exp !== null && (out.untilMs === null || exp < out.untilMs)) out.untilMs = exp;
  if (age === null) out.why = 'release time unreadable';
  else if (age < -POR_FEED_SKEW_MIN) out.why = 'release time is in the future';
  else if (age > POR_FEED_MAX_AGE_MIN || (exp !== null && nowMs >= exp)) out.why = 'expired ' + porRiyadh_(out.untilMs, 'yyyy-MM-dd HH:mm');
  else out.live = true;
  return out;
}

/** PURE. The feed as one phrase: 'EXECUTABLE (run N, until MM-dd HH:mm)', 'EXECUTABLE (run N) expired ...'. */
function porFeedText_(feed) {
  if (feed.head !== 'EXECUTABLE') return feed.raw + (feed.run ? ' (run ' + feed.run + ')' : '');
  var parts = [];
  if (feed.run) parts.push('run ' + feed.run);
  if (feed.live && feed.untilMs !== null) parts.push('until ' + porRiyadh_(feed.untilMs, 'MM-dd HH:mm'));
  return 'EXECUTABLE' + (parts.length ? ' (' + parts.join(', ') + ')' : '') + (feed.live ? '' : ' ' + feed.why);
}

/** _Status L:M 'TFB Decision Feed' at nowMs. */
function porReadFeed_(ss, nowMs) {
  var sh = ss.getSheetByName(POR_STATUS_SHEET);
  if (!sh) return porFeedOf_('', nowMs);
  var last = Math.min(sh.getLastRow(), 400);
  if (last < 1 || sh.getLastColumn() < 13) return porFeedOf_('', nowMs);
  var vals = sh.getRange(1, 12, last, 2).getValues();
  for (var i = 0; i < vals.length; i++) {
    if (porStr_(vals[i][0]) === POR_FEED_KEY) return porFeedOf_(vals[i][1], nowMs);
  }
  return porFeedOf_('', nowMs);
}

/** PURE. IBKR base symbol of a TFB symbol: 'ITRN.US' -> 'ITRN', '0440.HK' -> '440'. */
function porIbkrBase_(symbol) {
  var s = porStr_(symbol).toUpperCase();
  var dot = s.lastIndexOf('.');
  var base = dot >= 0 ? s.slice(0, dot) : s;
  return /^[0-9]+$/.test(base) ? String(parseInt(base, 10)) : base;
}

/** PURE. POR_IBKR_ALIASES 'INDV.US=SUPN, X.US=Y' -> {'INDV.US': 'SUPN', ...} (the ticker IBKR now uses). */
function porAliases_(raw) {
  var out = {}, parts = porStr_(raw).toUpperCase().split(/[,;\s]+/);
  for (var i = 0; i < parts.length; i++) {
    var m = /^([A-Z0-9.\-]+)=([A-Z0-9.\-]+)$/.exec(parts[i]);
    if (m) out[m[1]] = porIbkrBase_(m[2]);
  }
  return out;
}

/** PURE. Capture orders (tfb.ibkr-capture/v1 'orders') -> {stops: {BASE: [{px, qty}]}, limits: {...}}. */
function porOrdersOf_(orders) {
  var out = {stops: {}, limits: {}};
  var list = (orders && orders.orders) || orders || [];
  if (Object.prototype.toString.call(list) !== '[object Array]') return out;
  for (var i = 0; i < list.length; i++) {
    var o = list[i] || {};
    var st = porStr_(o.order_status).toUpperCase();
    if (/FILLED|CANCEL|EXPIRED|INACTIVE|REJECT/.test(st)) continue;
    var m = /^(buy|sell)\s+[\d,\.]+\s+(\S+)/i.exec(porStr_(o.primary_description));
    var side = porStr_(o.side).toUpperCase() || (m ? m[1].toUpperCase() : '');
    if (side !== 'SELL' || !m) continue;
    var base = porIbkrBase_(m[2]);
    var rem = porNum_(o.remaining_shares_qty);
    var qty = rem !== null ? rem : porNum_(o.total_shares_qty);
    if (!(qty > 0)) continue;
    var typ = porStr_(o.order_type).toUpperCase();
    if (/STOP|STP/.test(typ)) {
      var ms = /STP\s+(?:LMT\s+)?([\d,]*\.?\d+)/i.exec(porStr_(o.secondary_description));
      var px = ms ? porNum_(ms[1]) : null;
      (out.stops[base] = out.stops[base] || []).push({px: px, qty: qty});
    } else if (/LIMIT|LMT/.test(typ)) {
      (out.limits[base] = out.limits[base] || []).push({px: porNum_(o.limit_price), qty: qty});
    }
  }
  return out;
}

/** Latest read-only IBKR capture (10_My_Portfolio reader) -> {ok, note, stops, limits}. */
function porReadOrders_(nowMs) {
  if (typeof pdIbkrLatestCapture_ !== 'function') {
    return {ok: false, note: 'capture reader not installed (10_My_Portfolio)', stops: {}, limits: {}};
  }
  var cap;
  try {
    cap = pdIbkrLatestCapture_(nowMs);
  } catch (e) {
    return {ok: false, note: 'capture read failed', stops: {}, limits: {}};
  }
  if (!cap || !cap.ok || !cap.json) {
    return {ok: false, note: 'no capture (' + porStr_(cap && cap.reason) + ')', stops: {}, limits: {}};
  }
  if (porStr_(cap.json.schema) !== 'tfb.ibkr-capture/v1') {
    return {ok: false, note: 'capture schema not recognised', stops: {}, limits: {}};
  }
  var parsed = porOrdersOf_(cap.json.orders);
  var at = Date.parse(porStr_(cap.json.captured_at));
  parsed.ok = true;
  parsed.note = 'capture ' + (isNaN(at) ? porStr_(cap.name) : porRiyadh_(at, 'yyyy-MM-dd HH:mm'));
  return parsed;
}

/* ------------------------------------------------------------- snapshot */

/** Script Property POR_HOLDINGS_SNAPSHOT -> {at, q} or null (absent, unreadable or malformed). */
function porReadSnap_() {
  var raw = porProp_(POR_SNAP_PROP);
  if (!raw) return null;
  try {
    var o = JSON.parse(raw);
    if (!o || typeof o.at !== 'number' || !isFinite(o.at) || !o.q || typeof o.q !== 'object') return null;
    return {at: o.at, q: o.q};
  } catch (e) {
    return null;
  }
}

/** PURE. The holdings of this refresh (sorted keys) as the baseline of the next lock. */
function porSnapOf_(holdings, nowMs) {
  var q = {}, keys = [];
  for (var k in holdings.map) if (holdings.map.hasOwnProperty(k)) keys.push(k);
  keys.sort();
  for (var i = 0; i < keys.length; i++) q[keys[i]] = holdings.map[keys[i]].qty;
  return JSON.stringify({v: 1, at: nowMs, q: q});
}

function porWriteSnap_(text) {
  try {
    PropertiesService.getScriptProperties().setProperty(POR_SNAP_PROP, text);
    return true;
  } catch (e) {
    return false;
  }
}

/* ----------------------------------------------------------------- plans */

/** PURE. Two numbers of an entry zone ('190.86-198.73 SAR'), or null. */
function porZoneOf_(text) {
  var m = /([0-9][0-9,]*\.?[0-9]*)[^0-9]+([0-9][0-9,]*\.?[0-9]*)/.exec(porStr_(text));
  if (!m) return null;
  var a = porNum_(m[1]), b = porNum_(m[2]);
  if (a === null || b === null) return null;
  return {low: Math.min(a, b), high: Math.max(a, b)};
}

/** PURE. One locked ticket from a render row (SAR levels converted with the row's FX to SAR). */
function porTicketOf_(row) {
  var fx = row.fx && row.fx > 0 ? row.fx : null;
  var local = function (sar) { return (sar === null || fx === null) ? null : porRound_(sar / fx, 4); };
  var z = porZoneOf_(row.zone);
  return {
    rank: row.rank, symbol: row.symbol, name: row.name, ccy: row.ccy, fx: fx,
    price: row.price, low: z ? local(z.low) : null, high: z ? local(z.high) : null,
    shares: row.shares, ticketSar: row.ticketSar, stop: local(row.stopSar),
    tp1: local(row.tp1Sar), tp2: local(row.tp2Sar), roi: row.roi, eroi: row.eroi,
    conf: row.conf, note: row.note
  };
}

/** PURE. Plans ordered by session open (lock time without a calendar), then venue. */
function porSortPlans_(list) {
  list.sort(function (a, b) {
    var ao = a.openMs === null ? a.lockedAtMs : a.openMs, bo = b.openMs === null ? b.lockedAtMs : b.openMs;
    return ao - bo || (a.venue < b.venue ? -1 : (a.venue > b.venue ? 1 : 0));
  });
  return list;
}

/** PURE. The lock rule over the renders (ascending) -> plans ordered by session open:
 * [{key, venue, label, date, openMs, closeMs, lockedAtMs, lockRule, replaced, source, run, tickets}]. */
function porDerivePlans_(renders) {
  var plans = {}, keys = [];
  for (var i = 0; i < renders.length; i++) {
    var r = renders[i];
    if (r.output !== 'EXECUTABLE') continue;
    var byVenue = {}, venues = [];
    for (var j = 0; j < r.rows.length; j++) {
      var row = r.rows[j];
      if (!(row.shares > 0)) continue;
      var v = porVenueOf_(row.symbol) || '?';
      if (!byVenue.hasOwnProperty(v)) { byVenue[v] = []; venues.push(v); }
      byVenue[v].push(porTicketOf_(row));
    }
    for (var k = 0; k < venues.length; k++) {
      var venue = venues[k];
      var s = venue === '?' ? null : porSessionFor_(venue, r.atMs);
      var key = s ? venue + '|' + s.date : '?|' + porRiyadh_(r.atMs, 'yyyy-MM-dd');
      var preOpen = s ? r.atMs < s.openMs : false;
      var cur = plans.hasOwnProperty(key) ? plans[key] : null;
      var plan = {
        key: key, venue: venue, label: s ? s.label : 'venue calendar unknown',
        date: s ? s.date : porRiyadh_(r.atMs, 'yyyy-MM-dd'), openMs: s ? s.openMs : null,
        closeMs: s ? s.closeMs : null, lockedAtMs: r.atMs,
        lockRule: s ? (preOpen ? 'pre-open' : 'in-session') : 'feed only', replaced: '',
        source: r.source || 'log', run: r.run, tickets: byVenue[venue]
      };
      if (!cur) {
        plans[key] = plan;
        keys.push(key);
      } else if (s && preOpen && cur.lockRule === 'pre-open' && r.atMs > cur.lockedAtMs) {
        plan.replaced = porRiyadh_(cur.lockedAtMs, 'yyyy-MM-dd HH:mm');
        plans[key] = plan;
      }
    }
  }
  var out = [];
  for (var n = 0; n < keys.length; n++) out.push(plans[keys[n]]);
  return porSortPlans_(out);
}

/** A ledger time cell (Sheets may have turned the text into a Date) -> 'yyyy-MM-dd HH:mm' as written. */
function porAtText_(v) {
  if (v && typeof v.getTime === 'function') return Utilities.formatDate(v, POR_SHEET_TZ, 'yyyy-MM-dd HH:mm');
  return porStr_(v);
}

/** PURE. Ledger values (header row first) -> {held: {'planKey|SYMBOL': qty}, plans, note, dropped}.
 * Plans come back only from a header equal to POR_LEDGER_HEADER. A row whose key does not match the session
 * of its own lock time, without a lock time or without shares is dropped; a key with two lock times is
 * dropped whole (rebuilt from the renders); plans 4 days past their close age out. */
function porLedgerOf_(vals, nowMs) {
  var out = {held: {}, plans: [], note: '', dropped: 0};
  var head = vals.length ? vals[0] : [];
  for (var c = 0; c < POR_LEDGER_HEADER.length; c++) {
    if (porStr_(head[c]) !== POR_LEDGER_HEADER[c]) {
      out.note = 'ledger header differs; plans rebuilt from the cockpit';
      return out;
    }
  }
  var L = {};
  for (var h = 0; h < POR_LEDGER_HEADER.length; h++) L[porNorm_(POR_LEDGER_HEADER[h])] = h;
  var byKey = {}, order = [], twoLocks = {};
  for (var i = 1; i < vals.length; i++) {
    var r = vals[i];
    var key = porStr_(r[L.plankey]), sym = porStr_(r[L.symbol]).toUpperCase();
    if (!key || !sym) continue;
    var held = porNum_(r[L.heldatlock]);
    if (held !== null) out.held[key + '|' + sym] = held;
    var km = /^([A-Z]{1,3}|\?)\|(\d{4}-\d{2}-\d{2})$/.exec(key);
    var lockedAtMs = porParseAt_(r[L.lockedatriyadh]);
    var shares = porNum_(r[L.shares]);
    if (!km || lockedAtMs === null || !(shares > 0)) { out.dropped++; continue; }
    var venue = km[1];
    var s = venue === '?' ? null : porSessionFor_(venue, lockedAtMs);
    var date = s ? s.date : porRiyadh_(lockedAtMs, 'yyyy-MM-dd');
    if ((venue !== '?' && !s) || date !== km[2]) { out.dropped++; continue; }
    if ((s ? s.closeMs : lockedAtMs) < nowMs - POR_LOOKBACK_MS) continue;
    if (byKey.hasOwnProperty(key) && byKey[key].lockedAtMs !== lockedAtMs) twoLocks[key] = true;
    if (!byKey.hasOwnProperty(key)) {
      byKey[key] = {key: key, venue: venue, label: s ? s.label : 'venue calendar unknown', date: date,
                    openMs: s ? s.openMs : null, closeMs: s ? s.closeMs : null, lockedAtMs: lockedAtMs,
                    lockRule: s ? (lockedAtMs < s.openMs ? 'pre-open' : 'in-session') : 'feed only',
                    replaced: porAtText_(r[L.replacedlock]), source: porStr_(r[L.locksource]) || 'log',
                    run: porStr_(r[L.sourcerun]), tickets: []};
      order.push(key);
    }
    byKey[key].tickets.push({
      rank: porStr_(r[L.rank]), symbol: sym, name: porStr_(r[L.name]), ccy: porStr_(r[L.ccy]).toUpperCase(),
      fx: porNum_(r[L.fxtosar]), price: porNum_(r[L.refprice]), low: porNum_(r[L.entrylow]),
      high: porNum_(r[L.entryhigh]), shares: shares, ticketSar: porNum_(r[L.ticketsar]), stop: porNum_(r[L.stop]),
      tp1: porNum_(r[L.tp1]), tp2: porNum_(r[L.tp2]), roi: porNum_(r[L.roitp1]), eroi: porNum_(r[L.engineroi12m]),
      conf: porStr_(r[L.conf]), note: porStr_(r[L.cockpitnote])
    });
  }
  for (var j = 0; j < order.length; j++) {
    if (twoLocks.hasOwnProperty(order[j])) { out.dropped++; continue; }
    out.plans.push(byKey[order[j]]);
  }
  out.note = 'ledger ' + out.plans.length + ' plans carried' + (out.dropped ? ', ' + out.dropped + ' rows dropped' : '');
  return out;
}

/** The prior ledger -> porLedgerOf_ (no ledger yet: nothing carried). */
function porReadLedger_(ss, nowMs) {
  var sh = ss.getSheetByName(POR_LEDGER_SHEET);
  if (!sh) return {held: {}, plans: [], note: 'no ledger yet', dropped: 0};
  var last = sh.getLastRow(), ncol = sh.getLastColumn();
  if (last < 1 || ncol < 1) return {held: {}, plans: [], note: 'ledger empty', dropped: 0};
  return porLedgerOf_(sh.getRange(1, 1, last, ncol).getValues(), nowMs);
}

/** PURE. Does lock a take the place of lock b for the same session? A pre-open lock beats an in-session one;
 * among pre-open locks the later wins (pre-open re-lock); otherwise the first lock stays, so a render issued
 * while the session is open never changes its plan (the same order porDerivePlans_ applies to the renders). */
function porBetterLock_(a, b) {
  if (a.lockRule === 'pre-open') return b.lockRule !== 'pre-open' || a.lockedAtMs > b.lockedAtMs;
  if (b.lockRule === 'pre-open') return false;
  return a.lockedAtMs < b.lockedAtMs;
}

/** PURE. The plan of record: the ledger's plans carried forward, then each derived plan (cockpit log + board)
 * weighed against the plan on record with porBetterLock_; the same lock read again is refreshed. */
function porMergePlans_(derived, kept) {
  var byKey = {}, keys = [];
  for (var i = 0; i < kept.length; i++) {
    if (!byKey.hasOwnProperty(kept[i].key)) keys.push(kept[i].key);
    byKey[kept[i].key] = kept[i];
  }
  for (var j = 0; j < derived.length; j++) {
    var d = derived[j], k = byKey.hasOwnProperty(d.key) ? byKey[d.key] : null;
    if (!k) {
      byKey[d.key] = d;
      keys.push(d.key);
      continue;
    }
    if (d.lockedAtMs === k.lockedAtMs) {
      d.replaced = k.replaced || d.replaced;
      byKey[d.key] = d;
    } else if (porBetterLock_(d, k)) {
      d.replaced = porRiyadh_(k.lockedAtMs, 'yyyy-MM-dd HH:mm');
      byKey[d.key] = d;
    }
  }
  var out = [];
  for (var n = 0; n < keys.length; n++) out.push(byKey[keys[n]]);
  return porSortPlans_(out);
}

/** PURE. Status of one ticket of a plan. ctx = {nowMs, validity, feed, holdings, orders, live, prior, snap, aliases}. */
function porStatusOf_(plan, t, ctx) {
  var priorKey = plan.key + '|' + t.symbol;
  var h = ctx.holdings.map.hasOwnProperty(t.symbol) ? ctx.holdings.map[t.symbol] : null;
  var qtyNow = h ? h.qty : 0;
  var held = ctx.prior.hasOwnProperty(priorKey) ? ctx.prior[priorKey] : null;
  if (held === null && ctx.holdings.ok && ctx.snap && ctx.snap.at <= plan.lockedAtMs &&
      plan.lockedAtMs - ctx.snap.at <= POR_SNAP_MAX_GAP_MS) {
    held = ctx.snap.q.hasOwnProperty(t.symbol) ? porNum_(ctx.snap.q[t.symbol]) : 0;
  }
  var execQty = 0, basis = '';
  if (held !== null) {
    execQty = Math.max(0, qtyNow - held);
    basis = 'since the lock';
  } else if (h && h.buyDate && h.buyDate >= porRiyadh_(plan.lockedAtMs, 'yyyy-MM-dd')) {
    execQty = qtyNow;
    basis = 'bought ' + h.buyDate;
  }
  var released = ctx.feed.live && ctx.feed.run === plan.run;
  var st = {held: held, execQty: execQty, avg: h ? h.avg : null, status: '', why: '', protect: '', noStop: false};
  if (execQty > 0 && execQty >= POR_EXEC_FRACTION * t.shares) {
    st.status = 'EXECUTED';
    st.why = execQty + ' sh held, ' + basis;
  } else if (execQty > 0) {
    st.status = 'PARTIAL';
    st.why = execQty + ' of ' + t.shares + ' sh, ' + basis;
  } else if (ctx.feed.killed) {
    st.status = 'INVALIDATED';
    st.why = 'release kill switch';
  } else if (plan.closeMs !== null && ctx.nowMs >= plan.closeMs) {
    st.status = 'EXPIRED';
    st.why = 'session closed ' + porRiyadh_(plan.closeMs, 'yyyy-MM-dd HH:mm') + ' without a fill';
  } else if (ctx.validity === 'feed' || plan.closeMs === null) {
    if (released) {
      st.status = (plan.openMs !== null && ctx.nowMs < plan.openMs) ? 'WAITING' : 'OPEN';
    } else {
      st.status = 'NOT EXECUTABLE';
      st.why = (ctx.feed.head === 'EXECUTABLE' && ctx.feed.run === plan.run) ?
          'the release of this plan (run ' + plan.run + ') ' + ctx.feed.why :
          'feed ' + ctx.feed.raw + (ctx.feed.run ? ' (run ' + ctx.feed.run + ')' : '') +
          ' does not release this plan (run ' + plan.run + ')';
    }
  } else {
    st.status = (plan.openMs !== null && ctx.nowMs < plan.openMs) ? 'WAITING' : 'OPEN';
  }
  if (st.status === 'WAITING') st.why = 'market opens ' + porRiyadh_(plan.openMs, 'yyyy-MM-dd HH:mm');
  if (st.status === 'OPEN') {
    st.why = 'buy only inside the entry zone' +
        (ctx.validity === 'session' && !released ? ' (held by session validity; feed ' + porFeedText_(ctx.feed) + ')' : '');
  }
  if (execQty > 0) {
    var base = ctx.aliases && ctx.aliases.hasOwnProperty(t.symbol) ? ctx.aliases[t.symbol] : porIbkrBase_(t.symbol);
    if (!ctx.orders.ok) {
      st.protect = 'capture n/a: ' + ctx.orders.note;
    } else {
      var stops = ctx.orders.stops[base] || [];
      if (!stops.length) {
        st.protect = 'NO STOP AT IBKR';
        st.noStop = true;
      } else {
        var cover = 0;
        for (var i = 0; i < stops.length; i++) cover += stops[i].qty;
        var px = stops[0].px;
        st.protect = 'stop ' + porFix2_(px) + (cover < execQty ? ' covers ' + cover + '/' + execQty : '');
        if (px !== null && t.stop !== null && Math.abs(px - t.stop) > POR_STOP_TOL * t.stop) {
          st.protect += ' (plan ' + porFix2_(t.stop) + ')';
        }
      }
      var tps = ctx.orders.limits[base] || [];
      if (tps.length && tps[0].px !== null) st.protect += '; TP ' + porFix2_(tps[0].px);
    }
  }
  return st;
}

/** PURE. The latest render's view of a symbol: seat stability, or its exit, or absent. */
function porLiveOf_(latest, symbol) {
  if (!latest) return 'no render';
  for (var i = 0; i < latest.rows.length; i++) {
    var r = latest.rows[i];
    if (r.symbol !== symbol) continue;
    var at = porRiyadh_(latest.atMs, 'HH:mm');
    if (r.outcome && /EXIT/i.test(r.outcome)) return r.outcome + ' (' + at + ')';
    return (r.stability || latest.output || 'listed') + ' (' + at + ', ' + (latest.output || '?') + ')';
  }
  return 'not on the board (' + porRiyadh_(latest.atMs, 'HH:mm') + ')';
}

/** PURE. The last render at a time and, for each symbol, its last mention (exits are logged right after). */
function porLiveView_(renders) {
  if (!renders.length) return null;
  var lastAt = renders[renders.length - 1].atMs;
  var view = {atMs: lastAt, output: renders[renders.length - 1].output, rows: []};
  var seen = {};
  for (var i = renders.length - 1; i >= 0 && renders[i].atMs >= lastAt - 5 * 60000; i--) {
    for (var j = 0; j < renders[i].rows.length; j++) {
      var r = renders[i].rows[j];
      if (seen[r.symbol]) continue;
      seen[r.symbol] = true;
      view.rows.push(r);
    }
  }
  return view;
}

/** Ledger rows (arrays, POR_LEDGER_HEADER order) + summary for the page. */
function porBuildRows_(plans, ctx) {
  var rows = [], summary = {plans: 0, tickets: 0, executed: 0, open: 0, waiting: 0, missingStops: 0, statuses: {}};
  var nowText = porRiyadh_(ctx.nowMs, 'yyyy-MM-dd HH:mm');
  for (var i = 0; i < plans.length; i++) {
    var p = plans[i];
    summary.plans++;
    for (var j = 0; j < p.tickets.length; j++) {
      var t = p.tickets[j];
      var st = porStatusOf_(p, t, ctx);
      summary.tickets++;
      summary.statuses[st.status] = (summary.statuses[st.status] || 0) + 1;
      if (st.status === 'EXECUTED' || st.status === 'PARTIAL') summary.executed++;
      if (st.status === 'OPEN') summary.open++;
      if (st.status === 'WAITING') summary.waiting++;
      if (st.noStop) summary.missingStops++;
      rows.push([p.key, p.label, p.date, porRiyadh_(p.openMs, 'yyyy-MM-dd HH:mm'),
        porRiyadh_(p.closeMs, 'yyyy-MM-dd HH:mm'), porRiyadh_(p.lockedAtMs, 'yyyy-MM-dd HH:mm:ss'),
        p.lockRule, p.replaced, p.source, p.run, t.rank, t.symbol, t.name, t.ccy, t.fx, t.price, t.low, t.high,
        t.shares, t.ticketSar, t.stop, t.tp1, t.tp2, t.roi, t.eroi, t.conf,
        st.held === null ? '' : st.held, st.status, st.why, st.execQty, st.avg === null ? '' : st.avg,
        st.protect, porLiveOf_(ctx.live, t.symbol), t.note, nowText]);
    }
  }
  return {rows: rows, summary: summary};
}

/* ----------------------------------------------------------------- writes */

/** The sheet, created when missing, sized to rows x cols (never fewer than 2 rows). */
function porSheet_(ss, name, rows, cols, hide) {
  var sh = ss.getSheetByName(name);
  if (!sh) {
    sh = ss.insertSheet(name);
    if (hide) sh.hideSheet();
  }
  var needRows = Math.max(rows, 2), maxR = sh.getMaxRows(), maxC = sh.getMaxColumns();
  if (maxR < needRows) sh.insertRowsAfter(maxR, needRows - maxR);
  else if (maxR > needRows + 5) sh.deleteRows(needRows + 1, maxR - needRows);
  if (maxC < cols) sh.insertColumnsAfter(maxC, cols - maxC);
  else if (maxC > cols) sh.deleteColumns(cols + 1, maxC - cols);
  return sh;
}

function porWriteLedger_(ss, built) {
  var data = [POR_LEDGER_HEADER].concat(built.rows);
  var sh = porSheet_(ss, POR_LEDGER_SHEET, data.length, POR_LEDGER_HEADER.length, true);
  sh.getRange(1, 1, sh.getMaxRows(), POR_LEDGER_HEADER.length).clearContent();
  sh.getRange(1, 1, data.length, POR_LEDGER_HEADER.length).setValues(data);
  sh.setFrozenRows(1);
  return data.length - 1;
}

function porFmt_(v, dp) {
  return v === null || v === undefined || v === '' ? '' : porRound_(+v, dp);
}

/** v1.0.2: POR_ONE_WORD -> on unless 0 / off / false / no. PURE. */
function porOneWordOn_(raw) {
  return !/^\s*(0|off|false|no)\s*$/i.test(String(raw === null || raw === undefined ? '' : raw));
}

/** v1.0.2: 'yyyy-MM-dd HH:mm' Riyadh (UTC+3) -> epoch ms, or null. PURE. */
function porRiyadhStampMs_(text) {
  var m = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})/.exec(String(text === null || text === undefined ? '' : text).replace(/^\s+/, ''));
  return m ? Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4] - 3, +m[5]) : null;
}

/** v1.0.3 [FEED-GUARD]: 'yyyy-MM-dd HH:mm' Riyadh (UTC+3), the plan's own form and no other -> epoch ms; null unless the text is
 * exactly such a real minute (a date value, a word, seconds, 2026-13-40 or 25:61 are not). PURE. */
function porStampMs_(text) {
  var t = String(text === null || text === undefined ? '' : text).replace(/^\s+|\s+$/g, '');
  var m = /^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2})$/.exec(t);
  if (!m) return null;
  var ms = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4] - 3, +m[5]), back = new Date(ms + 3 * 3600000).toISOString();
  return back.slice(0, 10) === m[1] + '-' + m[2] + '-' + m[3] && back.slice(11, 16) === m[4] + ':' + m[5] ? ms : null;
}

/** v1.0.3 [FEED-GUARD]: the one name of a security, for the spellings that this page takes; '' = any other, and the table is not
 * shown: the rule and the words of file 31's fdcSecurity_ (a test holds both to core/symbols/security.py). PURE. */
function porSecurity_(symbol) {
  var s = String(symbol === null || symbol === undefined ? '' : symbol).toUpperCase().replace(/^\s+|\s+$/g, '');
  var m = /^([A-Z0-9][A-Z0-9\-.\/]*?)(?:\.([A-Z]+))?$/.exec(s), t, venue;
  if (!m) return '';
  t = m[1]; venue = m[2] || '';
  if (venue && venue !== 'US' && POR_SUFFIXES.indexOf(' ' + venue + ' ') >= 0) return /^[A-Z0-9][A-Z0-9\-.]*$/.test(t) ? t.replace(/\./g, '-') + '.' + venue : '';
  if (venue && venue !== 'US') { t = s; if (!/\.(?:[ABDEGHIJKMOPQRSUWXYZ]|WS|UN|WT|RT)$/.test(t)) return ''; }
  if (venue !== 'US' && !/^[A-Z][A-Z0-9]{0,4}(?:[.\-\/][A-Z]{1,3})?$/.test(t)) return '';
  return /^[A-Z0-9]+(?:[.\-\/][A-Z0-9]+)*$/.test(t) ? t.replace(/[.\/]/g, '-') + '.US' : '';
}

/** v1.0.3 [FEED-GUARD]: the whole decisions table, as the sheet shows it -> {ok, state, why, at, ageH, untilMs, rows, cols, count, n};
 * the same verdict as 31_Final_Decision_Column's fdcFeed_, whose words describe it (a test holds the two to one verdict). ok only
 * for 'valid'; else missing, too_long, malformed, mixed, duplicate, contradiction, future, other_day, expired. PURE. */
function porFeed_(vals, nowMs, maxH) {
  var out = {ok: false, state: 'missing', why: 'no decisions table in columns A:C', at: '', ageH: null, untilMs: null, rows: 0, cols: 0, count: 0, n: 0};
  var trim = function (v) { return String(v === null || v === undefined ? '' : v).replace(/^\s+|\s+$/g, ''); };
  var day_ = function (ms) { return new Date(ms + 3 * 3600000).toISOString().slice(0, 10); };
  vals = vals || [];
  var head = vals[0] || [], iT = -1, c, r;
  for (c = 0; c < head.length; c++) if (trim(head[c]) === 'Decided At (Riyadh)' && iT < 0) iT = c;
  if (trim(head[0]) !== 'Symbol' || trim(head[1]) !== 'Decision' || iT < 0) return out;
  if (trim(head[2]) !== 'Do today') { out.why = 'column C of the decisions table is not Do today'; return out; }
  if (iT + 1 > POR_FINAL_COLS) { out.why = 'the decision time stands beyond column Z'; return out; }
  out.cols = Math.min(head.length, POR_FINAL_COLS);
  var seen = {}, bad = '';
  for (r = 0; r < vals.length; r++) {
    var row = vals[r] || [], sym = trim(row[0]).toUpperCase(), t = trim(row[iT]), dec = trim(row[1]).toUpperCase();
    for (c = 0; c < 3; c++) if (String(row[c] === null || row[c] === undefined ? '' : row[c]) !== '') { out.count++; out.rows = r + 1; }
    for (c = 0; c < out.cols && !bad; c++) if (/^[=']/.test(String(row[c]))) bad = 'malformed|a cell of the decisions is no plain text (row ' + (r + 1) + ')';
    if (!r || (!sym && !dec && !trim(row[2]))) continue;
    var key = porSecurity_(sym);
    out.n++;
    if (out.n === 1) out.at = t;
    if (bad) continue;
    if (!key) { bad = 'malformed|a row of the decisions has no usable symbol (row ' + (r + 1) + ')'; continue; }
    if (porStampMs_(t) === null) bad = 'malformed|a decision time is not a Riyadh time (row ' + (r + 1) + ')';
    else if (t !== out.at) bad = 'mixed|the rows carry more than one decision time';
    else if (seen.hasOwnProperty(key)) bad = 'duplicate|a stock stands twice in the decisions (row ' + (r + 1) + ')';
    else if (POR_DECISIONS.indexOf(dec) < 0) bad = 'malformed|a decision is none of the plan\'s five words (row ' + (r + 1) + ')';
    else if ((dec === 'BUY' || dec === 'SELL') && (trim(row[2]).toLowerCase().indexOf(POR_PAPER_MARK.toLowerCase()) >= 0 ||
             trim(row[2]).toLowerCase().indexOf(POR_OFF_MARK.toLowerCase()) === 0)) {
      bad = 'contradiction|an order whose own words say that it is no real order (row ' + (r + 1) + ')';
    }
    seen[key] = true;
  }
  if (!out.n) { out.why = 'no decision rows'; return out; }
  if (vals.length > POR_FINAL_ROWS) { out.state = 'too_long'; out.why = 'the decisions table is longer than ' + POR_FINAL_ROWS + ' rows'; return out; }
  if (bad) { out.state = bad.split('|')[0]; out.why = bad.split('|')[1]; return out; }
  var ms = porStampMs_(out.at), day = day_(ms);
  out.ageH = (nowMs - ms) / 3600000;
  if (ms > nowMs + POR_FUTURE_TOL_MIN * 60000) { out.state = 'future'; out.why = 'the decision time ' + out.at + ' is ahead of the clock'; return out; }
  if (day !== day_(nowMs)) { out.state = 'other_day'; out.why = 'the decisions are of ' + day + ', not of today'; return out; }
  out.untilMs = Math.min(ms + maxH * 3600000, Date.UTC(+day.slice(0, 4), +day.slice(5, 7) - 1, +day.slice(8, 10) + 1, -3, 0));
  if (nowMs >= out.untilMs) { out.state = 'expired'; out.why = 'the decisions of ' + out.at + ' are ' + (Math.round(out.ageH * 10) / 10) + ' h old (limit ' + maxH + ' h)'; return out; }
  out.ok = true; out.state = 'valid'; out.why = '';
  return out;
}

/** v1.0.3: the checked cells of the table, each as the text the sheet shows. PURE. */
function porCopy_(vals, feed) {
  var out = [];
  for (var r = 0; r < feed.rows; r++) {
    var row = [];
    for (var c = 0; c < feed.cols; c++) { var v = (vals[r] || [])[c]; row.push(String(v === null || v === undefined ? '' : v)); }
    out.push(row);
  }
  return out;
}

/** v1.0.3: the name of one checked table (fdcId_ of file 31): it ties a text to the table that it was written from. PURE. */
function porId_(copy) {
  var s = JSON.stringify(copy), a = 7, b = 11;
  for (var i = 0; i < s.length; i++) { var ch = s.charCodeAt(i); a = (a * 65599 + ch) % 268435399; b = (b * 69069 + ch) % 268435367; }
  return ('0000000' + a.toString(16)).slice(-7) + ('0000000' + b.toString(16)).slice(-7);
}

/** v1.0.3: a text inside a sheet formula's double quotes. PURE. */
function porQ_(s) { return String(s === null || s === undefined ? '' : s).replace(/"/g, '""'); }

/** v1.0.3: an instant in whole minutes of the sheet's own clock (NOW() * 1440 there, read a sixteenth of a second early) from its wall clock ({y, mo, d, h, mi, s},
 * porWall_), cut down: the end of a validity is never later on the sheet than in the script. PURE. */
function porEndMin_(wall) {
  return Math.floor(Date.UTC(wall.y, wall.mo - 1, wall.d, wall.h, wall.mi, wall.s) / 60000 + 25569 * 1440 + 1e-6);
}

/** v1.0.3: 1 -> A, 27 -> AA. PURE. */
function porColLetter_(n) {
  var s = '';
  for (; n > 0; n = Math.floor((n - 1) / 26)) s = String.fromCharCode(65 + (n - 1) % 26) + s;
  return s;
}

/** v1.0.3 [FEED-GUARD]: what the check tab holds from its row 3 on, WRITTEN IN ONE CALL: a head row - the name of the copy, its
 * time, the end of its validity in minutes of the sheet's clock, its extent 'rows x columns / filled cells of A:C' - and the copy itself. A refresh takes no
 * lock while it writes, and two can write at the same time: the name can so never stand over the other one's copy (the
 * reviewer's second finding of 28 Dec: a withdrawn purchase stayed in row 3 after two overlapping refreshes). PURE. */
function porBlock_(copy, id, feed, endMin) {
  var head = [id, feed.at, String(endMin), feed.rows + 'x' + feed.cols + '/' + feed.count];
  while (head.length < feed.cols) head.push('');
  return [head].concat(copy);
}

/** v1.0.3 [FEED-GUARD]: the one test of the check tab: "CURRENT" only while NOW() is before the end that stands with the copy, the
 * copy has the extent that this test compares, columns A:C of the live table hold as many filled cells as were checked, and every
 * checked cell still reads letter for letter the same there; anything else, also a tab that no longer answers, is "WITHHELD"
 * until a refresh has checked again. The same text as fdcCheckFormula_ writes, for this file's own tab. PURE. */
function porCheckFormula_(feed) {
  var last = porColLetter_(feed.cols), live = POR_FINAL_SHEET + '!$A$1:$' + last + '$' + feed.rows;
  var copy = POR_CHECK_SHEET + '!$A$' + POR_CHECK_TOP + ':$' + last + '$' + (POR_CHECK_TOP + feed.rows - 1);
  return '=IF(IFERROR(OR(NOW()*1440+0.001>=VALUE(' + POR_CHECK_SHEET + '!$C$3),' + POR_CHECK_SHEET + '!$D$3<>"' + feed.rows + 'x' + feed.cols + '/' + feed.count + '",COUNTA(' + POR_FINAL_SHEET + '!$A:$C)<>' + feed.count + ',SUMPRODUCT(--EXACT(TO_TEXT(' + live + '),' + copy + '))<>' + feed.rows * feed.cols +
    '),TRUE),"WITHHELD","CURRENT")';
}

/** v1.0.3 [FEED-GUARD]: what row 3 and every PLAN'S DECISION cell test for themselves - TRUE means do not show: the check tab does
 * not say CURRENT, or it holds another table than the one this text was written from. A tab that is gone counts as TRUE. PURE. */
function porGuard_(id) {
  return 'IFERROR(OR(' + POR_CHECK_SHEET + '!$A$2<>"CURRENT",' + POR_CHECK_SHEET + '!$A$3<>"' + porQ_(id) + '"),TRUE)';
}

/** v1.0.3: why the decisions are not shown. PURE. */
function porWhyNot_(feed) { return feed.state === 'missing' ? POR_FINAL_SHEET + ' not read: ' + feed.why : feed.why; }

/** v1.0.3: row 3 while the decisions are not today's: no order is named. PURE. */
function porOrdersOff_(why) {
  return 'TODAY\'S ORDERS: ' + POR_UNAVAILABLE + ' (' + why + ') - take the orders from Today_Action_Plan. This page locks only the engine\'s own tickets.';
}

/** v1.0.3 [FEED-GUARD]: the PLAN'S DECISION cell of a ticket row (its own Symbol in column 5 and Status in column 13,
 * looked up in range = the checked copy, columns A:C). guard = porGuard_ ('' = the decisions are not current now: the plain text of
 * why). The states, in this order: not current -> UNAVAILABLE; no row -> UNAVAILABLE; the plan's paper purchase -> PAPER;
 * held back by the plan (WATCH / DO NOT INVEST) while the ticket is not EXECUTED or PARTIAL -> RESEARCH; else the plan's
 * own '<Decision> - <Do today>'. PURE. */
function porDecisionFormula_(guard, why, at, range) {
  if (!guard) return '="' + porQ_(POR_UNAVAILABLE + ' (' + why + ')') + '"';
  var key = 'TRIM(INDIRECT("R"&ROW()&"C5",FALSE))', st = 'TRIM(INDIRECT("R"&ROW()&"C13",FALSE))', src = range;
  var d = 'VLOOKUP(' + key + ',' + src + ',2,FALSE)', t = 'VLOOKUP(' + key + ',' + src + ',3,FALSE)';
  var shown = 'IF(AND(OR(' + d + '="WATCH",' + d + '="DO NOT INVEST"),NOT(OR(' + st + '="EXECUTED",' + st + '="PARTIAL"))),"' +
      POR_RESEARCH + ' \u2014 "&' + d + '&": "&' + t + ',' + d + '&" \u2014 "&' + t + ')';
  shown = 'IF(AND(' + d + '="WATCH",ISNUMBER(SEARCH("' + POR_PAPER_MARK + '",' + t + '))),"' + POR_PAPER + ' \u2014 "&' + t + ',' + shown + ')';
  return '=IF(' + guard + ',"' + porQ_(POR_UNAVAILABLE + ' (the decisions of ' + at + ' are no longer current)') + '",IFERROR(' + shown +
      ',"' + POR_UNAVAILABLE + ' (not on ' + POR_FINAL_SHEET + ': no order)"))';
}

/** v1.0.3 [FEED-GUARD]: the PLAN'S DECISION column of the page -> [header, cell of each listed ticket row ...]. rows = [{day:
 * the ticket's session date 'yyyy-MM-dd', status}]. A ticket of the session of the decisions' day gets the guarded lookup;
 * a ticket of another session that can still be acted on (WAITING, OPEN, NOT EXECUTABLE, PARTIAL) is told that there is
 * no decision of its day; a closed one is left empty. PURE. */
function porDecisionCells_(feed, guard, rows, range) {
  var why = porWhyNot_(feed), day = feed.ok ? feed.at.slice(0, 10) : '';
  var head = POR_DECISION_HEAD + ' \u00b7 ' + (feed.ok && guard ? 'Today Action Plan ' + feed.at + ' \u00b7 shown until ' +
      new Date(feed.untilMs + 3 * 3600000).toISOString().slice(11, 16) + ' Riyadh' : POR_UNAVAILABLE + ' (' + why + ')');
  var out = [head];
  for (var i = 0; i < rows.length; i++) {
    var live = /^(WAITING|OPEN|NOT EXECUTABLE|PARTIAL)$/.test(String(rows[i].status));
    if (feed.ok && guard && rows[i].day === day) out.push(porDecisionFormula_(guard, '', feed.at, range));
    else if (!live) out.push('');
    else out.push(porDecisionFormula_('', feed.ok && guard ? 'the decisions are of ' + day + ', this session is of ' + rows[i].day : why, ''));
  }
  return out;
}

/** v1.0.3: a number as the sheet shows it ('5,002' -> 5002; the rule of file 31's fdcNum_), or null for any other text. PURE. */
function porShownNum_(text) {
  var t = String(text === null || text === undefined ? '' : text).replace(/^\s+|\s+$/g, '');
  return /^-?(\d+|\d{1,3}(,\d{3})+)(\.\d+)?$/.test(t) ? parseFloat(t.replace(/,/g, '')) : null;
}

/** v1.0.2: the orders line from Final_Decisions values (header in the first row; columns by name), each order in the
 * plan's own words ('Do today'; Codex P1 on #1121: Qty is the whole position on a SELL row). v1.0.3 [FEED-GUARD]: a table
 * that porFeed_ does not call valid at nowMs - missing, malformed, mixed, duplicate, future, another day, expired - is not
 * shown as today's orders and names none (Codex P2 on #1121 was the age alone); a paper purchase is named as one. PURE. */
function porOrdersLine_(vals, nowMs, maxH) {
  vals = vals || [];
  var feed = porFeed_(vals, nowMs, maxH || POR_FINAL_MAX_H);
  if (!feed.ok) return porOrdersOff_(porWhyNot_(feed));
  var head = vals[0] || [], at = {};
  for (var c = 0; c < head.length; c++) { var h = String(head[c] === null || head[c] === undefined ? '' : head[c]).replace(/^\s+|\s+$/g, ''); if (h && !at.hasOwnProperty(h)) at[h] = c; }
  var get = function (row, name) { var v = at.hasOwnProperty(name) ? row[at[name]] : ''; return String(v === null || v === undefined ? '' : v).replace(/^\s+|\s+$/g, ''); };
  var buy = [], sell = [], paper = [];
  for (var r = 1; r < vals.length; r++) {
    var row = vals[r] || [], sym = get(row, 'Symbol').toUpperCase(), dec = get(row, 'Decision').toUpperCase();
    if (!sym || /\s/.test(sym)) continue;
    if (dec === 'WATCH' && get(row, 'Do today').toLowerCase().indexOf(POR_PAPER_MARK.toLowerCase()) >= 0) paper.push(sym);   // v1.0.3
    if (dec !== 'BUY' && dec !== 'SELL') continue;
    var todo = get(row, 'Do today').replace(/\.\s*$/, ''), txt = sym;
    if (todo) txt = sym + ' - ' + todo;
    else if (dec === 'BUY') {
      var qty = porShownNum_(get(row, 'Qty')), stop = porShownNum_(get(row, 'Stop')), lim = get(row, 'Limit');
      txt = sym + (qty !== null && qty > 0 ? ' ' + qty : '') + (lim ? ' at ' + lim : '') + (stop !== null && stop > 0 ? ', stop ' + stop.toFixed(2) : '');
    }
    (dec === 'BUY' ? buy : sell).push(txt);
  }
  return 'TODAY\'S ORDERS come from Today_Action_Plan (' + POR_FINAL_SHEET + ' ' + feed.at + '): BUY ' + (buy.length ? buy.join(' | ') : 'none') +
    ' \u00b7 SELL ' + (sell.length ? sell.join(' | ') : 'none') + (paper.length ? ' \u00b7 ' + POR_PAPER + ': ' + paper.join(', ') : '') +
    '. This page locks only the engine\'s own tickets; an empty lock below means the engine sized nothing, not that there is no order today.';
}

/** v1.0.2: Final_Decisions as the sheet shows it, to its last filled row ([] when the tab is missing, empty or unreadable).
 * v1.0.3: read once a refresh; one row more than the limit, so that a longer table is seen. */
function porReadFinal_(ss) {
  try {
    var sh = ss.getSheetByName(POR_FINAL_SHEET);
    if (!sh || sh.getLastRow() < 1) return [];
    return sh.getRange(1, 1, Math.min(sh.getLastRow(), POR_FINAL_ROWS + 1), Math.min(Math.max(sh.getLastColumn(), 1), POR_FINAL_COLS)).getDisplayValues();
  } catch (e) {
    return [];
  }
}

/** v1.0.3 [FEED-GUARD]: hours after which decisions are old: FDC_STALE_H (1 to 48), as the FINAL DECISION column, else POR_FINAL_MAX_H. */
function porStaleH_() {
  var v = parseFloat(porProp_(POR_STALE_PROP));
  return (v >= 1 && v <= 48) ? v : POR_FINAL_MAX_H;
}

/** v1.0.3 [FEED-GUARD]: whether a tab of the check tab's name is this file's own: its first cell IS the whole of POR_CHECK_MARK, to the
 * letter. Any other tab is never written, resized or cleared (the reviewer, 28 Dec); a quite empty one may be taken. */
function porOwnTab_(sh) {
  try { return sh.getRange(1, 1).getDisplayValues()[0][0] === POR_CHECK_MARK; } catch (e) { return false; }
}

/** v1.0.3 [FEED-GUARD] I/O: puts the checked table on the check tab -> {guard, range}, or null while the decisions are not to be shown
 * (feed then says why). An unknown clock of the workbook shows nothing. The tab says WITHHELD from the first write to the last, so
 * a refresh that is cut short leaves nothing on show; a table that stands there already is left alone. */
function porCheck_(ss, vals, feed) {
  var sh = null, end = null, empty = false;
  var no = function (state, why) { feed.ok = false; feed.state = state; feed.why = why; return null; };
  try { sh = ss.getSheetByName(POR_CHECK_SHEET); } catch (e0) { sh = null; }
  try { empty = !!sh && sh.getLastRow() === 0; } catch (e4) { empty = false; }
  if (sh && !empty && !porOwnTab_(sh)) {
    if (feed.ok) no('unchecked', 'the workbook has a tab ' + POR_CHECK_SHEET + ' that is not this file\'s: rename or remove it');
    return null;
  }
  if (feed.ok) {
    try {
      var tz = porStr_(ss.getSpreadsheetTimeZone()), wall = tz ? porWall_(feed.untilMs, tz) : null;
      if (wall) end = porEndMin_(wall);
    } catch (e1) { end = null; }
    if (end === null) no('clock', 'the workbook\'s own clock could not be read');
  }
  if (!feed.ok) {
    try { if (sh && porOwnTab_(sh)) sh.getRange(2, 1).setValue('WITHHELD'); } catch (e2) {}
    return null;
  }
  var copy = porCopy_(vals, feed), id = porId_(copy), test = porCheckFormula_(feed), block = porBlock_(copy, id, feed, end);
  try {
    if (!sh) { sh = ss.insertSheet(POR_CHECK_SHEET); sh.hideSheet(); }
    if (!porOwnTab_(sh)) sh.getRange(1, 1).setValue(POR_CHECK_MARK);   // new, or quite empty: before anything else
    sh = porSheet_(ss, POR_CHECK_SHEET, POR_CHECK_TOP + feed.rows, Math.max(feed.cols, 4), true);   // its size: nothing when it fits
    var now = sh.getRange(2, 1, 2, 4).getDisplayValues();
    if (sh.getRange(2, 1).getFormula() !== test || now[0][0] !== 'CURRENT' || now[1].join('|') !== block[0].slice(0, 4).join('|')) {
      sh.getRange(2, 1).setValue('WITHHELD'); SpreadsheetApp.flush();
      sh.getRange(POR_CHECK_TOP - 1, 1, sh.getMaxRows() - POR_CHECK_TOP + 2, sh.getMaxColumns()).setNumberFormat('@').clearContent();
      sh.getRange(POR_CHECK_TOP - 1, 1, feed.rows + 1, feed.cols).setValues(block); SpreadsheetApp.flush();   // the name and its copy: one write
      sh.getRange(2, 1).setFormula(test);
    }
  } catch (e3) {
    return no('unchecked', 'the checked copy of the decisions could not be written');
  }
  return {guard: porGuard_(id), range: POR_CHECK_SHEET + '!$A$' + POR_CHECK_TOP + ':$C$' + (POR_CHECK_TOP + feed.rows - 1)};
}

/** The visible page from the ledger rows. */
function porRenderPage_(ss, built, ctx) {
  var L = {};
  for (var c = 0; c < POR_LEDGER_HEADER.length; c++) L[porNorm_(POR_LEDGER_HEADER[c])] = c;
  var s = built.summary, out = [], colors = [];
  var width = POR_PAGE_HEADER.length;
  var blank = function () { var r = []; for (var k = 0; k < width; k++) r.push(''); return r; };
  var line = function (text) { var r = blank(); r[0] = text; return r; };
  var one = porOneWordOn_(porProp_(POR_ONE_WORD_PROP));   // v1.0.2 [ONE-WORD]
  out.push(line(one ? 'ENGINE TICKET LOCK - the engine\'s own tickets, locked per market session (research, not today\'s orders; Plan of Record v' + POR_VERSION + ')' :
      'TODAY\'S PLAN OF RECORD - the plan you can act on, locked per market session (Plan of Record v' + POR_VERSION + ')'));
  out.push(line('Refreshed ' + porRiyadh_(ctx.nowMs, 'yyyy-MM-dd HH:mm') + ' Riyadh | validity ' + ctx.validity +
      ' | feed ' + porFeedText_(ctx.feed) + ' | plans ' + s.plans +
      ' | tickets ' + s.tickets + ' | executed ' + s.executed + ' | open ' + s.open + ' | waiting ' + s.waiting +
      ' | missing stops ' + s.missingStops + ' | ' + ctx.orders.note));
  // v1.0.3 [FEED-GUARD]: one reading of the decisions for the whole page, checked and copied before anything is written here
  var maxH = porStaleH_(), fin = one ? porReadFinal_(ss) : [], feed = one ? porFeed_(fin, ctx.nowMs, maxH) : null, check = one ? porCheck_(ss, fin, feed) : null, tix = [];
  // v1.0.2: row 3, today's orders. v1.0.3: its first text names none; the orders come with the formula that guards them, below
  if (one) out.push(line(porOrdersOff_(check ? 'this page is being written' : porWhyNot_(feed))));
  out.push(line('A plan is the tickets of the last EXECUTABLE cockpit render before its market opens; once the market is open it never changes until the close. ' +
      'The live board below may re-rank intraday (quotes older than 15 minutes while a market trades are deferred); that never changes this plan. ' +
      'Not a licensed financial adviser; you decide and execute every trade.'));
  out.push(blank());
  out.push(POR_PAGE_HEADER.slice());
  var first = out.length;
  for (var i = 0; i < built.rows.length; i++) {
    var r = built.rows[i];
    var closeMs = porParseAt_(r[L.sessioncloseriyadh]);
    if (closeMs !== null && closeMs < ctx.nowMs - POR_PAGE_KEEP_MS) continue;
    var ccy = r[L.ccy] || '';
    var zone = (r[L.entrylow] === null || r[L.entrylow] === '') ? '' :
        porFix2_(r[L.entrylow]) + ' - ' + porFix2_(r[L.entryhigh]) + ' ' + ccy;
    var hours = porRiyadh_(porParseAt_(r[L.sessionopenriyadh]), 'HH:mm') + '-' + porRiyadh_(closeMs, 'HH:mm');
    var executed = r[L.executedqty] > 0 ? r[L.executedqty] + ' sh' + (r[L.avgcost] !== '' ? ' @ ' + porFmt_(r[L.avgcost], 2) : '') : '';
    out.push([r[L.sessiondate] + ' ' + r[L.venue], hours,
      porRiyadh_(porParseAt_(r[L.lockedatriyadh]), 'MM-dd HH:mm') + ' ' + r[L.lockrule] + (r[L.replacedlock] ? ' (replaced ' + r[L.replacedlock] + ')' : ''),
      r[L.rank], r[L.symbol], r[L.name], zone, r[L.shares], r[L.ticketsar], porFmt_(r[L.stop], 2),
      porFmt_(r[L.tp1], 2), porFmt_(r[L.tp2], 2), r[L.status], r[L.statusreason], executed,
      r[L.ibkrprotection], r[L.liveboard], String(r[L.cockpitnote]).slice(0, 160)]);
    colors.push(r[L.status]);
    tix.push({day: porStr_(r[L.sessiondate]).slice(0, 10), status: r[L.status]});
  }
  if (out.length === first) out.push(line(one ? 'No engine lock in the last 36 hours: no EXECUTABLE cockpit render with tickets - the engine sized nothing; today\'s orders are in row 3.' :
      'No locked plan in the last 36 hours: no EXECUTABLE cockpit render with tickets.'));
  out.push(blank());
  var live = ctx.live;
  out.push(line('LIVE BOARD NOW: ' + (live ? 'latest cockpit render ' + porRiyadh_(live.atMs, 'yyyy-MM-dd HH:mm') +
      ', output ' + (live.output || '?') + ', ' + live.rows.length + ' rows' : 'no render in the last 4 days') +
      '. It is research until a new plan locks; this page changes only when a plan locks, fills or expires.'));
  out.push(line('Known limits: exchange holidays and half days are not modelled; fills appear after they reach My_Portfolio; ' +
      'the board is read every 15 minutes, so an unlogged render replaced within that window is not seen.'));
  var full = one ? width + 1 : width;   // v1.0.3: one more column, PLAN'S DECISION, outside the page's own 18
  var sh = porSheet_(ss, POR_PAGE_SHEET, out.length, full, false);
  sh.getRange(1, 1, sh.getMaxRows(), full).clearContent();
  sh.getRange(1, 1, sh.getMaxRows(), full).setBackground(null);
  sh.getRange(1, 1, out.length, width).setValues(out);
  sh.getRange(1, 1, 1, width).setFontWeight('bold');
  if (one) sh.getRange(3, 1, 1, width).setFontWeight('bold');   // v1.0.2: today's orders
  if (one) {   // v1.0.3 [FEED-GUARD]: row 3 and the column carry the test themselves; the 18 columns above are as they were
    var guard = check ? check.guard : '';
    if (guard) sh.getRange(3, 1).setFormula('=IF(' + guard + ',"' + porQ_(porOrdersOff_('the decisions of ' + feed.at + ' are no longer current')) + '","' + porQ_(porOrdersLine_(fin, ctx.nowMs, maxH)) + '")');
    var dec = porDecisionCells_(feed, guard, tix, check ? check.range : '');
    sh.getRange(first, full).setValue(dec[0]);
    for (var q = 1; q < dec.length; q++) {
      if (dec[q]) sh.getRange(first + q, full).setFormula(dec[q]);
    }
  }
  sh.getRange(first, 1, 1, full).setFontWeight('bold').setBackground('#1f3864').setFontColor('#ffffff');
  if (colors.length) {
    sh.getRange(first + 1, 9, colors.length, 1).setNumberFormat('#,##0');
    sh.getRange(first + 1, 10, colors.length, 3).setNumberFormat('0.00');
  }
  for (var k = 0; k < colors.length; k++) {
    var bg = POR_STATUS_COLORS.hasOwnProperty(colors[k]) ? POR_STATUS_COLORS[colors[k]] : null;
    if (bg) sh.getRange(first + 1 + k, 13, 1, 1).setBackground(bg);
    if (String(out[first + k][15]).indexOf('NO STOP') === 0) sh.getRange(first + 1 + k, 16, 1, 1).setBackground('#f4cccc');
  }
  sh.setFrozenRows(first);
  return out.length;
}

/* ------------------------------------------------------------ entry points */

function porClaim_(ttlS) {
  try {
    var cache = CacheService.getScriptCache();
    if (cache.get(POR_RUN_KEY)) return false;
    cache.put(POR_RUN_KEY, String(porNow_()), ttlS || POR_RUN_TTL_S);
    return true;
  } catch (e) {
    return true;
  }
}

/** v1.0.1 PURE: the render-priority gate (on / 1 / true / yes, any case). */
function porPriorityOn_(raw) {
  return /^\s*(on|1|true|yes)\s*$/i.test(String(raw === null || raw === undefined ? '' : raw));
}

/** v1.0.1 PURE: is a decision render running? markerRaw is the cockpit's
 * DT10_RUN_MARKER ({started: ISO} or a bare ISO stamp), stateRaw the decision
 * chain's TFB_DECISION_CHAIN_STATE ({claim: {at_ms}}). Busy when either is
 * younger than POR_RENDER_BUSY_MIN minutes; unreadable input is not busy. */
function porRenderBusyCore_(markerRaw, stateRaw, nowMs) {
  var limit = POR_RENDER_BUSY_MIN * 60000;
  try {
    var m = String(markerRaw || '').replace(/^\s+|\s+$/g, '');
    if (m) {
      var started = m;
      try {
        var o = JSON.parse(m);
        if (o && o.started) started = String(o.started);
      } catch (eJ) {}
      var ms = Date.parse(started);
      if (isFinite(ms) && nowMs - ms >= 0 && nowMs - ms < limit) return true;
    }
  } catch (eM) {}
  try {
    var st = JSON.parse(String(stateRaw || ''));
    var c = st && st.claim;
    if (c && typeof c.at_ms === 'number' && nowMs - c.at_ms >= 0 && nowMs - c.at_ms < limit) return true;
  } catch (eS) {}
  return false;
}

/** v1.0.1 I/O (gate on): the render check and the run claim, under the script lock tfbDecisionChainTick plans under
 * (Codex P2 on PR #918). Without it a chain tick could read an empty POR_RUNNING while this refresh sat between its
 * check and its claim, and both would start. Returns '' when this refresh holds the claim and runs, else the skip
 * reason. The lock is released before the refresh itself: porRefresh never holds it while it reads or writes sheets. */
function porPriorityGate_(nowMs) {
  var lock = null;
  try {
    lock = LockService.getScriptLock();
    if (!lock.tryLock(POR_LOCK_WAIT_MS)) return 'the decision chain holds the script lock';
  } catch (eL) {
    return 'the script lock is unavailable';
  }
  try {
    if (porRenderBusy_(nowMs)) return 'a Top_10 / Portfolio_Decision render is running';
    if (!porClaim_(POR_PRIORITY_TTL_S)) return 'another refresh is running';
    return '';
  } finally {
    try { lock.releaseLock(); } catch (eR) {}
  }
}

/** v1.0.1 I/O: the cockpit marker and the chain claim, read once. */
function porRenderBusy_(nowMs) {
  try {
    var p = PropertiesService.getScriptProperties();
    return porRenderBusyCore_(p.getProperty('DT10_RUN_MARKER'), p.getProperty('TFB_DECISION_CHAIN_STATE'), nowMs);
  } catch (e) {
    return false;
  }
}

function porRelease_() {
  try {
    CacheService.getScriptCache().remove(POR_RUN_KEY);
  } catch (e) {
    // nothing to release
  }
}

/** Renders (log, then the board when it is newer and unlogged) + the board note. Never throws on the board. */
function porRenders_(ss, log) {
  var board;
  try {
    board = porReadBoard_(ss, log.latest ? log.latest.atMs : null);
  } catch (e) {
    board = {render: null, note: 'board read failed'};
  }
  var renders = log.renders.slice();
  if (board.render) renders.push(board.render);
  return {renders: renders, note: board.note};
}

/** One refresh. Returns a summary object; never writes outside its own two sheets and POR_HOLDINGS_SNAPSHOT. */
function porRefresh() {
  var mode = porModeOf_(porProp_(POR_MODE_PROP));
  if (mode === 'off') return {mode: 'off', version: POR_VERSION};
  var prio = porPriorityOn_(porProp_(POR_PRIORITY_PROP));   // v1.0.1
  var skip = prio ? porPriorityGate_(porNow_()) : (porClaim_(POR_RUN_TTL_S) ? '' : 'another refresh is running');
  if (skip) return {mode: mode, version: POR_VERSION, skipped: skip};
  try {
    var ss = SpreadsheetApp.getActiveSpreadsheet();
    var nowMs = porNow_();
    var validity = porValidityOf_(porProp_(POR_VALIDITY_PROP));
    porUseSheetTz_(ss);
    var log = porReadLog_(ss, nowMs);
    if (!log.ok) return {mode: mode, version: POR_VERSION, error: log.reason};
    var src = porRenders_(ss, log);
    var ledger = porReadLedger_(ss, nowMs);
    var ctx = {nowMs: nowMs, validity: validity, feed: porReadFeed_(ss, nowMs), holdings: porReadHoldings_(ss),
               orders: porReadOrders_(nowMs), live: porLiveView_(src.renders), prior: ledger.held,
               snap: porReadSnap_(), aliases: porAliases_(porProp_(POR_ALIAS_PROP))};
    var plans = porMergePlans_(porDerivePlans_(src.renders), ledger.plans);
    var built = porBuildRows_(plans, ctx);
    var res = {mode: mode, version: POR_VERSION, validity: validity, feed: porFeedText_(ctx.feed),
               holdings: ctx.holdings.ok ? 'ok' : ctx.holdings.reason, orders: ctx.orders.note,
               board: src.note, ledger: ledger.note, ledgerRows: porWriteLedger_(ss, built), summary: built.summary};
    res.snapshot = ctx.holdings.ok ? (porWriteSnap_(porSnapOf_(ctx.holdings, nowMs)) ? 'saved' : 'not saved') :
        'not saved (holdings unavailable)';
    if (mode === 'on') res.pageRows = porRenderPage_(ss, built, ctx);
    return res;
  } finally {
    porRelease_();
  }
}

/** Time-driven trigger handler. */
function porRefreshTrigger() {
  try {
    var res = porRefresh();
    if (res && res.error) Logger.log('[POR ' + POR_VERSION + '] ' + res.error);
  } catch (e) {
    Logger.log('[POR ' + POR_VERSION + '] refresh failed: ' + (e && e.message ? e.message : e));
  }
}

/** Install the 15-minute trigger (removes this file's earlier triggers first). */
function porInstallTrigger() {
  var removed = porRemoveTrigger();
  ScriptApp.newTrigger(POR_HANDLER).timeBased().everyMinutes(POR_EVERY_MIN).create();
  return 'installed ' + POR_HANDLER + ' every ' + POR_EVERY_MIN + ' min' + (removed ? ' (replaced ' + removed + ')' : '');
}

/** Remove this file's triggers; returns how many were removed. */
function porRemoveTrigger() {
  var n = 0, ts = ScriptApp.getProjectTriggers();
  for (var i = 0; i < ts.length; i++) {
    if (ts[i].getHandlerFunction() === POR_HANDLER) {
      ScriptApp.deleteTrigger(ts[i]);
      n++;
    }
  }
  return n;
}

/** Read-only self test: gates, inputs and what a refresh would lock now. Writes nothing. */
function porSelfTest() {
  var out = ['Plan of Record ' + POR_VERSION];
  out.push('POR_MODE=' + porModeOf_(porProp_(POR_MODE_PROP)) + ' POR_VALIDITY=' + porValidityOf_(porProp_(POR_VALIDITY_PROP)));
  var ss = SpreadsheetApp.getActiveSpreadsheet(), nowMs = porNow_();
  out.push('workbook time zone: ' + porUseSheetTz_(ss));
  var log = porReadLog_(ss, nowMs);
  out.push(POR_LOG_SHEET + ': ' + (log.ok ? log.renders.length + ' renders in 4 days' : log.reason));
  var h = porReadHoldings_(ss);
  var nh = 0, k;
  for (k in h.map) if (h.map.hasOwnProperty(k)) nh++;
  out.push(POR_PORTFOLIO_SHEET + ': ' + (h.ok ? nh + ' holdings' : h.reason));
  var feed = porReadFeed_(ss, nowMs);
  out.push('feed: ' + porFeedText_(feed) + (feed.killed ? ' (kill)' : ''));
  out.push('orders: ' + porReadOrders_(nowMs).note);
  var snap = porReadSnap_();
  out.push('snapshot: ' + (snap ? porRiyadh_(snap.at) : 'none yet'));
  var na = 0, al = porAliases_(porProp_(POR_ALIAS_PROP));
  for (k in al) if (al.hasOwnProperty(k)) na++;
  out.push('aliases: ' + na);
  if (log.ok) {
    var src = porRenders_(ss, log);
    out.push('board: ' + src.note);
    var ledger = porReadLedger_(ss, nowMs);
    out.push(ledger.note);
    var plans = porMergePlans_(porDerivePlans_(src.renders), ledger.plans);
    for (var i = 0; i < plans.length; i++) {
      out.push('plan ' + plans[i].key + ' locked ' + porRiyadh_(plans[i].lockedAtMs) + ' ' + plans[i].lockRule +
          ' run ' + plans[i].run + ' tickets ' + plans[i].tickets.length + ' (' + plans[i].source + ')');
    }
  }
  var triggers = 0, ts = ScriptApp.getProjectTriggers();
  for (var j = 0; j < ts.length; j++) if (ts[j].getHandlerFunction() === POR_HANDLER) triggers++;
  out.push('trigger ' + POR_HANDLER + ': ' + triggers);
  Logger.log(out.join('\n'));
  return out;
}
