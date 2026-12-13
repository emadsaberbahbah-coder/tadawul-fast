/**
 * 31_Final_Decision_Column.gs
 * Emad Bahbah Financial Advisor - the FINAL DECISION column on the engine pages
 * Version: 1.6.0 (2026-12-13)
 *   1.6.0: [PICK-PLACE] THE MAIN PAGE SAYS WHERE THE PLAN'S BUY STANDS WHEN IT HOLDS NO SEAT (owner, Sun 13 Dec 2026
 *          16:15 Riyadh, pasting row 3 with its one BUY: "this why the recommended why not showing in other
 *          investment pages"). The plan's buy of that day was the engine's 7th name of 19 in ALL QUALIFIED, on its
 *          first qualified day: the engine seats a new name after three ('awaiting confirmation (1/3 days) - seat
 *          withheld until confirmed'), while the Daily Plan cuts its picks from the qualified list and does not wait
 *          for the seat. Row 3 named the order, and no seat row - so no FINAL DECISION cell - carried it: the reader
 *          looked for the name among the ten seats and did not find it. Now, on every tick, on Top_10_Investments:
 *            (a) row 3 says, for each BUY of the plan without a seat, where it stands: 'AAA.US holds no seat on this
 *                page yet: it is rank 7 in ALL QUALIFIED below (awaiting confirmation (1/3 days)), marked green
 *                there', or that it is on none of the page's lists, and that the plan's order stands ('marked
 *                green' is left out while the decisions are OLD, when nothing is coloured);
 *            (b) in ALL QUALIFIED the Rank and Symbol of a name read green when its final decision is BUY (red for
 *                SELL): rules that look the decision up in Final_Decisions (INDIRECT), as the seats' rules of 1.5.0.
 *          Formats and one sentence of this file's own cell only: no value, formula, row or column of the engine's
 *          tables changes, so every reader of the page reads exactly what the engine wrote. With every buy seated,
 *          or no buy, row 3 is the 1.5.0 line. The rules carry the 1.5.0 marker and go with them (FDC_ONE_WORD off,
 *          fdcRemoveColumn). Script Property FDC_PICK_PLACE = 0 / off / false / no: the 1.5.0 page exactly. PURE
 *          fdcPlaceOn_, fdcQualTable_, fdcPickPlaces_, fdcPlaceText_; the self-test covers them. Which names are
 *          seated, picked, sized or sold is not changed: the seats follow the engine's stability rule and the order
 *          follows the Daily Plan, as before.
 *   1.5.0: [ONE-WORD] THE MAIN PAGE CANNOT SAY "NO ORDER" WHILE THE PLAN HAS ONE (owner, Sun 29 Nov 2026 14:50 Riyadh,
 *          pasting the Top_10_Investments line 'FEED ACTIONABLE - HELD (verdict age 468m) - SELECTED - 0 EXECUTABLE
 *          TICKETS + 5 FAST-TRACK (SIZING SUSPENDED) + 4 GRACE-HELD (NO PLAN TODAY)': "but there is recommendations of
 *          2 investable symbols I need all pages to be aligned"). That afternoon the Today Action Plan (14:42) bought
 *          two US names (99 and 71 shares), while the main page's KPI read '0 exec + 5 fast-track suspended + 4 grace / 10',
 *          its feed line '0 EXECUTABLE TICKETS ... NO PLAN TODAY', and both seats 'Research - no allocation' with a
 *          0 ticket: the engine's own sizing (its feed HELD, fast-track sizing suspended) beside the plan's order. Row
 *          3 and the FINAL DECISION column (30 columns to the right) carried the order; nothing told the reader that
 *          the rest of the page was the engine's research. Now, on every tick, on Top_10_Investments only:
 *            (a) row 3 names each order in the plan's own words ('BUY AAA.US - Buy 99 shares with a limit between
 *                28.01 and 29.17; place the stop at 26.57 | BBB.US - ...', its 'Do today'; Codex P1 on #1121: the
 *                Qty of a SELL or TAKE PROFIT row is the whole position) and says that the feed line, the KPIs and Ticket / Shares below are the engine's
 *                research sizing and change no order; green when there is a buy, red when there is a sell (the line
 *                never uses the words the readers look for in the feed line: FEED, SELECTED, EXECUTABLE TICKET);
 *            (b) when the engine's sized tickets (Ticket SAR and Shares above 0) are not the plan's buys, the feed line
 *                and the KPI 'Selected' cell turn grey and italic (a conditional rule of this file's own) and carry a
 *                note 'ENGINE RESEARCH, NOT TODAY'S ORDERS ...' naming the plan's buys; when they agree, the rule and
 *                the note go;
 *            (c) each seat's Rank and Symbol read green when its final decision is BUY (red for SELL), and its Ticket
 *                SAR and Shares grey and italic while the engine sizes it 0 - rules that look the decision up in
 *                Final_Decisions (INDIRECT), so they follow the plan between ticks.
 *          Formats and notes only: no value, formula, row or column of the page changes, so every reader of the page
 *          (Decision Pages v2, the Daily Plan cut, the pre-open check, the acceptance and audit scripts) reads exactly
 *          what the engine wrote. This file's rules carry the marker "fdc-one-word" in their formula and are the only
 *          rules it replaces. Script Property FDC_ONE_WORD = 0 / off / false / no: the 1.4.0 row 3, and the rules
 *          and notes of (b) and (c) are taken off on the next tick. fdcRemoveColumn takes them off too.
 *   1.4.0: THE OPEN TRIALS IN THE ROW OF EACH STOCK (owner, Thu 19 Nov 2026 18:46 Riyadh: "This new updat for news is
 *          linked with the recommdadtions pages like protofilo or investment pages"; 18:50, in Arabic: "do the best and most
 *          suitable for the project"). The two trials of that day - C-2 (evidence-only buy calls) and the news overlay
 *          (the sector tilt of the world news) - stood only in BigQuery and on News_Board. scripts/trial_labels.py
 *          (workflow trial_labels.yml, 08:05 / 12:05 / 17:05 Riyadh) writes the Trial_Labels tab; this version shows its
 *          two labels on Top_10_Investments and Portfolio_Decision, as two columns right of the file's other columns
 *          (Top_10_Investments: right of FINAL DECISION; Portfolio_Decision: right of the two Holding Read columns):
 *            C-2 TRIAL    KEEPS / DROPS / PARTLY / NO BUY CALL, and why (the condition a call fails, or its analyst
 *                         upside and its rank among the day's eligible calls)
 *            NEWS TRIAL   FAVOURED / AVOIDED / MIXED / NEUTRAL / NO TILT / NO SECTOR for the stock's sector in the news
 *                         tilt in force, and whether the news version of the list would take it out or bring it in
 *          OBSERVE ONLY: neither label is a decision or an order and neither changes one; each header says so, and the
 *          colours are their own (violet, blue, amber, grey) so a label is never read as a BUY or a SELL. Each cell is a
 *          formula that looks up the symbol of ITS OWN ROW on Trial_Labels (INDIRECT on ROW(), as the other columns), the
 *          Trial_Labels columns are found by header name, and the C-2 header says OLD when the call day is more than
 *          FDC.TRIALS.OLD_DAYS (3) days back. The news labels hold only inside the window of their news week (the tab's
 *          'News until' day): once that day has passed and the tab was not rebuilt (its job failed or was switched off),
 *          the NEWS TRIAL header says EXPIRED and its cells say so instead of the old tilt (Codex P2 on #1036). A stock
 *          not on the tab reads "n/a - not on Trial_Labels". Without the tab
 *          the headers say so and no formula is written. The same 10-minute tick writes them: NO new trigger, no setup -
 *          paste the file and save. fdcRemoveColumn takes them off with the other columns.
 *   1.3.0: THE HOLDING READ ON THE PORTFOLIO PAGE (owner, Wed 18 Nov 2026 09:36 Riyadh: "add two new [fields] to the
 *          analysis of my portfolio: the main news that affected the last day's performance of each stock, in the row
 *          of analysis of each stock, and the expectation for the next day's performance"; 16:04: "go to the
 *          next step"). The Holding_Read page (scripts/holding_read.py 1.0.0) has carried both since that morning, on
 *          a page of its own. This version puts them in the row of each holding on Portfolio_Decision, as two columns
 *          directly right of FINAL DECISION:
 *            LAST SESSION . what moved it   the holding's move, the driver (COMPANY NEWS / SECTOR / MARKET / NORMAL
 *                                           RANGE / NO NEWS FOUND) and the main news of that session
 *            NEXT SESSION READ              the read (REBOUND MORE LIKELY, NO EDGE, ...) and how often the next
 *                                           session closed up after this stock's own similar days
 *          Each cell is a formula that looks up the symbol of ITS OWN ROW on Holding_Read (INDIRECT on ROW(), as the
 *          FINAL DECISION cell does), so a sort or a rebuilt table cannot show one stock's read on another's row, and
 *          the cells follow every new Holding_Read without a rewrite. The Holding_Read columns are found by their
 *          header names on every tick, so a column added to that page cannot shift what is shown. Each cell starts
 *          with the session of its own row (markets close on different days); the header carries the newest session
 *          on the page and says OLD when that is more than FDC.READ.OLD_DAYS (5) days back. A holding row without a
 *          session (a fixed-income holding) is shown like any other and never hides the rest. A holding not on the
 *          page reads "n/a - not on Holding_Read". Both columns are analysis: no order follows
 *          from them, and the header says so. Top_10_Investments gets neither (its seats are candidates, not
 *          holdings; Holding_Read covers holdings). The same 10-minute tick (fdcTick) writes them: NO new trigger and
 *          no setup - paste the file and save. Columns AC and AD on today's page, outside A1:AA150, the range the
 *          readers of Portfolio_Decision use. fdcRemoveColumn takes them off with the FINAL DECISION column.
 *   1.2.0: A SKIPPED RENDER IS RE-RUN TOO (16_Decision_Top10 1.30.0 [PAINT-BUDGET], same day). A render that reaches the
 *          paint later than its budget (300 s; Google stops an execution at 360 s) no longer clears the board: it puts
 *          the previous status line back with ' | SKIPPED render <time> (...)' at its end. fdcStuck_ reads that tail as
 *          a stopped run keyed 'skipped <time>' (the line no longer says 'running', so the 1.1.0 rule alone would never
 *          re-run it) and fdcRerunDue_ re-runs it on the next tick, without the 20-minute wait; once per skipped run,
 *          07:00-23:00 Riyadh, FDC_RERUN = off as before. New: at most FDC.RERUN_MAX_DAY (4) re-runs a Riyadh day, in
 *          Script Property FDC_RERUN_DAY ('YYYY-MM-DD|n'), counted when the trigger is scheduled, so a busy day cannot
 *          chain re-runs. The toast and the tick line name the skipped run; fdcStatus shows the day's count.
 *   1.1.0: TOP_10_INVESTMENTS REVIEW (owner, Mon 16 Nov 2026 11:23 Riyadh: "Top_10_Investments, what about this page,
 *          review and improve or is it ok?"). Read at 11:24: the page works (render 10:16, status ok) but (1) its render of
 *          08:44 - the one after the 08:41 IBKR capture, stopped by Google on 9, 10 and 16 Nov - left the board empty with
 *          'status: running...' for 90 minutes until the owner re-ran it by hand; (2) the FINAL DECISION column sits in
 *          column AF, 30 columns to the right, so the day's decision is not on screen. Two additions, both on the same
 *          10-minute tick:
 *          (a) [TODAY-LINE] cell A3 of Top_10_Investments (an empty spacer row inside the frozen header, so always on
 *              screen) reads the day's decisions: "TODAY (Today Action Plan HH:MM): BUY ... . SELL ... . The FINAL
 *              DECISION of every seat is in column AF; orders come from Today_Action_Plan." Written only while A3 is
 *              empty or already holds this line; no reader uses row 3 (the panel is read from row 4 on, the banner from
 *              the KPI row on).
 *          (b) [RE-RUN] a render whose status has read 'running' for FDC_STUCK_MIN minutes (20) was stopped by Google
 *              (a finished render takes 2-4 minutes): the tick schedules refreshDecisionTop10 once for that stopped run,
 *              in its own execution one minute later (fdcRerunTop10, a one-off trigger that removes itself), so the
 *              render has the whole 6 minutes; between 07:00 and 23:00 Riyadh only. Script Property FDC_RERUN = off turns
 *              it off; FDC_RERUN_FOR records the stopped run it was done for (never twice for the same run).
 *   1.0.0: ONE DECISION ON EVERY PAGE (owner, Mon 16 Nov 2026 01:01 and 08:49 Riyadh: "in the end they should provide
 *          the same recommendations ... the final decision should be one decision"; "let's complete the remaining").
 *          The Today Action Plan writes the Final_Decisions tab (today_action_plan 1.6.0): one decision per stock -
 *          SELL / BUY / HOLD / WATCH / DO NOT INVEST - from the rules of record. The v2 pages show it since Decision
 *          Pages v2 1.4.0. This file adds the same decision to the three engine pages, as one column to the right of
 *          each page's own table (one empty column between):
 *            Top_10_Investments   the seats table (Rank / Symbol / Ticket SAR / Shares)
 *            Portfolio_Decision   the ACTIONS table (Action / Symbol)
 *          My_Portfolio is a schema-checked data page: its refresh writer and validator count every column (Codex
 *          P2 x2, #1001), so it gets no column - its engine decision headers (Recommendation, Final Action, Investor
 *          Decision) carry a cell note instead, pointing to the final decision. A note changes no value, header or
 *          width.
 *          The column's header reads "FINAL DECISION . Today Action Plan <time>"; each cell is a formula that looks up
 *          the symbol of ITS OWN ROW in Final_Decisions (INDIRECT on ROW()), so a sort, a refresh or a rebuilt table
 *          can never show one stock's decision on another stock's row, and the cells follow every new Final_Decisions
 *          without a rewrite. A stock not on Final_Decisions reads "n/a - not on Final_Decisions (no order)". A table
 *          older than FDC_STALE_H hours (Script Property; 6, 1-48) says so in the header. Colours: SELL red, BUY green,
 *          HOLD navy, WATCH amber, DO NOT INVEST dark red.
 *          The page's own Action / Ticket / Recommendation columns are unchanged and stay the engine's analysis; no
 *          value another script reads is touched (the column sits outside the ranges the readers use).
 *          The pages are rebuilt by their own scripts, which clear them; the column is put back by fdcTick, run every
 *          10 minutes by one time trigger. Setup once from the editor: fdcInstallTrigger (it also stamps the pages
 *          now). fdcStatus shows the last tick; fdcRemoveColumn + fdcRemoveTrigger roll it back.
 *          ADDITIVE: no other file is changed.
 * CONVENTIONS: ES5 only; no onOpen here.
 */
'use strict';
var FDC_VERSION = '1.6.0';   // lockstep with the header

var FDC = {
  SOURCE: 'Final_Decisions',
  HEAD_PREFIX: 'FINAL DECISION',
  HANDLER: 'fdcTick',
  EVERY_MIN: 10,
  MAX_ROWS: 400,
  MAX_COLS: 600,
  WIDTH_PX: 330,
  PROP_STALE: 'FDC_STALE_H',
  PROP_LAST: 'FDC_LAST_TICK',
  PROP_RERUN: 'FDC_RERUN',
  PROP_RERUN_FOR: 'FDC_RERUN_FOR',
  PROP_RERUN_DAY: 'FDC_RERUN_DAY',   // 1.2.0: 'YYYY-MM-DD|n' re-runs scheduled that Riyadh day
  RERUN_MAX_DAY: 4,
  STUCK_MIN: 20,
  RERUN_HANDLER: 'fdcRerunTop10',
  RERUN_FROM_H: 7,
  RERUN_TO_H: 23,
  T10: 'Top_10_Investments',
  PAGES: [
    { name: 'Top_10_Investments', need: ['Rank', 'Symbol', 'Ticket SAR', 'Shares'], until: 'blank', trials: true },   // 1.4.0
    { name: 'Portfolio_Decision', need: ['Action', 'Symbol'], until: 'blank', read: true, trials: true },   // 1.3.0, 1.4.0
    { name: 'My_Portfolio', need: ['Symbol', 'Position Qty'], until: 'last', mode: 'note',
      notes: ['Recommendation', 'Final Action', 'Investor Decision'] }
  ],
  NOTE: 'Engine field (analysis), not the decision. The one decision per stock is on Today_Action_Plan and in the ' +
        'Final_Decisions tab (SELL / BUY / HOLD / WATCH / DO NOT INVEST); Portfolio_Decision and Top_10_Investments ' +
        'show it in their FINAL DECISION column.',
  READ: {   // 1.3.0: the two Holding_Read columns on a page with read: true
    SOURCE: 'Holding_Read',
    NEED: ['Symbol', 'Last session', 'Stock %', 'Driver', 'Main news (last session)', 'Next session read', 'Up after similar days'],
    MOVED_PREFIX: 'LAST SESSION \u00b7 what moved it',
    NEXT_PREFIX: 'NEXT SESSION READ',
    WIDTH_MOVED: 430,
    WIDTH_NEXT: 300,
    OLD_DAYS: 5,
    MAX_ROWS: 120,
    MAX_COLS: 40,
    COLORS: [['REBOUND MORE LIKELY', '#e6f4ea', '#2e7d32'], ['RISE MORE LIKELY', '#e6f4ea', '#2e7d32'], ['UP MORE LIKELY', '#e6f4ea', '#2e7d32'],
             ['FURTHER FALL MORE LIKELY', '#fdecea', '#b3261e'], ['PULLBACK MORE LIKELY', '#fdecea', '#b3261e'], ['DOWN MORE LIKELY', '#fdecea', '#b3261e'],
             ['PINNED BY AN OFFER', '#fff3e0', '#b45309'], ['EARNINGS DUE', '#fff3e0', '#b45309'],
             ['NO EDGE', '#f7f7f7', '#6b7785'], ['NOT ENOUGH HISTORY', '#f7f7f7', '#6b7785'], ['n/a', '#f7f7f7', '#6b7785']]
  },
  TRIALS: {   // 1.4.0: the two Trial_Labels columns on a page with trials: true
    SOURCE: 'Trial_Labels',
    NEED: ['Symbol', 'C-2 trial', 'News trial', 'Call day', 'News week', 'News until'],
    C2_PREFIX: 'C-2 TRIAL',
    NEWS_PREFIX: 'NEWS TRIAL',
    WIDTH_C2: 340,
    WIDTH_NEWS: 380,
    OLD_DAYS: 3,
    MAX_ROWS: 400,
    MAX_COLS: 12,
    COLORS_C2: [['KEEPS', '#ede7f6', '#4527a0'], ['PARTLY', '#f3eefa', '#5e35b1'], ['DROPS', '#f7f7f7', '#6b7785'],
                ['NO ', '#f7f7f7', '#6b7785'], ['n/a', '#f7f7f7', '#6b7785']],
    COLORS_NEWS: [['FAVOURED', '#e8f0fe', '#1a4fa0'], ['AVOIDED', '#fff3e0', '#b45309'], ['MIXED', '#fff8e1', '#7a5d00'],
                  ['NEUTRAL', '#f7f7f7', '#6b7785'], ['NO ', '#f7f7f7', '#6b7785'], ['EXPIRED', '#f7f7f7', '#6b7785'],
                  ['n/a', '#f7f7f7', '#6b7785']]
  },
  ONE: {   // 1.5.0 [ONE-WORD]
    PROP: 'FDC_ONE_WORD',
    MARK: 'fdc-one-word',
    NOTE: 'ENGINE RESEARCH, NOT TODAY\'S ORDERS',
    GREY: '#6b7785',
    GREY_BG: '#f1f3f4',
    BUY: ['#e6f4ea', '#2e7d32'],
    SELL: ['#fdecea', '#b3261e'],
    NONE: ['#eef1f5', '#0f5c63']
  },
  PLACE: {   // 1.6.0 [PICK-PLACE]
    PROP: 'FDC_PICK_PLACE',
    NEED: ['Rank', 'Symbol', 'Selected', 'Why Not Selected'],   // the ALL QUALIFIED header (the seats table has no 'Selected')
    WHY_MAX: 90,
    MAX_COLS: 40
  },
  COLORS: [['SELL', '#fdecea', '#b3261e'], ['BUY', '#e6f4ea', '#2e7d32'], ['HOLD', '#eef1f5', '#1b2a41'],
           ['WATCH', '#fff3e0', '#b45309'], ['DO NOT INVEST', '#f3dede', '#7b1f1f'], ['n/a', '#f7f7f7', '#6b7785']]
};

/* ------------------------------------------------------------ pure */
function fdcTrim_(v) { return String(v === null || v === undefined ? '' : v).replace(/^\s+|\s+$/g, ''); }
function fdcColLetter_(n) { var s = ''; while (n > 0) { var m = (n - 1) % 26; s = String.fromCharCode(65 + m) + s; n = Math.floor((n - 1) / 26); } return s; }
/* PURE: a page's values -> null | { hdr (1-based row), symCol (1-based), rows: [1-based rows], col (1-based overlay
 * column), existing (true when a FINAL DECISION column is already there), extras: [1-based columns already holding a
 * Holding_Read header (1.3.0)], trials: [1-based columns already holding a Trial_Labels header (1.4.0)] }. The header row is the first row holding every name in 'need'; data rows run until a
 * blank symbol ('blank') or to the last row ('last'); a cell with a space is a label, not a symbol. The Holding_Read
 * and Trial_Labels headers are this file's own, so they never count as the page's last column. */
function fdcFindTable_(vals, need, until) {
  vals = vals || [];
  var hdr = -1, names = null, r, c;
  for (r = 0; r < vals.length && hdr < 0; r++) {
    var row = vals[r] || [], seen = {};
    for (c = 0; c < row.length; c++) seen[fdcTrim_(row[c])] = c;
    var all = true;
    for (var k = 0; k < need.length; k++) if (!seen.hasOwnProperty(need[k])) all = false;
    if (all) { hdr = r; names = seen; }
  }
  if (hdr < 0) return null;
  var hrow = vals[hdr], symCol = names.Symbol, existing = -1, last = -1, extras = [], trials = [];
  for (c = 0; c < hrow.length; c++) {
    var t = fdcTrim_(hrow[c]);
    if (t.indexOf(FDC.HEAD_PREFIX) === 0) { if (existing < 0) existing = c; }
    else if (t.indexOf(FDC.READ.MOVED_PREFIX) === 0 || t.indexOf(FDC.READ.NEXT_PREFIX) === 0) extras.push(c + 1);   // 1.3.0
    else if (t.indexOf(FDC.TRIALS.C2_PREFIX) === 0 || t.indexOf(FDC.TRIALS.NEWS_PREFIX) === 0) trials.push(c + 1);   // 1.4.0
    else if (t) last = c;
  }
  var rows = [];
  for (r = hdr + 1; r < vals.length; r++) {
    var sym = fdcTrim_((vals[r] || [])[symCol]);
    if (!sym || /\s/.test(sym)) { if (until === 'blank') break; continue; }
    rows.push(r + 1);
  }
  return { hdr: hdr + 1, symCol: symCol + 1, rows: rows, col: existing >= 0 ? existing + 1 : last + 3, existing: existing >= 0, extras: extras,
           trials: trials };
}
/* PURE (1.3.0): Holding_Read values -> { ok, why, session ('yyyy-MM-dd', the NEWEST session of any holding row; ''
 * when no row carries one), cols: { sym, session, stock, driver, news, next, up } (1-based) }. The header row is the
 * first row holding every name in FDC.READ.NEED, wherever the page puts it. A holding row without a session (a
 * fixed-income holding, a name without enough price history) is a row like any other: it never hides the others
 * (Codex P2 on #1024), and each cell carries the session of its own row. */
function fdcReadFromValues_(vals) {
  vals = vals || [];
  var need = FDC.READ.NEED, hdr = -1, seen = null, r, c;
  for (r = 0; r < vals.length && hdr < 0; r++) {
    var row = vals[r] || [], names = {};
    for (c = 0; c < row.length; c++) { var h = fdcTrim_(row[c]); if (h && !names.hasOwnProperty(h)) names[h] = c + 1; }
    var all = true;
    for (var k = 0; k < need.length; k++) if (!names.hasOwnProperty(need[k])) all = false;
    if (all) { hdr = r; seen = names; }
  }
  if (hdr < 0) return { ok: false, why: 'no read table on the page', session: '', cols: null };
  var session = '', held = 0;
  for (r = hdr + 1; r < vals.length; r++) {
    if (!fdcTrim_((vals[r] || [])[seen.Symbol - 1])) continue;
    held++;
    var v = vals[r][seen['Last session'] - 1], day = '';
    if (Object.prototype.toString.call(v) === '[object Date]' && !isNaN(v.getTime())) day = new Date(v.getTime() + 12 * 3600000).toISOString().slice(0, 10);
    else { var m = /^(\d{4}-\d{2}-\d{2})/.exec(fdcTrim_(v)); day = m ? m[1] : ''; }
    if (day > session) session = day;
  }
  if (!held) return { ok: false, why: 'no holding rows', session: '', cols: null };
  return { ok: true, why: '', session: session,
           cols: { sym: seen.Symbol, session: seen['Last session'], stock: seen['Stock %'], driver: seen.Driver,
                   news: seen['Main news (last session)'], next: seen['Next session read'], up: seen['Up after similar days'] } };
}
/* PURE (1.3.0): whole days from a 'yyyy-MM-dd' session to nowMs (Riyadh calendar days); null when not read. */
function fdcSessionAgeD_(session, nowMs) {
  var m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(fdcTrim_(session));
  if (!m) return null;
  var today = new Date(nowMs + 3 * 3600000);
  return Math.round((Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate()) - Date.UTC(+m[1], +m[2] - 1, +m[3])) / 86400000);
}
/* PURE (1.3.0): the two header texts [what moved it, next session read]. */
function fdcReadHeaders_(rs, nowMs) {
  var R = FDC.READ;
  if (!rs || !rs.ok) {
    var why = R.SOURCE + ' not read' + (rs && rs.why ? ' (' + rs.why + ')' : '');
    return [R.MOVED_PREFIX + ' \u00b7 ' + why, R.NEXT_PREFIX + ' \u00b7 ' + why];
  }
  var age = fdcSessionAgeD_(rs.session, nowMs), old = age !== null && age > R.OLD_DAYS ? ' \u00b7 OLD (' + age + ' days)' : '';
  var when = rs.session ? 'newest session ' + rs.session : 'no dated session';
  return [R.MOVED_PREFIX + ' \u00b7 Holding Read, ' + when + old + ' \u00b7 analysis, not an order',
          R.NEXT_PREFIX + ' \u00b7 Holding Read, ' + when + old + ' \u00b7 a count from its own history, not a forecast of size'];
}
/* PURE (1.3.0): the two cell formulas for the row they sit in (its own symbol, looked up on Holding_Read). */
function fdcReadFormulas_(symCol, cols) {
  var S = FDC.READ.SOURCE, key = 'TRIM(INDIRECT("R"&ROW()&"C' + symCol + '",FALSE))';
  var col = function (n) { var L = fdcColLetter_(n); return S + '!$' + L + ':$' + L; };
  var at = function (n) { return 'INDEX(' + col(n) + ',MATCH(' + key + ',' + col(cols.sym) + ',0))'; };
  var miss = '"n/a \u2014 not on ' + S + '"';
  return ['=IFERROR(IF(' + at(cols.session) + '="","",' + at(cols.session) + '&": ")&' + at(cols.stock) + '&" \u00b7 "&' + at(cols.driver) + '&" \u2014 "&' + at(cols.news) + ',' + miss + ')',
          '=IFERROR(' + at(cols.next) + '&IF(' + at(cols.up) + '="",""," \u2014 closed up after similar days: "&' + at(cols.up) + '),' + miss + ')'];
}
/* PURE (1.4.0): a day cell ('yyyy-MM-dd' text or a Date) -> 'yyyy-MM-dd' or ''. */
function fdcDayText_(v) {
  if (Object.prototype.toString.call(v) === '[object Date]' && !isNaN(v.getTime())) return new Date(v.getTime() + 12 * 3600000).toISOString().slice(0, 10);
  var m = /^(\d{4}-\d{2}-\d{2})/.exec(fdcTrim_(v));
  return m ? m[1] : '';
}
/* PURE (1.4.0): Trial_Labels values -> { ok, why, callDay, newsWeek, newsUntil ('yyyy-MM-dd', the newest of any row;
 * '' when none), cols: { sym, c2, news } (1-based) }. The header row is the first row holding every name in FDC.TRIALS.NEED,
 * wherever the tab puts it. */
function fdcTrialsFromValues_(vals) {
  vals = vals || [];
  var need = FDC.TRIALS.NEED, hdr = -1, seen = null, r, c;
  for (r = 0; r < vals.length && hdr < 0; r++) {
    var row = vals[r] || [], names = {};
    for (c = 0; c < row.length; c++) { var h = fdcTrim_(row[c]); if (h && !names.hasOwnProperty(h)) names[h] = c + 1; }
    var all = true;
    for (var k = 0; k < need.length; k++) if (!names.hasOwnProperty(need[k])) all = false;
    if (all) { hdr = r; seen = names; }
  }
  if (hdr < 0) return { ok: false, why: 'no label table on the tab', callDay: '', newsWeek: '', newsUntil: '', cols: null };
  var callDay = '', newsWeek = '', newsUntil = '', n = 0;
  for (r = hdr + 1; r < vals.length; r++) {
    var sym = fdcTrim_((vals[r] || [])[seen.Symbol - 1]);
    if (!sym || /\s/.test(sym)) continue;
    n++;
    var cd = fdcDayText_(vals[r][seen['Call day'] - 1]), nw = fdcDayText_(vals[r][seen['News week'] - 1]), nu = fdcDayText_(vals[r][seen['News until'] - 1]);
    if (cd > callDay) callDay = cd;
    if (nw > newsWeek) newsWeek = nw;
    if (nu > newsUntil) newsUntil = nu;
  }
  if (!n) return { ok: false, why: 'no stock rows', callDay: '', newsWeek: '', newsUntil: '', cols: null };
  return { ok: true, why: '', callDay: callDay, newsWeek: newsWeek, newsUntil: newsUntil,
           cols: { sym: seen.Symbol, c2: seen['C-2 trial'], news: seen['News trial'] } };
}
/* PURE (1.4.0, Codex P2 on #1036): true once the news window of the labels has ended (its last day is before today,
 * Riyadh) - the tab was not rebuilt since, so its tilt no longer applies. */
function fdcNewsExpired_(ts, nowMs) {
  var age = ts && ts.ok ? fdcSessionAgeD_(ts.newsUntil, nowMs) : null;
  return age !== null && age > 0;
}
/* PURE (1.4.0): the two header texts [C-2, news]. */
function fdcTrialHeaders_(ts, nowMs) {
  var T = FDC.TRIALS, tail = ' \u00b7 observe only, not a decision or an order';
  if (!ts || !ts.ok) {
    var why = T.SOURCE + ' not read' + (ts && ts.why ? ' (' + ts.why + ')' : '');
    return [T.C2_PREFIX + ' \u00b7 ' + why, T.NEWS_PREFIX + ' \u00b7 ' + why];
  }
  var age = fdcSessionAgeD_(ts.callDay, nowMs), old = age !== null && age > T.OLD_DAYS ? ' \u00b7 OLD (' + age + ' days)' : '';
  return [T.C2_PREFIX + ' \u00b7 ' + (ts.callDay ? 'buy calls of ' + ts.callDay : 'no call day') + old + tail,
          T.NEWS_PREFIX + ' \u00b7 ' + (ts.newsWeek ? 'news week of ' + ts.newsWeek : 'no news tilt in force') +
            (fdcNewsExpired_(ts, nowMs) ? ' \u00b7 EXPIRED (its window ended ' + ts.newsUntil + '; Trial_Labels not rebuilt since)' : '') + tail];
}
/* PURE (1.4.0): the two cell formulas for the row they sit in (its own symbol, looked up on Trial_Labels). */
function fdcTrialFormulas_(symCol, cols) {
  var S = FDC.TRIALS.SOURCE, key = 'TRIM(INDIRECT("R"&ROW()&"C' + symCol + '",FALSE))';
  var col = function (n) { var L = fdcColLetter_(n); return S + '!$' + L + ':$' + L; };
  var at = function (n) { return 'INDEX(' + col(n) + ',MATCH(' + key + ',' + col(cols.sym) + ',0))'; };
  var miss = '"n/a \u2014 not on ' + S + '"';
  return ['=IFERROR(' + at(cols.c2) + '&"",' + miss + ')', '=IFERROR(' + at(cols.news) + '&"",' + miss + ')'];
}
/* PURE: the cell formula for the row it sits in (its own symbol, looked up in Final_Decisions). */
function fdcFormula_(symCol) {
  var key = 'TRIM(INDIRECT("R"&ROW()&"C' + symCol + '",FALSE))';
  var src = FDC.SOURCE + '!$A:$C';
  return '=IFERROR(VLOOKUP(' + key + ',' + src + ',2,FALSE)&" \u2014 "&VLOOKUP(' + key + ',' + src + ',3,FALSE),' +
         '"n/a \u2014 not on ' + FDC.SOURCE + ' (no order)")';
}
/* PURE: hours from a 'yyyy-MM-dd HH:mm' Riyadh (UTC+3) stamp to nowMs; null when not read. */
function fdcAgeH_(at, nowMs) {
  var m = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})/.exec(fdcTrim_(at));
  if (!m) return null;
  return Math.max(0, (nowMs - Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4] - 3, +m[5])) / 3600000);
}
/* PURE: the header text. */
function fdcHeader_(src, staleH) {
  if (!src || !src.ok) return FDC.HEAD_PREFIX + ' \u00b7 ' + FDC.SOURCE + ' not read' + (src && src.why ? ' (' + src.why + ')' : '') + ': take orders from Today_Action_Plan';
  var old = src.ageH !== null && src.ageH > staleH;
  return FDC.HEAD_PREFIX + ' \u00b7 Today Action Plan ' + src.at + (old ? ' \u00b7 OLD (' + Math.round(src.ageH * 10) / 10 + ' h): take orders from Today_Action_Plan' : '');
}
/* PURE: Final_Decisions values -> { ok, at, why } (the time is the first row's "Decided At (Riyadh)"). */
function fdcSourceFromValues_(vals) {
  vals = vals || [];
  var head = vals[0] || [], iS = -1, iD = -1, iT = -1;
  for (var c = 0; c < head.length; c++) {
    var h = fdcTrim_(head[c]);
    if (h === 'Symbol') iS = c; else if (h === 'Decision') iD = c; else if (h === 'Decided At (Riyadh)') iT = c;
  }
  if (iS !== 0 || iD !== 1 || iT < 0) return { ok: false, at: '', why: 'no decisions table in columns A:C' };
  for (var r = 1; r < vals.length; r++) { if (fdcTrim_(vals[r][0])) return { ok: true, at: fdcTrim_(vals[r][iT]), why: '' }; }
  return { ok: false, at: '', why: 'no decision rows' };
}
function fdcStaleH_() {
  var v = null;
  try { v = parseFloat(PropertiesService.getScriptProperties().getProperty(FDC.PROP_STALE)); } catch (e) { v = null; }
  return (v >= 1 && v <= 48) ? v : 6;
}

/* PURE (1.1.0 [TODAY-LINE]): Final_Decisions values -> the line for Top_10_Investments!A3, or '' when not read.
 * 1.5.0 [ONE-WORD] ('one' true): each order with its shares, limit and stop, and what the rest of the page is. */
function fdcTodayLine_(vals, src, staleH, one, place) {
  if (!src || !src.ok) return '';
  var old = src.ageH !== null && src.ageH > staleH;
  if (one) {
    var f = fdcFinalRows_(vals), b = [], x = [];
    for (var i = 0; i < f.length; i++) { if (f[i].dec === 'BUY') b.push(fdcOrderText_(f[i])); else if (f[i].dec === 'SELL') x.push(fdcOrderText_(f[i])); }
    return 'TODAY (Today Action Plan ' + src.at + (old ? ', OLD' : '') + '): BUY ' + (b.length ? b.join(' | ') : 'none') +
      ' \u00b7 SELL ' + (x.length ? x.join(' | ') : 'none') + '. ' + (b.length || x.length ? 'These are today\'s orders (Today_Action_Plan).' + (b.length && place ? place : '') + ' The feed line, the KPIs and Ticket SAR / Shares below are the ' +
      'engine\'s research sizing and do not change them; each seat\'s decision is in the FINAL DECISION column at the right.' :
      'No new order today; the board below is the engine\'s research.');
  }
  var buy = [], sell = [];
  for (var r = 1; r < (vals || []).length; r++) {
    var sym = fdcTrim_(vals[r][0]), dec = fdcTrim_(vals[r][1]).toUpperCase();
    if (!sym) continue;
    if (dec === 'BUY') buy.push(sym); else if (dec === 'SELL') sell.push(sym);
  }
  return 'TODAY (Today Action Plan ' + src.at + (old ? ', OLD' : '') + '): BUY ' + (buy.length ? buy.join(', ') : 'none') +
    ' \u00b7 SELL ' + (sell.length ? sell.join(', ') : 'none') + '. The FINAL DECISION of every seat is in the FINAL DECISION ' +
    'column at the right; orders come from Today_Action_Plan - this page is the engine\'s research.';
}
/* PURE (1.5.0): FDC_ONE_WORD -> on unless 0 / off / false / no. */
function fdcOneOn_(raw) { return !/^(0|off|false|no)$/i.test(fdcTrim_(raw)); }
/* PURE (1.6.0 [PICK-PLACE]): FDC_PICK_PLACE -> on unless 0 / off / false / no. */
function fdcPlaceOn_(raw) { return !/^(0|off|false|no)$/i.test(fdcTrim_(raw)); }
/* PURE (1.6.0): the main page's ALL QUALIFIED table -> null | { hdr, first, last, symCol, rankCol (1-based),
 * rows: [{ row, sym, rank, why }] }. Its header is the first row holding every name in FDC.PLACE.NEED; the rows run to
 * the first blank symbol, as the seats' do. */
function fdcQualTable_(vals) {
  vals = vals || [];
  var t = fdcFindTable_(vals, FDC.PLACE.NEED, 'blank');
  if (!t || !t.rows.length) return null;
  var h = vals[t.hdr - 1], idx = {}, out = [], c;
  for (c = 0; c < h.length; c++) { var n = fdcTrim_(h[c]); if (n && !idx.hasOwnProperty(n)) idx[n] = c; }
  for (var i = 0; i < t.rows.length; i++) {
    var r = vals[t.rows[i] - 1] || [], rk = r[idx.Rank];
    out.push({ row: t.rows[i], sym: fdcTrim_(r[t.symCol - 1]).toUpperCase(),
               rank: typeof rk === 'number' && isFinite(rk) ? String(Math.round(rk * 100) / 100) : fdcTrim_(rk), why: fdcTrim_(r[idx['Why Not Selected']]) });
  }
  return { hdr: t.hdr, first: t.rows[0], last: t.rows[t.rows.length - 1], symCol: t.symCol, rankCol: idx.Rank + 1, rows: out };
}
/* PURE (1.6.0): where each BUY of the plan stands on the main page -> [{ sym, seat, listed, rank, why }]: seat = it
 * holds one of the seats; listed = it is a row of ALL QUALIFIED (rank and why from that row, '' otherwise). */
function fdcPickPlaces_(vals, finals) {
  vals = vals || [];
  var t = fdcFindTable_(vals, FDC.PAGES[0].need, 'blank'), q = fdcQualTable_(vals), seated = {}, at = {}, out = [], i;
  if (t) for (i = 0; i < t.rows.length; i++) seated[fdcTrim_((vals[t.rows[i] - 1] || [])[t.symCol - 1]).toUpperCase()] = true;
  if (q) for (i = 0; i < q.rows.length; i++) if (!at.hasOwnProperty(q.rows[i].sym)) at[q.rows[i].sym] = q.rows[i];
  for (i = 0; i < (finals || []).length; i++) {
    if (finals[i].dec !== 'BUY') continue;
    var s = finals[i].sym, row = at.hasOwnProperty(s) ? at[s] : null;
    out.push({ sym: s, seat: seated.hasOwnProperty(s), listed: !!row, rank: row ? row.rank : '', why: row ? row.why : '' });
  }
  return out;
}
/* PURE (1.6.0): row 3's sentence for the buys that hold no seat; '' when every buy is seated or there is none. The
 * engine's reason is quoted up to its dash, without the word 'stability:'. marked = the qualified rows carry this
 * file's colours now (they do not while the decisions are OLD), so the sentence may point at them. */
function fdcPlaceText_(places, marked) {
  var out = [];
  for (var i = 0; i < (places || []).length; i++) {
    var p = places[i];
    if (p.seat) continue;
    if (p.listed) {
      var why = p.why.split(/\s+[\u2014\u2013-]\s+/)[0].replace(/^stability:\s*/i, '');
      if (why.length > FDC.PLACE.WHY_MAX) why = why.slice(0, FDC.PLACE.WHY_MAX - 3) + '...';
      out.push(p.sym + ' holds no seat on this page yet: it is ' + (p.rank ? 'rank ' + p.rank + ' ' : '') + 'in ALL QUALIFIED below' + (why ? ' (' + why + ')' : '') + (marked ? ', marked green there' : ''));
    } else out.push(p.sym + ' is on none of this page\'s lists');
  }
  return out.length ? ' ' + out.join('; ') + '. The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan.' : '';
}
/* PURE (1.5.0): a number from a cell ('5,117', 29, '' -> null). */
function fdcNum_(v) {
  if (typeof v === 'number') return isFinite(v) ? v : null;
  var t = fdcTrim_(v).replace(/,/g, '');
  if (!t || !/^-?\d+(\.\d+)?$/.test(t)) return null;
  return parseFloat(t);
}
/* PURE (1.5.0): Final_Decisions values (header in the first row) -> [{ sym, dec, qty, limit, stop }]; columns by name. */
function fdcFinalRows_(vals) {
  vals = vals || [];
  var head = vals[0] || [], at = {};
  for (var c = 0; c < head.length; c++) { var h = fdcTrim_(head[c]); if (h && !at.hasOwnProperty(h)) at[h] = c; }
  if (!at.hasOwnProperty('Symbol') || !at.hasOwnProperty('Decision')) return [];
  var cell = function (row, name) { return at.hasOwnProperty(name) ? row[at[name]] : ''; }, out = [];
  for (var r = 1; r < vals.length; r++) {
    var row = vals[r] || [], sym = fdcTrim_(cell(row, 'Symbol')).toUpperCase();
    if (!sym || /\s/.test(sym)) continue;
    out.push({ sym: sym, dec: fdcTrim_(cell(row, 'Decision')).toUpperCase(), qty: fdcNum_(cell(row, 'Qty')),
               limit: fdcTrim_(cell(row, 'Limit')), stop: fdcNum_(cell(row, 'Stop')), todo: fdcTrim_(cell(row, 'Do today')) });
  }
  return out;
}
/* PURE (1.5.0): one order as the plan words it: 'AAA.US - Buy 99 shares with a limit between ...' from its 'Do today'
 * (Codex P1 on #1121: Qty is the whole position on a SELL or TAKE PROFIT row, and a sale already made or a buy already
 * working asks for nothing new - only the plan's own instruction says what to do). Without one, a BUY reads
 * 'AAA.US 99 at 28.01 - 29.17, stop 26.57' (each part only when the row has it) and a SELL its symbol alone. */
function fdcOrderText_(r) {
  if (r.todo) return r.sym + ' - ' + r.todo.replace(/\.\s*$/, '');
  if (r.dec !== 'BUY') return r.sym;
  return r.sym + (r.qty !== null && r.qty > 0 ? ' ' + (Math.round(r.qty * 10000) / 10000) : '') + (r.limit ? ' at ' + r.limit : '') +
    (r.stop !== null && r.stop > 0 ? ', stop ' + (Math.round(r.stop * 100) / 100).toFixed(2) : '');
}
/* PURE (1.5.0): what the main page says against the plan. vals = Top_10_Investments values (from row 1). Returns
 * { kpi: { row, col } | null (the KPI 'Selected' value cell, 1-based), banner: row | null (the feed line, 1-based),
 *   seats: { first, last, symCol, rankCol, ticketCol, sharesCol, width } | null (1-based), engine: [sized seats],
 *   plan: [BUY symbols], sell: [SELL symbols], differ } - differ when the engine's sized tickets are not the plan's
 * buys. The feed line is found the way Decision Pages v2 finds it (the first row from the KPI row whose first cell
 * holds FEED / SELECTED / EXECUTABLE, over 20 characters, not the status line). */
function fdcAgreeState_(vals, finals) {
  vals = vals || [];
  var kr = -1, selCol = -1, r, c;
  for (r = 0; r < vals.length && kr < 0; r++) {
    var row = vals[r] || [];
    for (c = 0; c < row.length; c++) { var cl = fdcTrim_(row[c]); if (/^entered cash/i.test(cl) || /^deployable \(sar\)$/i.test(cl)) { kr = r; break; } }
  }
  if (kr >= 0) { for (c = 0; c < (vals[kr] || []).length; c++) if (fdcTrim_(vals[kr][c]) === 'Selected') selCol = c; }
  var br = -1;
  for (r = kr >= 0 ? kr : 0; r < vals.length && br < 0; r++) {
    var a = fdcTrim_((vals[r] || [])[0]);
    if (/FEED|SELECTED|EXECUTABLE/.test(a) && a.length > 20 && !/^Status/.test(a) && a.indexOf('TODAY (') !== 0) br = r;   // never row 3's own line
  }
  var t = fdcFindTable_(vals, FDC.PAGES[0].need, 'blank'), seats = null, engine = [];
  if (t && t.rows.length) {
    var h = vals[t.hdr - 1], idx = {};
    for (c = 0; c < h.length; c++) { var n = fdcTrim_(h[c]); if (n && !idx.hasOwnProperty(n)) idx[n] = c; }
    seats = { first: t.rows[0], last: t.rows[t.rows.length - 1], symCol: t.symCol, rankCol: idx.Rank + 1,
              ticketCol: idx['Ticket SAR'] + 1, sharesCol: idx.Shares + 1, width: t.col - 2 };
    for (var i = 0; i < t.rows.length; i++) {
      var sr = vals[t.rows[i] - 1], tk = fdcNum_(sr[idx['Ticket SAR']]), sh = fdcNum_(sr[idx.Shares]);
      if (tk !== null && tk > 0 && sh !== null && sh > 0) engine.push(fdcTrim_(sr[t.symCol - 1]).toUpperCase());
    }
  }
  var plan = [], sell = [];
  for (var k = 0; k < (finals || []).length; k++) { if (finals[k].dec === 'BUY') plan.push(finals[k].sym); else if (finals[k].dec === 'SELL') sell.push(finals[k].sym); }
  engine.sort(); plan.sort(); sell.sort();
  return { kpi: kr >= 0 && selCol >= 0 && kr + 1 < vals.length ? { row: kr + 2, col: selCol + 1 } : null, banner: br >= 0 ? br + 1 : null,
           seats: seats, engine: engine, plan: plan, sell: sell, differ: engine.join(',') !== plan.join(',') };
}
/* PURE (1.5.0): the note on the feed line and the KPI cell while the engine and the plan differ. */
function fdcOneNote_(st, at) {
  return FDC.ONE.NOTE + ' - the engine\'s own feed and sizing (' + (st.engine.length ? st.engine.length + ' sized ticket(s): ' + st.engine.join(', ') : 'it sizes no ticket') +
    '). Today\'s orders come from Today_Action_Plan (' + at + '): ' + (st.plan.length ? 'BUY ' + st.plan.join(', ') : 'no buy') +
    (st.sell.length ? '; SELL ' + st.sell.join(', ') : '') + '. Row 3 and the FINAL DECISION column carry them with their shares, limit and stop.';
}
/* PURE (1.5.0): the custom formulas of this file's rules (each carries the marker). sym = '$B20' style anchor. */
function fdcOneFormulas_(symA1, ticketA1, sharesA1) {
  var m = 'LEN("' + FDC.ONE.MARK + '")>0', look = 'IFERROR(VLOOKUP(TRIM(' + symA1 + '),INDIRECT("' + FDC.SOURCE + '!$A:$B"),2,FALSE),"")';
  return { flag: '=' + m,
           buy: '=AND(' + m + ',' + look + '="BUY")',
           sell: '=AND(' + m + ',' + look + '="SELL")',
           unsized: '=AND(' + m + ',' + look + '="BUY",N(' + ticketA1 + ')*N(' + sharesA1 + ')=0)' };
}
/* PURE (1.1.0 [RE-RUN]): the Top 10 status cell -> { run: 'yyyy-MM-dd HH:mm:ss', minutes } when it reads running, else null. */
function fdcStuck_(status, nowMs) {
  var t = fdcTrim_(status);
  var sk = /\| SKIPPED render (\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})/.exec(t);   // 1.2.0: 16 v1.30.0 [PAINT-BUDGET]
  if (sk) {
    var skMs = Date.UTC(+sk[1], +sk[2] - 1, +sk[3], +sk[4] - 3, +sk[5], +sk[6]);
    return { run: 'skipped ' + sk[1] + '-' + sk[2] + '-' + sk[3] + ' ' + sk[4] + ':' + sk[5] + ':' + sk[6],
             minutes: Math.max(0, (nowMs - skMs) / 60000), skipped: true };
  }
  if (!/status:\s*running/i.test(t)) return null;
  var m = /Last run (\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})/.exec(t);
  if (!m) return null;
  var ms = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4] - 3, +m[5], +m[6]);
  return { run: m[1] + '-' + m[2] + '-' + m[3] + ' ' + m[4] + ':' + m[5] + ':' + m[6], minutes: Math.max(0, (nowMs - ms) / 60000) };
}
/* PURE (1.1.0 [RE-RUN]): whether to re-run now. */
function fdcRerunDue_(stuck, rerunFor, riyadhHour, on) {
  return !!(on && stuck && (stuck.skipped === true || stuck.minutes >= FDC.STUCK_MIN) && rerunFor !== stuck.run &&
            riyadhHour >= FDC.RERUN_FROM_H && riyadhHour < FDC.RERUN_TO_H);
}
/* PURE (1.2.0): re-runs already scheduled on Riyadh day 'day' from FDC_RERUN_DAY ('YYYY-MM-DD|n'; another day = 0). */
function fdcRerunCount_(raw, day) {
  var m = /^(\d{4}-\d{2}-\d{2})\|(\d{1,3})$/.exec(fdcTrim_(raw));
  return m && m[1] === day ? +m[2] : 0;
}
/* PURE (1.2.0): 'stopped 2026-11-16 08:30:00' / 'skipped 2026-11-16 08:49:57' for the tick line and the toast. */
function fdcRunLabel_(run) { return /^skipped /.test(String(run)) ? String(run) : 'stopped ' + run; }
/* The Riyadh calendar day of an instant ('YYYY-MM-DD'). */
function fdcRiyadhDay_(ms) { return new Date(ms + 3 * 3600000).toISOString().slice(0, 10); }

/* ------------------------------------------------------------ the workbook */
function fdcReadSource_(ss) {
  var sh = ss.getSheetByName(FDC.SOURCE);
  if (!sh || sh.getLastRow() < 2) return { ok: false, at: '', ageH: null, why: 'tab missing or empty' };
  var src = fdcSourceFromValues_(sh.getRange(1, 1, Math.min(sh.getLastRow(), 3), Math.min(Math.max(sh.getLastColumn(), 1), 13)).getValues());
  src.ageH = src.ok ? fdcAgeH_(src.at, new Date().getTime()) : null;
  return src;
}
/* 1.3.0: Holding_Read as the tick sees it. */
function fdcReadRead_(ss) {
  var sh = ss.getSheetByName(FDC.READ.SOURCE);
  if (!sh || sh.getLastRow() < 2) return { ok: false, why: 'tab missing or empty', session: '', cols: null };
  return fdcReadFromValues_(sh.getRange(1, 1, Math.min(sh.getLastRow(), FDC.READ.MAX_ROWS), Math.min(Math.max(sh.getLastColumn(), 1), FDC.READ.MAX_COLS)).getValues());
}
/* 1.4.0: Trial_Labels as the tick sees it. */
function fdcTrialsRead_(ss) {
  var sh = ss.getSheetByName(FDC.TRIALS.SOURCE);
  if (!sh || sh.getLastRow() < 2) return { ok: false, why: 'tab missing or empty', callDay: '', newsWeek: '', newsUntil: '', cols: null };
  return fdcTrialsFromValues_(sh.getRange(1, 1, Math.min(sh.getLastRow(), FDC.TRIALS.MAX_ROWS), Math.min(Math.max(sh.getLastColumn(), 1), FDC.TRIALS.MAX_COLS)).getValues());
}
/* 1.4.0: the two Trial_Labels columns, right of the file's other columns of a page with trials: true ('offset' = the
 * Holding Read columns before them). Returns { text, blocks: [C-2 cells, news cells] (null without rows), cols }. */
function fdcStampTrials_(sh, t, ts, lastRow, offset) {
  var T = FDC.TRIALS, c1 = t.col + offset + 1, c2 = c1 + 1, heads = fdcTrialHeaders_(ts, new Date().getTime()), e;
  if (c2 > sh.getMaxColumns()) sh.insertColumnsAfter(sh.getMaxColumns(), c2 - sh.getMaxColumns());
  for (e = 0; e < t.trials.length; e++) {   // a header of ours left somewhere else by an older layout
    if (t.trials[e] !== c1 && t.trials[e] !== c2) sh.getRange(t.hdr, t.trials[e], Math.max(1, lastRow - t.hdr + 1), 1).clear();
  }
  if (lastRow > t.hdr) sh.getRange(t.hdr + 1, c1, lastRow - t.hdr, 2).clearContent();
  var nowMs = new Date().getTime(), expired = fdcNewsExpired_(ts, nowMs);
  var bg = ts.ok && heads[0].indexOf('OLD (') < 0 ? '#4527a0' : '#b45309', bg2 = ts.ok && !expired ? '#4527a0' : '#b45309';
  sh.getRange(t.hdr, c1).setValue(heads[0]).setFontWeight('bold').setFontColor('#ffffff').setBackground(bg).setWrap(true).setVerticalAlignment('middle');
  sh.getRange(t.hdr, c2).setValue(heads[1]).setFontWeight('bold').setFontColor('#ffffff').setBackground(bg2).setWrap(true).setVerticalAlignment('middle');
  sh.setColumnWidth(c1, T.WIDTH_C2); sh.setColumnWidth(c2, T.WIDTH_NEWS);
  var where = ' in columns ' + fdcColLetter_(c1) + '-' + fdcColLetter_(c2);
  if (!ts.ok) return { text: 'trials: headers only (' + ts.why + ')', blocks: null, cols: [c1, c2] };
  if (!t.rows.length) return { text: 'trials: headers only (no rows)', blocks: null, cols: [c1, c2] };
  var first = t.rows[0], last = t.rows[t.rows.length - 1], f = fdcTrialFormulas_(t.symCol, ts.cols), grid = [], want = {};
  if (expired) f[1] = '="EXPIRED \u2014 the news window ended ' + ts.newsUntil + '; Trial_Labels has not been rebuilt since"';   // Codex P2, #1036
  for (var i = 0; i < t.rows.length; i++) want[t.rows[i]] = true;
  for (var r = first; r <= last; r++) grid.push(want[r] ? [f[0], f[1]] : ['', '']);
  var both = sh.getRange(first, c1, grid.length, 2);
  both.setFormulas(grid);
  both.setFontSize(9).setWrap(true).setVerticalAlignment('middle');
  return { text: 'trials: calls of ' + (ts.callDay || '(none)') + (expired ? ', news EXPIRED' : '') + where,
           blocks: [sh.getRange(first, c1, grid.length, 1), sh.getRange(first, c2, grid.length, 1)], cols: [c1, c2] };
}
/* 1.3.0: the two Holding_Read columns, directly right of the FINAL DECISION column of a page with read: true. Returns
 * { text, block (the NEXT SESSION READ cells, for the colours; null without rows), cols: [c1, c2] }. */
function fdcStampRead_(sh, t, rs, lastRow) {
  var R = FDC.READ, c1 = t.col + 1, c2 = t.col + 2, heads = fdcReadHeaders_(rs, new Date().getTime()), e;
  if (c2 > sh.getMaxColumns()) sh.insertColumnsAfter(sh.getMaxColumns(), c2 - sh.getMaxColumns());
  for (e = 0; e < t.extras.length; e++) {   // a header of ours left somewhere else by an older layout
    if (t.extras[e] !== c1 && t.extras[e] !== c2) sh.getRange(t.hdr, t.extras[e], Math.max(1, lastRow - t.hdr + 1), 1).clear();
  }
  if (lastRow > t.hdr) sh.getRange(t.hdr + 1, c1, lastRow - t.hdr, 2).clearContent();
  var bg = rs.ok && heads[0].indexOf('OLD (') < 0 ? '#1b2a41' : '#b45309';
  sh.getRange(t.hdr, c1).setValue(heads[0]).setFontWeight('bold').setFontColor('#ffffff').setBackground(bg).setWrap(true).setVerticalAlignment('middle');
  sh.getRange(t.hdr, c2).setValue(heads[1]).setFontWeight('bold').setFontColor('#ffffff').setBackground(bg).setWrap(true).setVerticalAlignment('middle');
  sh.setColumnWidth(c1, R.WIDTH_MOVED); sh.setColumnWidth(c2, R.WIDTH_NEXT);
  if (!rs.ok) return { text: 'read: headers only (' + rs.why + ')', block: null, cols: [c1, c2] };
  if (!t.rows.length) return { text: 'read: headers only (no rows)', block: null, cols: [c1, c2] };
  var first = t.rows[0], last = t.rows[t.rows.length - 1], f = fdcReadFormulas_(t.symCol, rs.cols), grid = [], want = {};
  for (var i = 0; i < t.rows.length; i++) want[t.rows[i]] = true;
  for (var r = first; r <= last; r++) grid.push(want[r] ? [f[0], f[1]] : ['', '']);
  var both = sh.getRange(first, c1, grid.length, 2);
  both.setFormulas(grid);
  both.setFontSize(9).setWrap(true).setVerticalAlignment('middle');
  return { text: 'read: session ' + (rs.session || '(none)') + ' in columns ' + fdcColLetter_(c1) + '-' + fdcColLetter_(c2),
           block: sh.getRange(first, c2, grid.length, 1), cols: [c1, c2] };
}
/* Puts the column on one page; returns a short status. */
/* A data page that must keep its width: a note on its engine decision headers, nothing else. */
function fdcNotePage_(sh, cfg) {
  var lastCol = Math.min(sh.getLastColumn(), FDC.MAX_COLS);
  if (lastCol < 1) return cfg.name + ': empty';
  var head = sh.getRange(1, 1, 1, lastCol).getValues()[0], n = 0;
  for (var c = 0; c < head.length; c++) {
    if (cfg.notes.indexOf(fdcTrim_(head[c])) >= 0) { sh.getRange(1, c + 1).setNote(FDC.NOTE); n++; }
  }
  return cfg.name + ': ' + n + ' header note(s), no column';
}
function fdcStampPage_(ss, cfg, src, staleH, rs, ts) {
  var sh = ss.getSheetByName(cfg.name);
  if (!sh) return cfg.name + ': tab missing';
  if (cfg.mode === 'note') return fdcNotePage_(sh, cfg);
  var lastRow = Math.min(sh.getLastRow(), FDC.MAX_ROWS), lastCol = Math.min(sh.getLastColumn(), FDC.MAX_COLS);
  if (lastRow < 2 || lastCol < 1) return cfg.name + ': empty';
  var t = fdcFindTable_(sh.getRange(1, 1, lastRow, lastCol).getValues(), cfg.need, cfg.until);
  if (!t) return cfg.name + ': table not found';
  if (t.col > sh.getMaxColumns()) sh.insertColumnsAfter(sh.getMaxColumns(), t.col - sh.getMaxColumns());
  if (t.existing && lastRow > t.hdr) sh.getRange(t.hdr + 1, t.col, lastRow - t.hdr, 1).clearContent();
  sh.getRange(t.hdr, t.col).setValue(fdcHeader_(src, staleH)).setFontWeight('bold').setFontColor('#ffffff')
    .setBackground(src.ok && !(src.ageH !== null && src.ageH > staleH) ? '#0f5c63' : '#b45309').setWrap(true).setVerticalAlignment('middle');
  sh.setColumnWidth(t.col, FDC.WIDTH_PX);
  var rd = cfg.read && rs ? fdcStampRead_(sh, t, rs, lastRow) : null;   // 1.3.0
  var tr = cfg.trials && ts ? fdcStampTrials_(sh, t, ts, lastRow, cfg.read ? 2 : 0) : null;   // 1.4.0
  var more = (rd ? ' \u00b7 ' + rd.text : '') + (tr ? ' \u00b7 ' + tr.text : '');
  if (!t.rows.length) return cfg.name + ': header only (no rows)' + more;
  var first = t.rows[0], last = t.rows[t.rows.length - 1], f = fdcFormula_(t.symCol), grid = [], want = {};
  for (var i = 0; i < t.rows.length; i++) want[t.rows[i]] = true;
  for (var r = first; r <= last; r++) grid.push([want[r] ? f : '']);
  var block = sh.getRange(first, t.col, grid.length, 1);
  block.setFormulas(grid);
  block.setFontWeight('bold').setFontSize(9).setWrap(true).setVerticalAlignment('middle');
  // colours: replace the rules of this file's own columns, keep every other rule of the page
  var keep = [], rules = sh.getConditionalFormatRules(), own = [t.col].concat(rd ? rd.cols : []).concat(tr ? tr.cols : []);
  for (var j = 0; j < rules.length; j++) {
    var rg = rules[j].getRanges(), mine = false;
    for (var q = 0; q < rg.length; q++) for (var o = 0; o < own.length; o++) {
      if (rg[q].getColumn() <= own[o] && rg[q].getColumn() + rg[q].getNumColumns() - 1 >= own[o]) mine = true;
    }
    if (!mine) keep.push(rules[j]);
  }
  for (var k = 0; k < FDC.COLORS.length; k++) {
    keep.push(SpreadsheetApp.newConditionalFormatRule().whenTextStartsWith(FDC.COLORS[k][0])
      .setBackground(FDC.COLORS[k][1]).setFontColor(FDC.COLORS[k][2]).setRanges([block]).build());
  }
  if (rd && rd.block) {   // 1.3.0: the NEXT SESSION READ cells
    for (var n = 0; n < FDC.READ.COLORS.length; n++) {
      keep.push(SpreadsheetApp.newConditionalFormatRule().whenTextStartsWith(FDC.READ.COLORS[n][0])
        .setBackground(FDC.READ.COLORS[n][1]).setFontColor(FDC.READ.COLORS[n][2]).setRanges([rd.block]).build());
    }
  }
  if (tr && tr.blocks) {   // 1.4.0: their own colours, never the decision's green or red
    var pal = [FDC.TRIALS.COLORS_C2, FDC.TRIALS.COLORS_NEWS];
    for (var b = 0; b < 2; b++) for (var p = 0; p < pal[b].length; p++) {
      keep.push(SpreadsheetApp.newConditionalFormatRule().whenTextStartsWith(pal[b][p][0])
        .setBackground(pal[b][p][1]).setFontColor(pal[b][p][2]).setRanges([tr.blocks[b]]).build());
    }
  }
  sh.setConditionalFormatRules(keep);
  return cfg.name + ': ' + t.rows.length + ' row(s) in column ' + fdcColLetter_(t.col) + more;
}
/* The time trigger's handler (and the manual refresh). */
function fdcTick() {
  var lock = null, rerun = '', line = '';
  try { lock = LockService.getScriptLock(); if (!lock.tryLock(5000)) return 'busy: another script holds the lock'; } catch (e0) { lock = null; }
  try {
    var ss = SpreadsheetApp.getActive(), src = fdcReadSource_(ss), staleH = fdcStaleH_(), out = [], rs = null;
    try { rs = fdcReadRead_(ss); } catch (eH) { rs = { ok: false, why: String(eH && eH.message || eH).slice(0, 80), session: '', cols: null }; }   // 1.3.0
    var ts = null;
    try { ts = fdcTrialsRead_(ss); } catch (eL) { ts = { ok: false, why: String(eL && eL.message || eL).slice(0, 80), callDay: '', newsWeek: '', newsUntil: '', cols: null }; }   // 1.4.0
    for (var i = 0; i < FDC.PAGES.length; i++) {
      try { out.push(fdcStampPage_(ss, FDC.PAGES[i], src, staleH, rs, ts)); }
      catch (e) { out.push(FDC.PAGES[i].name + ': ' + String(e && e.message || e).slice(0, 120)); }
    }
    var oneOn = true;
    try { oneOn = fdcOneOn_(PropertiesService.getScriptProperties().getProperty(FDC.ONE.PROP)); } catch (eO) { oneOn = true; }   // 1.5.0
    var placeOn = true;
    try { placeOn = fdcPlaceOn_(PropertiesService.getScriptProperties().getProperty(FDC.PLACE.PROP)); } catch (eP0) { placeOn = true; }   // 1.6.0
    try { out.push(fdcStampToday_(ss, src, staleH, oneOn, placeOn)); } catch (eT) { out.push('A3: ' + String(eT && eT.message || eT).slice(0, 80)); }   // 1.1.0
    try { out.push(fdcStampOneWord_(ss, src, staleH, oneOn, placeOn)); } catch (eW) { out.push('one word: ' + String(eW && eW.message || eW).slice(0, 80)); }   // 1.5.0
    rerun = fdcRerunCheck_(ss);   // 1.1.0: decided under the lock, run after it is released
    if (rerun) out.push('re-run of the ' + fdcRunLabel_(rerun) + ' render started');
    line = new Date().toISOString().slice(0, 16) + 'Z \u00b7 ' + (src.ok ? FDC.SOURCE + ' ' + src.at : FDC.SOURCE + ' not read') + ' \u00b7 ' + out.join(' \u00b7 ');
    try { PropertiesService.getScriptProperties().setProperty(FDC.PROP_LAST, line); } catch (e1) {}
  } finally { if (lock) { try { lock.releaseLock(); } catch (e2) {} } }
  if (rerun) {   // 1.1.0 [RE-RUN]: its own execution one minute on, so the render has the whole 6 minutes
    try {
      fdcRemoveRerunTriggers_(); ScriptApp.newTrigger(FDC.RERUN_HANDLER).timeBased().after(60 * 1000).create();
      try {   // 1.2.0: counted once the trigger exists
        var dp = PropertiesService.getScriptProperties(), day = fdcRiyadhDay_(new Date().getTime());
        dp.setProperty(FDC.PROP_RERUN_DAY, day + '|' + (fdcRerunCount_(dp.getProperty(FDC.PROP_RERUN_DAY), day) + 1));
      } catch (eD) {}
    }
    catch (eR) {
      try { PropertiesService.getScriptProperties().deleteProperty(FDC.PROP_RERUN_FOR); } catch (eP) {}   // Codex P2, #1003: the next tick tries again
      fdcNotify_('FINAL DECISION column: the re-run of the ' + fdcRunLabel_(rerun) + ' render could not be scheduled (the next tick tries again): ' + String(eR && eR.message || eR).slice(0, 160));
    }
  }
  return line;
}
function fdcRemoveRerunTriggers_() {
  var ts = ScriptApp.getProjectTriggers();
  for (var i = 0; i < ts.length; i++) if (ts[i].getHandlerFunction() === FDC.RERUN_HANDLER) ScriptApp.deleteTrigger(ts[i]);
}
/* 1.1.0 [RE-RUN]: the one-off trigger's handler - removes itself, then runs the Top 10 refresh. */
function fdcRerunTop10() {
  try { fdcRemoveRerunTriggers_(); } catch (e0) {}
  if (typeof refreshDecisionTop10 !== 'function') { fdcNotify_('FINAL DECISION column: refreshDecisionTop10 is not in this project.'); return 'missing'; }
  refreshDecisionTop10();
  return 'ran';
}
/* 1.1.0 [TODAY-LINE]: Top_10_Investments!A3, only while it is empty or already this line. */
function fdcStampToday_(ss, src, staleH, one, placeOn) {
  var sh = ss.getSheetByName(FDC.T10), fd = ss.getSheetByName(FDC.SOURCE);
  if (!sh) return 'A3: skipped';
  var cell = sh.getRange(3, 1), cur = fdcTrim_(cell.getValues()[0][0]);
  if (cur && cur.indexOf('TODAY (') !== 0) return 'A3: not empty, left';
  if (!fd) { if (cur) cell.setValue(''); return 'A3: cleared (' + FDC.SOURCE + ' missing)'; }   // Codex P2, #1003: never an old line
  var vals = fd.getLastRow() > 1 ? fd.getRange(1, 1, Math.min(fd.getLastRow(), 400), one ? Math.min(Math.max(fd.getLastColumn(), 2), 13) : 2).getValues() : [];
  var f = one ? fdcFinalRows_(vals) : [], nb = 0, ns = 0, i;   // 1.5.0 [ONE-WORD]: the colour says whether there is an order
  for (i = 0; i < f.length; i++) { if (f[i].dec === 'BUY') nb++; else if (f[i].dec === 'SELL') ns++; }
  var place = '', unseated = 0;   // 1.6.0 [PICK-PLACE]: the page is read only when the plan has a buy
  if (one && placeOn && nb && src && src.ok) {
    var lr = Math.min(sh.getLastRow(), FDC.MAX_ROWS), lc = Math.min(sh.getLastColumn(), FDC.PLACE.MAX_COLS);
    var ps = lr > 0 && lc > 0 ? fdcPickPlaces_(sh.getRange(1, 1, lr, lc).getValues(), f) : [];
    for (i = 0; i < ps.length; i++) if (!ps[i].seat) unseated++;
    place = fdcPlaceText_(ps, !(src.ageH !== null && src.ageH > staleH));
  }
  var line = fdcTodayLine_(vals, src, staleH, one, place);
  if (!line) { if (cur) cell.setValue(''); return 'A3: cleared (no current decisions)'; }
  if (!one) { cell.setValue(line).setFontWeight('bold').setFontColor('#0f5c63').setWrap(false); return 'A3: today line'; }
  var c = ns ? FDC.ONE.SELL : (nb ? FDC.ONE.BUY : FDC.ONE.NONE);
  cell.setValue(line).setFontWeight('bold').setFontColor(c[1]).setBackground(c[0]).setWrap(false);
  return 'A3: today line (' + nb + ' buy, ' + ns + ' sell' + (unseated ? ', ' + unseated + ' buy without a seat' : '') + ')';
}
/* 1.5.0 [ONE-WORD]: whether a conditional rule is one of this file's (its custom formula carries the marker). */
function fdcIsOneRule_(rule) {
  try {
    var bc = rule && rule.getBooleanCondition ? rule.getBooleanCondition() : null;
    if (!bc || !bc.getCriteriaValues) return false;
    var v = bc.getCriteriaValues();
    return String(v && v.length ? v[0] : '').indexOf(FDC.ONE.MARK) >= 0;
  } catch (e) { return false; }
}
/* 1.5.0 [ONE-WORD]: the feed line, the KPI cell and the seats of Top_10_Investments against the plan (formats and
 * notes only). on = false takes this file's rules and notes off (FDC_ONE_WORD = off, fdcRemoveColumn). */
function fdcStampOneWord_(ss, src, staleH, on, placeOn) {
  var sh = ss.getSheetByName(FDC.T10), O = FDC.ONE;
  if (!sh) return 'one word: skipped';
  var lastRow = Math.min(sh.getLastRow(), FDC.MAX_ROWS), lastCol = Math.min(sh.getLastColumn(), FDC.MAX_COLS);
  var vals = lastRow > 0 && lastCol > 0 ? sh.getRange(1, 1, lastRow, lastCol).getValues() : [];
  var fd = ss.getSheetByName(FDC.SOURCE);
  var fvals = on && fd && fd.getLastRow() > 1 ? fd.getRange(1, 1, Math.min(fd.getLastRow(), 400), Math.min(Math.max(fd.getLastColumn(), 1), 13)).getValues() : [];
  var st = fdcAgreeState_(vals, fdcFinalRows_(fvals));
  var fresh = !!(on && src && src.ok && !(src.ageH !== null && src.ageH > staleH)), mark = fresh && st.differ;
  var cells = [];
  if (st.banner) cells.push(sh.getRange(st.banner, 1));
  if (st.kpi) cells.push(sh.getRange(st.kpi.row, st.kpi.col));
  var note = mark ? fdcOneNote_(st, src.at) : '';
  for (var i = 0; i < cells.length; i++) {
    var cur = '';
    try { cur = String(cells[i].getNote() || ''); } catch (eN) { cur = ''; }
    if (mark) { if (cur !== note) cells[i].setNote(note); }
    else if (cur.indexOf(O.NOTE) === 0) cells[i].setNote('');
  }
  var rules = sh.getConditionalFormatRules(), keep = [], mine = 0;
  for (var j = 0; j < rules.length; j++) { if (fdcIsOneRule_(rules[j])) mine++; else keep.push(rules[j]); }
  var added = 0, rule = function (formula, ranges, fg, bg, italic, bold) {
    var b = SpreadsheetApp.newConditionalFormatRule().whenFormulaSatisfied(formula).setFontColor(fg);
    if (bg) b = b.setBackground(bg);
    if (italic) b = b.setItalic(true);
    if (bold) b = b.setBold(true);
    keep.push(b.setRanges(ranges).build()); added++;
  };
  if (fresh) {
    var s = st.seats, f = fdcOneFormulas_(s ? '$' + fdcColLetter_(s.symCol) + s.first : '$B1', s ? '$' + fdcColLetter_(s.ticketCol) + s.first : '$K1',
                                         s ? '$' + fdcColLetter_(s.sharesCol) + s.first : '$L1');
    if (mark) {
      var grey = [];
      if (st.banner) grey.push(sh.getRange(st.banner, 1, 1, Math.max(1, s ? s.width : 1)));
      if (st.kpi) grey.push(sh.getRange(st.kpi.row, st.kpi.col));
      if (grey.length) rule(f.flag, grey, O.GREY, O.GREY_BG, true, false);
    }
    if (s && s.rankCol > 0 && s.ticketCol > 0 && s.sharesCol > 0) {
      var n = s.last - s.first + 1, id = sh.getRange(s.first, Math.min(s.rankCol, s.symCol), n, Math.abs(s.symCol - s.rankCol) + 1);
      rule(f.sell, [id], O.SELL[1], O.SELL[0], false, true);
      rule(f.buy, [id], O.BUY[1], O.BUY[0], false, true);
      rule(f.unsized, [sh.getRange(s.first, Math.min(s.ticketCol, s.sharesCol), n, Math.abs(s.sharesCol - s.ticketCol) + 1)], O.GREY, '', true, false);
    }
    var q = placeOn ? fdcQualTable_(vals) : null;   // 1.6.0 [PICK-PLACE]: the same word beside a qualified name
    if (q && q.rankCol > 0) {
      var fq = fdcOneFormulas_('$' + fdcColLetter_(q.symCol) + q.first, '$A1', '$A1');
      var idq = sh.getRange(q.first, Math.min(q.rankCol, q.symCol), q.last - q.first + 1, Math.abs(q.symCol - q.rankCol) + 1);
      rule(fq.sell, [idq], O.SELL[1], O.SELL[0], false, true);
      rule(fq.buy, [idq], O.BUY[1], O.BUY[0], false, true);
    }
  }
  if (added || mine) sh.setConditionalFormatRules(keep);
  if (!on) return 'one word: ' + (mine ? mine + ' rule(s) taken off' : 'off');
  if (!fresh) return 'one word: ' + (src && src.ok ? FDC.SOURCE + ' OLD' : FDC.SOURCE + ' not read') + ', nothing marked';
  return 'one word: plan BUY ' + st.plan.length + ', engine ' + st.engine.length + ' sized' + (mark ? ' - the feed line and KPI marked engine research' : ' - they agree');
}
/* 1.1.0 [RE-RUN]: the stopped render to re-run now ('' = none); records it so it is done once. */
function fdcRerunCheck_(ss) {
  var props = PropertiesService.getScriptProperties();
  var on = !/^(0|off|false|no)$/i.test(fdcTrim_(props.getProperty(FDC.PROP_RERUN)));
  var sh = ss.getSheetByName(FDC.T10);
  if (!sh) return '';
  var stuck = fdcStuck_(sh.getRange(2, 2).getValues()[0][0], new Date().getTime());
  var hour = (new Date().getUTCHours() + 3) % 24;
  if (!fdcRerunDue_(stuck, fdcTrim_(props.getProperty(FDC.PROP_RERUN_FOR)), hour, on)) return '';
  if (fdcRerunCount_(props.getProperty(FDC.PROP_RERUN_DAY), fdcRiyadhDay_(new Date().getTime())) >= FDC.RERUN_MAX_DAY) return '';   // 1.2.0
  props.setProperty(FDC.PROP_RERUN_FOR, stuck.run);
  return stuck.run;
}
function fdcRemoveTrigger_() {
  var n = 0, ts = ScriptApp.getProjectTriggers();
  for (var i = 0; i < ts.length; i++) if (ts[i].getHandlerFunction() === FDC.HANDLER) { ScriptApp.deleteTrigger(ts[i]); n++; }
  return n;
}
function fdcInstallTrigger() {
  fdcRemoveTrigger_();
  ScriptApp.newTrigger(FDC.HANDLER).timeBased().everyMinutes(FDC.EVERY_MIN).create();
  var line = fdcTick();
  fdcNotify_('FINAL DECISION column ' + FDC_VERSION + ': trigger installed (every ' + FDC.EVERY_MIN + ' min). ' + line);
  return line;
}
function fdcRemoveTrigger() { var n = fdcRemoveTrigger_(); fdcNotify_('FINAL DECISION column: ' + n + ' trigger(s) removed.'); return n; }
/* Rollback: takes the column off the three pages (the trigger would put it back - remove the trigger first). */
function fdcRemoveColumn() {
  var ss = SpreadsheetApp.getActive(), out = [];
  for (var i = 0; i < FDC.PAGES.length; i++) {
    var cfg = FDC.PAGES[i], sh = ss.getSheetByName(cfg.name);
    if (!sh || sh.getLastRow() < 1) { out.push(cfg.name + ': nothing'); continue; }
    if (cfg.mode === 'note') {
      var head = sh.getRange(1, 1, 1, Math.min(sh.getLastColumn(), FDC.MAX_COLS)).getValues()[0], k = 0;
      for (var c = 0; c < head.length; c++) if (cfg.notes.indexOf(fdcTrim_(head[c])) >= 0) { sh.getRange(1, c + 1).setNote(''); k++; }
      out.push(cfg.name + ': ' + k + ' note(s) removed'); continue;
    }
    var lastRow = Math.min(sh.getLastRow(), FDC.MAX_ROWS), lastCol = Math.min(sh.getLastColumn(), FDC.MAX_COLS);
    var t = fdcFindTable_(sh.getRange(1, 1, lastRow, lastCol).getValues(), cfg.need, cfg.until);
    if (t) for (var x = 0; x < t.extras.length; x++) sh.getRange(t.hdr, t.extras[x], lastRow - t.hdr + 1, 1).clear();   // 1.3.0
    if (t) for (var y = 0; y < t.trials.length; y++) sh.getRange(t.hdr, t.trials[y], lastRow - t.hdr + 1, 1).clear();   // 1.4.0
    var gone = (t && t.extras.length ? ' and ' + t.extras.length + ' Holding Read column(s)' : '') +
               (t && t.trials.length ? ' and ' + t.trials.length + ' trial column(s)' : '');
    if (!t || !t.existing) { out.push(cfg.name + ': no column' + (gone ? ' (' + gone.replace(/^ and /, '') + ' removed)' : '')); continue; }
    sh.getRange(t.hdr, t.col, lastRow - t.hdr + 1, 1).clear();
    out.push(cfg.name + ': removed from column ' + fdcColLetter_(t.col) + gone);
  }
  try { out.push(fdcStampOneWord_(ss, null, 6, false)); } catch (eW) {}   // 1.5.0: this file's rules and notes go with it
  try {   // 1.1.0: the today line goes with it
    var t10 = ss.getSheetByName(FDC.T10);
    if (t10 && fdcTrim_(t10.getRange(3, 1).getValues()[0][0]).indexOf('TODAY (') === 0) { t10.getRange(3, 1).setValue(''); out.push('A3 today line removed'); }
  } catch (eA) {}
  fdcNotify_(out.join(' \u00b7 '));
  return out;
}
function fdcStatus() {
  var last = '';
  try { last = PropertiesService.getScriptProperties().getProperty(FDC.PROP_LAST) || 'never run'; } catch (e) { last = 'n/a'; }
  var n = 0, ts = ScriptApp.getProjectTriggers();
  for (var i = 0; i < ts.length; i++) if (ts[i].getHandlerFunction() === FDC.HANDLER) n++;
  var rr = 0;
  try { rr = fdcRerunCount_(PropertiesService.getScriptProperties().getProperty(FDC.PROP_RERUN_DAY), fdcRiyadhDay_(new Date().getTime())); } catch (eC) {}
  var msg = 'FINAL DECISION column ' + FDC_VERSION + ' \u00b7 trigger ' + (n ? 'installed' : 'NOT installed (run fdcInstallTrigger)') + ' \u00b7 self-test ' + (fdcCoreOk_() ? 'ok' : 'FAIL') +
            ' \u00b7 re-runs today ' + rr + '/' + FDC.RERUN_MAX_DAY + ' \u00b7 last tick: ' + last;
  fdcNotify_(msg);
  return msg;
}
function fdcNotify_(msg) {
  try { Logger.log(msg); } catch (e) {}
  try { SpreadsheetApp.getActive().toast(String(msg).slice(0, 300), 'FINAL DECISION column', 8); } catch (e2) {}
}
/* The self-test core of 1.5.0 [ONE-WORD] (pure). */
function fdcOneCoreOk_() {
  var fin = [['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop'], ['AAA.US', 'BUY', 'Buy 99 shares with a limit between 28.01 and 29.17; place the stop at 26.57.', 99, '28.01 - 29.17', 26.5696], ['AX.US', 'HOLD', 'Hold', 10, '', 83.88]];
  var rows = fdcFinalRows_(fin);
  var page = [['TOP 10'], ['Status:', 'Last run x | status: ok'], [''], ['KPIs'], ['Entered cash (SAR)', 'Exp', 'Selected'], [1, '', '0 exec + 5 fast-track suspended'], [''],
    ['\u2139 FEED ACTIONABLE \u2014 HELD (verdict age 468m) \u2014 SELECTED \u2014 0 EXECUTABLE TICKETS'], ['Rank', 'Symbol', 'Name', 'Ticket SAR', 'Shares'],
    [1, 'AAA.US', 'Aaa', 0, 0], [2, 'ZZZ.US', 'Zzz', 5117, 29], ['']];
  var st = fdcAgreeState_(page, rows), agree = fdcAgreeState_(page, [{ sym: 'ZZZ.US', dec: 'BUY' }]);
  var line = fdcTodayLine_(fin, { ok: true, at: '2026-11-29 14:42', ageH: 0 }, 6, true), f = fdcOneFormulas_('$B10', '$D10', '$E10');
  return rows.length === 2 && fdcOrderText_(rows[0]) === 'AAA.US - Buy 99 shares with a limit between 28.01 and 29.17; place the stop at 26.57' &&
    fdcOrderText_({ sym: 'X.US', dec: 'BUY', qty: 9, limit: '1 - 2', stop: 0.9, todo: '' }) === 'X.US 9 at 1 - 2, stop 0.90' &&
    fdcOrderText_({ sym: 'X.US', dec: 'SELL', qty: 10, limit: '', stop: null, todo: '' }) === 'X.US' &&
    line.indexOf('): BUY AAA.US - Buy 99 shares with a limit between 28.01 and 29.17; place the stop at 26.57 \u00b7 SELL none. These are today\'s orders') > 0 &&
    st.kpi.row === 6 && st.kpi.col === 3 && st.banner === 8 && st.seats.first === 10 && st.seats.last === 11 && st.seats.ticketCol === 4 &&
    st.engine.join(',') === 'ZZZ.US' && st.plan.join(',') === 'AAA.US' && st.differ && !agree.differ &&
    fdcOneNote_(st, 'x').indexOf(FDC.ONE.NOTE) === 0 && f.buy.indexOf('INDIRECT("Final_Decisions!$A:$B")') > 0 && f.buy.indexOf(FDC.ONE.MARK) > 0 &&
    f.unsized.indexOf('N($D10)*N($E10)=0') > 0 && fdcOneOn_('') && !fdcOneOn_(' off ') && fdcNum_('5,117') === 5117 && fdcNum_('') === null;
}
/* The self-test core of 1.6.0 [PICK-PLACE] (pure). */
function fdcPlaceCoreOk_() {
  var page = [['TOP 10'], ['Status:', 'x'], [''], ['Rank', 'Symbol', 'Name', 'Ticket SAR', 'Shares'], [1, 'AAA.US', 'Aaa', 0, 0], [''],
    ['ALL QUALIFIED - INVEST opportunity set (3)'], ['Rank', 'Symbol', 'Name', 'Selected', 'Why Not Selected'],
    [1, 'AAA.US', 'Aaa', 'No', 'Held research seat - RESEARCH (NO ALLOCATION)'],
    [2, 'PPP.US', 'Ppp', 'No', 'stability: awaiting confirmation (1/3 days) \u2014 qualified on merit, seat withheld until confirmed'], [3, 'QQQ.US', 'Qqq', 'No', ''], [''], ['NEAR MISS']];
  var q = fdcQualTable_(page), fin = [{ sym: 'AAA.US', dec: 'BUY' }, { sym: 'PPP.US', dec: 'BUY' }, { sym: 'ZZZ.US', dec: 'BUY' }, { sym: 'QQQ.US', dec: 'WATCH' }];
  var ps = fdcPickPlaces_(page, fin), txt = fdcPlaceText_(ps, true);
  var line = fdcTodayLine_([['Symbol', 'Decision', 'Do today'], ['PPP.US', 'BUY', 'Buy 1.']], { ok: true, at: 'x', ageH: 0 }, 6, true, fdcPlaceText_([ps[1]], true));
  return !!q && q.hdr === 8 && q.first === 9 && q.last === 11 && q.symCol === 2 && q.rankCol === 1 && q.rows.length === 3 && q.rows[1].rank === '2' &&
    ps.length === 3 && ps[0].seat && ps[0].listed && !ps[1].seat && ps[1].listed && ps[1].rank === '2' && !ps[2].seat && !ps[2].listed &&
    txt === ' PPP.US holds no seat on this page yet: it is rank 2 in ALL QUALIFIED below (awaiting confirmation (1/3 days)), marked green there; ZZZ.US is on none of this page\'s lists. ' +
            'The plan\'s order stands: the seats follow the engine\'s stability rule, the order follows the Daily Plan.' &&
    fdcPlaceText_([ps[0]], true) === '' && fdcPlaceText_([], true) === '' &&
    fdcPlaceText_([ps[1]], false).indexOf('(awaiting confirmation (1/3 days)). The plan\'s order stands') > 0 && fdcQualTable_([['Rank', 'Symbol', 'Ticket SAR', 'Shares'], [1, 'AAA.US', 0, 0]]) === null &&
    line.indexOf('These are today\'s orders (Today_Action_Plan). PPP.US holds no seat on this page yet: it is rank 2 in ALL QUALIFIED below') > 0 &&
    line.indexOf('the order follows the Daily Plan. The feed line, the KPIs and Ticket SAR / Shares below') > 0 &&
    fdcTodayLine_([['Symbol', 'Decision', 'Do today'], ['PPP.US', 'BUY', 'Buy 1.']], { ok: true, at: 'x', ageH: 0 }, 6, true, '').indexOf('(Today_Action_Plan). The feed line') > 0 &&
    fdcPlaceOn_('') && fdcPlaceOn_(null) && !fdcPlaceOn_(' OFF ') && !fdcPlaceOn_('0');
}
/* The self-test core (pure). */
function fdcCoreOk_() {
  try {
    var v = [['TOP 10'], ['Status', 'x'], [''], ['Rank', 'Symbol', 'Name', 'Ticket SAR', 'Shares'], [1, 'AX.US', 'Axos', 0, 0], [2, 'MBIN.US', 'Merchants', 0, 0], ['', '', ''], ['ALERTS']];
    var t = fdcFindTable_(v, FDC.PAGES[0].need, 'blank');
    var t2 = fdcFindTable_([['Symbol', 'Position Qty', 'x'], ['A.US', 1, ''], ['', '', ''], ['B.US', 2, ''], ['TOTAL ROW', '', '']], FDC.PAGES[2].need, 'last');
    var src = fdcSourceFromValues_([['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', 'Other', 'Diff', 'Decided At (Riyadh)'], ['AX.US', 'BUY', 'Buy 8', '', '', '', '', '', '', '', '', '2026-11-16 08:41']]);
    var hr = fdcReadFromValues_([['HOLDING READ'], ['status'], [], ['Symbol', 'Name', 'Last session', 'Stock %', 'Market %', 'Sector %', 'Driver', 'Main news (last session)', 'Next session read', 'Up after similar days'],
      ['AX.US', 'Axos', '2026-11-17', '-1.20%', '-1.00%', '-1.90%', 'SECTOR', 'news', 'NO EDGE', '']]);
    var tx = fdcFindTable_([['Action', 'Symbol', 'Name', '', 'FINAL DECISION x', 'LAST SESSION \u00b7 what moved it y', 'NEXT SESSION READ z', 'C-2 TRIAL q', 'NEWS TRIAL r'], ['HOLD', 'A.US', 'a']], ['Action', 'Symbol'], 'blank');
    var tl = fdcTrialsFromValues_([['TRIAL LABELS'], ['Built'], [], ['Symbol', 'Final decision', 'C-2 trial', 'News trial', 'Call day', 'News week', 'News until', 'Sector'],
      ['AX.US', 'BUY', 'KEEPS (all horizons) - x', 'AVOIDED - y', '2026-11-19', '2026-11-09', '2026-11-23', 'Financials'], ['DDI.US', 'HOLD', 'NO BUY CALL - z', 'NO SECTOR - w', '2026-11-18', '', '', '']]);
    var hu = fdcReadFromValues_([['Symbol', 'Last session', 'Stock %', 'Driver', 'Main news (last session)', 'Next session read', 'Up after similar days'],
      ['5023.SR', '', '', 'n/a', 'fixed income', 'NO EDGE', ''], ['AX.US', '2026-11-16', '', '', '', '', ''], ['GLPI.US', '2026-11-17', '', '', '', '', '']]);
    return hr.ok && hr.session === '2026-11-17' && hr.cols.sym === 1 && hr.cols.news === 8 && hr.cols.up === 10 && hr.cols.session === 3 &&
      hu.ok && hu.session === '2026-11-17' &&
      fdcSessionAgeD_('2026-11-17', Date.UTC(2026, 10, 18, 6, 0)) === 1 && fdcSessionAgeD_('2026-11-17', Date.UTC(2026, 10, 17, 21, 30)) === 1 &&
      fdcReadHeaders_(hr, Date.UTC(2026, 10, 25, 6, 0))[0].indexOf('OLD (8 days)') > 0 && fdcReadHeaders_(hr, Date.UTC(2026, 10, 18, 6, 0))[1].indexOf('OLD') < 0 &&
      fdcReadFormulas_(2, hr.cols)[0].indexOf('MATCH(TRIM(INDIRECT("R"&ROW()&"C2",FALSE)),Holding_Read!$A:$A,0)') > 0 &&
      tx.col === 5 && tx.existing && tx.extras.join(',') === '6,7' && tx.trials.join(',') === '8,9' &&
      tl.ok && tl.callDay === '2026-11-19' && tl.newsWeek === '2026-11-09' && tl.newsUntil === '2026-11-23' && tl.cols.sym === 1 && tl.cols.c2 === 3 && tl.cols.news === 4 &&
      !fdcNewsExpired_(tl, Date.UTC(2026, 10, 23, 20, 0)) && fdcNewsExpired_(tl, Date.UTC(2026, 10, 23, 21, 30)) &&
      fdcTrialHeaders_(tl, Date.UTC(2026, 10, 23, 6, 0))[0].indexOf('OLD (4 days)') > 0 && fdcTrialHeaders_(tl, Date.UTC(2026, 10, 19, 6, 0))[0].indexOf('OLD') < 0 &&
      fdcTrialFormulas_(2, tl.cols)[0] === '=IFERROR(INDEX(Trial_Labels!$C:$C,MATCH(TRIM(INDIRECT("R"&ROW()&"C2",FALSE)),Trial_Labels!$A:$A,0))&"","n/a \u2014 not on Trial_Labels")' &&
      !!t && t.hdr === 4 && t.symCol === 2 && t.col === 7 && t.rows.join(',') === '5,6' && !t.existing &&
      t2.rows.join(',') === '2,4' && t2.col === 5 && src.ok && src.at === '2026-11-16 08:41' &&
      fdcFormula_(2).indexOf('INDIRECT("R"&ROW()&"C2",FALSE)') > 0 && fdcAgeH_('2026-11-16 08:41', Date.UTC(2026, 10, 16, 6, 41)) === 1 &&
      fdcHeader_({ ok: true, at: '2026-11-16 08:41', ageH: 7 }, 6).indexOf('OLD (7 h)') > 0 &&
      fdcStuck_('Last run 2026-11-16 08:44:11 | status: running\u2026', Date.UTC(2026, 10, 16, 6, 44, 11)).minutes === 60 &&
      fdcStuck_('Last run 2026-11-16 10:16:20 | status: ok', 0) === null &&
      fdcRerunDue_({ run: 'r', minutes: 25 }, '', 9, true) && !fdcRerunDue_({ run: 'r', minutes: 25 }, 'r', 9, true) &&
      fdcStuck_('Last run 2026-11-16 08:10:08 | status: ok | SKIPPED render 2026-11-16 08:49:57 (out of time: t+331.9s, paint budget 300s) - x', Date.UTC(2026, 10, 16, 5, 50, 57)).run === 'skipped 2026-11-16 08:49:57' &&
      fdcRerunDue_({ run: 's', minutes: 1, skipped: true }, '', 9, true) && fdcRerunCount_('2026-11-16|3', '2026-11-16') === 3 &&
      fdcRerunCount_('2026-11-15|3', '2026-11-16') === 0 && fdcRiyadhDay_(Date.UTC(2026, 10, 15, 21, 30)) === '2026-11-16' &&
      fdcTodayLine_([['Symbol', 'Decision'], ['AX.US', 'BUY'], ['DDI.US', 'HOLD']], { ok: true, at: 'x', ageH: 0 }, 6).indexOf('BUY AX.US \u00b7 SELL none') > 0 &&
      fdcOneCoreOk_() && fdcPlaceCoreOk_();
  } catch (e) { return false; }
}
