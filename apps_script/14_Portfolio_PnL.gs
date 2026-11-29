/**
 * 14_Portfolio_PnL.gs  (ES5 — var/function only, per TFB GAS convention)
 * Version: 2.5.1
 *
 * v2.5.1 (2026-08-11) — RUNTIME VERSION CONSTANT + STALE LOG TAGS FIXED
 * ----------------------------------------------------------
 * WHY (2026-08-11 suite review): this file was the ONLY decision-suite
 * module with NO runtime version constant. Its audit title was a
 * hardcoded '[PF-AUDIT v2.5.0]' literal, and the two
 * tfbCleanCorruptManualInputs tags read '[PF-AUDIT v2.1.0]' under an
 * EXPLICIT prior ruling (v2.2.0 "tag-stability": keep internal tags
 * stable for log-grep continuity — documented below and honored through
 * v2.5.0). v2.5.1 SUPERSEDES that ruling deliberately: everywhere else
 * the suite derives tags from a version constant (16_ v1.6.6 lesson),
 * this project's forensics lean on version-TRUE log lines, and grep
 * continuity survives via the stable '[PF-AUDIT v' prefix. Three
 * self-identifications in one file disagreeing is how a wrong-version
 * hunt starts.
 * WHAT (all additive, zero behavior change):
 *   1. var PNL_VERSION = '2.5.1' — the suite-standard constant, placed
 *      with the sheet constants.
 *   2. The three hardcoded '[PF-AUDIT vX.Y.Z]' literals now derive from
 *      PNL_VERSION, so the tag can never drift from the header again.
 *   3. HYGIENE: one U+2019 curly apostrophe (comment, "no-op'ing")
 *      normalized — this revision's source round-tripped through Word.
 * ES5. ZERO functions removed or edited beyond the three tag literals.
 * ----------------------------------------------------------
 * v2.5.0 (2026-07-10) — 21-LEDGER (v2) AWARENESS + FEEDER OWNERSHIP
 * ----------------------------------------------------------
 * WHY: 21_Portfolio_Ledger.gs v1.0.0 migrates _Portfolio_CostBasis from a
 * row-1-header table to the 23-column INVESTMENT LEDGER layout — title /
 * status / legend on rows 1-3, header on ROW 4 ('Symbol' .. 'Holding Days'),
 * data rows 5+, Status dropdown Active/Inactive with freeze-on-Inactive.
 * v2.4.0's readCostBasisMap_ keys off row-1 headers, so against the v2
 * ledger it finds no 'Symbol' and returns {}. Consequences: the seeder
 * silently no-ops (empty map → sparse writer changes 0 cells — NOT
 * destructive, but a dead feed), the audit's coverage diff reports every
 * holding as a false "no cost-basis" orphan, and the plausibility scan
 * scans zero rows. Three fixes, all additive:
 *
 * A. LEDGER-V2 READER. readCostBasisMap_ now detects the v2 fingerprint
 *    (row-4 A1 = 'Symbol') FIRST and delegates to the new
 *    pfReadCostBasisV2_: ACTIVE lots only (blank Status = Active, same rule
 *    as the ledger and the v2.4.0 lot reader), aggregation per symbol —
 *    qty = Σ Shares, buyPrice = weighted average cost INCLUDING Buy Fees,
 *    buyDate = earliest lot — and targetW = null (the v2 ledger carries no
 *    Target Weight % column; that input now lives only on My_Portfolio's
 *    preserve-protected manual column). Output shape is IDENTICAL to
 *    v2.3.0, so every consumer inherits v2 awareness with zero change.
 *    buyPrice is deliberately NOT rounded in the v2 branch: this reader,
 *    21's syncLedgerToPortfolio, and 10_My_Portfolio v1.5.9's
 *    _myPortfolioLedgerMap_ therefore compute the IDENTICAL average from
 *    the same lots (verified numerically in the off-platform harness), so
 *    the two feeders can never oscillate the Avg Cost cell between runs.
 *    The row-1 paths (v1 seed; 20_Portfolio_Reconcile v2.0.0 lot ledger,
 *    incl. its 4-dp rounding) are byte-for-byte unchanged.
 *
 * B. FEEDER OWNERSHIP. New pfPreferLedgerFeeder_ shim: the public wrappers
 *    tfbSeedPortfolioInputs and (via its alias) tfbRefreshPortfolioPnL now
 *    delegate to 21's syncLedgerToPortfolio when installed — 21 OWNS the
 *    My_Portfolio holdings block (ACTIVE-only upsert + prune + Position
 *    Cost), so running this module's sparse seeder on top is redundant
 *    write traffic on the same cells (value-identical per item A, but
 *    pointless twice). seedPortfolioInputsFromCostBasis_ itself stays
 *    UNGATED: it is the documented fallback contract for 10_My_Portfolio
 *    v1.5.9 (_myPortfolioLedgerSeed_) and for pre-21 workbooks. The toast
 *    reports which feeder ran.
 *
 * C. AUDIT DISCLOSURE. New pfDetectCostBasisLayout_ classifies the sheet
 *    ('v2_ledger' / 'lot_ledger' / 'v1_seed' / 'unknown' / 'absent') and
 *    tfbAuditPortfolioInputs opens with two new lines — the detected
 *    layout and the current seed-path owner — so drift between the ledger
 *    generation and the installed feeder is visible at a glance. Report
 *    title bumps to [PF-AUDIT v2.5.0]; the internal [PF-AUDIT v2.1.0]
 *    Logger tags in tfbCleanCorruptManualInputs stay (tag-stability
 *    convention). Coverage + plausibility are fixed by item A alone.
 *
 * COUNTS: all 22 v2.4.0 functions carried verbatim; 3 added
 * (pfReadCostBasisV2_, pfDetectCostBasisLayout_, pfPreferLedgerFeeder_);
 * 3 bodies edited (readCostBasisMap_ — detection prefix only,
 * tfbSeedPortfolioInputs, tfbAuditPortfolioInputs); the sparse writer, the
 * seeder core, the cleaner, and every scan are byte-for-byte unchanged.
 * OPERATIONAL: paste any time; with 21 absent and a row-1 ledger the file
 * behaves byte-identically to v2.4.0. With 21 live, the audit reads the v2
 * ledger correctly and any stale menu/refresh-tail call to
 * tfbRefreshPortfolioPnL auto-routes to the ledger feeder.
 *
 * v2.4.0 (2026-07-07) — LOT-LEDGER AWARE readCostBasisMap_
 * ----------------------------------------------------------
 * The ledger is now a LOT ledger (20_Portfolio_Reconcile.gs v2.0.0): one row
 * per purchase lot, plus a Status column (blank/ACTIVE = open; anything else
 * = closed). The old reader was last-wins per symbol and Status-blind — a
 * second lot would silently REPLACE the first, and a SOLD lot could seed
 * qty/cost onto a live holding. readCostBasisMap_ now (a) skips closed lots,
 * (b) AGGREGATES open lots per symbol — qty = Σqty, buyPrice = weighted
 * average Σ(qty×px)/Σqty, buyDate = earliest, targetW = first non-blank —
 * with the SAME rules as the reconciler, and returns the SAME output shape
 * as v2.3.0 ({buyPrice, qty, targetW, buyDate} per symbol), so every
 * consumer (seedPortfolioInputsFromCostBasis_, 10_My_Portfolio.gs
 * _filterToHeldSymbols_, the decision payload) inherits lot-awareness with
 * zero further change. A ledger without a Status column behaves exactly as
 * before (all rows open). Everything else in this file is byte-identical to
 * v2.3.0.
 *
 * -----------------------------------------------------------------------------
 * INPUT FEED for the engine-native My_Portfolio decision layer ("Option A").
 *
 * v2.3.0 CHANGES  (GHOST-TICKER IDENTITY DISCLOSURE — purely additive; ALL
 *                  v2.2.0 logic carried verbatim, zero regressions, no change
 *                  to the seeder, the cleaner, or any write path)
 * --------------------------------------------------------------------------
 * The backend portfolio_actions v1.0.4 added an identity gate that BLOCKs a
 * held position whose identity is unverifiable (the live 5023.SR ghost: Name
 * merely repeats the Symbol, no fundamentals, TP1/TP2 = 0, reliability 24 —
 * it slips past every presence / cost-basis / trust gate and would otherwise
 * be rendered as a confident-looking HOLD). v2.3.0 adds the matching read-only
 * DISCLOSURE here at the input layer, so the same ghost is surfaced in
 * tfbAuditPortfolioInputs alongside the BBD cost-basis finding — the owner sees
 * the defect on the source page BEFORE the decision layer runs, not only as a
 * backend alert after.
 *
 * The detector mirrors the backend _identity_unverifiable signature byte-for-
 * byte (one definition, two surfaces — exactly the pattern the cost-basis
 * plausibility check already follows between this file and portfolio_actions):
 * a holding is a GHOST only on a CONSERVATIVE AND of three INDEPENDENT signals
 *   1. Name blank OR Name == Symbol (normalized), AND
 *   2. no valuation anchor (no positive Target Price / Intrinsic Value / TP1 /
 *      TP2 on the row), AND
 *   3. reliability missing OR below PF_IDENTITY_MIN_RELIABILITY_ (50, the
 *      backend default).
 * Failing ANY one makes the row 'ok', so a thinly-covered but real holding is
 * never flagged. The needed columns are resolved case/space-insensitively
 * against candidate header names (the engine's alias style), and the scan
 * DEGRADES HONESTLY: if My_Portfolio lacks a Name column or any valuation
 * column it reports the scan as skipped rather than guessing (the backend BLOCK
 * still applies). On the current book this is expected to fire on exactly the
 * one ghost (5023.SR) and stay silent on every real holding. As with the rest
 * of this module, the audit only DISCLOSES — it never edits a cell and never
 * blocks; the backend owns the action.
 *
 * New pieces (all additive): constant PF_IDENTITY_MIN_RELIABILITY_ + the header-
 * candidate arrays; pure pfNormToken_ / pfClassifyIdentity_; helpers
 * pfNormHeaderMap_ / pfResolveByCandidates_ / pfScanGhostIdentity_; and a new
 * identity block + return key in tfbAuditPortfolioInputs. The report title bumps
 * to [PF-AUDIT v2.3.0]; the internal Logger tags in tfbCleanCorruptManualInputs
 * stay [PF-AUDIT v2.1.0] (stable internal tags, per the tag-stability
 * convention). The seeder, the sparse writer, the corrupt-value scan, the
 * cleaner, and the cost-basis plausibility scan are byte-for-byte unchanged.
 *
 * v2.2.0 CHANGES  (COST-BASIS PLAUSIBILITY / TRANSPOSITION CHECK — purely
 *                  additive; ALL v2.1.1 logic carried verbatim, zero
 *                  regressions, no change to the seeder or any write path)
 * --------------------------------------------------------------------------
 * The v2.1.0 audit validated manual inputs for PRESENCE (is Position Qty a
 * number? is Avg Cost present?). It could not catch a value that is perfectly
 * numeric but WRONG — specifically a Buy Price <-> Quantity transposition in
 * _Portfolio_CostBasis. The live case: BBD.US entered as Buy Price 250.00 /
 * Quantity 4.08 while BBD trades ~3.36. Both cells are valid numbers, so the
 * presence scan passed them clean — yet the engine then reads Qty = 4.08,
 * values the position at ~$14 against a $1,020 cost, books a ~-$1,006
 * (~-3,771 SAR after FX) phantom loss, and BLOCKs the holding on a confidently
 * wrong basis. Presence validation is structurally blind to this class.
 *
 * v2.2.0 adds a PLAUSIBILITY check to tfbAuditPortfolioInputs (read-only, same
 * menu entry, no new write path). For each _Portfolio_CostBasis row it compares
 * Buy Price to the live My_Portfolio Current Price:
 *   - ratio = BuyPrice / CurrentPrice. Within [0.2x, 5x] -> 'ok' (you bought
 *     near, not orders of magnitude away from, today's price).
 *   - Outside that band -> flagged. If SWAPPING Buy Price<->Quantity lands the
 *     ratio back inside the band (Qty/CurrentPrice in [0.2x, 5x]), it is
 *     reported specifically as a probable TRANSPOSITION (the BBD signature:
 *     250/3.36 = 74x out, but 4.08/3.36 = 1.2x in). Otherwise it is reported
 *     as a generic outlier to REVIEW.
 * The band is deliberately conservative so a legitimate big mover (e.g. a real
 * 6x drawdown) is flagged only as 'review', never mis-labeled a swap. On the
 * current book this fires on exactly one row (BBD.US) and stays silent on the
 * nine clean holdings (ratios 0.8-1.6x). The fix is still an owner action — the
 * audit DISCLOSES it; it never edits _Portfolio_CostBasis. This closes the BBD
 * defect class at the input layer rather than letting it reach a decision.
 *
 * New pieces (all additive): constants PF_COSTBASIS_RATIO_HIGH_ /
 * PF_COSTBASIS_RATIO_LOW_; pure pfClassifyCostBasisPlausibility_; readers
 * pfReadPortfolioCurrentPriceMap_ / pfScanCostBasisPlausibility_; and new
 * report lines + a plausibility block in tfbAuditPortfolioInputs's return.
 * The operator-facing report title bumps to [PF-AUDIT v2.2.0]; the internal
 * Logger tags in tfbCleanCorruptManualInputs stay [PF-AUDIT v2.1.0] (stable
 * internal tags, per the tag-stability convention). The seeder, the sparse
 * writer, the corrupt-value scan, and the cleaner are byte-for-byte unchanged.
 *
 * v2.1.1 CHANGES  (FORMULA-SAFE SPARSE WRITE — single fix; ALL v2.1.0 logic
 *                  carried verbatim, zero regressions)
 * --------------------------------------------------------------------------
 * pfWriteColumnSparse_ now preserves user FORMULAS in untouched cells of a
 * column it writes. v2.0.1 fixed the zero-change no-op (it no longer rewrites
 * a column when nothing changed), but when AT LEAST ONE cell in a column was
 * seeded, the single block write-back still used getValues() read-back values
 * for the untouched cells — and getValues() returns the COMPUTED value of a
 * formula, so any formula a user had placed in an untouched manual cell of
 * that same column was flattened to its current number. v2.1.1 additionally
 * reads getFormulas() and, for each untouched cell that carries a formula,
 * writes the formula string back (setValues interprets a leading "=" as a
 * formula), so the formula survives the seed. Changed cells still receive the
 * seeded value; untouched plain-value cells are unchanged; the write is still
 * skipped entirely when zero cells change. Narrow case (manual input columns
 * rarely hold formulas) but now airtight. No other change from v2.1.0.
 *
 * v2.1.0 CHANGES  (Plan v5.0 P6b / milestone M2 — input integrity layer;
 *                  ALL v2.0.1 logic carried verbatim, zero regressions)
 * --------------------------------------------------------------------------
 * The new Portfolio_Decision page (10_My_Portfolio.gs v1.5.0 ->
 * POST /sheet-rows/portfolio-actions -> core/analysis/portfolio_actions
 * v1.0.0) consumes Position Qty + Avg Cost straight off My_Portfolio. Bad or
 * missing manual inputs now surface as visible decisions: a non-numeric
 * Position Qty produces a BLOCK action; a missing Avg Cost produces a
 * missing_cost_basis alert with P&L = None. v2.1.0 adds the tooling to find
 * and fix those inputs at the SOURCE:
 *
 * 1. tfbAuditPortfolioInputs()  (menu) — read-only report combining:
 *      - CORRUPT-VALUE SCAN: every My_Portfolio row whose Position Qty,
 *        Avg Cost, or Target Weight % is non-blank but NOT numeric (catches
 *        the live CPI.JSE Avg Cost = "HOLD" left by the retired v1.x
 *        column-shift bug), plus negative Qty / Avg Cost values.
 *      - COVERAGE DIFF: cost-basis symbols absent from My_Portfolio (they
 *        will never seed or compute) and My_Portfolio symbols without a
 *        cost-basis row (no P&L in the decision layer until filled).
 *    Logged, alerted, and returned as a structured report.
 *
 * 2. tfbCleanCorruptManualInputs()  (menu) — targeted repair for caveat (a):
 *    lists the corrupt NUMERIC manual cells (Position Qty / Avg Cost /
 *    Target Weight % only — Buy Date is excluded because dates are not
 *    numbers), asks for explicit UI confirmation, then CLEARS exactly those
 *    cells (never touches a valid number, never touches engine columns) and
 *    flushes. A cleared cell is blank, so the next seed pass can fill it
 *    from _Portfolio_CostBasis and the engine simply ignores it meanwhile.
 *    Non-interactive contexts (no UI) get the report with cleared=0 instead
 *    of a silent destructive write.
 *
 * 3. Pure helpers pfClassifyManualValue_ / pfDiffSymbolSets_ back both
 *    entry points and are exec-tested off-platform.
 *
 * RECOMMENDED RUN ORDER for the decision layer (M2):
 *   fill _Portfolio_CostBasis -> tfbAuditPortfolioInputs (fix findings) ->
 *   refresh My_Portfolio (auto-seeds + engine computes 122 cols) ->
 *   refreshPortfolioDecision (10_My_Portfolio.gs v1.5.2).
 *
 * v2.0.1 CHANGES (two fixes, everything else carried verbatim from v2.0.0)
 * ------------------------------------------------------------------------
 * 1. [CRITICAL] SpreadsheetApp.flush() added at the end of
 *    seedPortfolioInputsFromCostBasis_, before it returns.
 *    WHY: Apps Script BUNDLES spreadsheet mutations and commits them lazily.
 *    10_My_Portfolio.gs calls this seeder immediately before firing the
 *    refresh HTTP request, and the BACKEND then reads My_Portfolio through
 *    the Sheets REST API — an EXTERNAL read that does not participate in the
 *    script's own read-your-writes consistency. Without an explicit flush,
 *    the seeded Position Qty / Avg Cost / Buy Date / Target Weight % values
 *    may not yet be committed server-side when the engine reads the sheet,
 *    producing intermittent stale weights that vanish on retry (the worst
 *    kind of bug to chase). The flush guarantees commit-before-fetch.
 *
 * 2. pfWriteColumnSparse_ now skips the setValues write-back entirely when
 *    zero cells changed. The v2.0.0 behavior rewrote the whole column block
 *    with its own read-back values even on a no-op pass — wasted write quota
 *    and, because getValues returns computed values, it would flatten any
 *    formula a user had placed in an untouched manual column. (v2.1.1 closes
 *    the remaining changed>0 case for formula cells; see the v2.1.1 block.)
 *
 * REMEDIATION CAVEATS (documented, by design — read before relying on this)
 * --------------------------------------------------------------------------
 * a. The seed OVERWRITES a My_Portfolio cell wherever the cost-basis row
 *    SUPPLIES a value, and leaves the cell alone wherever the cost-basis is
 *    blank. Consequence for the live CPI.JSE corruption (Avg Cost = "HOLD",
 *    caused by the retired v1.x column-shift bug): the corrupted cell is
 *    preserve-protected and this seeder cleans it ONLY if Buy Price for
 *    CPI.JSE is filled in _Portfolio_CostBasis. ONE-TIME ACTION: fill Buy
 *    Price for CPI.JSE in _Portfolio_CostBasis (preferred), or run the new
 *    tfbCleanCorruptManualInputs() (v2.1.0), or clear the cell manually.
 * b. The seeder never DELETES: removing a holding from _Portfolio_CostBasis
 *    leaves its last-seeded values on My_Portfolio (they are preserve-
 *    protected manual columns). Clear them manually if a holding is retired.
 *    tfbAuditPortfolioInputs() (v2.1.0) surfaces exactly these orphans.
 *
 * WHY v2.0.0 RETIRED THE OLD OVERLAY
 * ----------------------------------
 * v1.x wrote its OWN derived block onto My_Portfolio:
 *     Buy Price | Quantity | Cost Basis | Market Value | Unrealized P/L |
 *     P/L % | Target Weight % | Actual Weight % | Rebalance Action
 * As of data_engine_v2 v5.80.0 + schema_registry v2.14.0 + 00_Config.gs
 * v1.12.3, My_Portfolio is a 122-column contract in which the ENGINE owns the
 * decision math. The old overlay COLLIDED head-on with the engine:
 *   - "Unrealized P/L"      overwrote canonical col 80
 *   - "Target Weight %" /   overwrote the engine decision columns 117 / 118 /
 *     "Actual Weight %" /   120 with a DIFFERENT vocabulary
 *     "Rebalance Action"    (ON TARGET / OVERWEIGHT-trim / UNDERWEIGHT-add vs
 *                            the engine's ADD / HOLD / REDUCE / SELL)
 *   - Quantity / Cost Basis / Market Value / P/L % duplicated the engine's
 *     Position Qty / Position Cost / Position Value / Unrealized P/L % under
 *     new names, pushing the sheet past 122 and breaking width validation.
 * Running the old writer therefore CORRUPTED the 122 contract. v2.0.0 removed
 * the writer entirely.
 *
 * WHAT THIS MODULE DOES (the feed)
 * --------------------------------
 * The engine reads My_Portfolio directly (RowsReader external-rows path),
 * preserves the manual columns it finds (they are NOT in the live-overwrite
 * whitelist), recomputes the position math, and runs _compute_portfolio_fields
 * to fill Actual Weight % / Weight Gap / Rebalance Action / Investor Decision.
 * It can only do that when the MANUAL INPUTS are present on the sheet. So this
 * module keeps the separate "_Portfolio_CostBasis" sheet as the durable home
 * for your inputs and SEEDS them onto My_Portfolio's manual columns:
 *     _Portfolio_CostBasis        ->  My_Portfolio manual column
 *     ---------------------------     ----------------------------
 *     Quantity                    ->  Position Qty      (canonical col 75)
 *     Buy Price                   ->  Avg Cost          (canonical col 76)
 *     Buy Date                    ->  Buy Date          (decision col 116)
 *     Target Weight %             ->  Target Weight %   (decision col 117)
 * The engine then computes the weight/decision columns on its next refresh.
 *
 * The seed is SPARSE: it only overwrites a cell when the cost-basis row supplies
 * a value, and it never clears a value already on the sheet. The cost basis
 * itself lives in a separate sheet the engine never touches, so it is permanent.
 *
 * AUTOMATIC: 10_My_Portfolio.gs v1.4.0 calls seedPortfolioInputsFromCostBasis_
 * (guarded) BEFORE every My_Portfolio refresh, so once _Portfolio_CostBasis is
 * filled the weights stay current with no manual step. tfbSeedPortfolioInputs
 * is the manual menu entry point.
 *
 * USAGE:
 *   1. Run ensurePortfolioCostBasisSheet_ once (creates the _Portfolio_CostBasis
 *      tab), then fill Symbol / Buy Date / Buy Price / Quantity / Target Weight %
 *      for your real holdings.
 *   2. Refresh My_Portfolio (the seed runs automatically), or run
 *      tfbSeedPortfolioInputs manually and then refresh.
 *
 * This module does NOT modify 00_Config.gs, 05_Refresh.gs, or 10_My_Portfolio.gs.
 */

/* v2.5.1: suite-standard runtime version (header kept in lockstep). */
var PNL_VERSION = '2.5.1';

var PF_PORTFOLIO_SHEET   = 'My_Portfolio';
var PF_COSTBASIS_SHEET    = '_Portfolio_CostBasis';
var PF_HEADER_ROW         = 1;

/* Manual cost-basis sheet schema (your inputs). Never written onto My_Portfolio
 * verbatim — each field is mapped to its canonical / decision destination by
 * seedPortfolioInputsFromCostBasis_ below. */
var PF_COSTBASIS_HEADERS = ['Symbol', 'Buy Date', 'Buy Price', 'Quantity', 'Target Weight %'];

/* Destination manual-input columns on My_Portfolio, resolved by header at
 * seed time (robust to column order). Position Qty / Avg Cost are canonical;
 * Buy Date / Target Weight % exist only on the 122 schema. */
var PF_SEED_DESTINATION_HEADERS = ['Position Qty', 'Avg Cost', 'Buy Date', 'Target Weight %'];

/* v2.1.0: the NUMERIC manual columns audited / cleaned by the integrity
 * layer. Buy Date is deliberately excluded (dates are not numbers). */
var PF_NUMERIC_MANUAL_HEADERS = ['Position Qty', 'Avg Cost', 'Target Weight %'];

/* v2.2.0: bands for the cost-basis plausibility check. A holding's Buy Price
 * should sit within a sane multiple of its current price — you buy near, not
 * orders of magnitude away from, today's price. Outside [LOW, HIGH] the cost
 * basis is flagged for review; if SWAPPING Buy Price<->Quantity lands the ratio
 * back inside the band it is flagged specifically as a probable transposition
 * (the live BBD.US case: Buy Price 250 / Qty 4.08 with price 3.36 -> 74x out,
 * but 4.08/3.36 = 1.2x in). Conservative bounds keep a legitimate big mover
 * (e.g. a real 6x drawdown) reported as 'review', never mis-labeled a swap. */
var PF_COSTBASIS_RATIO_HIGH_ = 5;
var PF_COSTBASIS_RATIO_LOW_  = 0.2;

/* v2.3.0: identity (ghost-ticker) scan parameters. This DISCLOSURE mirrors the
 * backend portfolio_actions v1.0.4 _identity_unverifiable signature byte-for-
 * byte so the read-only audit and the engine BLOCK agree on one definition of
 * a ghost (the live 5023.SR case: Name merely repeats the Symbol, no valuation
 * anchor, reliability 24). A holding is a ghost only on a CONSERVATIVE AND of
 * three independent signals — name placeholder AND no valuation AND low
 * reliability — so a thinly-covered but real holding is never flagged. The
 * reliability floor matches the backend default (TFB_PF_IDENTITY_MIN_RELIABILITY
 * = 50). The needed columns are resolved case/space-insensitively against a few
 * candidate header names (the same alias style the engine uses), so the scan is
 * robust to the exact My_Portfolio header text. The audit only DISCLOSES; it
 * never edits a cell and never blocks — the backend owns the action. */
var PF_IDENTITY_MIN_RELIABILITY_ = 50;
var PF_IDENTITY_SYMBOL_HEADERS_  = ['Symbol', 'Ticker', 'Code'];
var PF_IDENTITY_NAME_HEADERS_    = ['Name', 'Company Name', 'Instrument Name',
                                    'Long Name'];
var PF_IDENTITY_REL_HEADERS_     = ['Forecast Reliability Score',
                                    'Reliability Score', 'Reliability'];
var PF_IDENTITY_TARGET_HEADERS_  = ['Target Price', 'Price Target',
                                    'Analyst Target'];
var PF_IDENTITY_INTRINSIC_HEADERS_ = ['Intrinsic Value', 'Fair Value',
                                      'Fair Price'];
var PF_IDENTITY_TP1_HEADERS_     = ['TP1 SAR', 'TP1', 'Take Profit 1'];
var PF_IDENTITY_TP2_HEADERS_     = ['TP2 SAR', 'TP2', 'Take Profit 2'];
var PF_IDENTITY_QTY_HEADERS_     = ['Position Qty', 'Quantity'];

/* ---- menu-friendly wrappers ------------------------------------------------- */

/*
 * v2.5.0 — feeder-preference shim for the public wrappers. When
 * 21_Portfolio_Ledger.gs is installed, its syncLedgerToPortfolio() OWNS the
 * My_Portfolio holdings block (ACTIVE lots only; upsert + prune + Position
 * Cost), and this module's sparse seeder is redundant write traffic on the
 * same cells — value-identical (pfReadCostBasisV2_ computes the same
 * weighted average) but pointless twice per run. The wrappers therefore
 * delegate to 21 when present and fall back to the legacy seed otherwise.
 * seedPortfolioInputsFromCostBasis_ itself stays UNGATED: it is the
 * documented fallback contract for 10_My_Portfolio.gs v1.5.9
 * (_myPortfolioLedgerSeed_) and for pre-21 workbooks. Never adds a throw
 * path beyond what each feeder already has.
 */
function pfPreferLedgerFeeder_() {
  if (typeof syncLedgerToPortfolio === 'function') {
    var res = syncLedgerToPortfolio() || { ok: true };
    res.source = '21_Portfolio_Ledger syncLedgerToPortfolio';
    return res;
  }
  var legacy = seedPortfolioInputsFromCostBasis_();
  legacy.source = '14_Portfolio_PnL seedPortfolioInputsFromCostBasis_';
  return legacy;
}

function tfbSeedPortfolioInputs() {
  /* v2.5.0: prefer the 21 ledger feeder when installed (see shim above). */
  var res = pfPreferLedgerFeeder_();
  try {
    SpreadsheetApp.getActive().toast(
      res.source === '21_Portfolio_Ledger syncLedgerToPortfolio'
        ? 'Ledger feeder ran (21_Portfolio_Ledger): ' + (res.note || 'done')
          + '. Run a My_Portfolio refresh to compute weights.'
        : 'Seeded ' + res.seededRows + ' holding(s) into My_Portfolio inputs. '
          + 'Run a My_Portfolio refresh to compute weights.',
      'TFB', 6
    );
  } catch (e) { /* toast unavailable in some contexts */ }
  return res;
}

/*
 * DEPRECATED (v2.0.0): the P/L + weight overlay was retired because it collided
 * with the engine-native 122 decision columns. This alias is kept so any stale
 * menu item or refresh-tail wiring that still calls tfbRefreshPortfolioPnL stays
 * functional — it now performs the SAFE Option-A action (seed manual inputs) and
 * NEVER writes the old derived block again.
 */
function tfbRefreshPortfolioPnL() {
  return tfbSeedPortfolioInputs();
}

/* ---- helpers ---------------------------------------------------------------- */

function pfNum_(v) {
  if (v === null || v === undefined || v === '') { return null; }
  if (typeof v === 'number') { return isNaN(v) ? null : v; }
  var s = ('' + v).replace(/[%,\s]/g, '');
  if (s === '') { return null; }
  var f = parseFloat(s);
  return isNaN(f) ? null : f;
}

function pfHeaderMap_(sh) {
  var map = {};
  var lastCol = sh.getLastColumn();
  if (lastCol < 1) { return map; }
  var hdr = sh.getRange(PF_HEADER_ROW, 1, 1, lastCol).getValues()[0];
  var i;
  for (i = 0; i < hdr.length; i++) {
    var key = ('' + hdr[i]).replace(/^\s+|\s+$/g, '');
    if (key !== '' && map[key] === undefined) { map[key] = i + 1; } /* 1-based */
  }
  return map;
}

function ensurePortfolioCostBasisSheet_() {
  var ss = SpreadsheetApp.getActive();
  var sh = ss.getSheetByName(PF_COSTBASIS_SHEET);
  if (sh === null) {
    sh = ss.insertSheet(PF_COSTBASIS_SHEET);
    sh.getRange(1, 1, 1, PF_COSTBASIS_HEADERS.length).setValues([PF_COSTBASIS_HEADERS]);
    sh.setFrozenRows(1);
  }
  return sh;
}

function readCostBasisMap_() {
  var sh = ensurePortfolioCostBasisSheet_();
  /* v2.5.0: 21_Portfolio_Ledger v2 layout detection FIRST. On the v2
   * investment ledger the header sits on ROW 4 ('Symbol' .. 'Holding Days');
   * rows 1-3 are title/status/legend, so the row-1 header map below finds no
   * 'Symbol' and this reader would return {} against the live ledger —
   * silently no-op'ing the seeder and blinding the audit's coverage +
   * plausibility scans. The v2 branch returns the exact v2.3.0 output shape,
   * so every consumer inherits ledger awareness with zero further change. */
  try {
    if (sh.getLastRow() >= 4 &&
        ('' + sh.getRange(4, 1).getValue()).replace(/^\s+|\s+$/g, '') ===
        'Symbol') {
      return pfReadCostBasisV2_(sh);
    }
  } catch (eV2) { /* fall through to the row-1 header-map path */ }
  var out = {};
  var lastRow = sh.getLastRow();
  if (lastRow < 2) { return out; }
  var map = pfHeaderMap_(sh);
  var cSym = map['Symbol'], cBuy = map['Buy Price'], cQty = map['Quantity'],
      cTw = map['Target Weight %'], cBd = map['Buy Date'],
      cSt = map['Status'];  /* v2.4.0: absent → undefined → all rows open */
  if (!cSym) { return out; }
  var width = sh.getLastColumn();
  var vals = sh.getRange(2, 1, lastRow - 1, width).getValues();
  var acc = {};   /* v2.4.0 lot accumulator: SYM -> {qty,wCost,wQty,...} */
  var r;
  for (r = 0; r < vals.length; r++) {
    var row = vals[r];
    var sym = ('' + row[cSym - 1]).replace(/^\s+|\s+$/g, '');
    if (sym === '') { continue; }
    if (cSt) {
      var st = ('' + (row[cSt - 1] === null || row[cSt - 1] === undefined ?
          '' : row[cSt - 1])).replace(/^\s+|\s+$/g, '').toUpperCase();
      if (st !== '' && st !== 'ACTIVE') { continue; }   /* closed lot */
    }
    var q = cQty ? pfNum_(row[cQty - 1]) : null;
    if (q === null || q <= 0) { continue; }
    var key = sym.toUpperCase();
    var a = acc[key];
    if (!a) {
      a = { qty: 0, wCost: 0, wQty: 0, targetW: null, buyDate: '' };
      acc[key] = a;
    }
    a.qty += q;
    var b = cBuy ? pfNum_(row[cBuy - 1]) : null;
    if (b !== null && b > 0) { a.wCost += b * q; a.wQty += q; }
    if (a.targetW === null && cTw) {
      var tw = pfNum_(row[cTw - 1]);
      if (tw !== null) { a.targetW = tw; }
    }
    if (cBd) {
      var bd = row[cBd - 1];
      if (bd !== '' && bd !== null && bd !== undefined) {
        var nd = (bd instanceof Date) ? bd : new Date(bd);
        var cd = (a.buyDate instanceof Date) ? a.buyDate :
            (a.buyDate ? new Date(a.buyDate) : null);
        if (!a.buyDate ||
            (!isNaN(nd.getTime()) && cd && !isNaN(cd.getTime()) &&
             nd.getTime() < cd.getTime())) {
          a.buyDate = bd;
        }
      }
    }
  }
  for (var k in acc) {
    if (!acc.hasOwnProperty(k)) { continue; }
    var v = acc[k];
    out[k] = {
      buyPrice: v.wQty > 0 ?
          Math.round((v.wCost / v.wQty) * 10000) / 10000 : null,
      qty:      v.qty,
      targetW:  v.targetW,
      buyDate:  v.buyDate
    };
  }
  return out;
}

/*
 * v2.5.0 — Read the 21_Portfolio_Ledger v2 investment-ledger layout
 * (title/status/legend rows 1-3, header row 4, data rows 5+; columns
 * A Symbol · D Status · E Buy Date · F Buy Price · G Shares · H Buy Fees).
 * ACTIVE lots ONLY — per the ledger feeder contract, My_Portfolio and the
 * decision layer see Active rows only; Inactive (closed) lots are frozen
 * history. Multiple active lots per symbol aggregate exactly like the
 * ledger's own feeder: qty = Σ shares, buyPrice = weighted average cost
 * INCLUDING buy fees, buyDate = earliest lot. Blank Status = Active (same
 * rule as the ledger and the v2.4.0 lot reader).
 *
 * Output shape is IDENTICAL to readCostBasisMap_ v2.3.0
 * ({buyPrice, qty, targetW, buyDate} per upper-cased symbol). targetW is
 * always null: the v2 ledger carries no Target Weight % column — that
 * input now lives only on My_Portfolio (preserve-protected manual column),
 * or seeds from a pre-migration v1 sheet.
 *
 * buyPrice is deliberately NOT rounded, so this reader, 21's
 * syncLedgerToPortfolio, and 10_My_Portfolio's _myPortfolioLedgerMap_
 * compute the IDENTICAL average — three surfaces, one number, so the two
 * feeders can never oscillate the Avg Cost cell between runs. (The v1 /
 * lot-ledger path below keeps its historical 4-dp rounding unchanged.)
 * Never throws on a per-row basis; skips rows without a positive
 * Shares × Buy Price.
 */
function pfReadCostBasisV2_(sh) {
  var out = {};
  var lastRow = sh.getLastRow();
  if (lastRow < 5) { return out; }
  var vals = sh.getRange(5, 1, lastRow - 4, 8).getValues();
  var acc = {};
  var r;
  for (r = 0; r < vals.length; r++) {
    var row = vals[r];
    var sym = ('' + (row[0] === null || row[0] === undefined ? '' : row[0]))
        .replace(/^\s+|\s+$/g, '');
    if (sym === '') { continue; }
    var st = ('' + (row[3] === null || row[3] === undefined ? '' : row[3]))
        .replace(/^\s+|\s+$/g, '').toUpperCase();
    if (st !== '' && st !== 'ACTIVE') { continue; }   /* Inactive = closed */
    var q = pfNum_(row[6]);   /* G Shares */
    var b = pfNum_(row[5]);   /* F Buy Price */
    if (q === null || q <= 0 || b === null || b <= 0) { continue; }
    var fee = pfNum_(row[7]); /* H Buy Fees */
    if (fee === null || fee < 0) { fee = 0; }
    var key = sym.toUpperCase();
    var a = acc[key];
    if (!a) { a = { qty: 0, cost: 0, buyDate: '' }; acc[key] = a; }
    a.qty += q;
    a.cost += q * b + fee;
    var bd = row[4];          /* E Buy Date */
    if (bd !== '' && bd !== null && bd !== undefined) {
      var nd = (bd instanceof Date) ? bd : new Date(bd);
      var cd = (a.buyDate instanceof Date) ? a.buyDate :
          (a.buyDate ? new Date(a.buyDate) : null);
      if (!a.buyDate ||
          (!isNaN(nd.getTime()) && cd && !isNaN(cd.getTime()) &&
           nd.getTime() < cd.getTime())) {
        a.buyDate = bd;
      }
    }
  }
  for (var k in acc) {
    if (!acc.hasOwnProperty(k)) { continue; }
    var v = acc[k];
    out[k] = {
      buyPrice: v.qty > 0 ? v.cost / v.qty : null,
      qty:      v.qty,
      targetW:  null,
      buyDate:  v.buyDate
    };
  }
  return out;
}

/*
 * v2.5.0 — classify the current _Portfolio_CostBasis layout for the audit
 * report. Returns:
 *   'v2_ledger'  — 21_Portfolio_Ledger investment ledger (header row 4)
 *   'lot_ledger' — row-1 header WITH a Status column
 *                  (20_Portfolio_Reconcile v2.0.0 format)
 *   'v1_seed'    — row-1 header, no Status column (original seed)
 *   'unknown'    — sheet present but no recognizable Symbol header
 *   'absent'     — sheet does not exist
 * Read-only; never creates the sheet. Never throws.
 */
function pfDetectCostBasisLayout_() {
  try {
    var sh = SpreadsheetApp.getActive().getSheetByName(PF_COSTBASIS_SHEET);
    if (sh === null) { return 'absent'; }
    if (sh.getLastRow() >= 4 &&
        ('' + sh.getRange(4, 1).getValue()).replace(/^\s+|\s+$/g, '') ===
        'Symbol') {
      return 'v2_ledger';
    }
    var map = pfHeaderMap_(sh);
    if (!map['Symbol']) { return 'unknown'; }
    return map['Status'] ? 'lot_ledger' : 'v1_seed';
  } catch (e) { return 'unknown'; }
}

/*
 * Sparse single-column write: replaces a cell only where newVals[i][0] is a
 * real value (not null/undefined); otherwise the existing sheet value is kept.
 * This is what makes the feed non-destructive — rows with no cost-basis entry
 * are left exactly as the user / engine left them. Returns the count changed.
 *
 * v2.0.1: when zero cells changed, the write-back is SKIPPED entirely. The
 * previous behavior rewrote the column with its own read-back values — wasted
 * write quota, and getValues returns computed values, so a no-op pass would
 * have flattened any formula a user had placed in an untouched manual column.
 *
 * v2.1.1: when at least one cell DOES change, the single block write-back now
 * preserves formulas in the UNTOUCHED cells of the same column. getValues()
 * returns a formula's computed value, so writing that array back would flatten
 * the formula; we additionally read getFormulas() and, for each untouched cell
 * that carries a formula, write the formula string back instead of its value
 * (setValues treats a leading "=" as a formula). Seeded cells get their value;
 * untouched plain cells are unchanged; untouched formula cells keep formulas.
 */
function pfWriteColumnSparse_(sh, startRow, col, newVals) {
  var n = newVals.length;
  if (n < 1) { return 0; }
  var rng = sh.getRange(startRow, col, n, 1);
  var cur = rng.getValues();
  var fml = rng.getFormulas();
  var changed = 0;
  var i;
  for (i = 0; i < n; i++) {
    var nv = newVals[i][0];
    if (nv !== null && nv !== undefined) {
      cur[i][0] = nv;
      changed = changed + 1;
    } else {
      /* untouched cell: if it carries a formula, write the formula string
       * back so the single block setValues does not flatten it to its
       * computed value (v2.1.1). Plain cells keep their getValues value. */
      var fv = fml[i][0];
      if (fv !== '' && fv !== null && fv !== undefined) {
        cur[i][0] = fv;
      }
    }
  }
  if (changed > 0) {
    rng.setValues(cur);
  }
  return changed;
}

/* ---- the feed --------------------------------------------------------------- */

/*
 * Copies the manual inputs from _Portfolio_CostBasis onto My_Portfolio's manual
 * columns, joined by Symbol. Writes only the destination columns that exist on
 * the sheet (so it is safe to run before the 122 widen is applied) and only the
 * cells the cost basis supplies (sparse). The engine reads these on its next
 * refresh and computes Actual Weight % / Weight Gap / Rebalance Action /
 * Investor Decision. Never throws on a per-row basis; raises only if the sheet
 * or its Symbol column is missing.
 *
 * v2.0.1: ends with SpreadsheetApp.flush() so the seeded values are COMMITTED
 * server-side before the caller (10_My_Portfolio.gs) fires the refresh request
 * and the backend reads the sheet through the Sheets REST API. See the v2.0.1
 * WHY block in the file header.
 */
function seedPortfolioInputsFromCostBasis_() {
  var ss = SpreadsheetApp.getActive();
  var sh = ss.getSheetByName(PF_PORTFOLIO_SHEET);
  if (sh === null) { throw new Error('Sheet not found: ' + PF_PORTFOLIO_SHEET); }

  var map = pfHeaderMap_(sh);
  var cSym = map['Symbol'];
  if (!cSym) { throw new Error('My_Portfolio has no "Symbol" column'); }

  var cQty = map['Position Qty'];
  var cAvg = map['Avg Cost'];
  var cBd  = map['Buy Date'];
  var cTw  = map['Target Weight %'];

  var missingDestinations = [];
  var k;
  for (k = 0; k < PF_SEED_DESTINATION_HEADERS.length; k++) {
    if (map[PF_SEED_DESTINATION_HEADERS[k]] === undefined) {
      missingDestinations.push(PF_SEED_DESTINATION_HEADERS[k]);
    }
  }

  var lastRow = sh.getLastRow();
  if (lastRow < PF_HEADER_ROW + 1) {
    return {
      ok: true,
      pageName: PF_PORTFOLIO_SHEET,
      seededRows: 0,
      matchedSymbols: [],
      missingDestinations: missingDestinations,
      costBasisSymbols: []
    };
  }
  var nRows = lastRow - PF_HEADER_ROW;

  var cb = readCostBasisMap_();
  var syms = sh.getRange(PF_HEADER_ROW + 1, cSym, nRows, 1).getValues();

  var valQty = [], valAvg = [], valBd = [], valTw = [];
  var matched = [];
  var i;
  for (i = 0; i < nRows; i++) {
    var sym = ('' + syms[i][0]).replace(/^\s+|\s+$/g, '').toUpperCase();
    var info = (sym !== '') ? (cb[sym] || null) : null;
    if (info) { matched.push(sym); }

    valQty.push([(info && info.qty !== null && info.qty !== undefined) ? info.qty : null]);
    valAvg.push([(info && info.buyPrice !== null && info.buyPrice !== undefined) ? info.buyPrice : null]);
    valBd.push([(info && info.buyDate !== '' && info.buyDate !== null && info.buyDate !== undefined) ? info.buyDate : null]);
    valTw.push([(info && info.targetW !== null && info.targetW !== undefined) ? info.targetW : null]);
  }

  var changed = 0;
  if (cQty) { changed = changed + pfWriteColumnSparse_(sh, PF_HEADER_ROW + 1, cQty, valQty); }
  if (cAvg) { changed = changed + pfWriteColumnSparse_(sh, PF_HEADER_ROW + 1, cAvg, valAvg); }
  if (cBd)  { changed = changed + pfWriteColumnSparse_(sh, PF_HEADER_ROW + 1, cBd,  valBd); }
  if (cTw)  { changed = changed + pfWriteColumnSparse_(sh, PF_HEADER_ROW + 1, cTw,  valTw); }

  /* v2.0.1: commit the seeded values server-side BEFORE the caller fires the
   * refresh request. The backend reads My_Portfolio via the Sheets REST API —
   * an external read that does not see this script's uncommitted write bundle.
   * Without this flush, the engine can intermittently read pre-seed values. */
  SpreadsheetApp.flush();

  return {
    ok: true,
    pageName: PF_PORTFOLIO_SHEET,
    seededRows: matched.length,
    cellsChanged: changed,
    matchedSymbols: matched,
    missingDestinations: missingDestinations,
    costBasisSymbols: objectKeysEs5_(cb)
  };
}

function objectKeysEs5_(obj) {
  var out = [];
  var k;
  for (k in obj) {
    if (Object.prototype.hasOwnProperty.call(obj, k)) { out.push(k); }
  }
  return out;
}

/* =========================================================================
 * v2.1.0 — INPUT INTEGRITY LAYER (Plan v5.0 P6b / M2)
 * Read-only audit + targeted repair for the manual inputs the decision
 * layer consumes. Logger tag [PF-AUDIT v2.1.0].
 * ========================================================================= */

/*
 * Pure: classify one manual-cell value for a NUMERIC manual column.
 * Returns 'blank' | 'numeric' | 'negative' | 'corrupt'.
 *   blank    — empty / null (fine: seeder may fill, engine ignores)
 *   numeric  — parses to a finite number >= 0
 *   negative — parses numeric but < 0 (a position cannot be negative here)
 *   corrupt  — non-blank, does not parse (e.g. the CPI.JSE "HOLD" artifact)
 */
function pfClassifyManualValue_(v) {
  if (v === null || v === undefined || ('' + v).replace(/^\s+|\s+$/g, '') === '') {
    return 'blank';
  }
  var n = pfNum_(v);
  if (n === null) { return 'corrupt'; }
  return n < 0 ? 'negative' : 'numeric';
}

/*
 * Pure: symmetric diff of two symbol lists (arrays of strings, any case).
 * Returns { onlyInA: [...], onlyInB: [...], inBoth: n } with symbols
 * uppercased and de-duplicated.
 */
function pfDiffSymbolSets_(a, b) {
  var setA = {}, setB = {};
  var i;
  for (i = 0; i < (a || []).length; i++) {
    var sa = ('' + a[i]).replace(/^\s+|\s+$/g, '').toUpperCase();
    if (sa) { setA[sa] = true; }
  }
  for (i = 0; i < (b || []).length; i++) {
    var sb = ('' + b[i]).replace(/^\s+|\s+$/g, '').toUpperCase();
    if (sb) { setB[sb] = true; }
  }
  var onlyA = [], onlyB = [], both = 0;
  var k;
  for (k in setA) {
    if (Object.prototype.hasOwnProperty.call(setA, k)) {
      if (setB[k]) { both = both + 1; } else { onlyA.push(k); }
    }
  }
  for (k in setB) {
    if (Object.prototype.hasOwnProperty.call(setB, k)) {
      if (!setA[k]) { onlyB.push(k); }
    }
  }
  onlyA.sort();
  onlyB.sort();
  return { onlyInA: onlyA, onlyInB: onlyB, inBoth: both };
}

/*
 * Scan My_Portfolio's numeric manual columns for corrupt / negative values.
 * Read-only. Returns { ok, findings: [{symbol,row,column,value,kind}],
 * scannedRows, columnsPresent }.
 */
function pfScanManualInputIntegrity_() {
  var ss = SpreadsheetApp.getActive();
  var sh = ss.getSheetByName(PF_PORTFOLIO_SHEET);
  if (sh === null) {
    return { ok: false, message: 'Sheet not found: ' + PF_PORTFOLIO_SHEET,
             findings: [], scannedRows: 0, columnsPresent: [] };
  }
  var map = pfHeaderMap_(sh);
  var cSym = map['Symbol'];
  if (!cSym) {
    return { ok: false, message: 'My_Portfolio has no "Symbol" column',
             findings: [], scannedRows: 0, columnsPresent: [] };
  }
  var lastRow = sh.getLastRow();
  if (lastRow < PF_HEADER_ROW + 1) {
    return { ok: true, findings: [], scannedRows: 0,
             columnsPresent: [], message: 'No data rows' };
  }
  var cols = [];
  var c;
  for (c = 0; c < PF_NUMERIC_MANUAL_HEADERS.length; c++) {
    var name = PF_NUMERIC_MANUAL_HEADERS[c];
    if (map[name]) { cols.push({ name: name, col: map[name] }); }
  }
  var nRows = lastRow - PF_HEADER_ROW;
  var width = sh.getLastColumn();
  var vals = sh.getRange(PF_HEADER_ROW + 1, 1, nRows, width).getValues();
  var findings = [];
  var r;
  for (r = 0; r < nRows; r++) {
    var sym = ('' + vals[r][cSym - 1]).replace(/^\s+|\s+$/g, '');
    if (sym === '') { continue; }
    var j;
    for (j = 0; j < cols.length; j++) {
      var v = vals[r][cols[j].col - 1];
      var kind = pfClassifyManualValue_(v);
      if (kind === 'corrupt' || kind === 'negative') {
        findings.push({
          symbol: sym,
          row: PF_HEADER_ROW + 1 + r,
          column: cols[j].name,
          col: cols[j].col,
          value: v,
          kind: kind
        });
      }
    }
  }
  var present = [];
  for (c = 0; c < cols.length; c++) { present.push(cols[c].name); }
  return { ok: true, findings: findings, scannedRows: nRows,
           columnsPresent: present };
}

/*
 * v2.2.0 — Pure: classify a cost-basis row's Buy Price plausibility against the
 * live Current Price. Returns { kind, ratio, swapRatio } where kind is:
 *   'unknown'        — Buy Price or Current Price missing / non-positive
 *                      (cannot assess; never becomes a finding)
 *   'ok'             — Buy Price within [LOW, HIGH] x Current Price
 *   'probable_swap'  — Buy Price OUT of band, but Quantity / Current Price IS
 *                      in band (swapping Buy Price<->Quantity fixes it) -> the
 *                      transposition signature (the live BBD.US case)
 *   'implausible'    — Buy Price out of band and the swap does not fix it
 *                      (a genuine outlier worth a human glance)
 * ratio = buyPrice/currentPrice; swapRatio = qty/currentPrice (null when no
 * usable qty). Parses every input through pfNum_ so "1,234" / "12%" are handled.
 */
function pfClassifyCostBasisPlausibility_(buyPrice, qty, currentPrice) {
  var bp = pfNum_(buyPrice);
  var cp = pfNum_(currentPrice);
  var q  = pfNum_(qty);
  if (bp === null || bp <= 0 || cp === null || cp <= 0) {
    return { kind: 'unknown', ratio: null, swapRatio: null };
  }
  var ratio = bp / cp;
  if (ratio >= PF_COSTBASIS_RATIO_LOW_ && ratio <= PF_COSTBASIS_RATIO_HIGH_) {
    return { kind: 'ok', ratio: ratio, swapRatio: null };
  }
  var swapRatio = (q !== null && q > 0) ? (q / cp) : null;
  var swapInBand = (swapRatio !== null
                    && swapRatio >= PF_COSTBASIS_RATIO_LOW_
                    && swapRatio <= PF_COSTBASIS_RATIO_HIGH_);
  if (swapInBand) {
    return { kind: 'probable_swap', ratio: ratio, swapRatio: swapRatio };
  }
  return { kind: 'implausible', ratio: ratio, swapRatio: swapRatio };
}

/*
 * v2.2.0 — Read My_Portfolio's Current Price per symbol (uppercased). Returns
 * { SYM: number }; symbols with a blank / non-numeric price are omitted. This
 * is the live price the plausibility scan compares each Buy Price against.
 * Read-only; returns {} if the sheet or its Symbol / Current Price columns are
 * missing (the scan then simply reports those rows as 'unknown').
 */
function pfReadPortfolioCurrentPriceMap_() {
  var out = {};
  var ss = SpreadsheetApp.getActive();
  var sh = ss.getSheetByName(PF_PORTFOLIO_SHEET);
  if (sh === null) { return out; }
  var map = pfHeaderMap_(sh);
  var cSym = map['Symbol'];
  var cPrice = map['Current Price'];
  if (!cSym || !cPrice) { return out; }
  var lastRow = sh.getLastRow();
  if (lastRow < PF_HEADER_ROW + 1) { return out; }
  var nRows = lastRow - PF_HEADER_ROW;
  var width = sh.getLastColumn();
  var vals = sh.getRange(PF_HEADER_ROW + 1, 1, nRows, width).getValues();
  var r;
  for (r = 0; r < nRows; r++) {
    var sym = ('' + vals[r][cSym - 1]).replace(/^\s+|\s+$/g, '').toUpperCase();
    if (sym === '') { continue; }
    var p = pfNum_(vals[r][cPrice - 1]);
    if (p !== null && map[sym] === undefined) { /* first price wins */ }
    if (p !== null) { out[sym] = p; }
  }
  return out;
}

/*
 * v2.2.0 — Scan _Portfolio_CostBasis for implausible Buy Price entries
 * (including probable Buy Price<->Quantity transpositions) by comparing each
 * row's Buy Price to the live My_Portfolio Current Price. Read-only. Returns
 *   { ok, findings: [{symbol,buyPrice,qty,currentPrice,ratio,swapRatio,kind}],
 *     scannedRows, pricedSymbols, unpriced: [...] }.
 * Only 'implausible' and 'probable_swap' rows become findings; 'ok' and
 * 'unknown' (no live price to compare against) are silent. Self-contained
 * (reads cost basis + prices itself) so the audit just calls it.
 */
function pfScanCostBasisPlausibility_() {
  var cb = readCostBasisMap_();
  var priceMap = pfReadPortfolioCurrentPriceMap_();
  var findings = [];
  var unpriced = [];
  var scanned = 0;
  var sym;
  for (sym in cb) {
    if (!Object.prototype.hasOwnProperty.call(cb, sym)) { continue; }
    scanned = scanned + 1;
    var info = cb[sym];
    var cp = (priceMap[sym] !== undefined) ? priceMap[sym] : null;
    if (cp === null) { unpriced.push(sym); }
    var verdict = pfClassifyCostBasisPlausibility_(info.buyPrice, info.qty, cp);
    if (verdict.kind === 'probable_swap' || verdict.kind === 'implausible') {
      findings.push({
        symbol: sym,
        buyPrice: info.buyPrice,
        qty: info.qty,
        currentPrice: cp,
        ratio: verdict.ratio,
        swapRatio: verdict.swapRatio,
        kind: verdict.kind
      });
    }
  }
  findings.sort(function (a, b) {
    if (a.symbol < b.symbol) { return -1; }
    if (a.symbol > b.symbol) { return 1; }
    return 0;
  });
  unpriced.sort();
  return {
    ok: true,
    findings: findings,
    scannedRows: scanned,
    pricedSymbols: objectKeysEs5_(priceMap).length,
    unpriced: unpriced
  };
}

/*
 * v2.3.0 — Lowercase + strip non-alphanumerics. Mirrors the backend
 * opportunity_builder._norm_token so the name<->symbol comparison and the
 * header-candidate resolution match the engine exactly.
 */
function pfNormToken_(s) {
  return ('' + (s === null || s === undefined ? '' : s))
      .toLowerCase().replace(/[^a-z0-9]/g, '');
}

/*
 * v2.3.0 — Build {normToken(header): 1-based col} for a sheet, so a needed
 * column can be resolved by any of several candidate header names regardless
 * of case / spacing / punctuation. First occurrence of a token wins.
 */
function pfNormHeaderMap_(sh) {
  var raw = pfHeaderMap_(sh);
  var out = {};
  var k;
  for (k in raw) {
    if (Object.prototype.hasOwnProperty.call(raw, k)) {
      var t = pfNormToken_(k);
      if (t !== '' && out[t] === undefined) { out[t] = raw[k]; }
    }
  }
  return out;
}

/*
 * v2.3.0 — Resolve the first candidate header present in a normalized header
 * map; returns the 1-based column or null. 'candidates' is an array of human
 * header strings (e.g. ['Target Price', 'Price Target']).
 */
function pfResolveByCandidates_(normMap, candidates) {
  var i;
  for (i = 0; i < candidates.length; i++) {
    var t = pfNormToken_(candidates[i]);
    if (normMap[t] !== undefined) { return normMap[t]; }
  }
  return null;
}

/*
 * v2.3.0 — Pure: classify one holding's IDENTITY. Returns 'ok' | 'ghost'.
 * Mirrors the backend portfolio_actions v1.0.4 _identity_unverifiable: a ghost
 * is the conservative AND of three INDEPENDENT signals, so failing ANY one
 * makes it 'ok' (a real holding is never flagged):
 *   1. identity placeholder — normName is blank OR equals normSym.
 *      (The engine substitutes Symbol for a blank Name upstream, so a blank
 *       name surfaces here as normName === normSym; the explicit blank check
 *       keeps the rule correct if a sheet ever carries a literally empty name.)
 *   2. no valuation anchor  — hasValuation is false (no positive target /
 *      intrinsic / TP1 / TP2 found on the row).
 *   3. low engine trust     — reliability is null OR < PF_IDENTITY_MIN_RELIABILITY_.
 * 'reliability' is a number or null; 'hasValuation' a boolean.
 */
function pfClassifyIdentity_(normName, normSym, hasValuation, reliability) {
  var placeholder = (normName === '' || normName === normSym);
  if (!placeholder) { return 'ok'; }
  if (hasValuation) { return 'ok'; }
  if (reliability !== null && reliability >= PF_IDENTITY_MIN_RELIABILITY_) {
    return 'ok';
  }
  return 'ghost';
}

/*
 * v2.3.0 — Scan My_Portfolio for ghost-ticker holdings (unverifiable identity)
 * by reading Name + reliability + valuation off the sheet and applying
 * pfClassifyIdentity_. Read-only; never writes. Returns
 *   { ok, findings: [{symbol,name,reliability,qty,hasValuation}],
 *     scannedRows, columnsUsed:{name,reliability,valuation},
 *     message? }.
 * Conservative degradation: the scan needs a Name column AND at least one
 * valuation-type column (target / intrinsic / TP1 / TP2) to assess signals 1
 * and 2 honestly; if either is absent it returns ok=true with an empty finding
 * list and a message saying the scan was skipped (the backend BLOCK still
 * applies — this surface simply cannot add a disclosure it cannot substantiate,
 * which is the honest choice over guessing). 'ghost' rows are the only
 * findings; everything verifiable stays silent.
 */
function pfScanGhostIdentity_() {
  var ss = SpreadsheetApp.getActive();
  var sh = ss.getSheetByName(PF_PORTFOLIO_SHEET);
  if (sh === null) {
    return { ok: false, message: 'Sheet not found: ' + PF_PORTFOLIO_SHEET,
             findings: [], scannedRows: 0,
             columnsUsed: { name: false, reliability: false,
                            valuation: false } };
  }
  var nmap = pfNormHeaderMap_(sh);
  var cSym = pfResolveByCandidates_(nmap, PF_IDENTITY_SYMBOL_HEADERS_);
  if (!cSym) {
    return { ok: false, message: 'My_Portfolio has no Symbol column',
             findings: [], scannedRows: 0,
             columnsUsed: { name: false, reliability: false,
                            valuation: false } };
  }
  var cName = pfResolveByCandidates_(nmap, PF_IDENTITY_NAME_HEADERS_);
  var cRel  = pfResolveByCandidates_(nmap, PF_IDENTITY_REL_HEADERS_);
  var cTgt  = pfResolveByCandidates_(nmap, PF_IDENTITY_TARGET_HEADERS_);
  var cIv   = pfResolveByCandidates_(nmap, PF_IDENTITY_INTRINSIC_HEADERS_);
  var cTp1  = pfResolveByCandidates_(nmap, PF_IDENTITY_TP1_HEADERS_);
  var cTp2  = pfResolveByCandidates_(nmap, PF_IDENTITY_TP2_HEADERS_);
  var cQty  = pfResolveByCandidates_(nmap, PF_IDENTITY_QTY_HEADERS_);

  var hasValCol = (cTgt || cIv || cTp1 || cTp2) ? true : false;
  var columnsUsed = { name: cName ? true : false,
                      reliability: cRel ? true : false,
                      valuation: hasValCol };
  if (!cName || !hasValCol) {
    return { ok: true, findings: [], scannedRows: 0, columnsUsed: columnsUsed,
             message: 'Identity scan skipped — '
               + (!cName ? 'no Name column' : 'no valuation column')
               + ' found on My_Portfolio (cannot substantiate a ghost '
               + 'disclosure; the backend identity gate still applies).' };
  }

  var lastRow = sh.getLastRow();
  if (lastRow < PF_HEADER_ROW + 1) {
    return { ok: true, findings: [], scannedRows: 0, columnsUsed: columnsUsed };
  }
  var nRows = lastRow - PF_HEADER_ROW;
  var width = sh.getLastColumn();
  var vals = sh.getRange(PF_HEADER_ROW + 1, 1, nRows, width).getValues();
  var findings = [];
  var scanned = 0;
  var r;
  for (r = 0; r < nRows; r++) {
    var symRaw = vals[r][cSym - 1];
    var sym = ('' + (symRaw === null || symRaw === undefined ? '' : symRaw))
        .replace(/^\s+|\s+$/g, '');
    if (sym === '') { continue; }
    scanned = scanned + 1;
    var nameRaw = vals[r][cName - 1];
    var rel = cRel ? pfNum_(vals[r][cRel - 1]) : null;
    var tgt = cTgt ? pfNum_(vals[r][cTgt - 1]) : null;
    var iv  = cIv  ? pfNum_(vals[r][cIv - 1])  : null;
    var tp1 = cTp1 ? pfNum_(vals[r][cTp1 - 1]) : null;
    var tp2 = cTp2 ? pfNum_(vals[r][cTp2 - 1]) : null;
    var qty = cQty ? pfNum_(vals[r][cQty - 1]) : null;
    var hasValuation = ((tgt !== null && tgt > 0) || (iv !== null && iv > 0)
                        || (tp1 !== null && tp1 > 0)
                        || (tp2 !== null && tp2 > 0));
    var verdict = pfClassifyIdentity_(pfNormToken_(nameRaw),
                                      pfNormToken_(sym), hasValuation, rel);
    if (verdict === 'ghost') {
      findings.push({
        symbol: sym,
        name: ('' + (nameRaw === null || nameRaw === undefined ? '' : nameRaw))
            .replace(/^\s+|\s+$/g, ''),
        reliability: rel,
        qty: qty,
        hasValuation: hasValuation
      });
    }
  }
  findings.sort(function (a, b) {
    if (a.symbol < b.symbol) { return -1; }
    if (a.symbol > b.symbol) { return 1; }
    return 0;
  });
  return { ok: true, findings: findings, scannedRows: scanned,
           columnsUsed: columnsUsed };
}

/*
 * v2.1.0 menu entry — read-only combined report:
 * corrupt-value scan + cost-basis <-> My_Portfolio symbol coverage diff.
 * Surfaces exactly what would BLOCK or degrade the Portfolio_Decision page.
 */
function tfbAuditPortfolioInputs() {
  var scan = pfScanManualInputIntegrity_();

  var cb = readCostBasisMap_();
  var cbSymbols = objectKeysEs5_(cb);
  var mpSymbols = [];
  try {
    var ss = SpreadsheetApp.getActive();
    var sh = ss.getSheetByName(PF_PORTFOLIO_SHEET);
    if (sh !== null) {
      var map = pfHeaderMap_(sh);
      var cSym = map['Symbol'];
      var lastRow = sh.getLastRow();
      if (cSym && lastRow > PF_HEADER_ROW) {
        var syms = sh.getRange(PF_HEADER_ROW + 1, cSym,
                               lastRow - PF_HEADER_ROW, 1).getValues();
        var i;
        for (i = 0; i < syms.length; i++) {
          var s = ('' + syms[i][0]).replace(/^\s+|\s+$/g, '');
          if (s !== '') { mpSymbols.push(s); }
        }
      }
    }
  } catch (e) { /* report continues with what we have */ }

  var diff = pfDiffSymbolSets_(cbSymbols, mpSymbols);
  var plaus = pfScanCostBasisPlausibility_();
  var ghost = pfScanGhostIdentity_();

  var lines = [];
  lines.push('[PF-AUDIT v' + PNL_VERSION + '] Portfolio input audit');
  /* v2.5.0: layout + feeder-ownership disclosure, so the operator can see at
   * a glance WHICH ledger generation the readers parsed and WHO owns the
   * My_Portfolio seed path in this workbook. */
  var layout = pfDetectCostBasisLayout_();
  lines.push('Cost-basis layout: ' + layout
             + (layout === 'v2_ledger'
                 ? ' (21_Portfolio_Ledger; ACTIVE lots only; Target Weight %'
                   + ' lives on My_Portfolio, not in the ledger)'
                 : ''));
  lines.push('Seed-path owner: '
             + (typeof syncLedgerToPortfolio === 'function'
                 ? '21_Portfolio_Ledger syncLedgerToPortfolio (this module'
                   + '\'s seeder is fallback only)'
                 : '14_Portfolio_PnL seedPortfolioInputsFromCostBasis_'));
  lines.push('Corrupt/negative manual cells: ' + scan.findings.length +
             ' (scanned ' + scan.scannedRows + ' rows; columns: ' +
             scan.columnsPresent.join(', ') + ')');
  var f;
  for (f = 0; f < scan.findings.length && f < 15; f++) {
    var fd = scan.findings[f];
    lines.push('  - ' + fd.symbol + ' R' + fd.row + ' [' + fd.column + '] = "'
               + fd.value + '" (' + fd.kind + ')');
  }
  if (scan.findings.length > 15) {
    lines.push('  ...(+' + (scan.findings.length - 15) + ' more)');
  }
  lines.push('Cost-basis symbols NOT on My_Portfolio (will never seed): '
             + (diff.onlyInA.length ? diff.onlyInA.join(', ') : 'none'));
  lines.push('My_Portfolio symbols WITHOUT cost-basis (no P&L in decision '
             + 'layer): ' + (diff.onlyInB.length ? diff.onlyInB.join(', ')
                                                 : 'none'));
  lines.push('Symbols covered in both: ' + diff.inBoth);
  lines.push('Implausible cost basis (Buy Price vs Current Price): '
             + plaus.findings.length
             + (plaus.unpriced.length
                 ? ' (' + plaus.unpriced.length
                   + ' symbol(s) had no live price to check)'
                 : ''));
  var p;
  for (p = 0; p < plaus.findings.length && p < 15; p++) {
    var pd = plaus.findings[p];
    if (pd.kind === 'probable_swap') {
      lines.push('  - ' + pd.symbol + ': Buy Price ' + pd.buyPrice
                 + ' vs price ' + pd.currentPrice + ' = '
                 + (Math.round(pd.ratio * 10) / 10) + 'x  -> LIKELY Buy '
                 + 'Price<->Quantity SWAP (Qty ' + pd.qty + ' -> '
                 + (Math.round(pd.swapRatio * 10) / 10) + 'x if swapped)');
    } else {
      lines.push('  - ' + pd.symbol + ': Buy Price ' + pd.buyPrice
                 + ' vs price ' + pd.currentPrice + ' = '
                 + (Math.round(pd.ratio * 10) / 10) + 'x  -> REVIEW (outside '
                 + PF_COSTBASIS_RATIO_LOW_ + 'x-' + PF_COSTBASIS_RATIO_HIGH_
                 + 'x band)');
    }
  }
  if (plaus.findings.length > 15) {
    lines.push('  ...(+' + (plaus.findings.length - 15) + ' more)');
  }
  if (plaus.findings.length) {
    lines.push('Fix swaps in _Portfolio_CostBasis (swap the Buy Price and '
               + 'Quantity cells for the flagged symbol), then refresh '
               + 'My_Portfolio.');
  }
  if (ghost.ok && ghost.message) {
    lines.push('Ghost-ticker identity scan: ' + ghost.message);
  } else {
    lines.push('Ghost-ticker holdings (unverifiable identity): '
               + ghost.findings.length
               + ' (scanned ' + ghost.scannedRows + ' rows)');
  }
  var g;
  for (g = 0; g < ghost.findings.length && g < 15; g++) {
    var gd = ghost.findings[g];
    lines.push('  - ' + gd.symbol + ': name "' + gd.name + '" mirrors the '
               + 'symbol, no valuation reference, reliability '
               + (gd.reliability === null ? 'n/a' : gd.reliability)
               + (gd.qty !== null && gd.qty > 0
                   ? ' (held ' + gd.qty + ' sh)' : '')
               + '  -> GHOST TICKER, verify identity');
  }
  if (ghost.findings.length > 15) {
    lines.push('  ...(+' + (ghost.findings.length - 15) + ' more)');
  }
  if (ghost.findings.length) {
    lines.push('Fix: confirm the instrument identity (correct Name + '
               + 'fundamentals) for the flagged symbol(s), or remove the '
               + 'holding. The backend identity gate '
               + '(TFB_PF_IDENTITY_GATE=1) BLOCKs these from a confident '
               + 'action until resolved.');
  }
  if (scan.findings.length) {
    lines.push('Fix: fill the value in _Portfolio_CostBasis and refresh '
               + '(seed overwrites), or run tfbCleanCorruptManualInputs().');
  }

  var msg = lines.join('\n');
  Logger.log(msg);
  try { SpreadsheetApp.getUi().alert(msg); } catch (e2) {}

  return {
    ok: scan.ok && scan.findings.length === 0 && diff.onlyInA.length === 0
        && plaus.findings.length === 0 && ghost.findings.length === 0,
    scan: scan,
    coverage: diff,
    plausibility: plaus,
    identity: ghost,
    costBasisSymbols: cbSymbols,
    portfolioSymbolCount: mpSymbols.length,
    report: msg
  };
}

/*
 * v2.1.0 menu entry — targeted repair for caveat (a). Clears ONLY the cells
 * the scan classified corrupt or negative in the numeric manual columns
 * (Position Qty / Avg Cost / Target Weight %). Valid numbers, Buy Date, and
 * every engine-owned column are untouched. Requires explicit UI confirmation;
 * in non-interactive contexts it returns the findings with cleared=0 instead
 * of writing. Ends with flush() (same commit-before-fetch rationale as the
 * seeder).
 */
function tfbCleanCorruptManualInputs() {
  var scan = pfScanManualInputIntegrity_();
  if (!scan.ok) { return { ok: false, message: scan.message, cleared: 0 }; }
  if (!scan.findings.length) {
    try {
      SpreadsheetApp.getActive().toast('No corrupt manual inputs found.',
                                       'TFB', 5);
    } catch (e0) {}
    return { ok: true, cleared: 0, findings: [] };
  }

  var preview = [];
  var i;
  for (i = 0; i < scan.findings.length && i < 15; i++) {
    var fd = scan.findings[i];
    preview.push(fd.symbol + ' R' + fd.row + ' [' + fd.column + '] = "'
                 + fd.value + '"');
  }
  var confirmed = false;
  try {
    var ui = SpreadsheetApp.getUi();
    var resp = ui.alert(
      'Clear corrupt manual inputs?',
      'These ' + scan.findings.length + ' cell(s) will be CLEARED (blank), '
      + 'so the cost-basis seed can refill them:\n\n'
      + preview.join('\n')
      + (scan.findings.length > 15
          ? '\n...(+' + (scan.findings.length - 15) + ' more)' : '')
      + '\n\nValid numbers and Buy Date are never touched. Proceed?',
      ui.ButtonSet.YES_NO
    );
    confirmed = (resp === ui.Button.YES);
  } catch (e1) {
    /* No UI (trigger/API context): never clear silently. */
    Logger.log('[PF-AUDIT v' + PNL_VERSION + '] clean skipped — no UI for confirmation; '
               + scan.findings.length + ' finding(s) reported only.');
    return { ok: true, cleared: 0, skipped: 'no_ui_confirmation',
             findings: scan.findings };
  }
  if (!confirmed) {
    return { ok: true, cleared: 0, skipped: 'user_declined',
             findings: scan.findings };
  }

  var ss = SpreadsheetApp.getActive();
  var sh = ss.getSheetByName(PF_PORTFOLIO_SHEET);
  var cleared = 0;
  for (i = 0; i < scan.findings.length; i++) {
    var f2 = scan.findings[i];
    sh.getRange(f2.row, f2.col).clearContent();
    cleared = cleared + 1;
  }
  SpreadsheetApp.flush();

  Logger.log('[PF-AUDIT v' + PNL_VERSION + '] cleared ' + cleared
             + ' corrupt manual cell(s).');
  try {
    SpreadsheetApp.getActive().toast(
      'Cleared ' + cleared + ' corrupt cell(s). Fill _Portfolio_CostBasis '
      + 'and refresh My_Portfolio to re-seed.', 'TFB', 8);
  } catch (e2) {}

  return { ok: true, cleared: cleared, findings: scan.findings };
}

/*
 * WIRING (optional):
 *   - Custom menu: in your existing onOpen (likely 01_Menu.gs), add:
 *         menu.addItem('Seed Portfolio Inputs', 'tfbSeedPortfolioInputs');
 *         menu.addItem('Audit Portfolio Inputs', 'tfbAuditPortfolioInputs');
 *         menu.addItem('Clean Corrupt Inputs', 'tfbCleanCorruptManualInputs');
 *     Do NOT add a second onOpen here — it would clash with the existing one.
 *   - Auto: 10_My_Portfolio.gs v1.4.0+ already calls the seeder before every
 *     My_Portfolio refresh, so no refresh-tail wiring is required. The retired
 *     output writer is gone; nothing in this module writes engine-owned columns.
 */