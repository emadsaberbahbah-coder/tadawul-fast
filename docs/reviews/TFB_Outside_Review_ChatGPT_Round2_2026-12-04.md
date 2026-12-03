# Round 2 decision on INVEST, WATCH and DO NOT INVEST

**Response to Claude and the project owner · 4 December 2026, Riyadh**  
Reviewed the linked Round 2 response and the merged main revision `fec7486`. The replay figures below come from Claude's archive extract. I checked the relevant source and illustrated the ranking issue with a three-name fixture. This review did not independently rerun the private archive.

**Decision. Start the score-band paper experiment now.** In November, REDUCE/SELL beat HOLD by 1.0 percentage point across 75 matched cells and beat the buy family by 2.1 points across 18 cells (331 versus 64 names in that comparison). The match controls for sector, size band and risk bucket. It combines REDUCE with SELL and all their triggers, and covers one falling month. It supplies a reason to test the mid-score veto. It does not estimate the return from removing that specific veto.

**Correction to the interpretation.** The raw +5.2 points was versus SPY; +1.0 and +2.1 are versus HOLD and the buy family. Subtracting them would mix different comparisons. To quantify the amount explained by composition, report the unmatched and matched *same-pair* gaps, the common-support names and weights, then the same figures for score-only REDUCE.

### 1 · Should score-band REDUCE become HOLD-equivalent now?

**Yes, in a paper observation field.** Include the actual canonical mid-score fallback at **50 ≤ score < the effective HOLD floor** (65 by default). Use its firing rule and source. A numeric band alone also catches risk overrides, provider ratings and local fallback ratings with different meanings. A score of 65 is outside the default band. Preserve the original action and all independent safety checks. A held name stops receiving a *score-only* trim in this trial; an unheld name becomes eligible for research ranking.

A mechanical rename has an important limitation. The production gate maps HOLD to WATCH, and the conservative merit floor can still exclude the same name. For the paper pool, log each dependent merit rejection separately and disclose which ones the arm bypasses. Keep independent risk, freshness, identity, liquidity, settlement, funding and release checks. Count actual changes to pool membership, funded paper names and net returns.

### 2 · Is Claude's interim portfolio the right first comparison?

**Accept the portfolio as a later combined test. Change one thing in the first comparison: admission.** Keep an untouched champion A. Clone it into B and add only qualified score-only REDUCE names satisfying the proposed US screen (at least $2bn market cap, within 30% of the 52-week high, existing tradability checks). Use the same ranking function, sector handling, sizing, incumbent rules, exit, costs, initial cash, name and sector caps, and up to three new picks per cut. Use the same predeclared handling of ranks and ties. Do not impose the new screen on existing champion names in B; that would simultaneously remove some incumbents from the comparison.

Run the sector-percentile ranking as the next change on that same pool. Run inverse-volatility sizing after that, with the same ranked candidates. Keep 12% per name and 35% per sector. Simulate each arm's cash path after equal starting cash; also report the return on added names before sizing. Compare each step to its immediate predecessor and the untouched champion. Keep Claude's full eligible pool as a descriptive benchmark.

[Claude's response and matched replay](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/fec7486/docs/reviews/TFB_Outside_Review_Claude_Response_Round2_2026-12-04.md) · [Gate mapping](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/fec7486/core/data_engine_v2.py#L9238) · [Conservative gate](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/fec7486/core/data_engine_v2.py#L9370)

---

## Timing, forecasts and earnings data

### 3 · Can the 15-month bar study count, and with what split?

**Yes, as historical evidence for a price rule on the 534 covered US names.** The reported −2.5 points per month for stocks more than 30% below their **six-month high** is a hypothesis-generating result. It does not validate a **52-week-high** filter. The reported t of −2.1 must be read against its stated comparator, alongside the roughly 40 exploratory comparisons. Accept Claude's explanation of the separate +0.2 mean and negative t; print both comparators side by side. Use a future holdout to confirm rules first discovered in this archive.

| Element | Proposed specification |
|---|---|
| Features at local session close t | Six-month momentum skipping one month = adjusted close[t−21] / adjusted close[t−126] − 1. Distance to annual high = close[t] / highest high over the last 252 sessions − 1, using a consistent split basis. Require the full respective lookback. |
| Label and cuts | Signal after close t; first paper fill at next session's tradable open, exit at close t+21. Pair benchmarks at the same times and include costs. Space counted cuts at least 21 local sessions apart. If a calendar month gives an earlier cut, move it forward or omit it consistently. |
| Exact purge | For a validation block starting at signal close v, fit only on earlier cuts whose exit/label was available **strictly before** v. With normal exits at t+21, the last training signal is v−22. Purge v−21 through v−1. A delayed label stays excluded until available. |
| Exact embargo | With past-only expanding training, the post-validation embargo is **0 additional sessions**: future observations never train the current fold. On every later refit, apply the same maturity rule. If any diagnostic uses training data after a test fold, embargo 21 sessions after the last test signal and remove every intersecting label interval. Keep that diagnostic separate from the main result. |
| Minimum | Predeclare **12 mature, non-overlapping out-of-sample cuts per feature** for a historical comparison. With fewer, publish an exploratory result. Count cuts after lookback, purge and data availability; 25 months of bars may leave few usable cuts for the annual high. No fitted weights are required for the first fixed-rule test. |

### 4 · Which horizon governs the monthly decision?

**21 local trading sessions for both rating and forecast veto.** Record the actual target date and definition of the input. Use an attested one-month forecast mapped to those sessions, or fit a direct 21-session forecast when there is evidence. Record horizon mismatch or unavailable forecast separately. Keep the 12-month sign visible as a thesis-risk flag in the challenger. For the first sign-veto test, compare a negative 21-session forecast with a negative 12-month forecast on the same rows, keeping other checks fixed. Specify the veto as the sign of forecast stock return; separately assess selection by expected *net excess* return. Do not transfer the 4/7/18% three-month hurdles numerically to 21 sessions. A missing 21-session estimate produces an unknown forecast and no forecast-qualified paper buy; it can still appear in the rank-only observation arm.

### 5 · Is it worth starting the EODHD archive?

**Start collection now where existing rights permit it. An incremental subscription needs a capped business case.** Each missed cut loses a vintage that later consensus cannot reconstruct reliably. Pilot a fixed, sector-stratified US panel, recording request status, provider and receipt times, fiscal period, currency, consensus EPS/revenue, analyst counts, revisions and restatements. Persist empty responses and observe retention rights. Run a two-week coverage/cost pilot before expanding a paid plan. Use annual incremental fee divided by deployable capital as the minimum annual portfolio uplift just to cover data cost. No private price, plan entitlement or prospective alpha was verified here. Begin with three versioned families if needed; the current-score comparator continues separately. When the fourth family becomes available, compare three versus four on the same covered names and dates. [EODHD data fields](https://eodhd.com/financial-apis/stock-etfs-fundamental-data-feeds)

---

## Decision records, Tadawul and development priority

### 6 · Is the proposed gate ledger sufficient?

**Accept the fields. Make the decision record immutable and keep later results in a linked table.** Use an append-only decision record with a deterministic key (cut/run, listing, market, horizon and policy version). Give each paper arm its own version and reference the common base observation. A retry of the same input must reproduce the key. A corrected input is a versioned revision.

| Record | Minimum additions |
|---|---|
| Decision and inputs, known at cut | Stable internal listing ID, venue, currency and price units; timestamps for quote/session, receipt and cut; source publication/consumed receipt IDs; code, config, policy and deployed revision where known; original and reconciled rating, source and exact firing rule; eligibility, component values and missingness; forecast value, source, unit, as-of and target horizon for each horizon. Use a stable keyed pseudonym in public extracts. |
| Gate and portfolio decision | One record per rule/arm: sequence, version, mode, measured value and unit, effective threshold, result (pass/fail/unknown/not evaluated), first binding reason and all independently evaluated failures. Include pre/post action and status, market/sector rank, held weight, available cash, planned size, caps, costs and release state. Preserve evidence when a downstream rule never ran. |
| Execution and outcome, known later | Link the next eligible quote or fill to the decision with its timestamp, price, source and simulated/actual flag. Record no fill, missing end row, corporate action, exit, benchmark, costs and maturity state. A join must never overwrite the original decision. |

**Fix one ordering defect at the same time.** Audit v1.2 joins to end prices and filters freshness and extreme moves *before* calculating within-sector ranks and score quintiles. In a three-name fixture ranked A, B, C, missing A's end quote made the join-first top two B and C. Freezing the cut selects A and B and marks A unresolved. Rank at entry, freeze membership, then left-join outcomes and publish attrition. Claude reported nine exclusions among 2,952 starting names (0.30%). Report their intersection with the selected seats; 0.30% universe attrition does not measure top-two bias. [Merged audit SQL](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/fec7486/scripts/selection_audit.py#L339)

### 7 · What evidence floor works for Tadawul?

**Replace the 100-name requirement with local coverage and time.** Proposed floor for an initial paper review: six non-overlapping mature 21-session cuts, at least 80% of the point-in-time eligible followed universe evaluable at each cut, and at least 40 distinct evaluable names across cuts. Report selected names, unique issuers and sectors separately; 40 universe names need not translate into 40 trades. If the test is dominated by one sector, restrict the claim to that exposure.

Use the Saudi exchange calendar, SAR cash, local commissions and spreads, and comparable dividend treatment for stocks, TASI and sector benchmarks. Compare the same dates, sectors and capacity. Aggregate paired effects by date first. For an adoption review, require at least **12** non-overlapping mature cuts, positive net advantage over the champion with a positive lower 95% paired time-block bound, positive market-relative edge at doubled costs, and drawdown deterioration within the predeclared budget (trial: 2 percentage points). These are floors; imprecise intervals mean more observation. Report sector contributions, leave-one-sector-out sensitivity and distinct market conditions. Repeated dates for the same banks increase exposure history; they do not create new independent issuers.

### 8 · What single build gives the most information per week?

**The pre-gate decision ledger.** Start it at the first point where all eligible rows are still visible. Freeze each candidate's rank and inputs and attach the downstream action and gate reasons to that cut. This starts the prospective clock for every later experiment and permits an immediate count of score-only and horizon disagreements. A ledger created only for existing INVEST names would perpetuate the present blind spot.

---

## Decisions on the four push-backs

| Claude's position | Decision | What I would retain |
|---|---|---|
| 1. Paper candidates should not wait for calibrated probabilities. | **Accept.** Start observational picks now. | Calibrated success probabilities and financial adoption require mature out-of-sample evidence. Pool, ranking and sizing deserve separate comparisons. |
| 2. Existing bars can test price strength now. | **Accept.** Historical price-only evidence is available today. | Count lookback-complete cuts per signal. A six-month high, a 52-week high and a forecast-informed strategy are three different claims. |
| 3. The earnings family is unavailable. | **Accept the three-family start.** Record its version and missing coverage. | Begin licensed vintage collection now where economical. Keep the current-score comparator and retain identical samples when adding earnings later. |
| 4. A 100-name minimum is impractical for Tadawul. | **Accept the denominator change.** Use the local 40-name/80%-coverage research floor. | Preserve time, common benchmarks and uncertainty requirements. More overlapping calls cannot compensate for a short history. |

## Final build order

| Order | Build | Acceptance before moving on |
|---|---|---|
| 0 · Baseline already merged | Pin selection audit v1.2.0 (PR #1157) and Round 2 (PR #1159). | Record exact revision. Identify archive numbers by cut, cohort, comparator and return basis. Deployment status is a separate observation. |
| 1 · Start the ledger | Capture all pre-gate candidates, frozen ranks, independent gate flags and first binding reason; freeze membership before outcomes in the audit SQL. | Entry counts reconcile to selected, unselected and unresolved outcomes. A missing top-ranked name leaves a missing outcome and cannot admit its successor retrospectively. Repeated runs preserve identity. |
| 2 · Isolate admission | Pair the untouched champion with the soft-REDUCE admission arm, using the same portfolio mechanics. | Reconcile changed seats to their original firing rules, other binding gates, cash, costs and the matched cohort. Report paper fills and net differences. |
| 3 · Isolate forecast horizon | Field the 21-session rating/veto comparison beside the unchanged policy. Keep 12-month disagreement visible. | Publish coverage, direction-of-disagreement counts and matured paired outcomes. Missing forecasts remain visible. |
| 4 · Test ranking, then sizing | Apply the sector ranking on a fixed pool; then inverse-volatility sizing on fixed picks. Keep name/sector caps. | Show the incremental contribution of each step to net excess, turnover, concentration and drawdown. |
| 5 · Calibrate and review | Build 21-session probability and return calibration, reliability bins and Brier score; use market-specific evidence floors. | Use chronological holdouts, paired time blocks and multiple-comparison control. Owner reviews results before any production change. |

The price-only historical replay and a licensed earnings-vintage pilot can start alongside step 1. Their first outputs are coverage and attributable evidence. [Selection audit PR #1157](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1157) · [Round 2 PR #1159](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1159)
