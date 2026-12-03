# Outside review of the INVEST / WATCH / DO NOT INVEST pipeline

**Decision for the owner and Claude · 4 December 2026, Riyadh**  
Reviewed source: `emadsaberbahbah-coder/tadawul-fast`, main at `70b8341`. Response to the eleven questions in PR #1158.

**Build the measurement change first.** The project's existing alternative ranking only reorders names already marked INVEST. It cannot tell the owner whether a liquid company excluded as REDUCE would have made a better investment. Log a parallel ranking of every eligible company before the recommendation filter. Compare the two candidate pools using the same dates, prices, cash and position limits. Keep the new results in observe mode.

### What the pinned code actually does

I passed a synthetic US industrial equity through the recommendation function and the investability gate. All four cases had a valid $100 price, complete gate inputs (DQ 100), risk 40/100, confidence 70/100, a one-month forecast of +1.5% and a three-month forecast of +7.1%. Only the values in the first two columns changed.

| Overall score | 12-month forecast | Engine rating | Gate status | Final action |
|---|---:|---|---|---|
| 60 | −5% | REDUCE | WATCHLIST | DO_NOT_INVEST |
| 60 | +10% | REDUCE | WATCHLIST | DO_NOT_INVEST |
| 68 | −5% | BUY | WATCHLIST | WATCH |
| 68 | +10% | BUY | INVESTABLE | INVEST |

On the MONTH route, the ladder reads three-month ROI first. The later negative-forecast check prefers twelve months. Each choice is explicit in code. The combined effect deserves measurement against the actual holding horizon. A neutral score can also reject a name even when the forecasts supplied to the rating are positive. These are local two-stage tests with code defaults. Publication, funding and owner approval are separate stages. [Rating code](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/core/scoring.py#L2425) · [Gate forecast](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/core/data_engine_v2.py#L6883) · [Gate action](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/core/data_engine_v2.py#L8991)

### How much the archive establishes

The submitted November analysis reports 66 US INVEST names, 40 financials (61%), and mean excess return of −0.1 percentage points versus SPY. The 814 large, low/moderate-risk REDUCE/SELL names averaged +5.2 points. They differ in composition. This comparison motivates a matched replay; it cannot establish a profitable reversal rule. The June–November US buy family averaged +1.3 points across 399 calls; 119 Saudi buy calls averaged −3.5 points versus TASI. These are call cohorts, not account returns. I verified the source paths and local behavior. The raw private archive, deployed settings, and live workbook were outside this review. [Original brief and archive tables](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/docs/reviews/TFB_Decision_Pipeline_Brief_for_ChatGPT_2026-12-04.md)

---

## 1–2. Architecture and the meaning of an action

**1 · Architecture.** Keep three independently inspectable decisions. First, establish whether the data and instrument qualify. Second, estimate the security's expected excess return over a stated horizon. Third, decide whether the portfolio can fund a position at a valid price. Keep identity, price/session, currency, source-receipt, cash and publication protections. For each row record all failed checks, the first binding check, and the market, model, source run and timestamp. Replay one removed discretionary gate at a time. Retain a gate when the saved losses or lower drawdown justify its lost opportunities after costs.

**2 · Proposed rating rules for a paper trial.** Define *q* as the percentile of a name's ranking score within its eligible market, from 0 to 100. Define *p* as the out-of-sample calibrated probability of beating its sector **after** costs over 21 local sessions, and *e* as the expected net excess return over those sessions. Require enough matched observations to calibrate both. Until then, retain the ranked observation as WATCH. The numbers below are starting hypotheses. Preserve the current labels as a comparison column.

| Priority | Paper condition, evaluated in order | Action an owner would see |
|---|---|---|
| Integrity and eligibility | Required data invalid, instrument restricted, or listing untradeable | DO_NOT_INVEST for new capital, with a reason. Held position goes to data review. |
| Verified exclusion | Verified adverse event meeting a predeclared exclusion, or an existing independently justified hard exclusion | AVOID / DO_NOT_INVEST. For a holding, assess the exit separately. |
| Strong negative | Held and q ≤ 10, p ≤ 0.30, e < 0 | STRONG_SELL for review. An unheld name with the same evidence is excluded. |
| Negative | Held and q ≤ 20, p ≤ 0.40, e < 0 | SELL for review. Unheld equivalent is DO_NOT_INVEST. |
| Modest negative | Held and q ≤ 35, p ≤ 0.45, e < 0 on two cuts | REDUCE for review. Unheld equivalent is WATCH. |
| Positive | e > 0; q ≥ 90 and p ≥ 0.65 / q ≥ 80 and p ≥ 0.60 / q ≥ 75 and p ≥ 0.55 | STRONG_BUY / BUY / ACCUMULATE respectively, first matching tier. Eligible to be considered for INVEST. |
| Remaining | No earlier condition passes, or calibration is unavailable | HOLD for holdings, WATCH for new entries. Zero trades is valid. |

A buy-family rating still needs capacity, quote and cash checks before a funded ticket can be prepared. Record an eligible-but-unfunded row as WATCH with a capacity reason in the proposed *portfolio* decision. Preserve the existing intermediate engine action alongside it. Keep owner approval as the last step. Compare subsequent returns of each sell family with matched HOLD peers. Persistently positive sector-relative returns for a sell tier would invalidate that mapping.

**Implementation points.** Emit the paper rating in `core/scoring.py`; preserve raw, canonical and provider ratings via `core/reco_normalize.py` and `core/data_engine_v2.py`. The latter has an optional provider override and a local score fallback with different bands. Record the rating source before comparing model performance. Preserve action invariants in `core/surface_action_invariants.py`.

---

## 3–4. Weights, forecasts and confidence

**3 · Starting score.** Within each market, date and sector, convert each available signal to a percentile, then centre it around zero. For thin sectors (trial minimum 20 names), use the market rank and flag the fallback. Pre-register equal weights of 25% for four signal families. Within each family average the constituent ranks. Use the same family definitions for all candidates.

| Signal family | Eligible measurements available at the decision time |
|---|---|
| Price strength | Six-month return skipping the last month, and distance below the trailing 52-week high. Measure correlation between the inputs. |
| Earnings information | Change in consensus for the same fiscal period over 30 days; signed EPS and revenue surprises once public. Persist vintage and analyst count. |
| Business quality | Sector-appropriate profitability and cash generation. Use bank-specific measures for banks; record coverage. |
| Valuation | Sector-relative earnings or cash-flow yield, using filings public on the signal date. Record non-comparable or inapplicable fields. |

Set an unobserved family contribution to neutral in the experimental rank and display the missingness; require three observed families for a research rank, and assess the four-family subset separately. Preserve the current score as champion. With roughly one month of archived full-universe scores, there is insufficient history to fit the weights. Start revisions and surprises prospectively. Keep the price-only screen as its own arm where fundamental vintages are unavailable.

After 12 distinct, mature, non-overlapping monthly cuts, *explore* a challenger whose weights are 75% equal weights plus 25% proportional to positive average monthly rank correlations with forward sector excess. If all four correlations are nonpositive, use the equal-weight comparator. Fit on past cuts only. Cap each fitted weight at 40% and redistribute any excess proportionally among uncapped families. A new future holdout is still required. Fit regime-specific weights only if each regime independently supports them.

**4 · Match forecast to decision.** Use 21 venue sessions for the monthly trade test, 63 for the quarterly thesis and approximately 252 for a long thesis. Store horizon, source, fallback and assumed entry timestamp on each observation. A 12-month target conflicting with a positive 21-session signal should be an explicit longer-term risk flag in the challenger. Directly compare that policy with today's veto. The 4%, 7% and 18% raw three-month hurdles remain comparison rules. A missing 21-session estimate is unknown, and an annual target alone cannot establish monthly edge.

Estimate *e* from prior realized sector excess by score band, less ticket-specific round-trip costs. Shrink thin bands toward the market's historical baseline. Estimate *p* from the share of positive net outcomes, shrunk as **(wins + 20 × market base rate) / (n + 20)**. Use genuinely matured cohorts and out-of-fold checks. Publish reliability bins, Brier score versus a constant base rate, mean forecast error, and coverage by market, horizon and source. If ranking works but calibration fails, show the rank for research and withhold probability-based buy labels. Extend the existing calibration view; keep forecast confidence, DQ and calibrated success probability as distinct fields. [Calibration view](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/sql/bigquery/71_v_outcome_calibration.sql)

---

## 5–8. Portfolio construction, risk and missed winners

**5 · Which names reach the plan?** Test a broad, equal-weight eligible reference alongside a roughly ten-position portfolio for this account. Retain the current comparison limits of 12% per name and 35% per sector. Compare ranks at fixed capacity before changing weights. Review up to three candidates per daily cut; enter only if a seat and cash are available. An incumbent above the 60th percentile stays unless an independent exit rule fires. A replacement also needs an estimated gross edge improvement above its incremental switch costs plus a provisional 0.25 percentage-point buffer over the same horizon. Compare turnover and cash drag with the existing Top 10 stability logic.

**6 · Risk belongs in the experiment.** The existing `risk_pen` can lower the score before the conservative risk gate acts on the same name. Test (A) today's penalty and hard gate, (B) the same hard gate with the score penalty removed, then (C) risk-sensitive sizing at the same eligible pool and gross exposure. As an initial sizing rule use weights proportional to inverse trailing 60-session volatility, capped at the name and sector limits. Estimate portfolio volatility with a trailing covariance matrix shrunk 50% toward its diagonal. For a paper sensitivity only, scale gross exposure by min(1, 15% / estimated annual portfolio volatility). Respect cash limits, hold the residual in cash and price its return consistently. Keep the simpler rule if costs rise or stressed drawdown worsens. The archive's drawdown-month result alone cannot justify market timing.

**7 · Inputs worth acquiring, in order.**

| Priority | Input and use | Obtainability and test |
|---|---|---|
| 1 | Real executable spread, commissions, minimum fee and FX. Small tickets can lose their entire edge. | Use project fee logic and timestamped IBKR quotes/fills where entitled. Compare modelled with observed cost by size, currency and venue. |
| 2 | EPS and revenue revisions plus actual surprises. Separate information available before and after release. | EODHD documents estimate, revision and actual fields. Archive each observation prospectively. Yahoo's analysis pages can cross-check estimates; verify rights and coverage before automation. Test earnings-only versus earnings plus revenue. |
| 3 | Sector and index context, dividends and trading sessions. | Archive matched local benchmark and sector series. Verify corporate actions and exchange calendars. Measure residual sector/beta exposure before adding a regime gate. |
| 4 | Material issuer events, including takeover terms and trial readouts. | Use timestamped issuer or exchange disclosures. IBKR/Wall Street Horizon may supply an entitled event calendar. Audit timestamp, symbol match and first tradable quote. |

**8 · Find leaders early.** Run a broad watch screen: price ≥ $5, cap ≥ $300m, median 20-session traded value ≥ $1m and price within 30% of its 52-week high for the US test. Match a challenger with positive same-period revisions and above-median sector strength to a screen-only comparator. Record eligible-winner recall and false positives at the same ten slots. Test confirmed event-driven cases in a separate paper arm, with zero live allocation initially. Recheck the 132-leader file for cutoff and partial December. Where the dated universe is missing, report “prior action unknown.” [EODHD fields](https://eodhd.com/financial-apis/stock-etfs-fundamental-data-feeds) · [Yahoo estimates](https://finance.yahoo.com/quote/AAPL/analysis/) · [IBKR historical entitlement](https://www.interactivebrokers.com/support/faq/content/28236420) · [IBKR events](https://www.interactivebrokers.com/docs/tws-api/doc/wall-street-horizon/event-data) · [Research on revenue surprises](https://rpc.cfainstitute.org/research/financial-analysts-journal/2006/post-earnings-announcement-drift-the-role-of-revenue-surprises)

---

## 9–11. Tadawul, validation and what to remove

**9 · Tadawul.** Investigate the −3.5-point buy-family gap in stages: sector allocation versus TASI, within-sector security selection, dividend treatment, then executable spread and costs. Match local exchange sessions and quote units, and compare stock and benchmark on the same price-return or total-return basis. Use a separate SAR book and sector-rank distributions. The gate explicitly has asset-class exceptions and a configurable financial-sector exemption for D/E and FCF. Test relevant bank measures and their actual coverage before expanding exemptions. An exchange-level foreign-flow series can describe the market regime; it cannot establish a stock-level flow. Keep the Saudi rules in observe mode until local evidence supports them. [Saudi Exchange index methodology](https://www.saudiexchange.sa/wps/wcm/connect/0d7e5fae-8d87-48c8-a791-00a1d1e501dc/Indices%2BMethodology%2B2024.pdf?MOD=AJPERES)

**10 · Testing and adoption.** Freeze the original policy and pre-register two paired comparisons: broaden the pool with the same ranker; change the ranker within the same pool. Include the broad equal-weight pool and a local investable benchmark. A third, later exit-only test fixes entries and sizes and compares the current exit plan to a close below the trailing 21-session average, filled next session at the first eligible price. Use split-adjusted prices consistently and record gaps, missing bars and delistings.

- Use the 15-month bars only for price-derived rules. With a 21-session outcome, purge all training labels that reach into the first validation cut. Use expanding chronological fits; keep a final untouched period. Archive-only earnings and complete-universe claims begin at their verified vintage. Count distinct names, decision dates and non-overlapping windows alongside raw calls.
- Primary metric: net portfolio total return less the matched market total return, including cash. Diagnose with same-sector excess, maximum drawdown, turnover, costs, missed eligible leaders and the share of profits from the three largest contributors. Score sell calls directionally, measure held exits by avoided loss or opportunity cost, and separate paper and filled P&L.
- Proposed evidence floor **per market**: six non-overlapping mature monthly cohorts and 100 distinct eligible names in matched comparisons before a promotion review. Require a positive lower 95% bound for paired excess versus champion using blocks at least one holding period long, no material deterioration in drawdown (trial tolerance 2 percentage points), and positive net edge versus the benchmark under doubled costs. With six blocks, intervals are fragile; continue observing when uncertainty remains. Use Holm adjustment across pre-registered comparisons. Inspect rising and falling periods and sector attribution. Re-run on a later untouched period if a rule was changed.

**11 · Remove only after parity replay.** Retire the score-only fallback from mid-score to sell-family as an automatic veto in the challenger. Retire unlabeled cross-horizon substitution. Remove redundant discretionary cutoffs only when one-at-a-time replays show no benefit after costs. Keep stale-price, identity, source-publication, settlement, cash and action-consistency checks, reason codes and rollback. Preserve old ratings in the archive.

**Return objective.** A 5% monthly floor compounds to 79.6% a year. The brief supplies no evidence for that floor. Set the first adoption objective as repeatable positive net excess with a defined drawdown budget. Track long-run 20% CAGR separately as an aspiration; the expected portfolio CAGR remains unestimated.

---

## Implementation order and the next evidence request

| Order | Work and owning files | Impact / effort | Evidence that would change the decision |
|---|---|---|---|
| 1 | Add a before/after gate ledger to `core/data_engine_v2.py`; archive raw source, rating, horizons and per-gate verdicts. Extend `scripts/selection_audit.py` with cohort attrition and stable decision IDs. | High / low–medium | Most excluded return vanishes after sector, size, risk and timestamp matching. In that case keep the incumbents and fix the measurement. |
| 2 | Add a separate **pre-gate** observation pool beside `core/analysis/opportunity_builder.py::_rank_challenger`. Keep the existing same-INVEST-pool ranking for comparison. Implement holding-aware paper ratings and 21-session calibration in `core/scoring.py`, `core/reco_normalize.py` and the calibration view. | High / medium | The broader pool or calibrated rank fails in later cohorts, or cannot cover enough names without selective missingness. |
| 3 | Carry distinct engine, research and funded actions into `core/analysis/top10_selector.py`, `scripts/daily_plan.py`, `core/surface_action_invariants.py` and the two Apps Script pages. Reuse existing membership stability and commission functions. | High / medium | No improvement after capacity, cash and cost matching, or any ticket displayed as executable without a release. |
| 4 | Trial exits and sizing in `core/analysis/portfolio_actions.py` and `scripts/exit_plan.py`; evaluate through `scripts/track_performance.py` and BigQuery outcome views. Save the original champion and feature modes. | Medium / medium | Advantage disappears when the best three trades are removed, a gap is priced correctly, or risk is matched. |

**Two audit details to correct first.** On this pin, selection audit is v1.1.0. PR #1157 was open when checked. Its proposed v1.2 results should be identified by revision. In v1.1 the SQL groups by investability status, joins beginning and ending snapshots, and filters extreme price ratios. A missing end row cannot appear in the stale count. Start from the eligible entry cohort, report missing outcomes and genuine corporate actions explicitly, and reconcile status against final action. Use venue bar timestamps alongside refresh time. Also reconcile the archive table's +0.2-point mean with a negative t-statistic before interpreting that momentum row. [Audit SQL](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/scripts/selection_audit.py#L239) · [PR #1157](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1157)

**What Claude should return next.** One de-identified row per market, symbol, decision cut and horizon, including the point-in-time universe, eligibility, both horizon forecasts and sources, score components, effective flags, every gate verdict, final surface action, held/available cash status, next executable price/time, costs and matched market/sector outcomes. Supply a separate exclusions table with denominators by reason and an anonymized trace for INVEST, WATCH, DO_NOT_INVEST and a failed release. Include the source SHA, deployed SHA if available, and Apps Script revision. Show how many ratings flip for a horizon disagreement and how many were financially actionable. Return the paired findings before changing any production weights.

**Verification scope.** Six existing suites passed locally (104 tests), covering gate evidence, market/selection gating, unresolved settlement, action-invariant fixtures, selection audit and plan costs. The separate synthetic replay on page 1 exercised actual rating and gate functions. These checks establish code behavior; live runtime parity, current release status and investment performance require their own evidence. [Top 10 GAS](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/apps_script/16_Decision_Top10.gs) · [Decision pages GAS](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/apps_script/27_Decision_Pages_v2.gs) · [Outcome engine](https://github.com/emadsaberbahbah-coder/tadawul-fast/blob/70b8341/sql/bigquery/70_v_outcome_engine.sql)
