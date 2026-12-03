# TFB — How the system decides INVEST / WATCH / DO NOT INVEST: brief for an outside review (ChatGPT / Codex)

Date: 2026-12-04 · Author: Claude, for the owner · Status: a request for advice. Nothing here changes code or live settings.

## 1. What we ask

The owner wants an independent, deep review of the whole recommendation pipeline by ChatGPT. The aim is to find the best way to decide what is investable, and the best mix of calculations and mechanisms. Two problems drive the request:
- The decisions have been of low quality, and they ignore facts that affect the system as a whole.
- The system misses the most profitable companies.

Section 6 holds the questions. Please answer each one with concrete formulas, thresholds and the files to change. Rank your proposals by expected impact and effort, and say what evidence would change your mind. We will reply with data from our archive and continue until we agree on a design.

## 2. Setting and constraints

- **Account:** a personal account (US listings via IBKR/Derayah Global, plus the Saudi market, Tadawul), about ten positions.
- **Orders:** the system only *prepares* order instructions; the owner approves every trade. There is no shorting.
- **Goals:** a floor of 5% a month, and to beat the market. Please say plainly if that floor is unrealistic and what a sound target is.
- **Observe first:** every new rule runs in observe mode (shown and logged, controlling no buys) until it has paper results.
- **Data we hold:**
  - the whole tradable universe with every score and rating, daily from 31 Oct 2026 only (about 3,000 tradable US names);
  - daily bars for about 1,100 symbols (534 US) from Nov 2024;
  - the engine's dated calls from Jun 2026;
  - market and sector-fund series (SPY and the 11 SPDR sector funds) from Nov 2023.

## 3. The pipeline, in order

All paths are from the repository root. Values are the code defaults; some are tunable by environment variables on Render.

1. **Row factory** — `core/data_engine_v2.py`. It fetches prices, fundamentals and provider data per symbol, and builds one row per symbol for each page (Global_Markets is the US universe page).
2. **Scores** — `core/scoring.py` (`compute_scores`, and the `ScoreWeights` class at about line 628).
   - Each component is scored 0–100: valuation, momentum, quality, growth, opportunity, technical (and an optional flow score).
   - `overall = 100 × weighted mean of the components × risk_pen × conf_pen`. The default weights are valuation 0.30, momentum 0.20, quality 0.20, growth 0.15, opportunity 0.15, technical 0.00.
   - `risk_pen = 1 − 0.36 × 0.65 × max(0, (risk − 0.20) / 0.80)`.
   - `conf_pen = 1 − 0.38 × 0.75 × max(0, (0.60 − conf) / 0.60)`.
   - A missing component drops out of the weighted mean.
   - Horizon presets at about line 1090 shift the weights; for example the short horizon puts 0.45 on technical.
3. **Forecasts** — `expected_roi_1m / 3m / 12m`, `forecast_price_*` and `forecast_confidence`. These come from the scoring and forecast code in `core/scoring.py` and `core/analysis/opportunity_builder.py`, and from provider analyst targets that are soft-capped to a ceiling.
4. **Recommendation ladder** — `core/scoring.py::compute_recommendation` (about line 2478). It works on hard thresholds over overall score `o`, risk `r`, confidence `c` and the horizon's expected ROI `a`. For the default MONTH horizon, `_active_roi_for_horizon` takes `a` from the **3-month** forecast (`expected_roi_3m`), then falls back to the 12-month forecast, then intrinsic upside, then the 1-month forecast. The DAY and WEEK horizons use the 1-month forecast first. (Corrected after Codex's review on this PR: the first version said the 1-month forecast.)

   **Exits, checked first:**
   - `c < 35` → HOLD.
   - `o < 15`, or bearish fundamentals with bearish technicals and an expensive valuation → AVOID.
   - `r ≥ 90` and (`c < 45` or `o < 45`) → STRONG_SELL.
   - `r ≥ 85` and `o < 55` → SELL.
   - `r ≥ 75` and `o < 70` → REDUCE.
   - `r ≥ 70`, `a < 0` and `o < 75` → REDUCE.

   **Buy tiers, month horizon:**
   - STRONG_BUY when `a ≥ 18%`, `c ≥ 70`, `r ≤ 55` and `o ≥ 76`.
   - BUY when `a ≥ 7%`, `c ≥ 60`, `r ≤ 60` and `o ≥ 68`.
   - ACCUMULATE when `a ≥ 4%`, `c ≥ 60`, `r ≤ 65` and `o ≥ 65`.

   **Everything else:**
   - `o ≥ 70` (with `c ≥ 60` and `r ≤ 70`), or `o ≥ 65` → HOLD.
   - `50 ≤ o < 65` → **REDUCE**.
   - `o < 50` → **SELL**.

5. **Reconciliation with provider ratings** — `core/reco_normalize.py`, and `_reconcile_recommendation_family` and `_classify_recommendation_8tier` in `core/data_engine_v2.py`.
6. **Investability gate** — `core/data_engine_v2.py::_apply_investability_gate` (about line 8991). It writes `investability_status`, `final_action` and `block_reason`.
   - **Data quality (DQ)** is a weighted completeness score: price 25, forecast 12, P/E-EPS-cap 15, 52-week range 8, volume 7, volatility 10, overall score 8, D/E 5, FCF 5. **Forecast reliability** is built from forecast confidence minus provenance penalties.

   **Base ladder:**
   - no price, no forecast, or DQ < 40 → BLOCKED / DO_NOT_INVEST.
   - a SELL-family recommendation (REDUCE, SELL, STRONG_SELL, AVOID) → WATCHLIST / DO_NOT_INVEST.
   - HOLD, DQ < 70, or missing D/E or FCF → WATCHLIST / WATCH.
   - a negative forecast → WATCH.
   - otherwise → INVESTABLE / INVEST.

   **Demote-only layers after the base ladder:**
   - an evidence gate;
   - a stale price bar, or a cross-provider price conflict;
   - the strict gate (off by default): DQ ≥ 80, reliability ≥ 70, risk not HIGH;
   - **the conservative gate (on by default): score ≥ 68 and risk score ≤ 45, tilted by market regime**;
   - a thin-history guard;
   - a market:confidence cohort evidence gate;
   - "market on hold";
   - a selection gate;
   - an unresolved forecast-settle check.
7. **Final invariants** — `core/surface_action_invariants.py`. These keep status, action and recommendation consistent, for example that BLOCKED always means DO_NOT_INVEST.
8. **Top 10 and pages:**
   - `core/analysis/top10_selector.py` builds the Top 10: admission filters, a golden composite rank, sector diversification, and hysteresis for stability.
   - `apps_script/16_Decision_Top10.gs` and `apps_script/27_Decision_Pages_v2.gs` hold the decision pages.
   - `scripts/daily_plan.py` makes the daily plan of 2–3 picks.
   - `core/analysis/portfolio_actions.py` and `scripts/exit_plan.py` handle holdings and exits.
9. **Measurement:**
   - `scripts/track_performance.py` and the outcome engine track calls (BigQuery `v_outcome_engine`).
   - `scripts/selection_audit.py` 1.2.0 measures each month the restrictions, two alternative sets, and whether each score ranks the names (pending merge as PR #1157).

## 4. What the archive shows (read 3 Dec 2026)

**A. The whole tradable US universe, November 2026 (2,943 names, closing prices, 4 weeks; SPY −3.6%).**

| Set | Names | vs SPY, points | Beat SPY |
|---|---|---|---|
| All tradable | 2,943 | +1.5 | 60% |
| **Investable (final_action INVEST)** | 66, of which 40 financials | −0.1 | 61% |
| REDUCE/SELL, ≥ $2B, low or moderate risk | 814 | **+5.2** | 74% |
| STRONG_SELL / AVOID | 254 | **−10.8** | 25% |
| Eligible pool: ≥ $2B, not STRONG_SELL/AVOID, within 30% of the 52-week high | 1,345 | **+3.2** | 69% |
| Top 2 overall scores per sector in that pool | 22 | +1.3 | 64% |
| Top 22 overall scores, no sector cap | 22 | −1.0 | 59% |

How each score ranked the names (top fifth minus bottom fifth, 4 weeks, then each of three 2-week windows):

| Score | 4 weeks | Three 2-week windows |
|---|---|---|
| Momentum | +6.1 | +1.7, −0.9, +1.6 |
| Forecast confidence | +5.9 | +2.5, +5.8, +2.6 |
| Distance from 52-week high (nearer is better) | +5.4 | +1.7, +9.0, +4.1 |
| Sector-adjusted score | +5.3 | +3.3, +6.3, +1.7 |
| 1-month forecast | +4.6 | +3.0, +0.8, +1.0 |
| **Overall score** | +4.5 | +2.5, +4.9, +0.8 |
| Value | +0.9 | +1.2, −0.5, −0.4 |
| Quality | 0.0 | +0.3, +3.2, −0.4 |
| Growth | −5.4 | −2.9, 0.0, −2.4 |
| Risk score (riskier fifth) | −7.8 | −4.0, −9.5, −3.9 |

**B. The engine's own calls, Jun–Nov 2026** (one call per name per week, 1 month forward).

| Group | US calls | US vs SPY, points | Tadawul calls | Tadawul vs TASI, points |
|---|---|---|---|---|
| Buy family | 399 | +1.3 | 119 | −3.5 |
| HOLD | 568 | +0.1 | 373 | −1.3 |
| REDUCE/SELL | 72 | +2.6 | 43 | −2.1 |

An earlier read covered Jul–Nov. There, the 154 US invest calls beat their sector fund only 43% of the time, and 48% of them were financials. The number of calls per month swung between 8 and 49.

**C. 15 months of prices** (6,108 stock-months, 534 US names, against each name's sector fund over the next month).

| Signal | Average vs sector fund | t (spread over the month's average name, across months) |
|---|---|---|
| More than 30% under the 6-month high | −2.5 points a month | −2.1 |
| 15–30% under the high | +1.1 | +2.2 |
| A rise of 20% or more last month | +0.2 vs the fund; −0.5 vs the month's average name (nothing) | −0.5 |
| A rise of 10–20% without an uptrend | −1.1 | −2.4 |
| A fall of 10–20% last month | +0.9 | +2.9 |
| Weakest 6-month momentum fifth | −0.7 | −2.0 |
| Strength vs the sector fund over 3 months | nothing | 0.0 |

The least volatile fifth lagged the fund over these 15 mostly rising months, although low risk won in falling November.

**D. The owner's file of the 132 monthly US sector leaders of 2026.** The system picked none of them in the month they led. About 60% failed our floor (price ≥ $5, cap ≥ $300M, ≥ $1M a day) or were outside the universe. Most of the rest were event-driven jumps. The large, liquid leaders sat on HOLD at scores of 58–60, and were downgraded to REDUCE/SELL after they rose.

**Caveats.**
- Only one month of universe ratings exists, and it was a falling month.
- The bars cover names the system already follows.
- About 40 groups were tested in C, so one or two values of |t| > 2 can be chance.

## 5. Our current diagnosis (to be challenged)

1. **REDUCE and SELL mean "middle of the pack", not "expected to lag".** Any name scoring 50–65 is labelled REDUCE, and under 50 SELL. Those labels then bar the name from investment. Large, low-risk names with those labels beat SPY by 5.2 points in November.
2. **INVEST is a narrow corner.** It needs a 3-month forecast of 4–7% or more (the MONTH horizon reads the 3-month forecast), confidence ≥ 60, overall ≥ 68, risk ≤ 45 (conservative gate) and complete D/E and FCF. That corner is mostly low-volatility financials and REITs, and it gave no edge.
3. **The weights may not match the evidence.** Valuation, quality and growth carry 65% of the weight, yet in November they ranked names flat or the wrong way. Momentum, nearness to the high and confidence ranked well. This is one month only.
4. **Negative screens added more value than picking the top.** Avoiding STRONG_SELL/AVOID names and deep drawdowns helped; picking the very top by score added nothing over the broad pool.
5. **Too many sequential, demote-only gates.** There are more than ten, each on a hard threshold. That makes the outcome unstable and hard to attribute.
6. **Tadawul calls lag the index.** The buy calls lag it most.
7. **Possible blind spots:**
   - earnings and estimate revisions, earnings surprise and post-earnings drift;
   - sector and market regime as a whole;
   - liquidity and costs;
   - events (trial readouts, takeovers);
   - portfolio-level construction: sizing, correlation and sector caps;
   - consistent forecast calibration.

## 6. Questions

1. **Architecture.** Should the ladder of hard thresholds and sequential gates give way to one ranked model of expected excess return (for example cross-sectional, sector-neutral z-scores), with a few negative screens and portfolio construction on top? Or keep the ladder and fix its thresholds? Give the design you would build and why.
2. **Meaning of the ratings.** How should REDUCE/SELL/AVOID be defined so that they predict underperformance, and not just a mid score? Propose the exact mapping from score, forecast and risk to each label, and the label that gates investment.
3. **Score composition.** Which components, which weights, and how should they be estimated? Consider IC-weighted, rolling, shrunk to equal weights, sector-neutral, and regime-conditional options. Tell us how to do it honestly with our short history.
4. **Forecasts.** Should the expected-ROI thresholds (4% / 7% / 18%, applied on the MONTH horizon to the 3-month forecast) stay as an entry gate, be calibrated (and how), or be replaced by ranks? Should the horizon of the forecast that is consumed match the holding period the owner actually uses? How should forecast confidence be calibrated against realised outcomes?
5. **What makes a name investable.** Broad eligible pool plus diversification, or a few concentrated picks? How many names, what sector caps, and how should 2–3 daily picks be chosen from the pool without churn?
6. **Risk.** The risk effect flips with the regime. Should we use volatility targeting, position sizing by risk, a regime switch, or a risk penalty in the score? What does `risk_pen` do wrong, if anything?
7. **Missing facts.** Which inputs are we ignoring that matter most for the whole system, with the best evidence behind them? Rank them, and say which are obtainable from Yahoo, EODHD or IBKR data.
8. **Not missing the biggest winners.** What rule catches large, liquid leaders early (for example proximity to the 52-week high, earnings drift, estimate revisions, relative strength) without buying lottery tickets? Should event-driven names get a small separate arm?
9. **Tadawul.** Why might the same engine underperform on Tadawul, and what should differ there (liquidity, sector mix, foreign-flow effects, dividend timing)?
10. **Validation.** Give a testing protocol that fits our data: walk-forward splits, multiple-testing control, paper arms, and the metric to judge by (hit rate against the sector fund, excess return, drawdown, turnover). What minimum evidence should a change need before it goes live?
11. **Remove.** What in the current pipeline would you delete outright?

Please refer to the files above when you propose a change, and say what evidence would change your mind.
