# TFB: full project review and health check, page by page: brief for ChatGPT

Date: 5 Dec 2026 · Written by Claude for the owner · Status: a request for an outside review. Nothing in this file changes code or live settings.

## 1. What we ask

The owner asks ChatGPT for an independent, deep review and health check of the whole TFB project. The main aim is **better analysis and better recommendations**: decisions that hold steady and earn more than the market. Finding bugs is part of the aim, not all of it.

Please go through **every page and the scripts behind it** (section 3), and for each one say:
- whether its analysis is right;
- whether it improves the final decision, and how we can know;
- what it should do differently to give better analysis and better recommendations.

Then answer the questions of section 6 and send back what section 8 lists. We will answer with data from our archive (section 7) and continue until we agree.

Earlier rounds, for context: `docs/reviews/TFB_Decision_Pipeline_Brief_for_ChatGPT_2026-12-04.md`, your two reviews of 4 Dec in the same folder, Claude's response, and your handover `docs/reviews/one-time-audit-handover-20261204.md`. Its two PRs, #1178 and #1179, are merged.

## 2. The owner's targets and rules

**Targets (owner's words, Nov–Dec 2026):**
- Beat the market by at least 10 points in profits.
- In falling markets, lose less than half of what the market loses.
- A floor of 5% a month on invested capital. This is the break-even that covers the project's costs, not a ceiling. Please say plainly what is realistic.
- Recommendations that hold steady: a name must not read INVEST one hour and be out of the list the next.
- One final decision per stock, shown the same on every page: buy, hold, sell, watch, or do not invest.
- Today_Action_Plan is the only page that gives orders. The other pages are analysis.
- The US market only for now, with the money fully invested in stocks. The Saudi market is out of the plan; it is still on the pages.
- No fixed cash reserve. Cash is raised only in sharp falls.
- Exits are judged stock by stock (temporary or lasting fall), not mechanical stops.

**How we work:**
- Every new rule starts in **observe mode** (shown and logged, deciding nothing) and is switched on only on evidence.
- The system prepares order instructions; the owner approves and places every trade. There is no shorting.
- Merges, Render deploys and live settings are the owner's.
- **The repository is public.** No amounts, quantities, holdings or account numbers go in code, docs, logs or PR text.

## 3. How the system is built

- **Providers:** the Yahoo chart API and yfinance, EODHD, Argaam, the Tadawul site, and Google News RSS.
- **Backend:** a FastAPI service on Render (`main.py`, `routes/`, `core/`). It builds one row per symbol and page.
  - `core/data_engine_v2.py` holds data, technicals, fundamentals, the investability gate and the final action.
  - `core/scoring.py` holds the scores and the rating ladder.
  - `core/analysis/` holds the forecasts and opportunities (`opportunity_builder.py`), the Top 10 (`top10_selector.py`) and the portfolio actions (`portfolio_actions.py`).
- **Workbook (Google Sheets):** Apps Script (`apps_script/*.gs`) pulls the backend rows into the universe pages and builds the decision and portfolio pages. About 80 GitHub Actions workflows (`.github/workflows/`) run the Python scripts in `scripts/`, which write the other pages.
- **Archive:** BigQuery dataset `tfb_archive` holds daily page snapshots, the decision ledger, bars, market series, books and outcomes. The live system never reads BigQuery.

### 3.1 The pages and what builds them

| Group | Page(s) | Built by | Runs |
|---|---|---|---|
| Universe | Global_Markets (the US universe), Market_Leaders (Saudi and regional), Commodities_FX, Mutual_Funds | `apps_script/06`–`09` with the backend rows (`core/data_engine_v2.py`, `core/scoring.py`) | Page refreshes, hourly |
| Decision | Top_10_Investments, Portfolio_Decision | `apps_script/16_Decision_Top10.gs`, `core/analysis/top10_selector.py`, `core/analysis/portfolio_actions.py`, `apps_script/26_Decision_Chain.gs`, `apps_script/31_Final_Decision_Column.gs` | Page refreshes |
| Decision | Top_10_Investments_v2, Portfolio_Decision_v2 | `apps_script/27_Decision_Pages_v2.gs` | Page refresh dispatch |
| Plans and orders | Daily_Plan; Exit_Plan; Today_Action_Plan; pre-open check | `scripts/daily_plan.py`; `scripts/exit_plan.py`; `scripts/today_action_plan.py`; `scripts/pre_open_check.py` | Hourly and at set slots |
| Plans and orders | Plan_Of_Record; Risk_Watch | `apps_script/28_Plan_Of_Record.gs`; `apps_script/32_Risk_Watch.gs` | Page refreshes |
| Portfolio | My_Portfolio and its P&L, economics and reconcile; the portfolio and cash ledgers | `apps_script/10`, `14`, `19`, `20`, `21_Portfolio_Ledger.gs`, `22_Cash_Ledger.gs`; IBKR capture | Page refreshes |
| News | News_Board, News_Now, Holding_Read, the news and macro gate | `scripts/news_board.py`, `news_now.py`, `holding_read.py`, `news_archive_collector.py` | Hourly and at set slots |
| Markets | Markets_Board, Regime_History, Shadow_Board | `scripts/markets_board.py`, `run_shadow_board.py` | Daily |
| Learning and measurement | Evidence_Board, Learning_Watch, Call_Outcomes, Forecast_Record, Trial_Labels, Shadow_History and S1_Gate, Consistency_Check | `scripts/evidence_board.py`, `learning_watch.py`, `call_outcomes.py`, `forecast_record.py`, `trial_labels.py`, `run_shadow_scorer.py`, `consistency_check.py`, `track_performance.py` | Daily and weekly |
| Learning and measurement | Selection_Audit, Selection_Scenarios, Decision_Ledger, Adaptive_Book, Paper_Book | `scripts/selection_audit.py`, `selection_scenarios.py`, `decision_ledger.py`, `adaptive_book.py`, `paper_book.py` | After the nightly archive chain |
| Watches | IPO_Watch, Rebound_Watch | `scripts/ipo_watch.py`, `rebound_watch.py` | Daily |
| Operations | Universe maintenance, acceptance, backups, the sync watchdog | `scripts/universe_maintenance.py`, `tfb_acceptance.py`, `backup_workbook.py`; `apps_script/24`, `29` | Daily |

The table is our map, not a full list. Please add any page or script we missed.

## 4. What the evidence shows now

All figures below are system-level. They come from the tradable US names of Global_Markets in the decision ledger (31 Oct to 4 Dec 2026, about 2,900 names a day).

**A. The investable list emptied.**
- 67 names read INVEST on 31 Oct.
- None from 23 to 28 Nov, while the market gate was on hold.
- One name on 3 and 4 Dec.

**B. The label is unstable.** Over the 20 ledger days to 4 Dec:

| Label | Name-days | Still INVEST the next day | 3 days later |
|---|---|---|---|
| Today's label | 225 | 62% | 28% |
| INVEST on 2 of the last 3 days (a shadow label, observe only) | 232 | 75% | 35% |

**C. Why names leave INVEST.** There were 312 exits in total:

| Cause | Exits |
|---|---|
| The price fell and the momentum score was cut by 5 points or more | 118 |
| The momentum score was cut by 5 points or more while the price held or rose (see D) | 28 |
| The growth score moved by 8 points or more (see D) | 69 |
| "On the line": small score moves at the 70 line of the Conservative gate; the score fell 0.8 points on average | 61 |
| Another gate (engine HOLD, market on hold, REDUCE) | 36 |

**D. Inputs that flip.**
- Two fundamentals providers give different values, and the page publishes whichever answered on that run. For one name, revenue growth was +41.2% on one run and -19.0% on the next; the growth score went from 100 to 18 and the label from INVEST to WATCH. In 34 days, 515 of 3,027 names had a day-to-day growth-score jump of 20 points or more. Labels flip on weekend days, with no US session and the same price.
- The RSI is a plain average of the last 14 changes (`_compute_history_patch_from_rows`), not Wilder's. Old up-days leaving the window cut it while the price rises; in one case the page's RSI fell from 55.6 to 25.9 while the price rose. The momentum score gives 30% to a narrow bell around RSI 55.

**E. The label follows the price.**
- Names on their first INVEST day had beaten the market's middle stock by 0.56 points over the 5 days before.
- They then trailed it by 0.36 points the next day and by 0.45 points over 5 days.
- In one case a name rose 8.7% in a day, reached an overall score of exactly 70.0, read INVEST, was bought, and was stopped out the same day 8.4% lower.

**F. What ranks names.** These are November figures from the 4 Dec brief: the spread between the top and bottom fifth over 4 weeks.

| Score | Top fifth minus bottom fifth, 4 weeks |
|---|---|
| Forecast confidence | +5.9 |
| Distance from the 52-week high (nearer is better) | +5.4 |
| Overall score | +4.5 |
| Momentum (unsteady across 2-week windows: +1.7, -0.9, +1.6) | +6.1 |
| Growth | -5.4 |
| The riskier fifth | -7.8 |

The investable list did no better than SPY (-0.1 points). The eligible pool beat it: names of $2B or more, not rated STRONG SELL or AVOID, within 30% of their high (+3.2 points).

**G. Paper books.** The Adaptive Book takes the eligible pool, picks the 3 best names of each sector by a composite score, and weights them by inverse volatility. Its core arm beat SPY by:
- +0.62 points, 7 days on (15 days scored);
- +1.94 points, 14 days on (9 days scored);
- +2.39 points, 28 days on (6 days scored).

These are few days. Names pinned to a takeover price flatter the result.

**H. Health.**
- GitHub's scheduled runs start late. The archive's 02:05 Riyadh slot started 4.6 to 23 hours late over the last eight days, and the 03:20 deep-data slot had not started by 09:00 on 5 Dec. So each day's snapshot is taken at a random point of the US day.
- Render memory runs at 84–88% of 4 GB (your 4 Dec handover).
- yfinance returns 401 and 429 errors again and again; EODHD carries the fundamentals when it does.
- The Provider Target Coverage alert has failed since 30 Nov (Market_Leaders coverage fell from 42.0% to 29.4%).
- The whole test suite is advisory: it is not a required check.
- Apps Script changes go live only by a manual paste.

## 5. In place and in progress

Please do not redo these, but do challenge any of them.

**Built:**
- The decision ledger: every name's decision, frozen once a day. Version 1.1.0 (PR #1181) adds the label-stability part of section 4.
- The Adaptive Book, the Selection Audit and Selection Scenarios.
- The score-only HOLD rule, live from 5 Dec: the engine no longer cuts a name to REDUCE or SELL on its overall score alone.
- Today Action Plan 1.12 and Exit Plan 1.10.
- Your #1178 and #1179.

**Designed for observe mode (step 2 of the agreed order):**
- **A.** The label decided over several days. A name reads INVEST when it read INVEST at the close of 2 of the last 3 US sessions, at the Conservative-gate line only; hard gates still act at once. The history is kept in Redis; observe mode writes a tag in Warnings, with no new column.
- **B.** One value per company and field for the fundamentals that two providers give differently. A field where the providers disagree is marked disputed and scored neutral.
- **C.** Wilder's RSI.
- A decision on A comes after 10 sessions, around 19 Dec.

**Selection track:** the H1 and H3 scorers of the pre-registered trial, before 2 Jan 2027.

**Not switched on:** `TFB_PLAN_CONFIRM` (a plan rule that delays entry). The three confirmed buys in the window lost too.

## 6. What to review

### 6.1 Every page and script in 3.1

For each, answer:
1. Is the analysis correct? Check formulas, thresholds, units, data freshness, and missing or alternating inputs.
2. Does its output improve the final decision, and which measurement shows it? If none does, say what would.
3. Does it agree with the other pages: one final decision per stock, and Today_Action_Plan as the only source of orders?
4. What is missing, what is noise, and what should be merged or retired?
5. What is the one change that would most improve its analysis or recommendations, and how do we test it?

### 6.2 Questions by layer

- **Data:**
  - Which fields besides revenue growth alternate between providers (margins, P/E, EPS, FCF, analyst targets)?
  - What is the best rule for a value of record?
  - Should a disputed field be scored neutral or dropped?
- **Scores and the rating ladder** (`core/scoring.py`):
  - Weights, penalties and the momentum bell.
  - Why growth and risk rank names the wrong way.
  - What a better composite would be, given section 4F.
- **Gates** (`_apply_investability_gate`):
  - Is the Conservative gate's hard line at 70 the right tool, or should it be a band with hysteresis, or a rank?
  - Which gates cost the most return?
- **Selection** (the Top 10 and the Daily Plan picks):
  - How should 2 to 3 investable names a day be found in any market state, without the list emptying?
  - How do we stop buying the day's spike (section 4E)?
- **Forecasts:** are the 1-, 3- and 12-month forecasts calibrated, and do they add anything to the rank? How should they be used?
- **Exits and risk** (Exit_Plan, Risk_Watch):
  - Stops and targets per stock.
  - How to tell a temporary fall from a lasting one.
  - How to meet "lose less than half of the market's fall" while staying fully invested.
- **News and macro:**
  - Does the news reading change decisions for the better? Its accuracy has been measured since 24 Nov.
  - What would make it predictive rather than descriptive?
- **Learning:** is the system actually learning (Evidence_Board, Learning_Watch, the trials)? What loop would move the hit rate, and how should it be guarded against over-fitting on a month of data?
- **Pages and alignment:** too many pages? Which pages should the owner look at every day, and which should be retired or merged?
- **Operations:**
  - What is the cure for the late schedules, given that chained runs are on time?
  - Render memory, provider errors, the coverage alarm, required checks, and the manual Apps Script paste.

### 6.3 Disagree where you should

Say plainly where our diagnosis (section 4) or our build order (section 5) is wrong, and show the evidence.

## 7. Data you can ask for

Write the SQL you need for BigQuery dataset `tfb_archive`. Claude will run it and send the results back. The tables:

| Table | Contents |
|---|---|
| `decision_ledger` | One row per day, page and name since 31 Oct: rating and its rule, gate, first binding reason, every score, forecasts, flags |
| `global_markets` and `v_universe` | Daily page snapshots, all columns |
| `market_series_daily` | SPY and the sector funds since Nov 2023 |
| `v_bars_clean` | Daily bars for about 1,100 symbols since Nov 2024 |
| `adaptive_book` | The paper books |
| `today_action_plan` | The plan archive |
| Outcome views (`v_outcome_engine`) and the call and forecast records | Results of past calls and forecasts |

## 8. What we need back

1. **An executive summary in Arabic**, one page: the verdict, then the 5 actions that matter most.
2. **A page-by-page table:** page · scripts · verdict (keep, fix, merge or retire) · the top improvement · evidence · effort.
3. **Findings ranked by severity** (critical, high, medium, low), each with file and line, the evidence, and its effect on the recommendations.
4. **Proposals ranked by expected effect on the owner's targets.** For each: the change; why it should work; how to test it on the archive (the query or replay); the observe-mode switch; the evidence that would turn it on; the risks.
5. **What not to change, and what to stop doing.**

**Rules for any code change.** Proposals come first. If you write code, use small draft PRs, one change each:
- with tests and a commit sheet in `docs/evidence/`;
- behind an observe-mode switch.

Do not merge, deploy to Render, change settings or touch IBKR. Claude reviews every PR before the owner merges it. The repository is public, so keep amounts, quantities, holdings and account numbers out of everything.

Not financial advice; the owner decides and executes every trade.
