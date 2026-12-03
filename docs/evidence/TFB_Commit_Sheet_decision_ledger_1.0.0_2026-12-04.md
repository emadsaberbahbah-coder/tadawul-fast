# TFB Commit Sheet — decision_ledger 1.0.0 (the pre-gate decision ledger)

Date: 2026-12-04 (Friday, night) · Lane: GitHub Actions (📒 Decision Ledger) · Gate: `TFB_DECISION_LEDGER` (default on; repository variable) · Observe only · No Render change · No rating, gate, plan or order changes.

## Why
On 4 Dec 2026 at 00:19 Riyadh, the owner asked (in Arabic) to take ChatGPT's advice on every script behind the investable / watch / do-not-invest decision, and to keep discussing until the best way is found. His reason: the decisions have been of low quality, ignore facts that affect the whole system, and miss the most profitable companies.

The outside review ran in two rounds. Both are recorded in `docs/reviews/`, with round 2 added in this change. It agreed a build order. Step 1 is a **pre-gate decision ledger**: one record per name and day, frozen at the cut, of what the engine decided and why. In ChatGPT's words, "it starts the evidence clock for rejected and accepted names on the same day" and counts score-only exclusions and horizon disagreements at once (round 2, question 8). Step 1a, freezing the audit's sets at entry, is PR #1160.

**Read on the archive with this change's SQL, 1 Nov 2026, all US rows of Global_Markets (4,964 names, 2,952 of them tradable):**
- **757** were REDUCE only because the overall score sat between 50 and the live HOLD floor. The live floor is **55**, not the code default of 65: that is the score band the reasons show. This is the canonical fallback, with no risk rule involved.
- **491** were rated ACCUMULATE by the ladder (a positive three-month forecast, scores 58–68) but shown as something else. Of these, 480 were held at the watch list by the **conservative gate**, which requires a score of 68 or more. This is the largest single blocker of buy-side ratings.
- **0** had 3-month and 12-month forecasts of opposite sign. The horizon conflict ChatGPT raised is real in the code, but it did not fire on this day.
- **1** had no 1-month forecast.

No record kept any of this per day.

## What
**`scripts/decision_ledger.py` 1.0.0, run on each successful "🗄️ BigQuery Archive" run, or on dispatch.**

1. **Find the days to freeze.** It reads the archive's snapshot days from 31 Oct 2026 and the days the ledger already holds. If no ledger exists yet, it takes this as the first run.
2. **Freeze them, append-only.** Each day not yet frozen is frozen, oldest first, at most 40 a run, never the current UTC day. One query job appends them to the BigQuery table `decision_ledger`, which is partitioned by `cut_date` and clustered by page, market and symbol. A day is written once and never replaced. The job is atomic: all of the run's days, or none.

   There is one row per day, page and symbol, for both Global_Markets and Market_Leaders. Each row is keyed `day|page|symbol|1.0.0` and holds:
   - **The cut:** the day, the capture time, and whether the capture came before 08:00 UTC.
   - **The listing:** page, market, symbol, asset class, sector, industry, currency, price and the time it was refreshed, market value, dollar volume, and `tradable_us`.
   - **The rating:**
     - the final rating, with its detail, source and scorer version;
     - `rating_rule`: which rule of `compute_recommendation` fired, read from the reason the engine wrote. There are 18 rules, tested in the ladder's order, else `other`.
     - the ladder's own rating, and whether the final rating differs from it;
     - the "no new capital" tag.
   - **The gate:** status, action, block reason and `first_binding`.
   - **The inputs:** the scores, risk, data quality, reliability, forecast confidence, the 1, 3 and 12-month forecasts and their source, the distance from the 52-week high, and the 30-day volatility.
   - **The trial flags:** `score_only_reduce` / `score_only_sell`, `accumulate_held_back`, `horizon_disagree`, `forecast_1m_missing`, `eligible_pool_us`.
   - **The frozen ranks** among the day's tradable US names: `sector_rank_us` and `score_fifth_us`.
3. **Write the Decision_Ledger tab.** For the US tradable names and for the Saudi names, it shows these counts day by day: investable, score-only REDUCE, ACCUMULATE held back, horizon disagreements, missing 1-month forecasts, and the eligible pool. For the latest day it shows what held the names first.

**Also in this change:**
- `.github/workflows/decision_ledger.yml` 1.0.0.
- `verify_deployment.py` pins decision_ledger 1.0.0.
- `ci.yml` 1.1.126 adds the `tests/test_decision_ledger.py` lane.
- `docs/reviews/TFB_Outside_Review_ChatGPT_Round2_2026-12-04.md`: round 2, as the owner received it.

## Evidence
- `tests/test_decision_ledger.py`: 23 tests (D1, Q1 ×12, J1 ×2, S1, G1, N1 ×5, Y1).
- Hand mutants: 42 of 42 killed. A first pass left two alive, both on the dry run's page. A test now reads the page through the dry run's log line, and a dry run on the first run makes no summary read.
- Review fix (Codex, P2): the freeze job's name is now fixed by the ledger layout, the oldest day to freeze and an attempt number (`tfb_ledger_1-0-0_<day>_<n>`), never by the run. A rerun that finds the name taken (HTTP 409) reads that earlier job: still running, it waits for it; done, it adopts it and reads the ledger's days again; failed (nothing written), it tries the next attempt's name (at most 20). So a job left running after a timeout or a failed read can never be joined by a second `WRITE_APPEND` of the same rows. Tests: J1 rewritten, two new (an earlier job running, done, failed; a rerun adopting it); 23 tests in all; 16 more hand mutants, all killed.
- The freeze SQL ran in BigQuery as a read on 1 Nov: 4,964 US rows (2,952 tradable), 255 Saudi rows, one key per row, and 1 US reason matching no rule.
- Checks: ruff (E9, F63, F7, F82) clean; workflow audit 0 errors; render env contract current. The manifest pin, workflow and CI-verdict suites pass (63 + 125 tests).

## Cost
The first run freezes about 34 days: about 15 MB a day for both pages, roughly 0.5 GB in all. After that, about 15 MB a day. The page reads 40 days of the ledger's few columns.

## Not covered (later steps of the agreed order)
- **Outcomes:** joined in their own table keyed to `decision_key`. A join never overwrites a decision.
- **Each gate's own verdict:** the archive carries only the first binding reason. Recording every gate needs the engine.
- **Fills, costs and cash.**
- **The trials themselves:**
  - admitting the score-only REDUCE names;
  - one 21-session horizon for both the rating and the veto;
  - sector ranking, then sizing.

## Rollback
`git revert`, or repository variable `TFB_DECISION_LEDGER=off`. The table is research data; the live system never reads BigQuery.
