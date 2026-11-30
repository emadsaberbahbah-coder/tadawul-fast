# Commit sheet: 10_My_Portfolio 1.5.23 [ASSET-CLASS] and 27_Decision_Pages_v2 1.4.11 [STEP-LOG] [OFFER-STOP]

Date: Mon 30 Nov 2026, morning, Riyadh.

Owner's request (09:12): a deep review of each page, a health check, and today's plan with the pending updates that
were planned for today. This builds fixes 3 and 4 of that review (the Apps Script part). The Python part (fixes 1, 2
and 5) is a separate PR.

## Why

**3. A holding showed BLOCK because one field was missing from the broker capture.** The IBKR capture of 08:41 listed
six positions. On one of them the `asset_class` field was missing. The same contract read STK in every earlier capture.

My_Portfolio gives a native symbol only to an STK position, so that holding was left unlinked. Portfolio_Decision then:

- showed it BLOCK (custody_unknown);
- withheld the new-money verdict on every holding;
- left the KPI tiles blank.

The shares, the currency and the broker's count all matched. The owner's rule of 15 Nov is that this page must not
show a holding as BLOCK.

**4a. The Decision Pages timeouts cannot be diagnosed.** 1.4.10 went live on 29 Nov, and nine hourly runs followed.
Of those nine:

- The 02:40 run was still stopped at the 6-minute limit.
- The 04:40 run took 328 s.

The recorded page builds took 33-144 s. The stopped run's log held only "Exceeded maximum execution time", so nothing
says which step used the time.

**4b. A cash-offer holding was asked for a stop in one cell only.** The holding is under a cash offer and its sale is
manual. Its final decision (Today Action Plan 1.9.0) asks for no stop order. The Decision Pages "Dyn stop" cell still
read "no broker stop - place <stop>".

## What

### 10_My_Portfolio 1.5.23

**[ASSET-CLASS].** `pdIbkrNative_` treats a missing asset class like STK for a plain ticker. A USD position whose
symbol has no space gets its `.US` name. An option or class-share description is never read without its class.

These cases are unchanged:

- A position whose asset class is present and is not STK (an option, a fund, a bond) still gets no native name.
- A link still needs exactly one position with that name and currency.

Functions added 0, removed 0. One condition changed.

### 27_Decision_Pages_v2 1.4.11

**[STEP-LOG].** Each step of a run writes one console line with the seconds used so far, for example `[DP2 1.4.11] pd
done in 41s @97s`. The steps logged are:

- the run's start and its path (render priority, run budget or the 1.4.9 order);
- each page's start, end, failure or skip;
- the stale-row flags;
- the price-history download: each fetch of 20 s or more ("bars: name <i> of <n> took <s>s"), and the total (names,
  fetched, cached, seconds);
- a wait of 5 s or more for the bars cache lock.

A stopped run's Cloud log then ends at the step it was in. No symbol and no amount is written. Script Property
`DP2_STEP_LOG` = 0 / off / false / no turns the lines off. Nothing on either page changes.

**[OFFER-STOP].** When the final row says "no stop order is asked for", the "Dyn stop" cell reads:

> no broker stop - none asked (cash offer, manual sale)

The rule is in PURE `dp2FinalNoStop_`.

**Self-test.** `dp2SelfTest` gains one line: "step log (DP2_STEP_LOG): on/off · offer stop wording · core ok".

## Files

| File | Change |
|---|---|
| apps_script/10_My_Portfolio.gs | 1.5.22 -> 1.5.23 (3 hunks, tests/js/pd_edits_v1523.json) |
| apps_script/27_Decision_Pages_v2.gs | 1.4.10 -> 1.4.11 (14 hunks, tests/js/dp2_edits_v14110.json) |
| tests/js/pd_history.js | rebuilds v1.5.22 by reversing the v1.5.23 hunks (SHA-256 pinned); the chain reads on from it |
| tests/js/dp2_history.js | rebuilds v1.4.10 by reversing the v1.4.11 hunks (SHA-256 pinned); the chain reads on from it |
| tests/test_pd_v1523_asset_class.js / .py | new: 5 checks + 4 mutants |
| tests/test_dp2_v14110_step_log.js / .py | new: 11 checks + 5 mutants |
| tests/test_pd_v1522_total_return.js, tests/test_dp2_v14100_run_budget.js | read the previous version from the history chain |
| tests/test_pf_allcash_ok.py, tests/js/gas_ledger_fx_failed_state.test.js | version pin 1.5.23 |

## Evidence

- `test_pd_v1523_asset_class.js`: PASS 5/5, mutants 4/4 killed.
- `test_dp2_v14110_step_log.js`: PASS 11/11, mutants 5/5 killed.
- Every older My_Portfolio and Decision Pages harness passes on the rebuilt history.
- The full `pytest` suite passes locally. The figures are in the PR body.

## Deploy

After the merge, paste 10 and 27 into the Apps Script project. Claude can do it in the connected browser and check the
SHA-256 of each pasted file against the merge commit. Then run:

- `pdSelfTest`. It must read 1.5.23.
- `refreshPortfolioDecision`. The holding from the 08:41 capture must link, and no holding may read BLOCK
  (custody_unknown).
- `dp2SelfTest`. It must read 1.4.11, PASS, with the "step log" line ending "core ok".

No trigger, property or token change is needed. `DP2_STEP_LOG` is on when the property is absent.

Rollback: re-paste 1.5.22 and 1.4.10 from the commit before the merge.
