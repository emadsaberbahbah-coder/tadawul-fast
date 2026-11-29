# Commit sheet: ledger at the 3.75 peg (21 v1.5.1) and the v2 run budget (27 v1.4.10)

Date: Sun 29 Nov 2026, evening, Riyadh.

Owner's request (19:31): "if there is any update required let's do that". This follows the full review of the 19:21
workbook export.

## 21_Portfolio_Ledger 1.5.0 -> 1.5.1: active lots at the 3.75 peg

**Why.** Consistency_Check (18:51) read "C6 FX MISMATCH - the ledger values USD at 3.7532, not the 3.75 peg: USD
holdings read 43 SAR higher". The ledger took the active rate from the TFB_FX_LOOKUP table, which holds a live USD/SAR
quote. The v1.4.1 guard replaces only a rate outside the band [3.74, 3.77], so 3.7532 passed. The rule of record is
that USD is valued at the 3.75 peg on every page.

**What changes.**

- An active lot in a pegged currency (USD) is valued at 3.75 whenever the table gives a rate. This is done by the PURE
  function `plFxPegSnap_`.
- The status line names the snap once: "fx peg 3.75: USD (table 3.7532)".

**What does not change.**

- Closed lots keep the rate frozen when they were finalized. History is not rewritten.
- The band guard is unchanged.
- A missing table rate still reads "fx missing".
- Other currencies are unchanged.

**Switch.** Script Property `PL_FX_PEG_SNAP` = off restores 1.5.0.

## 27_Decision_Pages_v2 1.4.9 -> 1.4.10 [RUN-BUDGET]

**Why.** In 7 days, buildDecisionPagesV2 was stopped at the 6-minute limit on 15 hourly runs, about 9.6%. The second
page started whenever the first had used less than 4.5 minutes. A slow first page therefore left too little time, and
the run was stopped while it was writing.

**What changes.**

- Each page's build time is recorded: the last 5 per page, in Script Property `DP2_PAGE_MS`.
- The second page starts only when the time used plus its own longest recent build (x 1.15) fits under 330 s. While
  nothing is recorded, 150 s is assumed.
- If it does not fit, the second page is skipped as before. Because it was built longest ago, it goes first at the next
  hourly run.
- The run line says why it skipped: "it needs about N s and M s were left before 5.5 min".
- A failed build is not recorded as a build time.
- With render priority off, buildDecisionPagesV2 takes the same path without its yield. The page built longest ago
  goes first there too, so a skipped page is never starved (Codex P2 on #1123).
- The self-test gains a line "run budget (DP2_RUN_BUDGET)".

Nothing on either page changes. **Switch.** `DP2_RUN_BUDGET` = off restores the 1.4.9 rule.

## Review items checked with no code change

- **`_IBKR_Account` / `_IBKR_Orders`** (last written 17 Oct and 28 Sep). They are fallbacks only:
  - Decision Pages v2, exit_plan and consistency_check read the hourly IBKR capture first.
  - A tab older than its limit is treated as "unknown", never as working orders.
- **Portfolio_Decision_v2's latched rule exits** on five holdings. These work as designed (the 1.2.5 latch):
  - while the final decisions are read, they send no alert, and the page shows the plan's HOLD;
  - each of the five would have sold below today's price.

## Files

| File | Change |
|---|---|
| apps_script/21_Portfolio_Ledger.gs | 1.5.0 -> 1.5.1 |
| apps_script/27_Decision_Pages_v2.gs | 1.4.9 -> 1.4.10 (9 enumerated hunks, tests/js/dp2_edits_v14100.json) |
| tests/test_pl_v151_fx_peg_snap.js / .py | new, K1-K4 + 3 mutants, 7/7 |
| tests/test_dp2_v14100_run_budget.js / .py | new, B0-B5 + 5 mutants, 11/11 |
| tests/js/dp2_history.js, tests/test_dp2_v1490_one_word.js | the history chain reads v1.4.9 through the v1.4.10 hunks |

## Evidence

- All DP2 harnesses and `tests/js/*.test.js` pass.
- `pytest` passes for the 20 suites that read 27_Decision_Pages_v2 or the history chain (112 tests), and for the 21
  ledger readers (635 tests).
- The Apps Script syntax check compiles 34 sources.

## Deploy

After the merge, paste 21 and 27 into the Apps Script project. Claude can do it in the connected browser. Then run:

- `plSelfTest`. It must read 1.5.1 and "fx peg snap (active lots): OK".
- `refreshPortfolioLedger`.
- `dp2SelfTest`. It must read 1.4.10 and PASS.

Consistency_Check C6 then reads MATCH on its next run. No trigger, property or token change is needed.
