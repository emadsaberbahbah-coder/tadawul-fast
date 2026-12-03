# TFB Commit Sheet — selection_audit 1.2.0 (alternative sets and scoring check)

Date: 2026-12-03 (Thursday, night) · Lane: GitHub Actions (🚪 Selection Audit) · Gate: `TFB_SELECTION_AUDIT` (unchanged) · Observe only · No Render change · No rating, gate, plan or order changes.

## Why
Owner, 3 Dec 2026 at 18:47 Riyadh (in Arabic): do a deep review over a larger number of names, with more reviews, then build what is required. This follows his file of the 132 monthly US sector leaders of 2026, which showed that the system chose none of them. Most leaders were microcaps or event-driven jumps.

Read that night on the archive (BigQuery, read-only connector), three ways:

1. **Prices, 15 months.** 6,108 stock-months: the 534 US names with archived bars, month ends Aug 2025 to Oct 2026, price 5 or more, $1M a day or more, each against its sector fund over the next 21 sessions.
   - Names more than 30% under their 6-month high lagged the fund by 2.5 points a month (t -2.1). The sector leaders' profile (that, plus the most volatile fifth) lagged by 2.3.
   - Names 15–30% under their high beat the fund by 1.1 (t +2.2).
   - A rise of 20% or more in a month predicted neither a fall nor a further rise.
   - A rise of 10–20% without an uptrend lagged by 1.1 (t -2.4).
   - Ranking by 3-month strength against the sector fund showed nothing.
   - The bars cover names the system already follows, so the sample is not the whole market.
2. **The engine's own calls, Jun to Nov 2026,** one per name per week, one month after the call against SPY or TASI:
   - **US (1,039 calls):** REDUCE/SELL calls (72) beat SPY by 2.6 points. Buy calls (399) beat it by 1.3, HOLD calls (568) by 0.1. Moderate-risk calls beat it by 1.9, low-risk calls by 0.0.
   - **Tadawul (535 calls):** every group lagged TASI; the buy calls lagged it most (-3.5).
   - Weekly calls on the same name overlap, so these counts overstate the evidence.
3. **Every tradable US name, November, at closing prices:** 2,943 names over four weeks, and 8,785 name-windows over three two-week windows (SPY -3.6% over the four weeks).
   - STRONG SELL/AVOID names lagged SPY by 10.8 points; 25% beat it.
   - REDUCE/SELL names of $2B or more and low or moderate risk (814) beat it by 5.2; 74% beat it.
   - The investable names (66) were 0.1 behind SPY.
   - The overall score ranked the names the right way: its top fifth was 4.5 points over its bottom fifth, and the top fifth was ahead in all three two-week windows.
   - So did distance from the 52-week high (+5.4), the sector-adjusted score (+5.3), forecast confidence (+5.9) and momentum (+6.1).
   - Risk ranked the other way: the riskiest fifth lagged the safest fifth by 7.8. So did growth (-5.4).
   - Quality and value showed nothing.
   - The 1,345 names of $2B or more, not rated STRONG SELL/AVOID and within 30% of their high, beat SPY by 3.2 points (69% beat it). That is more than any set picked from them by score: the 2 best of each sector +1.3, the 22 best overall -1.0.

One month of ratings (the universe archive starts 31 Oct 2026) is no basis for changing any rating or gate. Nothing in the system measured these sets or the scores month after month; this change does.

## What
`scripts/selection_audit.py` 1.2.0. These groups are added at four weeks only, read once from the clean names of the window:
- the REDUCE/SELL names of $2B or more and low or moderate risk, as a new restriction line;
- the eligible pool;
- the 2 best overall scores of each sector in the pool;
- the top and bottom fifth of the tradable names by each of ten scores: overall, sector-adjusted, momentum, quality, value, growth, risk, distance from the 52-week high, the engine's 1-month forecast, and forecast confidence.

Two page sections follow section 1:
- **2. ALTERNATIVE SETS OVER THE MONTHS:** each set against the investable names, by the same 3-month rule. A case to follow a set as a paper arm is for the owner to decide.
- **3. SCORING CHECK:** per score, one window each calendar month, the months the top fifth did better than the bottom fifth.
  - Ahead in two months of three or more: "ranks the right way".
  - Ahead in one month of three or fewer: "ranks the wrong way", which is a case to review the score's weight, for the owner to decide.
  - Otherwise: "mixed".
  - Three months are needed before any reading.

The run log adds two counts: alternative sets with a case, and scores ranking the wrong way. `verify_deployment.py` pins 1.2.0.

## Evidence
- `tests/test_selection_audit.py`: 16 tests. V1 is new, with 3 tests:
  - the read, and j4 read once;
  - the sets, the months, the readings at their limits, and the two sections;
  - the run log, which names no symbol.

  The 13 earlier tests were updated for the new section numbers and the extra restriction.
- Hand mutants: 38 of 38 on the new code were killed.
- The new SQL ran in BigQuery on the four-week window of 1 Nov. Its figures match the study above exactly: pool 1,345 at +3.24 against SPY; 22 names at +1.29; 814 at +5.19; investable 66 at -0.06; overall top/bottom +0.96/-3.51.
- A first version named the ranked table 23 times in a union. It ran over ten minutes and was cancelled. It was rewritten as one read with UNNEST, which ran in seconds, and a test now holds it to one read.
- The full read stays far under the reader's 5,000 rows: about 23 more rows per four-week window.
- Checks: ruff (E9, F63, F7, F82) clean; workflow audit 0 errors; render env contract current; manifest pin tests pass.

## Not covered
- No rating, gate, weight or plan changes. Lifting a restriction, starting a paper arm and re-weighting a score are each the owner's decision, after three months.
- The scores' fifths are taken over the clean names only (both prices are closes), like every other group of this page.
- A standing page of the engine's own calls (US and Tadawul) against sector funds is not in this change.
- A price backfill of the whole universe, to read more than one month at once, is not in this change.

## Rollback
`git revert`, or `TFB_SELECTION_AUDIT=off`.
