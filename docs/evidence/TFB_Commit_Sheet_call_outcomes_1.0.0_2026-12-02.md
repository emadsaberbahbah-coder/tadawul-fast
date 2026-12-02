# TFB Commit Sheet — call_outcomes 1.0.0 (every decision against what the price did next, and the missed opportunities)

Date: 2026-12-02 (Wednesday) · Lane: GitHub Actions (new workflow, chained after the two BigQuery archives) · Gate: `TFB_CALL_OUTCOMES`, on by default — the page writes its own tab and nothing else · No Render change · No Apps Script change · No decision, score, list or order changes

## Why
Owner, 2 Dec 2026 at 13:52 Riyadh: "against each symbol that we recommended to invest, did we check it's create gain or loss, even the symbols that we ask to avoid or not investment is there is any missing opportunities or not. This should be tracking ... in term of daily weekly monthly quarter and even yearly as may be some symbol will not appear in the short term but can be present in long term that missed opportunities."

What stood before this change:
- The calls are measured at one week, two weeks, one month and three months. Not at one day, half a year or one year.
- No page shows a result per symbol.
- The missed-winner record (`v_missed_winners`) reads one and two weeks only.
- The tracker's own maturity step runs by hand only (see "Found on the way").

## What
**`scripts/call_outcomes.py` 1.0.0** reads the outcome engine (`v_outcome_engine`: each call's entry bar from the archived bars) and the clean bar archive (`v_bars_clean`) with four SELECTs, and writes the tab **Call_Outcomes**:

1. **Decisions against what happened.** Per market (all, then each), horizon and decision (invest, watch, do not invest): calls, names, days, how often the price rose, the mean and median result, the share up or down 10% or more, the market's own index over the same dates, the mean excess over it, how often the call beat it, and a fixed reading. A do-not-invest row reads in its own words: "the avoid held" when the names lagged their index, "the avoid cost" when they led it.
2. **By when the call was made.** Per week, month, quarter and year of the call: the one-week, one-month and one-quarter results per decision.
3. **Every symbol called.** First and last call, the last decision, the days on each decision, the result since the first call and its excess over the index, the result since the last call, the mean result at each horizon, and a fixed reading. A name is "missed" when it was never a buy and stands 20 pp or more above its index since TFB first called it.
4. **Missed opportunities.** The watch and do-not-invest calls that beat their index by 5 pp in a week, 10 in a month, 20 in a quarter, 30 in half a year, 40 in a year, or 20 to the last bar. One row per symbol, the largest excess first, at most 200.

Horizons: 1, 5, 21, 63, 126 and 252 archived bars after the entry bar (one day, week, month, quarter, half a year, one year), and "TD", to the symbol's last bar. One call per symbol and day: the strongest decision of that day. A window stays inside one price basis of `v_bars_clean`. Close to close, no dividends, no costs. The index per market is the one `v_forecast_record` uses.

**`.github/workflows/call_outcomes.yml`** 1.0.0 runs it after every successful run on main of the bar archive and the index archive, and on dispatch (with a dry run). **`scripts/verify_deployment.py`** pins 1.0.0. **`.github/workflows/ci.yml`** 1.1.119 runs the new test file.

## What the record reads today (2 Dec 2026, calls from 28 Jun 2026)

| Market, horizon | Invest | Watch | Do not invest |
|---|---|---|---|
| All, one month | 48.7% rose, +1.28 pp on the index (832 calls) | 46.5%, +0.05 pp (4,145) | 43.8%, -0.34 pp (879) |
| All, one quarter | 35.2%, -1.25 pp (301) | 30.8%, -2.39 pp (1,699) | 24.6%, -3.79 pp (252) |
| US, one month | 49.8%, +2.03 pp (488) | 49.9%, +0.13 pp (2,014) | 46.2%, -0.30 pp (619) |
| US, one quarter | 42.9%, -0.83 pp (163) | 38.8%, -3.62 pp (898) | 25.2%, -6.47 pp (151) |
| Tadawul, one month | 31.8%, -1.90 pp (220) | 36.1%, -0.73 pp (1,422) | 38.3%, -0.33 pp (230) |

- The three decisions stand in their order at one quarter: invest above watch above do not invest. The avoid held in the US (the avoided names fell 6.95% on average over a quarter, 6.47 pp behind SPY).
- The invest calls did not make money on average in any market at one quarter, and the US ones were behind SPY there.
- Half a year holds one call and one year none: the calls start on 28 Jun 2026. The page says so in its verdict and fills those rows as the calls age.
- 1,801 symbols were called, in 9,920 calls. 930 of them have a scored window. Of the 234 scored names that were a buy at least once, 101 stand ahead of their index since the first call and 133 behind. 51 names that were never a buy stand 20 pp or more above their index.
- **871 called names have no archived daily bar for any of their calls** (857 watch-only, 10 avoided, 4 a buy at least once), so their result cannot be read and neither can an opportunity missed among them. The bar archive holds 1,114 symbols. The page gives each of these names its row, reads it "not scored: no archived bar for its calls", and counts them in its verdict.

## Found on the way (not changed by this PR)
The tracker's maturity audit runs only on a manual dispatch with `run_audit`, or on schedule when `TRACK_SCHEDULED_AUDIT=1` and `TRACK_DEDUP_MATURED` is `observe` or `enforce`. Both variables were set from 20 Oct, and the run logs show them read as `1` and `enforce` up to the scheduled run of 28 Nov at 22:08 Riyadh, the last one that audited. From the next scheduled run (29 Nov at 01:13 Riyadh) the logs show `TRACK_SCHEDULED_AUDIT: 0` and `TRACK_DEDUP_MATURED: off`, the workflow's defaults. The workflow file did not change in between, and no decision to switch them off is on record. No call matured after that, 2,497 were overdue by 2 Dec, and the S-1 gate's criterion 4 read "calibration row stale (69h > 48h)". One audit was dispatched on main on 2 Dec at 13:55 Riyadh: 987 calls matured, 1,510 stay pending (402 with no bar in the archive, 201 with bars that are not daily), and criterion 4 reads PASS over 2,533 checkpoints. The two variables are the owner's to set back (`1`, and `enforce` as he had it; `observe` also starts the audit).

This page does not depend on that audit: it scores from the archived bars.

## Review (Codex on #1141), fixed in this PR
- **P1, a window could cross a change of price basis.** `v_bars_clean` keeps a jump it cannot explain and marks it with a new basis; the reads dropped that column, so an unadjusted reverse split or a stretch on another price scale could read as a large gain or loss. The bars now carry their basis and a window's end bar has to share the entry bar's. Basis only counts upward, so the same basis at both ends means no break between them. Measured on 2 Dec: one window is left out (one watch call to date, -77.5% across a break); every one-month and one-quarter figure above is unchanged.
- **P2, a symbol's decisions were counted from its outcomes.** A call whose entry bar is the last archived bar has no window yet, so the symbol table dropped that call: the last decision and the day counts were those of the calls before it, a first buy after watch calls could still read "missed: never a buy", and a newly called name was absent. The decisions are now counted from the calls, scored or not, and the results joined to them. This is also what showed the 871 names the archive does not hold.

## Evidence
- `tests/test_call_outcomes.py`: 6 tests, Q1, R1, P1, N1 (two), W1 (the four reads; the fixed readings of a decision row and of a symbol; the page, its order, its caps and its numbers; off, a bad dataset, a failed query, an empty record, a dry run and a run; the workflow, the pin and the CI lane).
- Hand mutants: 50 of 50 killed, 13 of them on the two review fixes and the unscored names. A first run left three alive; each got a test.
- The four reads were run in BigQuery on 2 Dec through the read-only connector (about 0.6 GB each): the figures above are theirs.
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings. The 69 test files that read the deployment pins or the workflow audit: 1,806 passed.

## Not covered
- Close to close: no dividends, no costs, no slippage. A dividend payer reads slightly worse than it was.
- Calls of neighbouring days overlap, so a row holds far fewer independent results than calls. The readings need 30 calls on 10 days; that is a floor, not a test of significance.
- "Missed" is measured against the index, after the fact. It says what the watch list left on the table; it does not say the name could have been known in advance.
- A called name the bar archive does not hold is listed and not scored (871 today). Archiving the bars of every called name is a separate build, and the larger one for the owner's question: most of the names that could have been missed are among these.
- "Since the first call" is the result of the first call that has a window: a call whose window would cross a price-basis break is skipped.
- Symbols TFB never called at all are outside this page. `v_missed_winners` reads the universe at one and two weeks; a longer read of the universe is a separate build.
- The Learning Watch does not read this page yet.

## After the merge
The workflow runs after the next bar or index archive run, or on dispatch, and writes the Call_Outcomes tab. Nothing else changes.

## Rollback
Repository variable `TFB_CALL_OUTCOMES=off` (the owner sets it), or `git revert`. The tab can be deleted by hand.
