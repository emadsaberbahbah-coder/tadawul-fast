# Commit sheet - adaptive_book 1.0.0 (4 Dec 2026)

## Why
The owner asked on 4 Dec 2026 at 02:52 Riyadh (in Arabic) for a review of everything that keeps the system from the best names or from a correct evaluation. He also asked for the corrections or rebuilds that follow from it. In his words, the system should move from a conservative design that prevents taking opportunities to one that is more flexible, adaptive, financially stable and growing gradually.

What was read that night on the decision ledger: 33 frozen days, 31 Oct to 2 Dec 2026, about 2,900 tradable US names a day. Each name is measured against SPY, using only prices refreshed after the close.

| Group (first binding reason) | 1 week vs all names | 2 weeks | 4 weeks |
|---|---|---|---|
| Investable (the engine's list) | -0.55 | -0.64 | -2.64 |
| REDUCE on the score alone | +0.28 | +1.23 | +1.36 |
| SELL on the score alone | +0.37 | +1.15 | +1.93 |
| REDUCE for a stated reason | +0.47 | -0.45 | +1.03 |
| SELL for a stated reason | +0.14 | -1.60 | -0.41 |
| STRONG SELL / AVOID | -0.82 | -4.84 | -7.03 |

Factor spreads (top fifth minus bottom fifth, two weeks):
- the distance from the 52-week high ranks the right way (+3.12, positive on 8 of 9 days);
- the risk score ranks the wrong way (-3.59, positive on 1 of 9 days), and so does 30-day volatility (-3.32).

The 15-month price panel covers about 500 US names with a monthly rebalance. On it the lowest-volatility third lagged all names by 0.86 points a month (t -2.4, ahead in 5 of 15 months).

Within the names that passed the conservative score floor, the riskier ones lagged: risk 30-45 was -3.16 at four weeks, against -0.03 for risk under 30. The core arm therefore keeps the engine's risk cap of 45, and the broad arm drops it, so the record can tell the two apart.

## What
- `scripts/adaptive_book.py` 1.0.0 (new) - each day, using the ledger's own definitions (`decision_ledger.sql_freeze`):
  - **eligible pool:** US, tradable, 2 billion or more, a sector, within 30 % of the high, not BLOCKED, not STRONG SELL / AVOID, not REDUCE / SELL for a stated reason, not held by incomplete fundamentals, a market hold or unresolved scoring, and with an analyst consensus price. The consensus is read from the same capture of the archive, `target_price`. On the ledger, names without one did worse than those with one in every group. Among names that passed the conservative gate they were -1.35 over SPY at two weeks, against +0.01 to +0.20. Among the rest they were +0.41 at four weeks, against +1.22 to +2.92;
  - **composite:** the mean percentile of overall score, momentum score and nearness to the high;
  - **three arms:**
    - core: the 3 best of each sector, risk 45 or less, inverse-volatility weights, 8 % name cap (water-filled);
    - broad: the same arm with any risk;
    - pool: the whole pool, equal weights.
  - Booked once into `adaptive_book` (partitioned by book_date, append-only, fixed job name per oldest day, the ledger's 409 handling).
  - Scored 7, 14 and 28 days on from the frozen ledger (a close at both ends) against SPY, the engine's investable names and all tradable names.
  - Page Adaptive_Book: today's provisional core book, the scoreboard, and a weekly chain of non-overlapping weeks.
- `.github/workflows/adaptive_book.yml` - runs after a successful "📒 Decision Ledger" and on dispatch (dry run available).
- `tests/test_adaptive_book.py` - 13 tests (D1, Q1 ×2, J1 ×2, S1, G1, N1 ×5, Y1).
- `ci.yml` 1.1.127 lane; `verify_deployment.py` pins adaptive_book 1.0.0.

## Evidence
- Retrospective run of the same rules on the ledger days (the SQL of this script with the book read from the ledger table, the consensus from the archive):

| Arm | 1 week over SPY / over investable / days better | 2 weeks | 4 weeks |
|---|---|---|---|
| core | +1.56 / +1.64 / 8 of 11 | +1.94 / +2.25 / 9 of 9 | +3.17 / +4.08 / 5 of 5 (worst day +0.78) |
| broad | +1.33 / +1.42 / 8 of 11 | +1.71 / +2.01 / 9 of 9 | +2.94 / +3.85 / 5 of 5 |
| pool | +0.89 / +0.98 / 10 of 11 | +1.46 / +1.77 / 9 of 9 | +2.62 / +3.52 / 5 of 5 |
| investable | -0.09 | -0.31 | -0.90 |

  Without the consensus veto the core arm was +1.55 / +1.91 / +3.01 over SPY, with a worst four-week day of +0.29: the veto helps a little, and consistently.

  Weekly chain, 4 non-overlapping weeks from 31 Oct:

  | core | broad | pool | investable | all names | SPY |
  |---|---|---|---|---|---|
  | +0.76 % | -0.46 % | -0.43 % | -3.04 % | -1.87 % | -3.62 % |

- **Honest reading:** November 2026 was a falling month (SPY 755.7 on 30 Oct, 689.8 on 20 Nov). The core book moves less than the market: -3.5 in the -8.6 week, +3.5 in the +5.6 week. Much of its lead over SPY is that lower swing, which helps in a fall and costs in a rally. The lead over the investable names is broader: core was ahead on 22 of 25 day-horizons, in falls and in rises. Five weeks is a short record.
- Review fixes (Codex, two P2 findings):
  - **The name cap now holds.** A clip followed by a renormalisation could lift a capped name back above 8 % (one name at 10 % volatility and 32 at 45 % gave 8.36 %). The weights are now water-filled: the largest raws take the cap, and the rest share what is left in proportion. A book under 12.5 names is equal-weighted. Test `test_q1_the_weights_steady_names_weigh_more_and_no_name_passes_the_cap`. Live on 2 Nov and 2 Dec: weights sum to 1, and no cap binds (largest 6.6 % and 5.1 %).
  - **Both prices are the close of the session SPY is read at.** Each must be refreshed from that session's close and before the US open of its day (13:30 UTC), so a capture taken after the close (for example the 23:05 UTC archive) scores no name instead of comparing a different week. Every ledger day so far was captured before the open with the previous session's close, so the retrospective figures are unchanged.
- A day with no eligible name (an outage of the consensus, say) would have booked no row, been retried by every run under the same job name, and held back every later day. Each booked day now also gets one 'day' row (no symbol, no price, typed column by column), so a day is always booked once. The live check on 2 Dec gave core 33, broad 33, pool 1,199 and day 1.
- Hand mutants: 54 of 54 killed (run with `PYTHONDONTWRITEBYTECODE=1`). A first pass showed survivors whose same-size source edits had reused a stale .pyc; the harness now disables bytecode.
- The book SQL was run in BigQuery for 2 Nov and 2 Dec:
  - 33 names in 11 sectors for core and broad, and about 1,250 for the pool;
  - weights sum to 1, and the largest name is 6.6 % (2 Nov) and 5.1 % (2 Dec).
- The exact generated SQL, the consensus join included, ran for 2 Dec: core 33 names, pool 1,199, weights summing to 1, largest 5.2 %, no name without a consensus, 21 MB read.
- Checks: ruff (E9, F63, F7, F82) clean; workflow audit 0 errors; render env contract current; manifest pin tests pass.

## Cost
- The first backfill reads 33 snapshot days (about 0.7 GB), then about 20 MB a day.
- The score reads the book and the ledger (small).

## Not covered
- No engine change: the investable list, the gates and the ratings are unchanged. Adopting an arm, or changing a gate, is the owner's decision. The proposed live settings are in the night's review doc.
- No turnover cost or hysteresis yet (each day's book is scored on its own); the weekly chain is the closest to a held book.
- Saudi names: the pool is US only (the ledger's tradable floor is US).

## Rollback
Repository variable `TFB_ADAPTIVE_BOOK=off`: nothing is read and nothing is written. The table is research data, and the live system never reads it.
