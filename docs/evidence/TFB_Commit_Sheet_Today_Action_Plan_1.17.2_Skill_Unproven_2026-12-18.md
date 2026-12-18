# Commit sheet: today_action_plan 1.17.2 [SKILL-UNPROVEN], 18 Dec 2026

## Why

On 18 Dec 2026 at 00:58 Riyadh, the owner asked whether the buys earn the best return.

ChatGPT's P3 ruling the same night: make no live change, and have the page say "Selection skill unproven. Historical and forward validation in progress."

The replay that night (read-only, counts only) supports that wording:
- Paper buys were held four weeks from each weekly formation (paper_recommendations 1.1.0).
- The three closed formations gave 108 new buys.
- Within each formation's own eligible universe, over the same opens, they ranked at a mean percentile of 0.50, 0.44 and 0.29.
- 40 of the 108 finished above the universe median.
- 14 of the 108 finished in the top quartile, against 27 expected by chance.

## What changes

The subtitle under the Today Action Plan's title gains one clause after "not an order":

> selection skill unproven: historical and forward validation in progress

This is a wording change only. No step, tile, pick, check, gate or order changes.

## Tests

- `tests/test_tap_v1172_skill_unproven.py`:
  - U1: the clause is in the subtitle, once.
  - U2: the rest of the page reads as before.
  - U3: the version, the pin and the CI lane.
- The older version checks now accept 1.17.2. Every `tests/test_tap_*.py` passes: 308 tests.

## Deployment

The page is written by the GitHub Actions run of `scripts/today_action_plan.py`. The next scheduled run carries the clause. There is nothing to paste and nothing to deploy on Render.
