# Commit sheet — paper_book 1.5.0 [REAL]: a stop on the day of the buy, and dividends as the account keeps them

Date: 8 Dec 2026. Source: the outside review of that morning, findings CG-3 and CG-7, both accepted in `TFB_Adjudication_Outside_Review_and_Commit_Sheet_daily_plan_1.32.0_2026-12-08.md`.

## What was wrong

- **CG-3 (stop on the buy day).** `run_arms` checked a session's stops only for the positions held at its open (`before`). A position bought at that session's open was first checked against its stop the next session. A buy that fell through its stop on its own day was carried one night longer than the order at the broker would allow.
- **CG-7 (dividends counted in full).** Every position grew by the full dividend through the adjusted-close factor. That included SPY (arm D) and the index held by arm K. A Saudi resident keeps 70 % of a US dividend, so the book showed more money than the account would hold.

## The change

- **Same-day stop.** With `TFB_PAPER_ENTRY_STOP=on` (the workflow's default; the code's default `off` is 1.4.0), a position bought at a session's open is sold at its stop that same session when the session's low reaches the stop. It is labelled "stopped the day it was bought". A daily bar cannot say whether the low came before or after the fill, so the book takes the account's worst case. Every buying arm reads this rule (A, B, E, F, J and K).
- **Dividends as kept.** `TFB_PAPER_DIV_KEEP_PCT` sets the part of a dividend the account keeps: 70 in the workflow, and 100 in the code, which is 1.4.0. A position's dividend growth `g` (the adjusted close over the close since entry) counts as `1 + (g − 1) × keep`. This applies to:
  - every position;
  - arm C's holdings;
  - SPY (arm D);
  - arm K's index.

  The arms therefore stay comparable. A foreign issuer whose dividend carries no US tax is read at the same rate, which errs on the conservative side.
- **The page.** A note on the page names both rules.

## Rollback

Set the repository Variables `TFB_PAPER_ENTRY_STOP=off` and `TFB_PAPER_DIV_KEEP_PCT=100`.

## Tests

- `tests/test_paper_book_v150.py`, cases R1–R5:
  - the `kept()` arithmetic;
  - the same-day stop in A, F, J and K;
  - what the rule leaves unchanged;
  - kept dividends in arms A, C and D;
  - the knobs, workflow, version, pin and CI lane.
- The 1.4.0 suite now reads the version.
- `ci.yml` 1.1.152.

Not a licensed financial adviser; the owner decides and executes every trade.
