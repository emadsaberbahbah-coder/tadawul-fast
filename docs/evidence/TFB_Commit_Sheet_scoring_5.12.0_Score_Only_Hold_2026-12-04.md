# Commit sheet - core/scoring.py 5.12.0 [SCORE-ONLY-HOLD] (4 Dec 2026)

## Why
On 4 Dec 2026 at 02:52 Riyadh the owner asked for a system that does not shut out opportunities. The recommendation ladder (`compute_recommendation`) ends in two score-only fallbacks:
- **REDUCE:** the overall score is from 50 up to the HOLD floor (55 live).
- **SELL:** the overall score is under 50 (from the AVOID floor of 15).

They fire when no risk rule, horizon rule or quality rule has. The overall score alone cuts the name.

On the decision ledger (31 Oct to 2 Dec 2026, about 2,900 tradable US names a day, closes only, against SPY), these names did better than all tradable names. They did better than the engine's investable names as well.

| Group | 2 weeks over SPY | 4 weeks over SPY |
|---|---|---|
| REDUCE on the score alone (about 570 names a day) | +1.64 | +3.10 |
| SELL on the score alone, score 42-50 (about 490) | +1.46 | +3.35 |
| SELL on the score alone, score 35-42 (about 85) | +2.17 | +5.22 |
| SELL on the score alone, score under 35 (about 13) | +1.78 | +5.33 |
| REDUCE for a stated risk reason | -0.04 | +2.78 |
| SELL for a stated risk reason | -1.19 | +1.34 |
| STRONG SELL / AVOID | -4.43 | -5.29 |
| The engine's investable names | -0.23 | -0.89 |

The rules with a reason (risk, consensus) separate the losers, and the score alone does not. A REDUCE or SELL label on the score alone tells a holder to cut names that went on to do better.

## What
- `core/scoring.py` 5.11.5 -> 5.12.0. A new switch, `SCORING_SCORE_ONLY_FALLBACK` (read at call time):
  - `reduce` (the default, also any other word) is byte-identical to 5.11.5;
  - `hold` makes both fallbacks return HOLD. The reason keeps the original words, so the decision ledger still names the rule (`reduce_score_only` / `sell_score_only`) and records the changed rating. The note "(score-only: HOLD, no new capital)" follows them.
- Untouched:
  - AVOID (score under 15, bearish consensus) and every risk rule (STRONG SELL / SELL / REDUCE);
  - the buy ladder and the quality and floor HOLDs.
  - Nothing becomes a buy rating, so the investable list cannot grow through this switch. Its effect is on labels and on holdings, where a name is no longer pushed to cut on its score alone.
- `verify_deployment.py` pins scoring 5.12.0; `tests/test_de_label_truth.py` follows the version.
- `tests/test_scoring_score_only_hold.py` (new, 4 tests): the default word for word; hold; nothing else moves; the version and pin.

## Evidence
- The four new tests pass. Every test file that touches scoring (18 files, 657 tests, 6 skipped) passes, and so do the manifest-pin and decision-ledger suites.
- Hand mutants: 9 of 9 killed (`PYTHONDONTWRITEBYTECODE=1`).
- ruff (E9, F63, F7, F82) is clean, and the render env contract is current.

## Not covered
- The switch is off until the owner sets `SCORING_SCORE_ONLY_FALLBACK=hold` on Render and the engine is redeployed.
- Five weeks of decisions in a falling month is a short record. The decision ledger keeps the record after the switch: `rating_changed` together with the `reduce_score_only` / `sell_score_only` rules.

## Rollback
Unset `SCORING_SCORE_ONLY_FALLBACK` (or set it to `reduce`) and redeploy. That gives 5.11.5 behaviour exactly.
