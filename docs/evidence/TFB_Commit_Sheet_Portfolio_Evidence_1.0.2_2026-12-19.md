# Commit sheet — portfolio_evidence 1.0.2 (19 Dec 2026)

## Why

The owner asked on 19 Dec 2026 (00:28 Riyadh) for a full-project review with ChatGPT to improve performance. ChatGPT's ruling on that review approves the performance research programme with amendments. Its first priority, P0, is to repair the forward evidence before the forward record is ever switched on. The forward record stays held.

It reproduced three failures in portfolio_evidence 1.0.1 (main at 8eea6f2d) and supplied a regression file. That file is added unchanged:

`tests/test_portfolio_evidence_review_8eea6f2d.py`, SHA-256 `acb3478d0007f77e362827af8fb5638da8cdfb4276001825533392c51ab29eff`. It had 3 failing tests and 5 passing controls; all 8 now pass.

## What changes

| Finding | Reproduced behaviour | Fix |
|---|---|---|
| R1 | An issuer that appears under its old code for three sessions and its new code for two fails C-3. | C-3 persistence counts the session's verified, effective-dated issuer (`issuer_key`). A renamed code keeps its issuer's appearances. |
| R2 | A reassigned code inherits another issuer's earlier appearances. | Persistence counts the issuer, not the code. A code-level name, from the history or from a forward name without a verified episode, is counted by its code and never matches a verified issuer. |
| R3 | Adding a negative week 105 changes a passing 104-week verdict. | Once the fixed 104-week window is complete, every qualification input stops at its terminal cutoff: the formation close that ends week 104. That covers the strategy drawdown, the matched drawdown, the matched minimum wealth, and the matched trades still queued at that close, which the simulator now records at every formation close (`queued_at`). The cutoff is reported (`terminal_cutoff`). Before the window is complete, nothing changes. |

Two report labels also change:
- The equal-weight arm is shown as `EW_RECOMMENDED_CALLS` (`display_name`); the stored identifier `ew_universe` is kept. It holds the unheld US one-month BUY/STRONG BUY/ACCUMULATE calls, not the eligible universe.
- A comment now states that `average_invested_pct` is the mean share of wealth invested, not the share of sessions with money invested.

## What does not change

- The C-3 definition: the config already says "each issuer counted once a session", and the code now does what it says. The arms, the portfolio rules and the promotion thresholds are also unchanged.
- `config/portfolio_evidence_v1.json` and its pin.
- The forward record stays held, and the registered start dates are unchanged: capture 4 Jan 2027, formation 8 Jan, execution 11 Jan.
- Nothing live reads this script's output.

## Still required before the forward record may be switched on

From the same ruling, these follow in a separate version:
- Target availability: the actual capture time of each Signal_History row is kept and checked, so a target first obtained after the open never decides a selection.
- Effective-dated sector and issuer maps throughout the simulation. The forward dictionaries currently let a later observation overwrite an earlier one.
- The registered D0, D2, adverse-exit and unresolved corporate-action vetoes are enforced in the verdict itself.
- The exchange calendar covers all of January 2029, with a test that an opening execution cannot use that day's close.

## Tests

- `tests/test_portfolio_evidence_review_8eea6f2d.py`: the reviewer's file, unchanged; 8 tests.
- `tests/test_portfolio_evidence_v102.py`: 18 new tests covering the issuer key cases, verified renames with C-2 order kept, three of five against two of five, code-level against verified, the formation session, missing captures, a matched trade queued at the cutoff against one queued only after it, the state before the window is complete, strategy and matched losses after the cutoff, the simulator's queue record, and the display name.
- `tests/test_portfolio_evidence.py`: unchanged; all pass.
- 13 mutations of the new code were checked, and all are killed.
