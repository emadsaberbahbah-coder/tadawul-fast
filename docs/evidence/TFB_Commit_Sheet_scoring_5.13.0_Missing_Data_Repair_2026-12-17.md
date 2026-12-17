# Commit sheet - core/scoring.py 5.13.0: missing inputs, in three modes, switched off

Date: 2026-12-17. Default off. With the switch off every score and label is 5.12.0's. **Not for activation**: see "Before any activation".

## Why

Two reviews of scorer 5.12.0 on 17 Dec, Claude's and ChatGPT's, found that a row which knows less can be rated higher. The first draft of this change answered with a floor: an absent input counted as the worst value. ChatGPT reviewed that draft the same day and showed that a floor on the score cannot make the label safe. This is the reworked change.

## The fault, on invented rows scored by 5.12.0

| Row | Overall | Label |
|---|---|---|
| Every input present | 70.73 | BUY |
| Every financial ratio removed | 73.57 | BUY |
| A -20% revenue growth present | 63.38 | REDUCE |
| That revenue growth removed | 71.68 | BUY |
| An RSI of 10 present | 61.68 | REDUCE |
| That RSI removed | 69.24 | BUY |
| A strong return on equity present | 65.15 | ACCUMULATE |
| That return on equity removed | 64.27 | REDUCE |

A gap can lift a row into a buy, and it can also drop one into a sale that rests on the score alone.

## Why the floor is not the answer (the reviewer's cases, reproduced)

With the floor on: a row with no ratio and a target 30% above the price still reads BUY at 68.06; removing an RSI of 10 still turns REDUCE into BUY; and an unknown revenue growth is scored exactly as a reported 75% contraction (quality 40.99, overall 54.36).

## The three modes of SCORING_MISSING_DATA_REPAIR

| Mode | Scores | Labels |
|---|---|---|
| off (default, and every word but the two below) | 5.12.0 | 5.12.0 |
| restrict | As off, to the digit | A row that lacks a required input reads HOLD. The original words are kept, with the note "incomplete data: HOLD, no new capital and no score-based sale", and the label it would have carried is kept for audit. An exit passes only when a risk rule fires at the best case for the missing inputs, and never more severely than the rules' own label. |
| floor | Worst case, for study only | Follow the floored score. Never for display. |

Required inputs, where they apply: return on equity, return on assets, operating margin, net margin, revenue growth, debt to equity (not for banks and REITs), and RSI. A fund is asked for RSI only. The wider set waits for counts of how often each input is absent.

The same rows under restrict:

| Row | Overall | Label | Kept for audit |
|---|---|---|---|
| Every financial ratio removed | 73.57 | HOLD | BUY |
| No ratio, target 30% above the price | 76.78 | HOLD | BUY |
| The -20% revenue growth removed | 71.68 | HOLD | BUY |
| The RSI of 10 removed | 69.24 | HOLD | BUY |
| The strong return on equity removed | 64.27 | HOLD | REDUCE |
| High risk, return on assets removed | 55.50 | REDUCE (risk rule, holds at the best case 56.13) | - |
| High risk, strong ROE removed (rules: SELL) | 54.59 | REDUCE (SELL would need the gap; best case 55.65) | SELL |
| High risk, rules say AVOID, ROA removed | 16.26 | STRONG_SELL (holds at the best case 17.48) | AVOID |
| High risk, margins unreadable even when filled | 56.01 | HOLD (no best case, so no exit is established) | REDUCE |

### Which exits pass (ChatGPT's ruling of 17 Dec, after the first rework)

The first rework let every exit decided by a risk rule through. The reviewer showed that the risk rules also read the overall score: with risk unchanged at 100, removing a strong return on equity lowered the overall score from 55.29 to 54.59 and turned REDUCE into SELL. The ruling: only independently established risk exits pass, a missing input never starts or worsens an exit, and an early AVOID must not hide a risk exit.

The rule now:

1. The row is scored again with each missing input at its most favourable value. RSI has no single best value, so a grid of 13 readings is scored. The highest overall score and confidence are kept: the best case, tagged `incomplete_best:<overall>,<confidence>`.
2. Every risk rule needs a high risk score and a weak overall score or confidence, so a higher score can only turn a rule off. A risk rule that fires at the best case therefore fires whatever the missing inputs are.
3. The exit that passes is the less severe of that rule's exit and the rules' own label. An AVOID reached early gives way to the risk exit established at the best case.
4. If a filled row still cannot be read, or a stored row carries no best-case tag, nothing is established and no exit passes.

The four risk branches are now one function, `_risk_rule`, with the same order, conditions and words; with the switch off every label is still 5.12.0's.

### A missing risk input (ChatGPT, 17 Dec, on the second and third reworks)

The risk score has the same fault as the others: an absent input hands its weight to the rest. With a 1-year drawdown of -10% a row's risk is 68.5 and its label REDUCE; with the drawdown missing its risk is 100 and its label SELL. A first answer bounded the risk below and ran the whole rule chain at that bound; the reviewer then showed two more holes in it: the chain is not monotone in risk (at 79 the REDUCE rule comes first; at the lower bound of 65 a score-based SELL fires), and a missing drawdown of -55% turned REDUCE into BUY.

The rule now:

1. A row that lacks a risk input of the main set (90-day volatility, 1-year drawdown, VaR, Sharpe) is tagged `risk_inputs_missing:<names>`. Its risk is bounded below with each absent input at its lowest-risk value (the third number of `incomplete_best`), and above with each at its highest-risk value (`risk_worst:<overall>,<risk>`).
2. On any row with a gap, required or risk, only a risk rule can establish an exit, at the best case and the lower bound on risk, capped by the rules' own label. A single risk rule is monotone; the chain is not.
3. A buy on a row that lacks only risk inputs stands only if the rules still give a buy at the highest risk, and no stronger than that buy. A row that lacks a required input never keeps a buy.
4. A stored page row is read by its tags; without the bound a tag would carry, nothing is established and the label is HOLD.

## Before any activation

The reviewer's release criterion, none of which is in this change:

1. The same restriction after the data engine's final classification, in the Top 10 and in the Daily Plan. The data engine can replace the scorer's label.
2. A replay of captured rows through the whole decision path, covering eligibility and order size.
3. Counts of how often each input is absent, by sector, label and selection stage. The archive does not hold return on equity or return on assets.
4. The treatment of the other inputs. Test R8 records what removing each does today: on a sound row, removing volume, the target or the P/E lifts the score; on a weak row, removing the target lifts it by 8.32 points.

## What does not change

- With the switch off: every score, label and reason. Ten fixture rows are pinned to the values 5.12.0 gave.
- In restrict: every number of every row.
- In all modes: valuation, momentum, opportunity, technical, risk, confidence and the forecast; whether a row can be scored at all.
- No workflow sets the switch. Render is not deployed by this change.
- The matched v5 baseline of the score v6 shadow protocol stays the 5.12.0 scorer at commit 167307a7. The reviewer confirmed that 5.13.0 with the switch off matches it in every score and label on 310 rows but not in its version tags, so it is not "production unchanged" for that purpose.

## Tests

`tests/test_scoring_missing_data_repair.py`, 30 tests.

| Tests | What they hold |
|---|---|
| M2, M3 | Off is 5.12.0 on ten pinned rows; only the words restrict and floor switch a mode on; the fault as 5.12.0 has it. |
| M4-M11 | Floor: complete rows unchanged; over 300 seeded rows no removal of a financial input raises quality or the overall score; funds are left alone. |
| R1 | Restrict changes no number. |
| R2 | The reviewer's four cases. |
| R3, R4 | A complete row keeps its label; a risk exit stands on an incomplete row. |
| R5 | Over 300 seeded rows, no incomplete row carries a positive label, a score-based sale or an exit worse than the rules' own; every exit that passes is the one a risk rule gives at the tagged best case. |
| R6, R7 | A fund is asked for RSI only; a stored row is read by its tag. |
| R8 | The audit of the other inputs, recorded. |
| R9 | The reviewer's escalation case: risk unchanged, a missing ROE cannot turn REDUCE into SELL. |
| R10 | An early AVOID cannot hide a risk exit established at the best case; without a risk rule the AVOID is withheld. |
| R11 | The best case bounds the score and the confidence on 60+ seeded rows; a stored row without the tag establishes no exit. |
| R12 | A filled row that still cannot be read establishes nothing. |
| R13 | The reviewer's drawdown case: a missing risk input cannot raise the risk into an exit or worsen one. |
| R14 | A row that lacks only risk inputs: its buy must survive the highest risk; its exit must be a risk rule at the lowest. |
| R15 | A lower risk cannot reach a score-based sale (the reviewer's -25% drawdown case). |
| R16 | A missing risk input cannot make a buy (the reviewer's -55% drawdown case). |
| R17 | Swept over 100+ complete rows and 1,000+ single deletions: under restrict a deletion never makes a label more positive, never creates an exit and never makes one more severe. |

## Files

| File | Change |
|---|---|
| `core/scoring.py` | 5.13.0. Eleven functions added, none removed. `compute_recommendation` takes five optional arguments that default to nothing; `compute_scores` one private keyword. |
| `scripts/verify_deployment.py` | Manifest pin 5.12.0 -> 5.13.0. |
| `tests/test_scoring_missing_data_repair.py` | New. |
| `tests/test_scoring_score_only_hold.py`, `tests/test_de_label_truth.py` | Version pins. |
| `.github/workflows/ci.yml` | The new test joins the lean lane. |

## Rollback

Leave `SCORING_MISSING_DATA_REPAIR` unset. To remove the code, revert the commit. Research and engineering only; this is not advice to trade.
