# Commit sheet - scripts/score_v6_shadow.py 1.0.0: the frozen protocol as code

Date: 2026-12-17. Paper research. No workflow runs this file yet and nothing live reads it.

## Why

The score v6 shadow protocol was frozen today and amended to version 1.0.1 the same day, before its first formation, which is the close of 31 Dec 2026. Before a collector or a return engine can exist, the rules need one place where they are code and are tested: which names are in, what the seven inputs are, how a name is ranked among its peers, the score, and the two books. The protocol also names three checks that must pass before any outcome is read; they are functions here.

## What the file does

It is pure. One capture goes in and one result comes out: no network, no clock, no storage, no switch.

| Step | Rule, as the protocol has it |
|---|---|
| Protocol | Loaded only if its bytes are the frozen ones (v1.0.1, SHA-256 fa2c5d3e...6dbf). Every rule is read from it; no other protocol file is opened. |
| Universe | Common stock, US headquarters, USD, the five exchanges, a US primary ticker, an issuer number, sector and industry known, no trust (industry beginning "REIT - "), no Asset Management or Shell Companies, a traded close of 5 USD or more, market value of 2 billion USD or more. A failed request is named first and is never a missing input. |
| One class an issuer | The class with the higher median dollar volume of 63 sessions, then the identifier. |
| Inputs | T1 = P(d-21)/P(d-252) - 1. T2 = P(d) over the 252-session high. Q1 = return on assets. Q2 = operating margin, undefined without positive trailing revenue; for a bank, return on equity on positive book equity. R1 = (EPS estimate now - 90 days ago) / close, under the January rules. V1 = trailing EPS / close, with its sign. V2 = book value a share / close, on positive book equity. |
| Peers | Formed from the names that carry the input. Trend and revisions across every name. Quality and value inside the industry when 20 carry the input, else the sector (banks left out), else nothing. Banks are one group of their own. |
| Score | Percentile = (average ascending rank - 0.5) / count. Family = mean of its inputs. Score = mean of the four families. A name without all seven percentiles is not scored and keeps its reasons. |
| Books | From the names that carry both scores: by score, then market value, then identifier; 30 slots, six a sector, three an industry; a locked holding keeps its slot and counts; a slot nobody can take stays in bills. The v5 book differs only in the score that orders it. |
| Sizes | Whole shares of a first formation: the most a slot can buy at the formation close with the order's own cost kept back, worked again at the stress level. |
| Report | For every accounting input, how many names ranked by industry, by sector, among banks or had no peers; the exact zeros of every input; the coverage floor of 1,000 and the warning line of 1,150. |
| Seal | The result, both books, the sizes and one digest that does not depend on the order of the records. The result carries its capture id, both days, the protocol hash and a digest of its records. |

## The three checks

1. **Removal.** One declared input is taken from one scored name and the capture is scored again. The name must no longer be scored, pooled or held.
2. **Targets.** Analyst targets are halved, doubled, reversed across names and removed. Everything v6 decides - who is in, the scores, the order, the book and its sizes at both capital levels - must be identical.
3. **One capture.** Every record carries the same capture id; the result carries that id, the same digest of the records, the same formation day, capture day and protocol hash; and no name is pooled with only one of the two scores. Records that were altered or exchanged fail; the same records in another order pass.

Each returns the list of what broke, so an empty list is the pass. Checks 1 and 2 score to the actual capture day, as the scoring does.

## A finding from the automated review

The first version of this file went up as pull request 1265. The Codex reviewer found that check 3 passed when the records of one capture were handed in with the result of another, because the result kept nothing of its capture. That was right. The result now carries its provenance and check 3 recomputes it. This pull request replaces 1265.

On this pull request the reviewer found a second fault: one record with a value that is not a number (NaN or infinity) stopped the whole formation, because the digest of the records could not be written, although the scorer reads such a value as a missing input. That was right too. Such a value now has one byte form in the digest, and the formation is scored and sealed with that name listed as lacking the input.

Three more inputs were hardened in the same pass, before anyone found them: a fiscal period or a split date that cannot be read (the first is no record, the second is not assumed old), a flag written as text ("false" is not true), and an issuer number written in different forms for two classes of one issuer.

## What the dry run and the reviewer changed

A dry run on the January test's capture of 16 Dec showed the provider reporting an operating margin of exactly zero for companies with no revenue. Protocol 1.0.1 makes that margin undefined, and the scorer follows. Any other exact zero stays a value and is counted in the report. The reviewer also asked that a name without an issuer number not be counted, and that an order of no shares cost nothing.

## Tests

`tests/test_score_v6_shadow.py`, 20 tests on invented records (ZZ... symbols).

- The score is worked by hand on forty names (C8).
- Every universe rule and every revision rule is tested by its label (C3, C6).
- The peer fallback, the 20-name floor counted per input, and the separation of banks (C9, C10).
- The caps, the tie-breaks, locked holdings and empty slots (C11, C12).
- The 1,000-issuer floor (C13) and the protocol's cost figures (C14).
- Each check is shown to catch a scorer built wrong on purpose: one that fills a missing input with an average, one that lets the target into an input (C15, C16).
- Check 3 is tried with another capture's records, one altered value, a missing record, another day and another protocol hash (C17).
- The functions that decide v6 read 26 named fields of a record and the four prices, and no other (C19).

38 wrong versions of the scorer were each caught before these last changes: the percentile formula, the price floor, the trust exclusion, the share-class rule, each input, the revision rules, the peer floor, banks in sector groups, the family weights, the pool, the order, the caps, locked holdings, the tax, the stress doubling, the cost reserve, the coverage floor, the hash check, the issuer number, the revenue rule, the warning line, the cost of no shares, the capture day and each part of check 3.

## What did not change

`core/scoring.py`, every page, the plan, the gates, the orders, the workbook, the protocol file, research registry 1.0.2 and the January test.

## Next

1. The collector: one capture for the v6 universe, with the baseline's v5 score of the same cut.
2. The dry run of coverage before 31 Dec.
3. The return engine against registry 1.0.2's conventions.

## Files

| File | Change |
|---|---|
| `scripts/score_v6_shadow.py` | New, 1.0.0, 22 functions. |
| `tests/test_score_v6_shadow.py` | New, 20 tests. |
| `.github/workflows/ci.yml` | 1.1.174: the new test joins the listed research tests. |

## Rollback

Revert the commit. Nothing reads the file. Research only; not a forecast and not advice to trade.
