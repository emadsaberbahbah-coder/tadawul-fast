# Commit sheet - the score v6 shadow protocol v1.0.0

Date: 2026-12-17. A new frozen file, written before its first formation and before any v6 score, book or return exists.

## Why

On 17 Dec the owner asked for the weakest area in the recommendation calculations to be found, reviewed with ChatGPT as well, and improved. Claude's review of `core/scoring.py` 5.12.0 found that an analyst target reaches about 39% of the overall score through two components, and that on the archive's 46 daily captures the overall score did not rank later returns in the right direction at two and four weeks. ChatGPT's independent review of commit 167307a7 reproduced the scorer's arithmetic, corrected the measurement (the test population had been conditioned on the live label; on label-free populations the effect is about half the size), and found a second fault: an absent financial field can raise a score. It approved one simplified, target-free score for shadow testing only. Its second review corrected the calendar and cost clauses of draft 0.9.0 and set the statistical definitions.

This file is the result: the rules of that paper comparison, fixed before anything is measured.

## What the protocol says

| Subject | Rule |
|---|---|
| Score | Four families at 25% each: trend (registry rules B1 and B3), quality (return on assets and operating margin; for banks return on assets and return on equity), revisions (next-fiscal-year EPS consensus now less 90 days ago, over price), value (signed trailing earnings yield and book-to-market on positive book equity). |
| Not an input | Any analyst target, any forecast return, any v5 score or label, forecast confidence, data quality, field completeness, news sentiment. |
| Ranking | Percentile = (average ascending rank - 0.5) / peer count. Accounting inputs inside the industry with 20 names, else the sector group with 20, else unavailable. Banks among banks only. Trend and revisions across the universe. |
| A missing input | The name is not scored. It is listed with its reason and its later returns are reported apart. A negative value is a value. |
| Universe | US common stocks, traded close of 5 USD or more, market value of 2 billion USD or more, sector and industry known, one share class an issuer. No v5 label, no target, no distance from the high. |
| Books | 30 equal slots from the issuers that carry both scores; six a sector and three an industry; empty slots in bills. The v5 book differs only in the score that orders it. |
| Baseline | The live monthly overall score, pinned to scorer 5.12.0 at commit 167307a7 and continued apart if production changes. |
| Calendar | Twelve windows of 20 sessions: formation at one close, trade at the next scheduled close. First formation 31 Dec 2026, first trade 4 Jan 2027, last close 16 Dec 2027. 240 daily returns on 241 closes. |
| Costs | A filled net order costs 1.15 x max(1.99, 0.0199 x shares) + 0.003 x traded dollars. Stress doubles the whole expression. |
| Capital | The decision is taken at 25,000 USD. 100,000 USD is diagnostic and cannot rescue a failure. |
| Test | Once, at session 240: the daily difference v6 less matched v5, a stationary bootstrap of 49,999 draws at mean block lengths 20 and 40 (PCG64, seed 20261217); both one-sided 95% lower bounds strictly above zero. |
| Vetoes | Ahead of the matched v5 book, SPY, the pool index and the simulated incumbent at base and doubled costs; a fall no more than two points deeper than SPY's; repeated under the other exits. They can only withhold a pass. |
| Coverage | 1,000 distinct issuers scored by both methods at every formation, or the trial is inconclusive. |
| After a pass | The result goes to the owner. It cannot restart purchases by itself. |

## The corrections taken from the second review

1. **Calendar.** Draft 0.9.0 mixed an entry at the open with close-to-close returns. The trade is now at the close of the next scheduled session after the formation, the twelve windows are written out, and the test rebuilds them from the 2027 holiday list. The January test keeps its own entry at the open.
2. **Costs.** The broker's commission is taken with its minimum and its tax, and the 0.003 a traded dollar is a new allowance for spread and slippage with no other charge on top. A full slot of 833.33 USD costs 0.575% one way on a minimum-fee order and 1.149% for the round trip; at 100,000 USD the round trip is 0.737%.
3. **Pool index.** Fractional and equal-weight, charged on turnover with no minimum commission. A thousand minimum-fee purchases would cost 2,288.50 USD, 9.15% of the paper capital, which would make the benchmark trivially easy to beat.
4. **Cash.** The bill quote accrues over the sessions of its calendar month. A 20-session window does not earn a full month.
5. **Information.** Prices at the formation close. Other fields are frozen at the first complete capture after that close and before 07:30 New York time on the trade day, with the capture's real time recorded.
6. **Verdict.** The base case decides first; every alternative can only withhold.

## Definitions written here that the reviewer has not seen

- Banks are the two industries "Banks - Regional" and "Banks - Diversified", pooled as one peer group.
- Real estate trusts are every industry whose name begins with "REIT - " (nine at the freeze).
- "Asset Management" and "Shell Companies" are also left out, as in the January protocol, because the classification cannot separate operating companies from investment vehicles there.
- The sector group for an accounting input is every name of the sector that carries the input, banks left out.
- The issuer rules (headquarters country, primary listing, currency, exchanges) are those of the January protocol.
- Trend uses the registry's B3 lookback of 252 sessions and its return prices.

Each is open to correction before the first seal, as a new version with a new hash.

## What did not change

`core/scoring.py`, every page, the Daily Plan, the Top 10, the gates, the orders and the workbook. Research registry 1.0.2 (the test checks its hash against the file in the repo). The January test's protocol and collector. No script reads the new file yet: this change is a config file, a test and the CI list.

## Still to come, each as its own change

1. The v6 scorer for the shadow book, with the three checks that must pass before any outcome is read.
2. A repair of the live scorer's missing-data fault, switched off by default, with regression tests for a missing financial family, a weak ratio removed from a strong company, a missing negative revenue growth, and unchanged results on complete rows.
3. Archiving of return on equity and return on assets, so the fault's reach can be counted.
4. A dry run before 31 Dec to count the issuers that carry all four families. Fewer than 1,000 means an amendment before the first seal, not after it.

## Limits

Twelve windows are a small sample and a bootstrap does not add power to it. The quality, revisions and value families have no point-in-time history here, so their evidence can only be forward. The result is known in December 2027. This is paper research: it is not a forecast of any return and not advice to trade.

## Files

| File | Change |
|---|---|
| `config/score_v6_shadow_protocol_v1.json` | New, 1.0.0. SHA-256 `661d1446ad92a0598785ca34df8ac7a1be8a2bec2228146848997ef9aed1c9db`. |
| `tests/test_score_v6_protocol.py` | New, 11 tests. S1 pins the hash. S6 rebuilds the calendar from the holiday list. S7 recomputes the cost figures. S11 checks the registry hash against the repo file. |
| `.github/workflows/ci.yml` | 1.1.172: the new test joins the listed research tests. |

## Check

22 deliberate changes to the protocol (weights, an added target input, the price floor, peer size, slots, caps, a window date, a holiday, the fee terms, the capital, the seed, the block lengths, the base exit, the veto rule, the coverage floor, a dropped pre-check, the registry hash, the baseline pin, early promotion, the pool index) were each caught by a test other than the hash pin.

## Rollback

Revert this commit. Nothing reads the file.
