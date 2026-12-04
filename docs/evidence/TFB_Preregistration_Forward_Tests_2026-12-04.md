# Pre-registration of the forward tests (frozen 4 Dec 2026)

## Why this file exists
On 4 Dec 2026 the owner had ChatGPT review the system independently. Its main warning was that the results we chose our rules on are not evidence. Our own data agrees:
- **US mix** (pullback + momentum with high volatility): +1.07 points a month in-sample. Against the best of 41 candidate mixes on zero-edge data with the same month-to-month noise, that has p = 0.21. The median best from noise alone is +0.62. Its last 3 months are -1.42 a month. A recipe learned on past months only (walk-forward) gave -0.19 a month.
- **Saudi mix** (defensive + leader + momentum with high volatility): +0.73 a month in-sample, p = 0.42 on the same test.

This file fixes, **before any forward result exists**, what will be tested, against what, how, and by when. A rule earns real money only by passing this test. Any later change to a rule starts a new hypothesis with its own clock and its own file. Every variant tried is recorded, including the losers.

## Start
- **H1 and H2:** forward days are the sessions from **4 Dec 2026** on. This is `FORWARD_FROM` in `scripts/selection_scenarios.py` 1.1.0.
- **H3:** forward book days are the Adaptive_Book days from **5 Dec 2026** on, booked before their outcome, as `adaptive_book` 1.1.1 already does.

## The three primary hypotheses (one-sided: the rule beats its benchmark)
| | Rule (frozen as of this commit) | Benchmark | Horizon |
|---|---|---|---|
| H1 | US mix: equal parts of `pullback` and `mom_vol` (`MIXES["US"]`, `RECIPES` in selection_scenarios 1.1.0) | equal-weighted average of the US price-history universe, same day; SPY reported beside it | 20 sessions |
| H2 | Saudi mix: equal parts of `defensive`, `leader` and `mom_vol` (`MIXES["SA"]`) | equal-weighted average of the Saudi universe, same day; TASI reported beside it | 20 sessions |
| H3 | Adaptive_Book `steady` arm: `WIDTH` 15, `NAME_CAP` 0.08, `STEADY_DAYS` 20, `BOOK_VERSION` 1.0.0 | SPY over the same sessions | 28 days (the book's longest gap) |

Not counted as evidence:
- the core arm, the 5- and 10-session horizons, single recipes, sectors and regimes.

These secondary results are reported and not tested.

## The test
- **Data:** the per-day excess return series of each hypothesis, starting from the dates above.
- **Bootstrap:** dates are resampled in blocks of 20 sessions, jointly across the three hypotheses. A run with 40-session blocks is reported as a sensitivity check.
- **Multiple testing, across hypotheses and across looks.** The overall one-sided false-pass rate is 5 %. It is split between the two decision looks: **1 % at session 120** and **4 % at session 240** (Bonferroni across the looks, so the total stays at or under 5 % whatever the correlation between the readings; Codex on #1169). At each look, Holm's correction runs across the three hypotheses at that look's share:
  - session 120 (alpha 0.01): the smallest p-value at or below 0.0033 (z about 2.71), the next at or below 0.005 (z 2.58), the last at or below 0.01 (z 2.33);
  - session 240 (alpha 0.04): at or below 0.0133 (z about 2.22), then 0.02 (z 2.05), then 0.04 (z 1.75).
  A hypothesis that passes at session 120 stays passed. One that fails there is tested again only at session 240, at that look's thresholds. No other look may authorise anything.
- **Cost assumption:** the excess return must stay above 0 after **double** the assumed trading costs. The assumption is 10 basis points a side in the US and 15 in Saudi; doubled, that is 20 and 30.
- **Drawdown:** over the test period, the rule's largest fall may be no more than **2 points** worse than its benchmark's.
- **Data costs:** the decision is also reported after the subscriptions, at their level on the decision date, as the owner-level return line of the weekly scorecard.

## The calendar (US sessions counted from 4 Dec 2026)
| Session | About | What is decided |
|---|---|---|
| 60 | 3 Mar 2027 | Mechanics only: are fills, prices and counts reconciled? No verdict on returns. |
| 120 | 27 May 2027 | Interim look, at the stricter 1 % share above. A hypothesis that passes the full test here may be proposed for a **pilot of at most 10 % of the account**. That proposal is the owner's decision. |
| 240 | 17 Nov 2027 | Final look, at the 4 % share. A rule that has not passed by then is dropped. |

An elapsed date alone earns nothing: a wide interval at 240 sessions means no.

This calendar is one change from ChatGPT's advice. ChatGPT advised 240 sessions before any live pilot. The 120-session pilot is allowed because the alternative is not keeping the money in cash: the account's current holdings were never tested at all. The pilot is capped, needs the stricter interim test, and needs the owner's approval. The pilot trades the frozen rule only, and the test keeps reading the paper series, so the pilot cannot change what is being tested.

## Known biases, stated now
- **Survivorship.** The price history behind H1 and H2 is today's names (about 520 US and 260 Saudi). Names that left the market are missing. The decision ledger has frozen the full daily universe since 31 Oct 2026, so it is point-in-time from that date only.
- **Sectors** come from the latest snapshot, not from each day.
- **Entry price.** The Adaptive_Book enters at the snapshot's observed price, not at the next session's executable price. A next-session entry arm is planned. Until it exists, H3's reading carries this bias.
- **Benchmark.** H1 and H2 measure against an equal-weighted average of stocks. That is a test of stock selection, not of beating SPY. The account's own result is measured against SPY separately.

## What may not change during the test
The recipe definitions and thresholds, `MIXES`, `FORWARD_FROM`, the book's parameters, the benchmarks and the horizons in this file. A fix to a bug that changes past results must be logged here with its date and its effect.
