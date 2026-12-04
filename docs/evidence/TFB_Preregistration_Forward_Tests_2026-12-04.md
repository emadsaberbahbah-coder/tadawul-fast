# Pre-registration of the forward tests (frozen 4 Dec 2026)

**Amended 4 Dec 2026, 18:52 Riyadh, before any forward result existed.** The owner decided:
- to leave the Saudi market out of the investment plan, because of its large swings and because he considers its results unreliable;
- to keep the US money fully invested in stocks.

With full investment there is no cash or ETF layer to soften falls. The downside goal must then come from stock selection and exits, neither of which is proven. So every reading reports each book's upside and downside capture against SPY beside its test.

Because Saudi is left out, H2 (the Saudi mix) moves to the secondary results, which are reported and not tested. The family is now two hypotheses: H1 and H3. The first forward day of any hypothesis matures on 11 Dec 2026 at the earliest, so this change sees no outcome.

**Amended again 4 Dec 2026, evening Riyadh, before any forward result existed** (a second outside audit, passed on by the owner at 20:07). The first H3 window matures on 2 Jan 2027 and the first H1 window on 5 Jan 2027, so this change sees no outcome. It corrects the H3 basket, which was misstated, and fixes how each window is measured. The details are under "Amendment 2" at the end of this file.

## Why this file exists
On 4 Dec 2026 the owner had ChatGPT review the system independently. Its main warning was that the results we chose our rules on are not evidence. Our own data agrees:
- **US mix** (pullback + momentum with high volatility): +1.07 points a month in-sample. Against the best of 41 candidate mixes on zero-edge data with the same month-to-month noise, that has p = 0.21. The median best from noise alone is +0.62. Its last 3 months are -1.42 a month. A recipe learned on past months only (walk-forward) gave -0.19 a month.
- **Saudi mix** (defensive + leader + momentum with high volatility): +0.73 a month in-sample, p = 0.42 on the same test.

Saudi is no longer an investment target (see the amendment above). The Saudi result stays on the page as information only.

This file fixes, **before any forward result exists**, what will be tested, against what, how, and by when. A rule earns real money only by passing this test. Any later change to a rule starts a new hypothesis with its own clock and its own file. Every variant tried is recorded, including the losers.

## Start
- **H1:** forward days are the sessions from **4 Dec 2026** on. This is `FORWARD_FROM` in `scripts/selection_scenarios.py` 1.1.0.
- **H3:** forward book days are the Adaptive_Book days from **5 Dec 2026** on, booked before their outcome, as `adaptive_book` 1.1.1 already does.

## The primary hypotheses (one-sided: the rule beats its benchmark)
| | Rule (frozen as of this commit) | Benchmark | Horizon |
|---|---|---|---|
| H1 | US mix: equal parts of `pullback` and `mom_vol` (`MIXES["US"]`, `RECIPES` in selection_scenarios 1.1.0) | equal-weighted average of the US price-history universe, same day; SPY reported beside it | 20 sessions |
| H3 | Adaptive_Book `steady` arm as booked by `adaptive_book` 1.1.1, `BOOK_VERSION` 1.0.0: up to `PER_SECTOR` 3 names a sector, `NAME_CAP` 0.08, `STEADY_DAYS` 20 (the full definition is in Amendment 2) | SPY over the same sessions | 20 sessions (Amendment 2; it replaced 28 calendar days) |

Not counted as evidence:
- the core arm, the 5- and 10-session horizons, single recipes, sectors and regimes;
- the Saudi mix (formerly H2: `defensive`, `leader` and `mom_vol` against the Saudi equal-weighted average), dropped by the owner on 4 Dec 2026.

These secondary results are reported and not tested.

## The test
- **Data:** the per-day excess return series of each hypothesis, starting from the dates above.
- **Bootstrap:** dates are resampled in blocks of 20 sessions, jointly across the two hypotheses. A run with 40-session blocks is reported as a sensitivity check.
- **Multiple testing, across hypotheses and across looks.** The overall one-sided false-pass rate is 5 %. It is split between the two decision looks: **1 % at session 120** and **4 % at session 240** (Bonferroni across the looks, so the total stays at or under 5 % whatever the correlation between the readings; Codex on #1169). At each look, Holm's correction runs across the two hypotheses (H1, H3) at that look's share:
  - session 120 (alpha 0.01): the smaller p-value at or below 0.005 (z about 2.58), the other at or below 0.01 (z 2.33);
  - session 240 (alpha 0.04): at or below 0.02 (z about 2.05), then 0.04 (z 1.75).
  A hypothesis that passes at session 120 stays passed. One that fails there is tested again only at session 240, at that look's thresholds. No other look may authorise anything.
- **Cost assumption:** the excess return must stay above 0 after **double** the assumed trading costs. The assumption is 10 basis points a side in the US; doubled, that is 20.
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
- **Survivorship.** The price history behind H1 is today's names (about 520 US). Names that left the market are missing. The decision ledger has frozen the full daily universe since 31 Oct 2026, so it is point-in-time from that date only.
- **Sectors** come from the latest snapshot, not from each day.
- **Entry price.** The Adaptive_Book enters at the snapshot's observed price, not at the next session's executable price. A next-session entry arm is planned. Until it exists, H3's reading carries this bias.
- **Benchmark.** H1 measures against an equal-weighted average of stocks. That is a test of stock selection, not of beating SPY. The account's own result is measured against SPY separately.

## What may not change during the test
The recipe definitions and thresholds, `MIXES`, `FORWARD_FROM`, the book's parameters, the benchmarks and the horizons in this file. A fix to a bug that changes past results must be logged here with its date and its effect.

## Amendment 2 (4 Dec 2026, evening Riyadh, before any forward result)

### H3: the basket as it is booked
The table above first said "`WIDTH` 15". `WIDTH` is the number of columns on the Adaptive_Book page, not the number of names. On 4 Dec the steady book held 33 names in 11 sectors. The hypothesis is the steady arm exactly as `adaptive_book` 1.1.1 books it (`BOOK_VERSION` 1.0.0):
- **Pool:** the day's eligible US pool, as described in the script's header (market value of 2 billion or more, within 30 % of the 52-week high, an analyst consensus price, and the listed exclusions).
- **Selection:** in each sector, the 3 best names by the steady composite. The steady composite is the sum of the name's daily composite over the booked days within the last 20 calendar days, the book day included, divided by the number of those booked days. A day the name was out of the pool counts as 0. The window does not reach further back when a day is missing; it is `RANGE BETWEEN 19 PRECEDING AND CURRENT ROW` on the calendar date in `_steady_ctes` (Codex on #1175). Only names with a risk score of 45 or less are eligible. A name with no risk score is admitted (the code reads a missing score as 0), as booked.
- **Weights:** inverse 30-day volatility. A volatility under 10 % weighs as 10 %, and a missing one weighs as 45 %. No name may exceed 8 %: the excess is water-filled to the rest. A book of fewer than 13 names cannot be fully invested under an 8 % cap, so it is equal-weighted, and a name may then exceed 8 % (10 names: 10 % each). This is accepted as booked.
- **Size** varies with the number of sectors, up to 3 a sector.

A 15-name book, a book that excludes names without a risk score, or any other variant is a new hypothesis with its own clock and file.

### How every window is measured (H1 and H3)
These rules are fixed now. They will be in code before the first window matures (H3: 2 Jan 2027; H1: 5 Jan 2027). Until then, the scores on the pages are the old method and are not the test.
1. **Sessions, not rows or calendar days.** Windows are counted in US market sessions, using SPY's session calendar. H1: a name enters at the close of the day's session and exits at the close of the 20th session after it. A name with no price at that session has no result; the next row of its own history does not stand in.
2. **H3: one book per entry session.** A book's entry session is the last session before its book day. Of the books that share an entry session (a Friday, Saturday and Sunday book, say), only the earliest counts. The exit is the close of the 20th session after the entry session; this replaces the 28-calendar-day gap.
3. **Frozen weights and coverage.** A window's result uses the weights frozen at entry; the weight of a name without an exit price is not handed to the others. Every result carries its coverage: the share of the entry weight priced at both ends.
   - A window with coverage under 95 % is marked incomplete and left out of the test. The number of such windows is reported beside the result.
   - If more than 10 % of windows are incomplete, the reading states that the test is not reliable.
4. **The daily series is stored before any average.** For each window, the arm's return, the benchmark's return, the coverage and the names left out are kept. The block bootstrap draws on these stored daily differences.
5. **The downside goal is read on months.** The owner's downside goal concerns falling months. Capture is reported on whole calendar months with the daily figure beside it; a partial month never counts as a month.
6. **Labels on other pages are not this test.** A "PROVEN" row on Learning_Watch (a sector's history, for example) is not evidence for H1 or H3. Only this file's test can pass a hypothesis.

Effect on results: none, because no window has matured. Any later fix that changes a past booked day or window will be logged here with its date and effect.

