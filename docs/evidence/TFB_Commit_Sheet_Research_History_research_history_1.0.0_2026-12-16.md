# Commit sheet - the research history (research_history 1.0.0)

Date: 2026-12-16. Request: the owner, 16 Dec 2026 08:51 Riyadh: no new purchase with real money until the system has shown that it can choose, and research is to be widened.

## Why

Every test the project holds rests on five weeks to twelve months of prices, in one falling market, for names that are still followed. A rule cannot be told from luck on that. This adds the record a rule can be tested on: many years, and every share, the delisted ones included.

Data only. Nothing here ranks a name, measures a return or tests a rule. Nothing live reads these tables.

## What this adds

| File | What it is |
|---|---|
| `config/research_history_v1.json` | The lists: 58 funds in six groups, the stock type and exchanges, the limits of a run. |
| `scripts/research_history.py` 1.0.0 | Reads the provider's names list once, then daily bars, one request a symbol. Resumes. |
| `.github/workflows/research_history.yml` 1.0.0 | Four runs a day from 17 to 23 Dec 2026; a manual run loads nothing unless write is ticked. |
| `tests/test_research_history.py` | 32 tests, invented symbols only. |
| `scripts/verify_deployment.py` | Pin `("research_history", "1.0.0")`. |
| `.github/workflows/ci.yml` 1.1.168 | Runs the new test file. |

## What is collected

- Funds: 58 liquid US-listed funds (the broad market, the eleven sectors, regions and countries, bonds and bills, real assets, styles), daily bars from 1993-01-01, so each from its first day.
- Stocks: every common stock on NYSE, NASDAQ and AMEX on the provider's listed and delisted lists, daily bars from 2000-01-01. This is tier 1. A test that starts in 2005 needs the years before it for its look-back.
- Tier 2 is the same type on every other US venue. The provider labels a name by its last venue, so a company moved from a main exchange to an over-the-counter venue sits there. Tier 2 is written to the names list now and read only when `read_tiers` in the config says so.

Each bar: date, open, high, low, close, adjusted close, volume. A bar needs a real date on or after the first date asked for and a close above zero. A date given twice keeps its last row.

## Tables (BigQuery, research only, append-only)

- `research_symbols`: the names list as captured, one row a name of the chosen type, with its tier and whether it is delisted.
- `research_stock_bars`, `research_fund_bars`: one row a symbol a session.
- `research_fetches`: one row a request, written after its bars: status, bars kept, rows dropped, first and last date, and the SHA-256 of the answer as downloaded.

A symbol's bars are the rows of its latest `ok` fetch. Bars whose fetch has no row (a run that stopped between the two loads) do not count, and the symbol is read again.

The columns are pinned by a hash in the tests. A new fact needs a new table.

## How a run ends

| Reason | What happens |
|---|---|
| Every name is done | Nothing is read. |
| The run's minutes are used (300) | What was read is kept; the next run carries on. |
| The provider's day would pass 60% of its limit | A smaller step is tried (8,000, 4,000, 2,000, 1,000, 500), else nothing is read that day. The number allowed is a number of requests, not of names: a name can take three, and the run stops when the requests are used. |
| 50 requests failed and they are more than a fifth of those made | What was read is kept and the run ends in error. |
| The names list is implausibly short or long | Nothing is written. |
| The archive does not answer a count | The run stops. An unanswered count is never read as "nothing is done". |

## Checks

- 32 tests pass.
- 32 mutation checks: each rule was undone in a copy of the script, and each time a test failed. They cover resuming, "no data" counting as done, bars before their fetch rows, the delisted mark, a code on both lists, the tier, the provider budget, the minutes, the failure stop, the bar rules, an unreadable answer, no load without write, the count guard, 404, the longer wait on 429, the symbol and key scrub, the short-list guard, a refused list writing nothing, the switch, one names list, and the share cap.
- Checked by hand against the provider on 16 Dec: a name delisted in October 2022 returns bars to its last session, and a sector fund returns bars from December 1998.
- The log prints counts, exchange labels and times. No symbol is printed.

## Review

Codex raised two points on the first commit of #1257. Both are fixed in the same pull request.

| Point | Fix |
|---|---|
| The budget reserved one request a name, but a name can take three. | The number the provider's day allows is the number of requests the run may make. It stops when they are used. |
| An answer whose rows were all unusable was recorded as "no data", so the name was never read again. | "No data" is an empty answer or the provider's 404. Rows of which none can be kept are "unreadable": the name is read again, and it counts towards the failure stop. |

## Cost

In the order of 20,000 provider calls for tier 1, against a daily limit of 400,000, and a few gigabytes in the warehouse.

## Rollback

Set the repository Variable `TFB_RESEARCH_HISTORY=off`: a run then reads and writes nothing. The four tables can be left as they are; nothing reads them.

## Not in this change

- No rule, rank, return or benchmark. Those wait for the registry, which is frozen after the reviewer's comments.
- No delisting reason or terminal value: the provider gives the last price only. The registry sets how a delisting is treated.
- No bill-rate series. It is added with the backtest.
