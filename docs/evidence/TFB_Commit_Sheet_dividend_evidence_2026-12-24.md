# A dividend request that failed is not "no dividend"

**Date:** 24 Dec 2026. **Class:** a correction of the evidence before the freeze (agreed in the reviews of #1359 as a change of its own). It selects no name and changes no ranking.

| Script | Version |
|---|---|
| `core/providers/calendar_provider.py` | 1.6.0 |
| `scripts/run_calendar_sync.py` | 1.3.6 |
| `scripts/daily_plan.py` | 1.40.0 `[DIVIDEND-EVIDENCE]` |
| `scripts/plan_publication.py` | 1.1.1 |
| `scripts/decision_receipt.py` | 1.0.4 |
| `core/symbols/security.py` | 1.0.0 (new) |

## The hole
The calendar's run asks the provider for each name's next declared dividend. A timeout, an HTTP error and "none is declared" left the same empty cell. The plan then bought the name at a price, a size and a stop that the dividend would leave. A second hole beside it: a dividend that was known, with an amount that was not (or in other money), was bought with a note to lower the levels by hand.

## What happens now
1. **The request.** `fetch_next_exdiv_report()` says for every symbol how its request went, in the words of the earnings report: answered, failed, malformed, rejected, not covered, not asked. A lost answer (timeout, 429, 5xx) is asked for up to three times. An answer is read whole. One request a security: QQA.NS and QQA.NSE, QQA and QQA.US, QQA.B.US and QQA-B.US share it, so the order of the page decides nothing (the reviewer's case).
2. **The run.** Under the record of the cut the run asks once a name, makes the dividend tab's rows before anything is published, and writes into its own record what it knows: the names whose request was answered, those whose was not, and the ex-date, amount and currency of every dividend ahead. If the prior dividend tab cannot be read, nothing is published.
3. **The plan.** A name of the main list waits when its request gave no answer (a list that had to judge it is technical that day), when the provider cannot answer for it (by rule), and when a dividend inside the days of the plan's two dividend rules has no amount in the price's own currency (by rule). The tabs have to agree with the run's record. A dividend that is known and near is judged by the plan's own rules as before, also where the day's request failed. A dividend that only the tab shows, and the record does not hold, turns the name away and decides no day (the automatic review of 28ebb2a5).
4. **The receipt.** It measures the answers again at the cut's own time, and holds a cut that says nothing of a candidate's dividend as no decision.
5. **The sealed entry** (1.39.0) is left out where a dividend of unknown size may leave the price on the session: the paper ledger then says "not measurable".

## After the review of 10c21c5a (HOLD: 16 of the reviewer's 23 cases failed)
1. **An answer is shown, not assumed (P1-1).** The record names the securities whose request was answered. A name on none of its lists was not asked about, and has no answer. The receipt reads that record anew and holds each name's dividend evidence to it (`plan_publication.dividend_fault`).
2. **Every dividend counts (P1-2).** All ex-dates of the answer are kept, and the day that only Yahoo names stands beside a later one of the provider or of the last run. The plan's two dividend rules read the sum of the dividends inside their days. The entry gives up only those whose ex-date is on or before the session.
3. **Date, amount and currency are one fact of one security (P1-3).** The last run's record restores them by security, whichever way the page writes the name and whatever became of the tab's cells. A row that the record does not know is kept as a day without an amount. The prior tab's dates are read as the plan reads them; a cell that is no date stops the run. In the plan the tab's row has to be the record's in all three.
4. **The answer is the asked security's own (P1-4).** An entry with another security's code, or with the provider's error, makes the answer malformed.
5. **Without the dividend tab** (`TFB_CAL_DIVIDENDS` off) the known amount comes from the last run's record, so a failed request keeps the block and leaves other names alone (P2).

## After the review of 5bdf9f08 (HOLD: 11 of the reviewer's 19 cases failed)
1. **What is known and how today's requests went are two things (P1-1).** The record always holds every dividend that is known. Where the run cannot say how its requests went (the provider raised, or is off), or where those lists are too long, the lists are empty of meaning (`None`: the plan has no answer) and the dividends stay. If the dividends alone do not fit, nothing is published.
2. **Nothing makes a known dividend smaller before its day has passed (P1-1).** Of two amounts of one day the larger stands. An answer that was not whole names a day and no amount: how much is paid is then known only as far as the last record knew it. What only the tab holds of a name that no page lists today is kept too.
3. **A run whose record was never written takes nothing with it.** The row of the dividend tab names the other dividends of its name in the Source column ("also ahead: ..."), and the next run reads them back.
4. **The two limits are read on exact decimals (P1-2).** 0.02 and 0.12 are 0.14. The limits and their "at or above" are unchanged.
5. **A name that a dividend turned away is held to the record like one that was cleared (P1-3).** The cut says which names one of the two rules decided (`decided`); a cut that does not say it is held as one in which they did.

## After the review of 577ef970 (HOLD: 7 of the reviewer's 17 cases failed)
1. **The other dividends of a row are read whatever became of its own day (P1-1).** The first of two dividends passed, the run after it had no record of the one before, and the second went with the first.
2. **What was said of a day is kept apart from whether today's answer can be used (P1-2).** The largest amount of each currency that a whole answer named stands until the ex-date has passed ("held" of the record; " | also said: ..." in the tab's Source, for a run that is cut off before its record). Another currency, an answer without an amount or a malformed one makes the amount unknown and forgets nothing: 8.13 USD, then 0.05 CAD, then 0.05 USD is not 0.05. Two currencies of one day are never added up and never chosen between; the day stays without an amount. The same inside one answer: 8.13 USD and 0.05 CAD of one day, or a part without an amount, give no sum, and what the parts did say is held.
3. **One word for a security (P1-3).** `core/symbols/security.py` holds the rule by which the calendar's run asks its provider, without any package; the provider, the run, the plan and the record read it from there. QQA and QQA.US are one, QQA-B.US and QQA.B are one, QQAB.US is another. A record that says two things of one security says nothing, and the name waits.
4. **Whose an entry is and whether it holds are two questions (P1-4).** A whole ex-date beside the provider's error is known, without an amount. An entry of another security gives no day.

## After the review of d5b16476 (HOLD: 9 of the reviewer's 16 cases failed)
1. **A lower bound is no amount (P1-1).** Three things are kept apart by security, day and currency until the day has passed: what whole answers gave as the amount of the day (`held`), what is paid on it at least (`least`: a part of a declaration that does not add up, a cell of the tab that says more than the record), and whether the amount is open - the last whole answer named the day without one. The amount is known where it is not open, of one currency, and nothing says that it is more. A cell of the tab, also in the first run without a record, tells the day and never what is paid. A person can so hold a purchase back and never allow one.
2. **One request a security (P1-2).** The dividend requests go by the naming rule too: the venue first, the class spelling of the endpoint after it. QQA.IS is asked in Istanbul and QQA.IS.US as a US class share; QQA.L and QQA.LSE, QQA.KL and QQA.KLSE are one request each.
3. **One outcome a security (P1-3).** `dividend_answer()` reads answered, unread, never and known by the security. Two outcomes of one, or two sets of dividends, say nothing: the name waits and the day is technical.

## After the review of 4872a6e5 (HOLD: 10 of the reviewer's 12 cases failed)
Points 1 to 4 are P1-1, a dividend that the plan sees and the next run drops. They were found before the review was whole, by holding the calendar's run to the plan's own readers: whatever `read_calendar()` and `dividend_rows()` give for a name before a run has to stand in the record that the run leaves, or the run stops and has written nothing. The reviewer's three shapes of the tab (a title above the header, a second column of the ex-date, a second column of the symbol) pass. Point 5 is P1-2 and P1-3.
1. **The dividend tab is read where the plan reads it.** The plan finds the header in the first eight rows by the names of three columns. The run looked at the first row alone: with one line above the header it read nothing, and a special dividend that held a purchase back was published away. Where the ex-date's column has another name, the plan judges by the count of days; the run then takes the one column that looks like it, and its date has to answer that count.
2. **A day on the calendar's own page is known.** The plan holds a purchase back by "Next Ex-Div Date" too. A near day there was lost when today's answer named a later one and the tab had no row of it. It is kept until it has passed, as a day without an amount.
3. **A count of days needs a day.** Where a row of either page has a count and no date, the count stands if a dividend of the last record or of today's answer is that many days from this run or from the last one. If none is, nobody knows which day it was: the run stops (exit 2), both tabs stay as they are, and the message names the row.
4. **A row whose date is gone is restored only by a record that holds that very dividend** - its count and its amount - and no longer by any dividend of the same name.
5. **What an answer calls its security is read by the one rule for spellings** (`core/symbols/security.py`, `names_asked`). Read by its letters, London's own QQA.L in the answer to QQA.LSE was another security, and its dividend nobody's; Istanbul's QQA.IS in the answer to QQA-IS.US was the US class share's own, and cleared it. A name that says its venue is compared as a whole. A ticker to which only the default venue would be added is read by the request that it answers: QQA is QQA.TO's own under QQA.TO.

Without a hand on the pages none of this stops a run: 600 pairs of runs, none refused. With one, 6,000 random edits (lines, columns, headers, days, counts, spellings, names off the page) lost no dividend; about one in ten was refused.

## After the review of 47d06934 (HOLD: 17 of the reviewer's 31 cases failed)
P1-1, a count of days that the plan goes by and the next run dropped. Two forms: a count beside a day that has passed, where the day stands under a header that only the run can read ("Ex-Div"), and a count of nought that is a number and stands alone in its row (`str(0 or "")` is empty). The run asked first what it could read itself. It now asks first **what the plan goes by in that row**: the date where the plan reads one, else the count. A count of nought or more then needs a day that answers it, from this run or from the last one: a dividend of the last run's record, or the row's own day under another header, passed or not. If there is none, nothing is published and neither tab is written. Point 3 above held this for the rows whose day could not be read at all.

P1-2 and P1-3, whose an entry is. `names_asked` gave the name in an answer to the pages' normalizer, which is made for what people type. It reads a bare NG as natural gas, PL as platinum, LINK as a coin and DJI as an index, so the dividend of a share with such a ticker was another security's, and the next empty answer cleared it. And it drops what it does not know, so LSE:QQB, TSX:QQB, QQB.TADAWUL, QQB.INDEX, QQ_B.US, QQ@B.US, QQB.US? and QQB.US. were all QQB.US. **The name is now taken by its letters.** Nothing is dropped or repaired. A dash and a dot in a ticker are one sign, as before (QQA-B, QQA.B). A last part that is an exchange, by the shared table or by the provider's own codes, is compared by the provider's code (QQA.L is QQA.LSE), and a name that says one is that listing's alone. A name that says none is held against the ticker of the request. The names that were taken before and are right are taken still; the normalizer, its other users and the settings are as they were. Only the fields `code`, `symbol` and `ticker` are read as a name, as before.

Another 3,000 random edits, now also with short rows, lost no dividend.

## After the review of b989a776 (HOLD: 13 of the reviewer's 30 cases failed)
P1-1, an amount as a person writes it. "$8.13" and "8.13 USD" were 8.13 to the plan, which held the purchase back, and no amount to the next run, which kept the 0.05 of an older record. Both paths, a row with its date and a row with a count alone, now read a cell of the tab by the plan's own `num` (`_sheet_amount`); the numbers of the provider's answers keep their strict reading. A row that says more than the record leaves the amount of its day open, so the name waits. This holds now also where the cell says another currency than the record, or none. Before, the record stood in every such case; it still stands where the cell says no more than the record.

P1-2, a regression of b989a776: a name that says what kind of thing it is was taken for the class of a share, QQA.INDX for QQA-INDX.US, EURUSD.FOREX for EURUSD-FOREX.US. A last part that is one of the normalizer's own words for an index, a currency pair, a future, a coin or a fund stands in the exchange's place now and is compared as one. So is a pair with a dash (EUR-USD, BTC-USD). A case holds the list of words to the normalizer's own patterns. Class C of a share, answered as QQA.C, is refused with them, as it was before b989a776: the normalizer uses the letter for coins. The request's own word is always its own.

P1-3, QQA.B.L was another security than QQA-B.L, and the dividend of the one was not known under the other. `venue_code` looked for its exchange in a code of exactly two or three parts. The exchange is now read from the end, however many parts the ticker has; what the page itself writes as .US stays a share of the United States.

A further 3,000 random edits, with amounts and currencies written in these ways, lost no dividend and made no amount smaller.

## After the review of 334dd86e (HOLD: 18 of the reviewer's 43 cases failed)
P1-1, a regression of 334dd86e: a dividend of ten that the sheet shows as 1.00E+01 was one. `num` takes the first number that it finds, without its exponent. `daily_plan.dividend_amount` is now the one reader of a dividend's cell, for the plan's two readers of the tab and for the run's. A number has its exponent (1.00E-02 is 0.01), with a currency beside it or without. Of several numbers in one cell the largest speaks, where the first one did. `num`, which reads every other cell of the workbook, and the reading of the provider's answers are unchanged.

P1-2, a name of the workbook that says its exchange. The shared normalizer drops the exchange from NYSE:NG and then reads natural gas, and from NASDAQ:QQA-L, and then reads London; the dividend under that name was another security's, and the share was bought. `page_word` in `core/symbols/security.py` now gives a page's name its exchange before the normalizer makes anything of it: each prefix that the normalizer knows by its own meaning (an exchange, or a kind of instrument) and the other names of the US exchanges, a suffix that says a US exchange (QQA.N, QQA.NASDAQ, QQA US), and a class as brokers write it (QQA B, QQA/B). A ticker with nothing beside it is a share of the United States by the pages' own convention, also where a metal, a coin or an index has the same letters. NG=F, NG.COMM, LINK-USD, ^DJI, CRYPTO:LINK and LSE:QQA stay what they say. A case holds the table to the normalizer's own prefixes. The names in the provider's answers are read by `names_asked` alone, as before: NYSE:QQA in an answer is nobody's.

P1-3, LINK-B.DE and LINK.B.DE were asked about on two exchanges. The normalizer translates the exchange for most tickers and lets one whose letters are also a coin's or a metal's through as it stands. `request_code` now translates the last part itself, for every ticker, and the provider's requests are made by it, for the reports as for the dividends.

On the calendar's page of 26 December every name says its exchange, and none of its 178 requests changes. Another 3,000 random edits, with these names and amounts, lost no dividend and made no amount smaller.

## After the review of ce2e39ae (HOLD: 6 of the reviewer's 15 cases failed)
P1-1, the one finding: a class share as the book itself names it. `exit_plan.book_symbol` writes the broker's QQA B as QQA B.US, and QQA/B as QQA/B.US. `page_word` knew the broker's class only in a name without its exchange; with .US behind it the shared normalizer dropped the space and read QQAB.US, another security. A dividend under the book's spelling was nobody's, and the class share was picked the day before it. The class is now read in the ticker itself, with the exchange behind it or without: QQA B.US, QQA/B.US, QQA B.N and NYSE:QQA B are QQA-B.US, and QQAB.US stays what it is. Runs of blanks in a name count as one. The same rule reads the lots (#1364).

By the reviewer's ruling of that day, invented spellings and unsupported punctuation follow in recovery with their cases.

## What it does not cover
- The rebound list's names are not on the calendar's pages; the list keeps its own rules.
- With `TFB_PLAN_PUBLICATION` off nothing of this is read: the lane is version 1.3.0's, request for request.

## Order of the change
The first cut after the merge needs a record of a calendar run on the merged code; until then the main list's day is technical. Merge after a day's receipt and before the calendar's run (05:15 UTC by its schedule, about 12:15 UTC in practice).

## Tests
`tests/test_dividend_evidence.py`: 1277 cases from the provider's real code to the receipt, 60 of them chains of ten runs at random and 80 a random hand on the two pages between two runs. `tests/test_dividend_review_10c21c5a.py`, `_5bdf9f08.py`, `_577ef970.py`, `_d5b16476.py`, `_4872a6e5.py`, `_47d06934.py`, `_b989a776.py`, `_334dd86e.py` and `_ce2e39ae.py`: the reviewer's 23, 19, 17, 16, 12, 31, 30, 43 and 15, byte for byte (sha256 1ab3f859..., 5407c7e0..., 29db8e38..., 95db3ccf..., ac6e29e8..., fa9f6088..., 8ac0d184..., 9086fc1f..., and faca8feb... for the last one as it was pasted). Deliberate faults, all caught: 34 of the first version, 41, 26, 31, 23, 15, 32, 21, 34 and 4 of the nine corrections.

## Rollback
Revert the commit: the five scripts and the new module go together.
