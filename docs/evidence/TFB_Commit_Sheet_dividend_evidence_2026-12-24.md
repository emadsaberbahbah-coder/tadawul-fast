# A dividend request that failed is not "no dividend"

**Date:** 24 Dec 2026. **Class:** a correction of the evidence before the freeze (agreed in the reviews of #1359 as a change of its own). It selects no name and changes no ranking.

| Script | Version |
|---|---|
| `core/providers/calendar_provider.py` | 1.6.0 |
| `scripts/run_calendar_sync.py` | 1.3.6 |
| `scripts/daily_plan.py` | 1.40.0 `[DIVIDEND-EVIDENCE]` |
| `scripts/plan_publication.py` | 1.1.1 |
| `scripts/decision_receipt.py` | 1.0.4 |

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

## What it does not cover
- The rebound list's names are not on the calendar's pages; the list keeps its own rules.
- With `TFB_PLAN_PUBLICATION` off nothing of this is read: the lane is version 1.3.0's, request for request.

## Order of the change
The first cut after the merge needs a record of a calendar run on the merged code; until then the main list's day is technical. Merge after a day's receipt and before the calendar's run (05:15 UTC by its schedule, about 12:15 UTC in practice).

## Tests
`tests/test_dividend_evidence.py`: 141 cases from the provider's real code to the receipt. `tests/test_dividend_review_10c21c5a.py`: the reviewer's 23, byte for byte (sha256 1ab3f859...). 34 deliberate faults of the first version and 41 of the correction, all caught.

## Rollback
Revert the commit: the five scripts go together.
