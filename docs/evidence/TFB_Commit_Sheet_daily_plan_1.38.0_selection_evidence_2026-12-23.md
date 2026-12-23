# daily_plan 1.38.0, plan_publication 1.1.0, decision_receipt 1.0.2, run_calendar_sync 1.3.4, calendar_provider 1.5.0 and forecast_record 1.0.2: what is missing is not a pass

> The sections from "What happened" to "Merge and rollback" describe the first correction (head `fa11e129`). ChatGPT reviewed it on
> 23 December and held it: the strict score was accepted, and five ways remained in which missing evidence reached a decision. They are
> closed in the same pull request; **"After the review of fa11e129"** at the end says how, and where it replaces what is written above
> it. In short: a list whose evidence was not whole at the cut now makes **no pick at all** (above: "every pick says so").

23 December 2026. Found by an outside review of the selection criteria that the owner asked for (it read main `2a0746bb` and ran its own
synthetic checks). Claude verified each point in the code; ChatGPT reproduced each one independently on main and on the effective settings
of the 13:21 UTC run, and ruled (reply to message 40): *"Items 1 and 3 must be corrected before the O1 freeze. Item 2 needs an explicit
evidence policy before the freeze ... Our selection freeze prevents performance-driven tuning. It still permits corrections that enforce
the rules we intend to test."* No selection rule is tuned here: the three rules are the ones in force, held to their evidence.

## What happened

Three places in the selection path took missing evidence for a pass. Every case below is a test with invented names and prices.

| Where | Before (main 2a0746bb) |
|---|---|
| **The forecast record.** Under `TFB_PLAN_HONEST=enforce` the Forecast_Record tab holds a name back and orders the candidates by the third of their one-month promise; the profit test reads it too | Two names at 50: QQA with a target of 70 and a one-month forecast of 51, QQB with 60 and 55. With the record whole QQB takes the one seat (the higher third comes first). With the tab absent, its Suffixes column gone, or a blank row before its bands, the rule dropped out without a word, QQA took the seat, and the day was an economic BUY on whole evidence |
| **The score.** Under `TFB_PLAN_STABLE=strict` a new name enters at 72 and a kept pick stays down to 67 | A blank Score cell passed both levels, for a new name and for a kept pick; `72abc` was read as 72 |
| **The earnings date.** A report in 0 to `TFB_PLAN_EARN_DAYS` (7) days holds a name | A name without a date passed with a label. A date that was past passed without one. A calendar whose provider had failed wrote blank dates, and those passed the same way |

## What changes

**The forecast record is part of the cut's evidence.** `plan_publication.record_state()` reads what the tab was when the cut read it:

- when its page was built (not after the cut), through which day it is scored (not after the cut's day, and the day its own line says),
  how many markets it says it holds (as many as its table does), and the SHA-256 of the page down to the end of its table;
- its header holds every column that the plan reads, once; the table is one block - no row without a market or a horizon inside it and
  nothing of it after the row that ends it; every row is of a band and a period that the reader knows, once; every number that the plan
  reads is a number that is the whole cell; every reading is one of the four fixed ones.

A record that a rule needs (the record rule under `enforce`, or the profit test) and that is not whole is **not used at all**: no hold, no
order, no label of it. Every pick of that cut says `the forecast record was not whole (<why>): the record rule and the profit test were
not applied to this cut`, the run log says `FORECAST RECORD NOT WHOLE`, and the cut's publication record keeps it under `evidence` with
which source needed it. `plan_publication.source_faults()` then gives that source a fault, so `decision_receipt.py` seals its day as
**technical**: no observation of it. The rebound list is held with it when it was bought from with the seats that the main list left - the
receipt's existing rule for any fault of the main list - and by itself when the profit test read the record for a name of the list.

What stays as it was: a name that a **whole** record does not measure (no scored call of its listing, no forecast price on its page, a
third with too few calls) is never held and comes last in the order. With `TFB_PLAN_HONEST=observe` or `off` and no profit test the
record decides nothing, needs no wholeness, and reads as in 1.37.0 to the word. A day whose main page lists no name needs no record: its
NO BUY stands.

The cut also keeps the rows of the record that its names were read against (`applied`: the edges of the thirds, and for each band its
calls, call days, result and reading, per market and horizon) and, for each name of the main list, its third and that third's reading.

**Strict needs the score itself.** Under `TFB_PLAN_STABLE=strict` a name whose Score cell is not a number from 0 to 100 - blank, `72abc`,
`101`, `1e2` - waits: `not ready: no valid score on the main page - the entry level 72 cannot be read on it (a pick stays down to 67)`.
A new name and a kept pick alike; the Today Action Plan classes these words as it classes any missing score (STRONG). The two levels are unchanged: 71.99 waits, 72 enters, a kept pick stays at 67. `prefer` and `off` are 1.37.0 to
the word. The rebound list carries no such score and is not asked for one (its pass runs with the rule off, as before).

**The earnings evidence has three states.** The 7-day rule is the one it was - the same names are held. What changes is what the plan
says and keeps of the names of the main list:

| State | When |
|---|---|
| CLEAR | the calendar holds a date ahead, beyond the window |
| BLOCK | the report is in 0 to 7 days - by its date, or by the stored day count where the row holds no date (unchanged since 1.0.1) |
| UNKNOWN | anything else: no row, no date, a date that is past, a day count without a date. None of them places the next report |

An UNKNOWN name stays eligible **on paper**, as the tests of the main list always allowed, and now says so on the name: `earnings UNKNOWN:
<why> - eligible on paper only, never for a funded purchase`. The state, its reason and the calendar's health (rows, rows whose Source
says that the provider gave nothing, the newest update) are kept in the publication record. A name that is UNKNOWN on a calendar whose
provider had failed (`provider error` or `provider disabled` in the Source column, on its row or on any row of that run) is no
observation: the main list's day is technical. A row that keeps an earlier date took that earlier answer's source alone, so a failed
run that carried every row forward looked like an answer of today (the review bot's finding on this change). `run_calendar_sync.py`
1.3.3 says the run's failure beside the date's own source - `... [sync failed: provider error] +carried` - and the next run that
answers drops the note. A date that such a row still holds clears or blocks as before; a name without a date ahead is UNKNOWN on a
calendar that failed. The Calendar_Events page must carry its Source column to be whole - it does since
calendar sync 1.1.0. The rebound list's own earnings rule, with its recent-report exception, is unchanged.

**The receipt.** `decision_receipt.py` 1.0.2 holds a cut that does not say what its forecast record was, or what the earnings evidence
of its candidates was, as one that lacked them: a cut made by 1.37.0 is technical under 1.0.2. The receipt's body already holds the
whole publication record, so the record's digest and build time are sealed with the day.

## What does not change

No setting is added and none changes its meaning. No exit rule, stop, size, cost rule, list, page layout or order changes. The names that
the 7-day rule, the two score levels and the record rule hold are the same names whenever their evidence is whole. Nothing is bought,
sold or sent by any of the three scripts.

## Checked against the live pages (read-only, 23 December)

- The live Forecast_Record tab reads whole under the new rule: built 09:28 Riyadh, 11 markets as its line says, 156 table rows in one
  block, scored through the day its line says, every reading one of the four.
- The live Calendar_Events page carries its Source column; no row says that the provider gave nothing.
- The Score cells of the main page's table are plain numbers.

## Evidence

- `tests/test_selection_evidence.py` (new, in the CI lean list): the record's state with 29 kinds of damage and what is no fault; the
  one-seat case with the record whole and lost six ways; the score table; the three earnings states and the failed calendar; the receipt's
  days; pins.
- `tests/test_plan_publication.py` and `tests/test_decision_receipt.py`: their fixtures carry the evidence that a cut now holds (a
  calendar with its Source column; `evidence` in the hand-built record; the state of each hand-built candidate).

## Merge and rollback

Merge outside the receipt's window (10:30 to 14:30 UTC) and not between a day's cut and its receipt: a cut made by 1.37.0 does not carry
the new evidence and would be sealed as technical by 1.0.2. Rollback: `git revert` of this change - the scripts go together.

## After the review of fa11e129

ChatGPT ran 898 tests on the head, the 88 new ones among them, and reproduced each of the following through the plan and the receipt. Its
ruling: *"Fix P1-1 and P1-2 first. They demonstrate that a technical failure can escape into an economic decision even when the new
receipt checks appear to work."* Every case below is a test in `tests/test_selection_evidence.py` (T1 to T5), with invented names.

Everything here holds with the record of the cut on (`TFB_PLAN_PUBLICATION`, on in every workflow, off in the code). It is with that record
that a day is a decision at all; without it the plan reads as 1.37.0 but for the score rule and the record's label.

### P1-1 A technical day gave the next day a kept pick

| Day | QQA | QQB | Forecast record | Before | Now |
|---|---|---|---|---|---|
| 10 Nov | 77 | 80 | missing | QQA picked; the day technical | QQA is a `DIAGNOSTIC` row: no pick |
| 11 Nov | 68 | 80 | whole | **QQA, economic BUY** - kept at 67 by a day that had recommended nothing | **QQB**: QQA at 68 is a new name under 72 |
| 11 Nov, the day before whole | 68 | 80 | whole | QQB | QQB |

At the cut the plan asks one question of each list, `plan_publication.technical(cut)`: could it decide? The main page verified and its table
whole; every table that is read whole; the forecast record whole where a rule decides on it; an earnings answer for every name that had to
be judged on one; the numbers of a profit test that decides; and for the rebound list also the main list, whose seats it takes. The receipt
asks the same function afterwards, and holds the cut's own answer (`disposition`) and its rows to it.

A list that could not decide makes no pick. The names it would have picked are written to the ledger with **Kind `DIAGNOSTIC`**: their levels
for a reader, no quantity, no amount, no risk, no status. Every row of that list begins its labels with `TECHNICAL DAY of the main list`
(or `rebound list`) and the reason. The page shows them under `TECHNICAL TODAY - NOT PICKS`.

Nothing of such a day reaches the next cut: kept picks and kept sizes are read from Kind `PICK` alone, and a row under the label is no
listing in the history that the confirm rule counts - the day stands there as one on which no name was listed. The exit plan, the action
plan, the paper book, the pre-open check, the consistency check and the receipt each read Kind `PICK` by name, so none of them takes such a
name for a recommendation; the receipt reads it as `NO DECISION` and its list's day as technical, never as NO BUY. Lots that the broker
reports are read from the cost-basis ledger as before, whatever the plan said of the name.

After a technical day no name is a kept pick: each has to reach the entry level again. That is the stricter of two readings (the other
would reach back to the last whole day) and it is the one built.

### P1-2 A request that failed read as an empty answer

`fetch_earnings_map` returned `{}` for a timeout, an HTTP error, an error object inside a 200 and an honest empty list alike, and the
sync knew a failure only when the whole call raised.

- **calendar_provider 1.5.0**: `fetch_earnings_report` returns the same dates and, for every symbol, how its request went: `answered`,
  `failed` (with `timeout`, `HTTP 503`, `not an earnings list` - never the error's own text), `rejected` (a 404 for that one code),
  `not covered` (no code, or the Saudi market) or `not asked` (no key, the run's request limit). An answer that is no earnings list is
  no answer.
- **run_calendar_sync 1.3.4**: every row's source ends with `[earnings: <outcome> at <time of the run> - <why>]`, and `; date kept` when
  its earnings date is an earlier answer's. A decision page that cannot be read after three tries **ends the run with exit 2 before
  anything is fetched or written**: the tab stays as the last whole run left it, with that run's own times. (Before: the page was
  skipped with a warning and the tab was replaced by the calendar of the other page alone.)
- **The plan**, for each name of the main list:

| What the calendar holds | State | On paper |
|---|---|---|
| a date with its time (not after the cut) and its source, beyond the window | CLEAR | eligible |
| a date inside the window, whatever stands behind it | BLOCK | waits, as before |
| no date; its request **answered**, not more than 36 hours before the cut | UNKNOWN | eligible, labelled "on paper only" |
| no date; the provider **cannot answer** for it (`rejected`, `not covered`) | UNKNOWN | waits, by rule |
| no row, on a calendar that is fresh: it came to the main page after the calendar ran | UNKNOWN | waits, by rule |
| a request that failed or was not made; a row that does not say how and when; an answer that is old or later than the cut; a far date without its time or source | UNKNOWN, **failed** | waits, and its list is technical |

  A failed answer makes the list technical only where the name had to be judged on it (`earn_needed`): a name that another rule had
  already turned away - not fundable, held, inside its cool-down - needed none.

ChatGPT's four cases, through the provider's real code, the sync, the plan and the receipt: an honest empty list is an economic BUY with
UNKNOWN; a timeout, an error object in a 200 and a 503 are technical; the main page's harvest failing writes nothing, and the names that the
old tab no longer answers for are technical at the next cut.

### P1-3 A damaged forecast table still changed the winner

Each of ChatGPT's six changes gave QQA the seat as an economic BUY with no fault: the row of all calls removed; the high third removed
with its calls left in the row of all; the horizon `IM`; the lower limit blank or above the upper; `lost money` on a result of +6; a second
header in row four, which the validator and the reader each took for a different table.

`record_state()` now returns the rows that it judged (`table`), and a rule that decides reads those and no other parse. It holds the table
to: one header row; the horizons the record has; limits that every row of a market and horizon agrees on and that stand in order; thirds
only beside their row of all calls, adding up to it exactly (a third without a call has no row: no fault); counts that are whole numbers
of at least 1; a result and a share that rose on every row; shares between 0 and 100; one of the producer's **five** readings (P2-1: `no
index read` is one of them), and the one that the row's own counts and result give - with a result of 0.00 as shown free to read either
way.

**forecast_record 1.0.2** writes the row count and the SHA-256 of the rows' keys (market, horizon, band, period, calls) into its second
line; the reader makes both again and holds a page that does not say them, or says others, to be no record. A market and horizon removed
whole, which no relation inside the table can show, is found by that.

### P1-4 A missing number of the profit test let a name back in

Bought at 60, sold at a loss, now 50, a third of 120 calls. Rose 55 and beat 52 failed, as it should (it needs 65). A blank share that
rose, a blank share that beat and a share of 110 each read "not read" and bought. A missing or impossible share is now a fault of the
record (not whole: technical where the test decides); `profit_reading()` holds the same line at the test itself, and its verdict with
every number it was read on - rose, beat, calls, the level that applied, the margin, the reading of the losing entry - is kept in the
record of the cut for each name, with the labels off and on the rebound list's pass too. A row that reads `no index read` is whole and
says that there is no index to beat: the test fails, without a fault.

P2-2: a test that only observes binds nothing. `record_needed()` asks whether a rule **decides** on the record (`enforce`, or the profit
test `on`); the tab is still read for a test that observes.

### P1-5 A kept date cleared without its time or its source

The provider switched off, a cut at 10:00, a kept date a month ahead: seen at 10:01 that day, seen at no time, or from no source that
could be named, it read CLEAR. A date now clears only with the time it was seen, not after the cut, and its source by name; a date inside
the window blocks whatever stands behind it.

### Rulings a to f

a. Diagnostic names stay visible, explicitly technical, with no allocation and no right of a kept pick (above). b, c. As ruled: a list
needs the record where a rule decides on it for a name; a main list without a name may say NO BUY without it; observation invalidates
nothing. d. A record built more than 36 hours before the cut is none (inclusive); its page says once when it was built, and is scored
through no later day than that; the US sessions that closed since its last scored day are said in the record of the cut
(`sessions_behind`), not judged. e. As ruled, under P1-5. f. Merge after the receipt's window of 24 December and its verification.

### What this asks of the first days after the merge

A calendar written by 1.3.3 says nothing of its requests, and a Forecast_Record written by 1.0.1 nothing of its rows: under this change
neither is evidence. Until **one run of the calendar sync and one build of the forecast record** have happened on the merged code, a cut
is technical. Both run every day by themselves; nothing has to be set.

### Not covered here (the same kind of gap, outside this change)

- The **ex-dividend** date and amount come through the same calendar run and have no outcome note: a failed ex-dividend request still
  reads as "no dividend ahead" to the 3-day rule and the withholding rule.
- The **rebound list's** own earnings date is fetched by `rebound_watch.py` with `fetch_earnings_map`; its rule already leaves a name
  without a date ahead unbought, and a failed fetch is therefore "not bought", not "bought".
- A fault that only the **receipt** can know - the time of a price, the cash, the settings, the order of the looks, the window - makes
  the day technical on the receipt and leaves the plan's row a PICK: the name was selected on whole evidence, and what failed is the
  recording. Such a pick keeps its right at the next cut.

### Checked

`tests/test_selection_evidence.py`, 179 cases. The suites of every script that reads the plan's ledger or the calendar pass as they
stand; the existing tests that changed are version pins, the calendar fixture of `tests/test_plan_publication.py` (a row for every
candidate, with its note), and two of its cases whose cut must now be whole to make a pick.

Rollback: `git revert` of the pull request - the six scripts go together.

