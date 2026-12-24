# daily_plan 1.38.0, plan_publication 1.1.0, decision_receipt 1.0.2, run_calendar_sync 1.3.4, calendar_provider 1.5.0 and forecast_record 1.0.2: what is missing is not a pass

> The sections from "What happened" to "Merge and rollback" describe the first correction (head `fa11e129`). ChatGPT reviewed it on
> 23 December and held it: the strict score was accepted, and five ways remained in which missing evidence reached a decision. They are
> closed in the same pull request; **"After the review of fa11e129"** says how, and where it replaces what is written above
> it. In short: a list whose evidence was not whole at the cut now makes **no pick at all** (above: "every pick says so").
> ChatGPT then reviewed that correction (head `5b57d31b`) and held it again: the five passed, and ten more cases remained.
> **"After the review of 5b57d31b"** at the end closes them, and replaces three statements of the section before it: a kept pick now
> needs the day before's accepted decision (not a PICK row), a kept date clears by the time of the answer that first gave it (not by
> the row's time), and a name without a calendar row waits by rule only on a calendar that is shown to be whole.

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
that a day is a decision at all. Off is **not** a rollback to 1.37.0 (ruling n on `5b57d31b`): the strict score, the forecast record that
is not whole and the profit test's faults apply with it off too. A rollback is `git revert`.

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
  recording. ~~Such a pick keeps its right at the next cut.~~ Ruled otherwise (ruling l on `5b57d31b`): the row stays as published, and
  the right follows the accepted decision - see the next section.

### Checked

`tests/test_selection_evidence.py`, 179 cases. The suites of every script that reads the plan's ledger or the calendar pass as they
stand; the existing tests that changed are version pins, the calendar fixture of `tests/test_plan_publication.py` (a row for every
candidate, with its note), and two of its cases whose cut must now be whole to make a pick.

Rollback: `git revert` of the pull request - the scripts go together.

## After the review of 5b57d31b

ChatGPT ran 989 tests on the head, the 179 selection-evidence cases among them: *"The original five corrections are substantial, and
their supplied regression cases pass."* It then reproduced ten more cases in which incomplete evidence still made an economic decision
or reached the next day's selection, and ruled on the nine questions put to it (g to o). *"The most important corrections are P1-1
through P1-4. They can change orders and subsequent selection under ordinary operating conditions."* And: *"No scoring weights, entry
thresholds or ordering rules need changing to resolve these findings."* None changes. The versions are the ones above, with
`paper_book` 1.9.1 beside them.

### P1-1 and P1-2 A kept pick needs the day before's accepted decision

> **Superseded by the review of a66133c9** (next section): the plan's own judgement of its record proved nothing. The right is now
> the PROVED decision of the session before, read from the tab that the receipt's step writes from its store. What follows in this
> subsection is the head a66133c9 as it was reviewed, kept for the record.

| Case | Before | Now |
|---|---|---|
| 9 Nov QQA picked. 10 Nov a day that listed no name. 11 Nov QQA 68, QQB 80. | QQA kept its place at the lower level: the plan reached back to the last day on which the ledger held a row | QQB has the seat; QQA is a new name under the entry level |
| Inside the receipt's window a whole cut lists no name (NO BUY); five minutes later QQA is cut as a PICK. | The receipt stays NO BUY; the next cut kept QQA on the row | The row stays; nothing is kept on it |
| A pick sized on a price stamped a minute after the cut. | The receipt is technical; the next cut kept the pick | The row stays; nothing is kept on it |

- At each look the plan writes into its publication record what each list has **decided** on that record: `decision_receipt.accepted`,
  which holds the record to the receipt's own rules (`record_faults`, `settled`) at the look's time. From the open of the day's session
  on, the decision stands as the last look before it left it. It counts only when it was judged where a decision of the day is taken
  (`taken`): inside the window of the four hours before the open - the morning's cut alone is a look and no decision, as for the receipt,
  which needs a look of the plan no older than three hours. A plan day that is no session (the plan is cut on Saturdays and Sundays
  too) has no window: it is judged at every look, against the next session's open. It is the plan's own durable word and reads no seal
  (ruling l).
- The next day's first look carries it over (`previous`). At the cut a name keeps its place and its size only when the tab holds that
  word of the **calendar day before**, that day's chain was not broken, the name's list decided on whole evidence, and the name was a
  pick of that decision (`plan_publication.kept`). A day that was not cut, was technical, listed no name (ruling g: an economic empty
  day too), had no look inside its window, or whose decision does not hold the pick, gives nothing.
- The record of the cut says which names were kept and on what (`retention`); the receipt holds the cut to it.
- Not in the plan's word: a fault of the receipt's own run (the action plan's hour, a page that run did not read), and whether a seal
  was written at all. A day on which the receipt job did not run can therefore still give a right, when the plan's record was whole.

### P1-3 A technical row ordered a paper trial

The forecast record missing, the evidence rule on at 30 % analyst upside, the trial observing: QQB waited in the pipeline of a technical
day with "[observe] trial 15: 22 share(s), limit 50.5, stop 46" on its row, and arm L bought it. A row of a technical list is now
written without its trial and upside-arm labels, and `paper_book` 1.9.1 leaves out every row under the technical label before it reads
any order from it.

### P1-4 to P1-7 The earnings evidence

| Case | Before | Now |
|---|---|---|
| A three-code request answers 404 and is split; the first half says QQA reports in two days, the second half answers 503 | The error threw the first half's answer away; the calendar kept QQA's older date of 24 Dec; CLEAR, BUY | Each request answers for its own codes: QQA blocks; the names of the half that failed have no answer |
| HTTP 200 with an error beside an empty list; a list that holds null; QQA reporting on 31 November | "answered", UNKNOWN, BUY | The answer has failed for every code it cannot speak for; a date that could be read still blocks |
| The main page came back empty, or with its Symbol header renamed; the portfolio page read | The tab was replaced by the calendar of the portfolio alone | The run stops with exit 2; the last whole run stands |
| A row keeps an ex-dividend date of 1 Nov and takes an earnings answer of 10:01; the cut is at 10:00 | The row's one time was 1 Nov: CLEAR, BUY | The earnings date has its own time, in its own note: not cleared |

- `calendar_provider` 1.5.0: `_earnings_answers` makes the requests, `_earnings_read` reads one answer. An answer is the request's own
  and whole only when it is an earnings list without an error beside it, the symbols it echoes are the request's (EODHD echoes them),
  and every entry is an object with a code of that request and a report date that is a date. An entry of a code that was not asked is
  given to nobody. An honestly empty list is an answer, as it was.
- `run_calendar_sync` 1.3.4: `page_fault` stops the run on a page without its table. The earnings note carries the date's own time:
  `answered at T` for a fresh date, `; date kept from T0` for a date that an earlier answer gave - the original time, never renewed by
  carrying (rulings j and k). A name that is not on the pages of the run says `not listed`.
- `daily_plan.earnings_evidence`: a date inside the window blocks whatever stands behind it. A date beyond the window clears only as an
  answer that still stands at the cut - seen not after it and not more than **36 hours** before it, the last of them included, from the
  calendar's named provider (a placeholder such as N/A names nobody).
- **A name without a row** (ruling i): it waits by rule only when the calendar is shown to be the whole work of one run that harvested
  the plan's page. The calendar's run is now a producer with a record, like the exit plan and the rebound list: after it has written,
  `plan_publication.py --producer calendar_sync` (the workflow's next command; it never fails the step) reads the tab back, holds it
  against what the run handed over, and writes `_Run_calendar_sync` - the time, the digest of the page, the code, the settings and the
  harvest (pages, counts, the digest of the names). The plan reads that record at the cut (`plan_publication.harvest_fault`); a recent
  time on the page shows nothing. Without the record such a name cannot be judged, and the list that had to judge it is technical.

### P1-8 to P1-10 and P2

- **P1-8** The forecast record's digest binds every cell that the plan reads of a row, not its name and its calls alone
  (`plan_publication.record_keys`, `forecast_record.table_keys`): Rose changed from 55 to 70 on the page is now "another digest". A
  listing suffix that the rows of two markets name is a fault of the record.
- **P1-9** A row that reads "no index read" can never pass the profit test; with a share against an index beside those words it
  contradicts itself, and the record is not whole. Calls that lost money may have no index beside them (the view reads the loss
  first): FAIL, on whole evidence.
- **P1-10** One instant for the cut. The age of the record, of the calendar and of each answer is measured at the time that the record
  keeps as the cut's, and the receipt measures them again at that time.
- **P2** A time of the calendar that is no time (31 November, 18:60) is a fault of the page, not an error of the run.

### Rulings g to o

| | Ruling | Here |
|---|---|---|
| g | Agree: a technical day ends a kept pick's right; an economic empty day too | P1-1 |
| h | Agree: earnings evidence only for a name that reaches that gate | as built; a name turned away earlier says why on its row |
| i | Agree with conditions: a name absent from a demonstrably complete, fresh harvest may wait by rule | the calendar's producer record |
| j | Change: 36 hours inclusive for evidence that clears, a distant date too; an approaching date blocks however old; carrying renews nothing | the earnings note's own times |
| k | Agree: a failed harvest leaves the tab and exits 2; structural failures too; the original times stay | `page_fault` |
| l | Change: the published row stays; the right follows the accepted decision; a durable local record is enough | `accepted`, `previous` |
| m | A separate pull request, before the O1 freeze: the same discipline for the ex-dividend request | not in this one |
| n | Agree on no new setting; off is not a complete 1.37.0 rollback | said above |
| o | Agree: merge after the receipt window of 24 December closes, on an approved green head | unchanged |

### What this asks of the first days after the merge

- The first cut after the merge keeps no pick: the day before's record was written by code that left no accepted decision.
- The cut's ages are taken at the cut's own instant, and so is every other time the cut measures against (the broker's capture, the
  market's state, the stops, the sector watch): the same values as before, a few seconds later in the run.
- A session day on which the plan's looks stop before the window (10:30 UTC in winter) gives no right to its picks the next day.
- The cut reads the record of the day before once more than it did (one read of the publication tab). The workbook's per-minute quota
  answer is waited out as for every read of that tab; a read that fails otherwise gives no right, and the record of the cut says so.
- Until the calendar's sync has run once on the merged code, its rows carry no note and there is no producer record: every name is
  without an answer, and the main list's day is technical. Until the forecast record has been built once on the merged code, its
  digest is the old one: not whole. Both run every day by themselves. The calendar's sync is scheduled after the plan's first cut,
  so the first cut on whole evidence is the one of the day after both have run.
- The calendar workflow gains one command and one setting it reads (`TFB_PLAN_PUBLICATION`, 'on' in it as in the plan's workflows).

### Not covered here

- The **ex-dividend** request (ruling m): its own pull request, before the O1 freeze.
- The frozen registry does not list the calendar's producer: its record is held to the page, the time, the code being known and the
  harvest - not yet to the registry's own digests and settings.
- The confirm rule's history knows a day without a ledger row only when it is the day before.
- The provider's answer for a **share class** was not seen live (no such name reports inside the window on 23 December): an entry
  under the other spelling of its ticker (BRK.B for BRK-B) is read as that code's own; an entry under any other code that was not
  asked fails its request, and the run's log says so.

### Checked

`tests/test_selection_evidence.py` and `tests/test_calendar_request_outcomes.py` (the provider's real code under a mocked transport).
Existing tests that changed: the version pins of `paper_book`; the receipt fixture of `tests/test_decision_receipt.py` (the retention
and the time of a cleared date in the evidence of a cut); `tests/test_plan_publication.py` (the calendar's producer is
`scripts/run_calendar_sync.py`); `tests/test_redaction_boundaries.py` (the provider's new function names). The live
`v_forecast_record` (read-only, 23 December) holds every new relation: 18 suffixes over 11 markets and none shared, no "no index read"
row with a share against an index. The live calendar endpoint echoes the request's symbols and returns the codes that were asked.

## After the review of a66133c9

ChatGPT ran 1,182 tests on the head (all 235 selection-evidence and 46 request-outcome cases among them): the ten cases of the review
before pass. It reproduced eight more through the plan, the publication record and the receipt with a simulated store - *"The most
important finding is that the plan's accepted decision and the sealed decision can still select different stocks tomorrow"* - two
smaller ones, and ruled on the eight questions put to it (A to H). Still the same versions; no scoring weight, entry level or order of
the candidates changes.

### P1-1 to P1-3, rulings A to C: a pick keeps its place by the proved decision

| 10 Nov (QQA 80, QQB 60, one seat, strict) | a66133c9 on 11 Nov (68 / 80) | This head |
|---|---|---|
| last look 10:20 UTC, economic BUY sealed at 10:35 | QQB | **QQA** - the window is the receipt's; it may rest on an earlier fresh look |
| a good look at 11:00, the receipt cannot read the ledger and seals technical | QQA | **QQB** |
| last look 11:00, the receipt of 14:15 seals technical (the look is older than three hours) | QQA | **QQB** |
| economic BUY sealed at 11:05, a damaged calendar header at the look of 13:00 | QQB | **QQA** - a later technical look erases nothing |
| the rebound list buys QQA, the main list's sealed decision is NO BUY | QQA kept by the main list, at the rebound size | **QQB**, at its own size |
| QQA sealed BUY, withdrawn at 12:00 (50 fell to 40) and proved withdrawn | QQA kept | **QQB** |
| QQA sealed for N shares, the ledger's quantity changed to 15 after the last look | 15 kept | **N** kept; the difference is in the record of the cut |

- **The receipt's step leaves the proved decision in the workbook** (`decision_receipt.proved_of`, `leave_proved`; tab
  `_Decision_Proved`, `plan_publication.PROVED_TAB`): of each list the first receipt that was sealed for it on whole evidence (its id
  and digest), its picks with their decisions and sealed quantities, and the purchases that were proved withdrawn before the open -
  read from the store's own rows after every run inside the window, and once more after the open. A technical seal proves no decision
  and yields to the first whole one. Rehearsal and of record are entries of their own; the tab keeps the last eight sessions.
- **The cut keeps by that entry alone** (`plan_publication.rights`, `daily_plan`): the session is the scheduled US session before the
  plan day (`decision_receipt.preceding_session`: a weekend's own look gives nothing, a missed session is not bridged); the class is
  the run's own; the list is the primary one; the pick's sealed decision was BUY or WAIT and it was not withdrawn; the size is the
  sealed one. A row of the ledger is needed too (a pick of that session that was not bought since), and gives nothing by itself.
- **The receipt holds the cut to its store, not to the tab** (`retention_fault`): `main()` reads the store for the session before; the
  cut's `retention` - session, class, receipt, every right, what was kept and what was left out and why - must be exactly what
  `rights()` gives of the store's entry. A tab that was changed or lost gives a cut that the day's receipt does not accept, whichever
  name it picked. A run that writes nothing reads the tab instead; a store that cannot be read proves nothing.
- The plan no longer writes a judgement of its own into the publication record (`accepted`, `previous`, `taken` are gone).

### P1-4 to P1-7: the calendar

- **P1-4** The plan's own page is harvested only with its table of qualified names whole, as the plan reads it
  (`run_calendar_sync.page_fault(values, page)` on `plan_publication.board_state`): a page cut off before that table, a table that
  lists fewer names than it declares, a name twice, a header without a column, a title without its count - exit 2, the tab untouched.
  A table that declares no name is whole. Every qualified name is asked about. A page found not whole is read again (three reads in
  all, 20 seconds apart) before the run stops: its own workflow rewrites it, and a read that met it half written should not leave
  the calendar a day old.
- **P1-5** Nothing but a block is taken from a calendar page that is not shown to be the one its run wrote (`earnings_evidence`;
  `plan_publication.names_fault` for the receipt): a date changed on the page, or erased with its count, clears nothing - the name
  has no answer and its list is technical. The sync holds the prior tab to its last run's record before it carries a date's time
  (`prior_publication_fault`): from a page that is not that run's own a date is carried as "; date kept" alone.
- **P1-6** A date that a run read from an answer which failed, or that the fallback gave while the primary request did not answer,
  does not displace a nearer report that was known (`apply_sticky`). Two readings of the fallback that disagree give the earlier day
  (`calendar_provider._yahoo_calendar_one`). A date of the fallback says whose it is and what the primary request did, in the row's
  note and in the record of the cut (`earn_note`).
- **P1-7** An answer is its request's own by every name it gives: the echoed symbols are a text of the request's codes (a list, a
  null or an empty text fails it); code, symbol and ticker of an entry are one code of the request; a report date is one whole date.
  The spellings of one share class have one report (`class_key`, `reconcile_classes`), from this run or carried; QQAB is another
  security.

### P1-8 and P2-2

- **P1-8** The ledger's "Cut At", the page's line and - through the ledger - the paper book's session take the cut's one instant
  (`cut_moment`), not the run's start: a run that began at 14:29:00 UTC and cut at 14:30:30 is an order of the next session.
- **P2-2** A number of the forecast record with more decimal places than its digest keeps (six) is a fault of the record.

### Rulings

| | Ruling | Here |
|---|---|---|
| A | Change: the four-hour window belongs to receipt acceptance; no weekend right; the session before, no bridging | `preceding_session`, `rights` |
| B | Change: the local record derives from the proved verdict; written by the receipt's step; namespaces kept; verifiable | `proved_of`, `leave_proved`, `retention_fault` on the store |
| C | Change: the first proved economic decision per list, then proved withdrawals; a later technical look erases nothing | `proved_of` |
| D | Agree, subject to P1-7 | `_earnings_read`, `reconcile_classes` |
| E | Agree: the calendar's producer is registered with O1 before the freeze; the page's identity is enforced here | P1-5 |
| F | Agree: the lean lane is unchanged; the provider's tests run in the blocking data-engine job | - |
| G | Agree | - |
| H | Agree: transition days stay as they are, with their reasons | below |

### What changes in behaviour

- The receipt's step reads and writes one more tab (`_Decision_Proved`) and reads its store once more a run (the session before). Its
  workflow gives it the workbook's id (`today_action_plan.yml` 1.15.1). `today_action_plan.py` is unchanged.
- Without a sealed receipt of the session before there is no kept pick: with `TFB_RECEIPT_WRITE` off no pick is ever kept, and the
  first cut after the merge keeps none.
- Until the calendar's sync has run once on the merged code and left its record, every name's row is on a page that is nobody's: the
  main list's day is technical. A calendar page that anyone edits by hand makes the day technical until the next run.
- The calendar is read to its last row by its record too (`A1:J`, as the plan's cut reads it).
- With `TFB_PLAN_PUBLICATION` off the sync verifies no prior page and prints nothing new; its kept dates then carry no time.

### Not covered here

- **P2-1**, the confirm rule's history over a window with empty sessions: its own change, before the rule binds (it observes today).
- The ex-dividend request (ruling m) and the registry's entry for the calendar's producer (ruling E): before the O1 freeze.

### Checked

The four suites of this change and the calendar, forecast-record, plan and paper-book suites pass locally; existing tests that changed
in this step: `tests/test_decision_receipt.py` (the cut's `retention` and `calendar` evidence in its fixture; a helper for a day of
record; the store's steps in one test), `tests/test_plan_publication.py` (its workbook carries the calendar's run record), and the
page name in four calendar suites that read a plain page (`test_calendar_atomic_publication`, `_completeness`, `_dividends`,
`_last_report_a4`).

## After the review of da2b4d5e

ChatGPT ran 1,226 tests on the head: *"The proved-decision design is substantially better. The ordinary sealed purchase, pre-open
withdrawal, sealed quantity, missing receipt and separate-source cases now pass."* It reproduced six more cases and three smaller
ones, and ruled on the seven design points put to it (1 to 7). Still the same versions; no scoring weight, entry level or order of the
candidates changes.

### P1-1 and P1-2, ruling 2: the ledger's grounds for keeping or dropping a right

| After QQA's decision of 10 Nov was proved (one seat; 11 Nov: QQA 68, QQB 80) | da2b4d5e on 11 Nov | This head |
|---|---|---|
| sealed WAIT at 11:05, its plan invalidated at 12:00 | QQA, 22 shares | **QQB**; QQA's right is dropped: "its plan was invalidated since" |
| sealed BUY at 11:05, invalidated at 15:00 (after the open) | QQA, 22 shares | **QQB**; the same ground |
| its PICK row of that session is deleted | QQB bought | **no recommendation** - the ledger is against the proved decision |
| its label is changed to SECOND SOURCE | QQB bought | **no recommendation** |
| its status is left blank | QQA bought | **no recommendation** |
| two rows of it, OPEN and EXECUTED | QQA bought | **no recommendation** |
| the tab's receipt id is changed to the day before and the tab's digest rebuilt | QQA kept at the cut | **no right at the cut**; the day's receipt still refuses the cut by its store |

- **One row, a pick of the main list, with a status that is known** (`plan_publication.kept_of`, `decision_receipt.ledger_facts`).
  For every right that the proved decision gives, the cut reads the ledger of that session: how many rows carry the name and, of a
  single row, its kind, whose list it is and its status. OPEN and WAIT keep the place and the sealed size. EXECUTED ("it was bought
  since"), INVALIDATED ("its plan was invalidated since") and CHECK ("its state at the last look of that session was not known")
  drop it: tomorrow's privilege goes, yesterday's sealed decision is not rewritten and no execution is assumed. Anything else - no
  row, two rows, a row of the rebound list, a row that is no pick, a blank status or one the plan does not write - is a ledger
  against the proved decision: nothing is kept and no list decides anything that day (`plan_publication.technical` reads
  `retention.fault`; the rows are DIAGNOSTIC rows under the technical label).
- **Recorded and verified.** The cut's `retention` now holds `rows` (what it read of each right), `names`, `dropped` with the reason
  of each, and `fault`. The day's receipt holds `names`, `dropped` and `fault` to `kept_of` of the store's rights and the cut's own
  `rows`, and then reads that ledger for itself (`decision_receipt.read_ledger`, only when the proved decision gives a right): the
  cut's `rows` must be the ledger's. A cut that dropped a pick on a ground its row does not show, kept one on a row that keeps
  nothing, or read another ledger than the one that stands, has decided nothing - and neither has a day whose ledger could not be
  read at the receipt. A difference of quantity alone stays what it was: the sealed quantity is kept and the difference is recorded.
- **Ruling 2: the cut checks what it can see** (`plan_publication.rights`, `receipt_name`): the entry's receipt must be named by its
  session and its digest (`decision_receipt.receipt_id` is the same rule) and the digest must be one; the session, the class and the
  list were already the entry's own. The store's comparison at the receipt stays as the proof.

### P1-3 and P1-4, ruling 6: the calendar's prior evidence

| The last run's record covers QQA 12 Nov (cut 10 Nov) | da2b4d5e | This head |
|---|---|---|
| first reading of the tab says 24 Dec, the second reading and the digest 12 Nov; the request answers 503 | CLEAR, bought | **BLOCK** - one reading, held to the record; 12 Nov comes back from the record |
| the tab is changed to 24 Dec; the provider honestly names no report | UNKNOWN, bought | **BLOCK** |
| the date is erased; the same answer | UNKNOWN, bought | **BLOCK** |
| the row, every row, or the tab is removed | - | **BLOCK** |
| the tab is changed and the record has no copy, is torn, or cannot be read | - | nothing is published (exit 2); the plan decides nothing on that tab |

- **One reading** (`run_calendar_sync.main`, `prior_record`): the tab is read once, A to J where the grid has those columns. That
  reading gives `parse_prior()` its dates and is held to the digest in the last run's record; the header of H:J comes from the same
  reading. `prior_publication_fault()` - which read the tab a second time - is gone.
- **The record keeps what the page knew** (`kept_dates`, in `harvest_record`): each earnings day of the page with the time it was
  seen by its row's own note and whose answer it is. A digest shows that a page was changed; it cannot say what stood there. When
  the tab is not the record's page, the next run takes what was known from that copy (`restore_prior`): the copy's day with its time.
  A date that only the tab holds, or a nearer day on the tab than the copy's, is carried without a time - it blocks when it is near
  and clears nothing. The cut's own record keeps the run's record without that copy (`plan_publication.producer_kept`).
- **Where nothing can give the dates back, nothing is published**: the record is torn, cannot be read or keeps no whole copy (a
  record of the head before this one; a copy too large for its cell is not kept) - exit 2, the tab preserved, so the plan goes on
  seeing a calendar that is not its run's own and decides nothing on it until a person has restored the tab or removed both it
  and the record. A workbook in which no run has ever left a record is a beginning, as before: its dates are carried without a time.

### P1-5 and P1-6, ruling 5: the fallback's readers

- **P1-5** A day that has passed is left out before the earliest is chosen (`calendar_provider._yf_calendar_dates`): 7 and 12 Nov
  read on 10 Nov give the 12th, in either order. And an adverse date that was obtained is kept, whoever gave it
  (`_yahoo_calendar_fill` for a caller that reports its requests): Yahoo, asked about a name because its ex-dividend date was
  missing, names an earlier report than the primary did - the earlier one stands, and the row says "by the Yahoo fallback, which
  names an earlier report than the primary request's (...)".
- **P1-6** A value that is no date is no date, in both Yahoo readers (`_whole_date`): "2026-12-24x" was read by its first ten
  letters. A reading that holds such a value is no answer (`_YahooNotADate`): what could be read beside it stays on the row - a near
  report still blocks - and the name's request is "failed", where the primary had failed and where it had answered, so nothing is
  cleared on it.

### The smaller ones

- **One header** (`plan_publication.board_head`, `board_state`; `daily_plan.read_qualified`): the table of qualified names is read
  and judged by the same row - the first row under the title with a Symbol and a Rank cell. It is whole only with every column
  once and no second header under it. A header with Risk renamed and one name, then a whole header and another name, was read by
  the first and counted by the second.
- **A field that is there is read** (`calendar_provider._earnings_read`): a null, empty or non-text code, symbol or ticker is no
  name and fails the answer; the report's day is `report_date` whenever the entry has that field - a false or a null there is no
  date, and the entry's `date` (the provider's period end) is not read in its place.
- **The tests' calendar day is frozen** (`_calendar_day` in both test files): a count of days to a report no longer depends on the
  machine's clock or zone (one test expected 40 days and got 39 under UTC late in the evening).

### Rulings

1 a pick whose plan was invalidated loses its place, with the reason recorded - done. 2 the cut verifies locally; the store
comparison stays - done. 3 weekend cuts are paper diagnostics; Monday derives its rights from Friday's proved decision - as built.
4 the strict plan-page validation stays in every mode - as built. 5 a coherent, fresh, attributable fallback may clear for paper
once P1-5 and P1-6 are corrected; a known nearer report always blocks - done. 6 the open-ended A1:J, also for the reading that
supplies carried evidence - done (one reading). 7 the confirmation history may wait while the rule observes; the ex-dividend evidence
and the calendar producer's registered identity are due before O1 freezes - not here.

### What changes in behaviour

- A kept pick now also needs its one row of the session before to say OPEN or WAIT. A pick that ended that session INVALIDATED or
  CHECK competes the next morning as a new name.
- A ledger that contradicts a proved decision, or that the receipt cannot read, makes that day technical for both lists.
- The calendar's run record is larger (its page's earnings days). The first run after the merge finds no record of this kind and
  begins as before; from the second run on a changed tab is repaired from the record instead of being carried without times.
- A calendar tab that is not its run's page, with no copy to repair it from, stops the calendar's run (exit 2) until a person looks.

### Not covered here

- The workbook has no memory that cannot be rewritten: a calendar tab and its run record that are both replaced consistently, or
  both removed, look like a beginning. An independent, append-only record of the calendar's evidence belongs with the calendar
  producer's registered identity (ruling 7), before O1 freezes.
- P2-1 of the review before (the confirm rule's history over days without a row) and the ex-dividend evidence, as ruled.

## After the review of 91494745

ChatGPT ran 1,322 tests on the head (and the two new suites again under Riyadh time): *"The retention corrections pass. The six
original P1 cases are resolved as submitted, and the clock test now passes."* It found five remaining cases, all of the earnings
calendar - one of them a regression against da2b4d5e - agreed with seven of the eight design points and changed one (report_date).
*"The next correction should concentrate on preserving earnings evidence across time and conflicting readings."* Still the same
versions; no scoring weight, entry level or order of the candidates changes.

### P1-1 An earlier report hid the one after it (a regression)

| The calendar runs on 9 Nov, 15:16 Riyadh; the cut is on the 10th | da2b4d5e | 91494745 | This head |
|---|---|---|---|
| the primary gives QQA 12 Nov; Yahoo, asked for the missing dividend, gives 9 Nov | BLOCK | UNKNOWN, bought | **BLOCK** - "its next report is on 2026-11-12" |
| the primary alone names both days | - | UNKNOWN, bought | **BLOCK** |
| the fallback alone names both days (calendar, history, or one each) | - | UNKNOWN, bought | **BLOCK** |

The calendar held one date: the earliest on the day it ran. When that day was the run's own day it had passed by the next morning's
cut, and the report after it was nowhere.

- **The provider hands every upcoming day on** (`calendar_provider._earnings_read` with `more`; `_Reading.days`, `_Day.days` of the
  two Yahoo readers; `_yahoo_calendar_fill` unites the suppliers' days): `asked[SYMBOL]["then"]` names the (two) reports after a
  name's first.
- **The sync chooses by its own day** (`run_calendar_sync._days_ahead`, `apply_sticky`): the provider counts in UTC, the sync and the
  plan in Riyadh - a day the provider still held to be ahead and that has passed here is left out, and the one after it is the row's
  date. The next one stands in the row's earnings note: `; then YYYY-MM-DD`. It is carried with the date it belongs to
  (`parse_prior`: when the row's date has passed, the report after it is the row's date), kept in the run's record
  (`kept_dates`: `[day, seen, source, then]`) and restored from there.
- **The plan takes the earliest report that remains at the cut** (`daily_plan.earnings_evidence`, `read_earnings`, `read_calendar`):
  when the row's own date has passed and its note names the one after, that one is the name's next report - for the evidence rule
  and for every reader of the day count (the block, the status of a pick). It blocks inside the window, whoever named it; beyond
  the window it clears nothing by itself, and the name is judged on its own request (an answer that stands, or none).
- **Beside a nearer date that is kept**, a later day that the run read from an answer that failed or from the fallback stands as
  the report after as well: a known 9th, a 503 and a fallback that says the 12th give the 9th with "; then 2026-11-12".

### P1-2 A fiscal period end stood in for an announcement (ruling 8)

The provider's `report_date` is the announcement; its `date` is the end of the fiscal period. An entry without a `report_date` was
read by its `date`: a period that ended on 30 September read "nothing ahead", one that ends on 31 December cleared the name - also
where a report on 12 November had been known. `_earnings_read` reads `report_date` and nothing else; an entry without it has no
report date ("it has no report date") and fails its code as malformed; a nearer report that was known stays (it blocks). The two
dates are not required to agree. The test that accepted the substitution is changed.

### P1-3 A damaged redundant name threw the date away

An entry with a valid code, a report on 12 November and a null or blank ticker failed the answer and gave its date to nobody; the
fallback's 24 December then cleared the name. Now the report is the readable code's own: it is malformed, **its day is still read**
(it blocks), and the answer has failed for the other codes. An entry with no readable name, or with readable names of two codes,
stays unresolved - its day is given to nobody and every code of the request is malformed.

### P1-4 An unreadable report cleared through a carried date

| A report on 21 Dec was known (seen 25 hours before the cut) | 91494745 | This head |
|---|---|---|
| the primary says 24 Dec, Yahoo gives `2026-11-12x` | CLEAR on the carried 21 Dec, bought | **no clearance** (UNKNOWN, the list is technical) |
| the same, and the known report is near (12 Nov) | - | **BLOCK** |
| an outage instead: HTTP 503, a timeout | CLEAR | **CLEAR** - as before: what was known stands for its time |
| an outage on the run AFTER the unreadable report | - | **no clearance**: the kept date lost its time with that reading |

A request outcome of its own, **`malformed`**, for a report that was read and is none (a day that is no date or is missing, a name
field that is no name, an entry that is nobody's, a Yahoo value that is no date). It is not `failed`: an outage leaves what was
known yesterday standing for its time; an unreadable report may be a nearer one. The sync writes the outcome and takes the time from
a date that is kept beside it (`; date kept` alone); the plan clears no name on any date while its last reading was malformed
(`plan_publication.EARNINGS_UNREAD`), and `names_fault` refuses a record that says CLEAR beside such a reading.

### P1-5 The order of duplicate rows decided

A damaged tab that holds a name twice (12 November and 24 December) was read last row wins: November first cleared, November last
blocked. `parse_prior` now takes the earliest date of a name's rows, the next one as the report after it, and gives the date no time
("twice": a run writes each name once) - whatever the order. With the record's copy at 24 December the tab's nearer day stands,
without a time, and the copy's day stands after it.

### Rulings, and what may follow separately

1 CHECK drops tomorrow's privilege - agreed, as built. 2 a ledger fault makes both lists technical - agreed. 3 the receipt's own
ledger read - agreed. 4 the refusal and the bound - agreed; **done here**: a copy that is not kept is said in the run's log and by the
step that writes the record, and the whole serialized record is measured against its cell (`plan_publication.RECORD_MAX`; the copy
is what goes; a record too long even without it is no record). 5 the append-only calendar evidence in O1 before the freeze, with an
explicit first baseline after which a missing record never silently restarts the calendar - **not here**. 6 a malformed Yahoo value
fails the name also where the primary answered - agreed, with P1-4. 7 the older provider interface - agreed; its rows carry no note
and authorize nothing. 8 `report_date` - changed, P1-2.

Of the three that may follow separately one is done here: **a PICK that is OPEN under the technical day's label keeps no place**
(`decision_receipt.ledger_facts`: such a row is of no list, and the ledger is against the proved decision). Not here, before the O1
freeze: the original supplier and the primary's failure of a carried Yahoo date, and a guard that keeps the ledger's history when the
plan meets a `_Daily_Plan` header it does not know.

### What changes in behaviour

- A calendar row may carry `; then YYYY-MM-DD` in its Source; the first run after the merge writes it where a second report is known.
- A name whose report could be read but is no report is not cleared on anything until a request answers for it; a date kept beside
  such a reading has no time from then on.
- An earnings entry without `report_date` no longer counts as "nothing scheduled" nor as a date.


## After the review of ab5c4d2e

ChatGPT verified the exact head and its parent, ran 1,369 tests and the two changed suites again under Riyadh time: *"The five
previous cases pass. I reproduced six further failures through the calendar, plan and receipt. They concern how evidence survives
across dates, suppliers and successive runs."* It agreed with four of the five design points and changed one (the bound on the
reports that a row names), and it recommended a shape: *"keep one ordered collection of observations per security, each with its own
date, supplier, observation time and authority to clear. Derive the displayed next report from that collection at the cut."* That is
the design of this head. Still the same versions; no scoring weight, entry level or order of the candidates changes.

### The one collection, and the one rule

What the calendar knows of a name is one ordered collection: **the row's date**, with its own time and supplier - the only member
that can clear - and after it **every other report that is known** (`; then d1, d2, ...`), each of which blocks when it is near and
none of which clears. Three rules keep it:

1. **Every report that is known stays known** until an answer of the provider's own that *names a date for the name* replaces what
   was known of it (ruling 4). An answer that is empty for the name, a date read from an answer that failed, the fallback's date -
   earlier or later - are put together with what was known, whichever comes first (`apply_sticky`). The same when a tab is
   restored from its run's record (`restore_prior`), when a name stands twice (`parse_prior`) and across the spellings of one share
   class (`reconcile_classes`).
2. **A time belongs to one date** (`_stand`). The time in a row's note is the time of the row's own date. A report that stood after
   it takes no time with it when the row's date has passed.
3. **The plan takes the earliest of all that a row names** and that has not passed at the cut (`daily_plan.next_after`,
   `earnings_evidence`, `read_calendar`) - wherever it stands on the row.

### The six cases

| Case (ChatGPT's words, shortened) | ab5c4d2e | This head |
|---|---|---|
| **P1-1** a calendar of 23:30, reports on that day, the next and two days after; the cut 34.5 hours later | UNKNOWN, bought | **BLOCK** - "its next report is on ..." (the primary alone, Yahoo alone, both) |
| **P1-2** an authenticated report on the 12th; then HTTP 503 and Yahoo names the 9th; the cut of the 10th | UNKNOWN, bought | **BLOCK** on the 12th - also when the tab is restored from its record, and when the authenticated date comes first and the changed tab shows the later one |
| **P1-3** an authenticated report on the 9th; a failed answer carries 24 Dec; the next day another 503 | CLEAR with the 9th's time, bought | **no clearance**: 24 Dec is carried without a time - also from the record's copy |
| **P1-4** the primary's report date is `2026-11-12x` (or missing); Yahoo names 22 Dec | answered, CLEAR, bought | **malformed**, no clearance; a near date of Yahoo's still blocks |
| **P1-5** one request for QQA; an entry with code QQA and ticker QQX; 23 Dec known | failed, CLEAR on the carried date | **malformed**: the entry names two securities; the kept date loses its time |
| **P1-6** QQA.B reports the 9th, QQA-B the 12th; the cut of the 10th | one spelling bought, one blocked | **both BLOCK** on the 12th; QQAB stays another security |

- **No bound** (ruling 2). `calendar_provider` hands on every report after a name's first; `run_calendar_sync` writes them all
  (`_then_of`, `_earnings_note`), carries them all, keeps them in the run's record (`kept_dates`: `[day, seen, source, "d1,d2,..."]`).
  Four reports on four days with a failing provider on each day after the first: on every day the next one is the row's date.
- **The fallback does not answer a reading that was no report** (`fetch_event_context_report`): the outcome stays `malformed`, with
  the supplier and the primary's own word beside it; the date stays on the row.
- **An entry that names two securities** (`_earnings_read`): its own code beside a stranger's, or two strangers, is malformed like
  two codes of the request. Only an entry whose every name is ONE code that was not asked makes the answer another request's
  (`failed`). Two spellings of one share class are one security.

### Two more, found with a model and not reviewed yet

A model of three days of runs was written for this head (`test_u9_the_model_of_three_days_of_runs`): every run a draw of what the
primary says (a whole answer with these reports or none, an outage, a failed answer that carries dates, three kinds of malformed, a
call that raises), what the fallback says and what happened to the tab since the last run - against an account of what ought to be
known that is kept apart from the code, and four rules (a known near report blocks; a date clears only as the first date of an
answer that stands at the cut; a name is eligible without a date only when its last request was answered; a name whose report was
not read is neither cleared nor eligible). On ab5c4d2e's code the test's 1,000 seeded draws give 1,457 faults; on this head none,
and eight deliberate breaks - one for each of P1-1 to P1-5, the restoring, and the two below - are each caught. It also found:

| Found by the model | ab5c4d2e | This head |
|---|---|---|
| the primary's reading is no report on the 9th; on the 10th the primary is down and Yahoo names 22 Dec | answered, CLEAR | **malformed** until the provider's own request answers for the name |
| reports on the 9th and the 12th; the next run's provider call raises; then a 503 and Yahoo names 22 Dec | the 12th is forgotten, CLEAR | **BLOCK** on the 12th |

- **A report that was not read stays unread** (`apply_sticky` "_unread", `build_rows`, `UNREAD_WHY`): the outcome `malformed` stands
  on the name's row until its report is read anew (`_read_anew`): by the provider's OWN request for it - with a date or with none -
  or, for a name that the provider cannot answer for at all (not covered, a rejected code), by the fallback, which is then the only
  reader there is. An outage does not end it, the fallback's date beside an outage does not, a run whose provider raised does not.
  The run's record keeps the names (`"unread"`) for a tab that was changed (`restore_prior`); one spelling of a share class has it
  for all. A name that is on no page and has no date has no row: it is judged anew on the day it returns.
- **A run that cannot say how its requests went** (the provider raised or is switched off) still writes the note of a row that has
  something to keep - the reports after its date, or that its report was not read (`build_rows`) - without a time for a kept date.
  Every other row of such a run is the row it always was.

### Rulings

| Point | Ruling | Here |
|---|---|---|
| 1 secondary dates block only | Agree - "enforce this across subsequent syncs and restoration too" | `_stand`: in `parse_prior`, `restore_prior`, the two rows of one name |
| 2 one `then` | **Change** - "the 34.5-hour case disproves the bound" | no bound |
| 3 a malformed request | Agree, with the conflicting-identity correction | P1-5 |
| 4 a fresh primary supersedes | Agree "for a whole, attributable primary answer that establishes the replacement date. An empty answer must preserve known upcoming reports" | `apply_sticky`: only an answer that names a date replaces |
| 5 deferred work | Agree with all three "before the O1 freeze" | not here: the append-only calendar evidence with its first baseline; the original supplier and primary-failure details of a carried Yahoo date; the guard for the ledger's history under an unrecognized header |

### What changes in behaviour

- More BLOCKs and more technical days, never fewer: a report that any run read and that no answer of the provider's own has
  replaced blocks when it is near; a date that was never the first of an answer does not clear; a name whose report was not read
  waits for the provider's own answer.
- The earnings note of a calendar row may name several days after `then`. A row of ab5c4d2e's form (one day) reads as before.
- A run's record may carry `"unread"` beside the copy of its dates; a record without it reads as before.

### Not covered here

- The readers of the calendar tab outside the plan (the daily brief, the performance tracker, the workbook audit) read the row's
  date alone: a report that stands after it is not shown by them. The plan's block does not depend on them.
- A date that an answer of the provider's own has replaced can live on through the other spelling of a share class, whose row is
  only put together: it blocks until it passes.


## After the review of 49f8b279

ChatGPT ran the 487 cases of the two suites itself, reproduced the model's 1,457 faults on the head before and saw both CI verdicts
green: *"The six previous corrections work on their reported cases. I found four remaining blockers, all reproducible through the
provider, calendar sync, plan and receipt."* It agreed with four of six points, changed two (an unread report when its name leaves
every page; a replaced date that lives on through the other spelling of a share class: *"apply replacement and resolution once per
security"*), and asked for the model to be widened: *"vary harvested membership, share-class spelling, UTC versus Riyadh dates, and
midnight during publication. Check unnecessary blocks alongside missing blocks."* Still the same versions; no scoring weight, entry
level or order of the candidates changes.

### The four cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh) | 49f8b279 | This head |
|---|---|---|
| **P1-1** known 12 Nov; at 00:30 on 10 Nov the primary names 9 Nov, Yahoo names 22 Dec | CLEAR, bought | **BLOCK** on 12 Nov |
| the same, Yahoo absent | BLOCK | BLOCK |
| known 12 Nov; a fresh primary names 24 Dec, Yahoo names 22 Dec | BLOCK on 12 Nov (unnecessary) | **CLEAR** on 22 Dec |
| the same, Yahoo absent | CLEAR | CLEAR |
| **P1-2** 8 Nov: a report date that is no date; 9 Nov: the name is on no page; 10 Nov: back, HTTP 503, Yahoo names 22 Dec | CLEAR, PICK, bought | **technical** - still unread |
| the same without an absence: the page changes `QQA.B.US` to `QQA-B.US` | CLEAR | **technical** |
| the reverse: unread and 12 Nov under the old spelling; the primary answers 22 Dec under the new one | the old row brings both back | **CLEAR** on 22 Dec: replaced and read anew once, for the security |
| **P1-3** one request for QQA, 23 Dec known; an entry of 12 Nov whose only code is `QQA`, `QQA.`, `-` or `#N/A` | failed, CLEAR on the kept date | **malformed**, technical (`QQA.US`: BLOCK; `QQX.US`: another security's, CLEAR from the kept date) |
| **P1-4** 23:59 on 9 Nov, reports on the 9th and the 12th; midnight falls between the carry and the writing of the rows | a blank row, "answered", bought | the row of the 9th with the 12th after it: **BLOCK** |

- **Replacement is the primary's own** (`run_calendar_sync._replaces`; `calendar_provider` says the primary's own days apart, under
  `"own"`): what was known of a security's reports is replaced by the provider's OWN request, answered whole, that names a report of
  it which is still ahead on the run's day - decided before the suppliers are put together. A fallback that names an earlier day
  beside such an answer does not undo it; a fallback's later day beside a primary date that has passed does not make one. A run in
  which a reading of the name was no report replaces nothing: what was known still blocks when it is near.
- **One clock** (`fetch_event_context_report(symbols, today)`, `fetch_earnings_report(today=)`, the two Yahoo readers): the calendar's
  run hands the provider its own day, and every reading of the report - the request's window, which days are ahead, which supplier
  names the earlier one - is counted from it. For three hours of every night the provider's own day (UTC) is the day before the
  calendar's.
- **One day for the whole run** (`main`, `_run_day`): the day on which the run begins is the day of every count in it.
- **What is known is the security's** (`apply_sticky`, `class_key`): replacement and the reading anew of an unread report hold for
  every spelling of a share class once one of them has it; a spelling that is on no page does not bring back what the security's own
  answer replaced or ended. An unread report is kept **by security in the run's record** (`harvest["unread"]`; `kept_dates`,
  `apply_sticky.unread`), with a row or without one, and also where the copy of the dates does not fit: a name that left every page,
  or returned under the other spelling, is still unread. Absence resolves nothing.
- **An issuer that cannot be told is no stranger** (`_earnings_read`): only a whole code - a ticker and its venue - of a security
  that was not asked makes the answer another request's (`failed`). Any other text names nobody: the entry is no report.
- **A field given twice with two values** in one object of an earnings answer is taken as neither (`_get_json`; the reviewer's
  "additional hardening"): `report_date` 12 Nov then 24 Dec cleared, 24 Dec then 12 Nov blocked - both are malformed now.

### The model, widened

`test_u9_the_model_of_three_days_of_runs` now draws ONE SECURITY under the two spellings of its share class: which spellings are on
the plan's page (one, the other, both, none), what the primary says and under which spelling (two more kinds: an entry whose issuer
cannot be told; all the others as before), what the fallback says, what happened to the tab, when the run is (23:30, or 01:30 - the
provider's own clock still on the day before) and whether midnight falls inside the run. The account that it is held to (`Security`)
is kept apart from the code and was corrected where the reviewer found it repeating an error (replacement no longer depends on
which supplier names the earlier date). A fifth rule checks the other direction:

- **E** a name blocks on nothing else: no known report is near - no block.

On 49f8b279's code the 1,500 seeded draws give 503 faults of all five rules (A 49, B 58, C 49, D 69, E 278) and 136 draws in which
a run stops with an error (midnight inside a run that holds two spellings); on this head none. Seven deliberate breaks are each
caught. Five by the drawn model and by a reviewed draw: replacement by whatever days the run handed, a fallback's earlier day
undoing a replacement, a spelling off the page bringing a replaced date back, any text taken for a stranger's code, the day taken
anew at every count. Two by the reviewed draws: a run that does not read its record's unread securities, and the provider left on
its own clock. The reviewed cases of both reviews are draws of the model (`test_u9_the_reviewed_cases_are_draws_of_the_model`).

### Rulings

| Point | Ruling | Here |
|---|---|---|
| 1 a whole empty primary answer ends "unread" | Agree - "previously known dates survive" | unchanged |
| 2 "unread" for a name that is on no page | **Change** (P1-2) | kept by security in the run's record |
| 3 a replaced date through the other spelling | **Change** - "resolve at security level" | `apply_sticky`: replacement once for the security |
| 4 no time in a run that cannot report | Agree | unchanged |
| 5 other readers of the calendar | Agree as a follow-up | not here |
| 6 three prerequisites of O1 | Agree - "keep all three before freeze" | not here |

### Not covered here (before the O1 freeze)

- The reviewer's: a pick of the morning, then a reading of its report that is no report BEFORE its first economic seal - the seal is
  still an economic BUY. "Preserve the original cut and refuse economic authorization on that newly known fault."
- The three of ruling 6, and the readers of the calendar outside the plan (ruling 5).

## After the review of 28a1adda

ChatGPT ran 1,430 tests itself, the widened model among them: *"The four previous corrections pass their original cases. I found
four remaining P1s and one P2. The remaining failures concern evidence belonging to one security across multiple answers."* As its
workflow asks (a 404 is split down to its code; every venue has a request of its own), the calendar puts the two spellings of a
share class into **two requests**, and each has an answer of its own. It agreed with three of four points (a malformed reading
prevents replacement - *"across the entire security"*; the unread list without expiry - *"monitor its serialized size and preserve
it on capacity failure"*; the ex-dividend clock in its own change before the freeze), changed one (a foreign issuer by the shape of
its code) and named the model's blind spot: *"each run draws one primary outcome under one spelling. Add independently drawn
outcomes for both spellings, including a valid date beside a malformed report and a rejection beside an outage."* Still the same
versions; no scoring weight, entry level or order of the candidates changes.

### The cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh) | 28a1adda | This head |
|---|---|---|
| **P1-1** 8 Nov: `QQA.B.US` has 12 Nov. 9 Nov: `QQA.B.US` reports 12 Nov with a trailing character, `QQA-B.US` reports 24 Dec whole. 10 Nov: a whole, empty answer | the 12th removed on the 9th, the unread mark on the 10th: PICK, bought | 12 Nov kept throughout: **BLOCK** (both orientations) |
| **P1-2** the report was unread under `QQA-B.US`; both spellings on the page, Yahoo names 22 Dec; the primary answers 503 and 503 | technical | technical |
| ... 404 and 503 | bought | **technical** |
| ... 503 and 404 | bought | **technical** |
| ... 404 and 404 | bought | CLEAR on 22 Dec: the fallback is the only reader there is |
| **P1-3** one request for `QQA.B.US`, 24 Dec known; an entry of 12 Nov under `QQA.B.US` | BLOCK | BLOCK |
| ... under `QQA-B` | technical | technical |
| ... under `QQA.B`, `QQA..B.US`, `QQA---B.US` | failed, CLEAR on the kept date, bought | **malformed**, technical |
| **P1-4** 12 Nov known; an HTTP 200 with two top-level `earnings` fields of one object each (22 Dec, 23 Dec), in both orders | a list of two entries, a whole answer: CLEAR, bought | **failed** - no earnings list: 12 Nov kept, BLOCK |
| **P2** the venues' batching off, both spellings in one request, one entry with code `QQA.B.US` and ticker `QQA-B.US` on 12 Nov; an empty answer the next morning | thrown away as a contradiction; bought | given to both spellings: **BLOCK** |

- **One answer for the security** (`run_calendar_sync.apply_sticky`): a security of which ANY reading in the run was no report is
  replaced under no spelling - *"a security in the malformed set cannot simultaneously belong to the replacement set."*
- **Read anew, for the security** (`_read_anew`, `_own_word`): an unread report is read anew when the provider's own request answered
  whole under any spelling of the security on the run's pages, or when EVERY such spelling is one that the provider rejects or does
  not cover and the fallback answered. A rejection of one spelling beside an outage of the other shows nothing of the security.
- **A code that is a requested one with something amiss is nobody's** (`calendar_provider._earnings_read`): the requested code with
  its end left off (`QQA.B` - the class letter is not a venue), more than one class sign or nothing between two signs. Its entry is
  no report (malformed). Only a whole code of another ticker or venue makes the answer another request's.
- **A field given twice is a marker that is no value** (`_get_json`): a tuple, which no JSON value decodes to. Two `earnings` fields
  of one object each are no list of two entries; the answer has failed and what was known stands.
- **One entry under both spellings of a requested class** is that security's and is given to each of them (P2).
- **The unread list** (ruling 3; `record_room`, `UNREAD_WARN`): every run says how many letters of its record the list takes, and
  loudly from 10,000. Where the record is short of room the copy of the dates goes first and the names stay; a run whose record
  could not hold the names even then **publishes nothing** (exit 2) - the tab and the record of the run before stay a pair, with that
  run's list.

### Found beside them

Three more of the same kind, found while widening the model and by following the review's own reasoning. Each has its case.

| Found | 28a1adda | This head |
|---|---|---|
| The report was unread under `QQA-B.US`. The page then holds `QQA.B.US` alone: the provider does not know that code (404) and Yahoo names 22 Dec | read anew - every spelling ON THE PAGE was turned away - and bought | **technical**: the spelling under which it was unread was not asked. *"Absence resolves nothing"*; *"the other spelling remains unresolved."* |
| ... and when `QQA-B.US` is back on the page and is turned away too | - | CLEAR on 22 Dec |
| An entry under the requested code's letters with its signs set otherwise (`QQAB.US`, `QQA.BUS` beside `QQA.B.US`), or under a code that stops inside the requested one's venue or goes on after it (`QQA.B.U`, `QQA.B.USA`) | another security's: failed, CLEAR on the kept date | **malformed**, technical |
| An empty `earnings` beside an `EARNINGS` that holds the entries; a `report_date` beside a `Report_Date` | the field in the other case was passed over: a whole, empty answer; the later date read | the field stands in its place as a marker: **failed**, and the entry is **malformed** |

- The run's record now names the unread securities **by every spelling under which they stood on the pages while unread**
  (`harvest["unread"]`, `kept_dates`, `apply_sticky.unread`): the fallback alone reads a report anew only when each of those
  spellings is asked in the run and turned away.
- Two earlier expectations of this suite changed with the stricter reading, and are said here because they were reviewed:
  `QQKB.US` beside a requested `QQK.B.US`, and `QQV.L` beside a requested `QQV.LSE` where no translation says so, were "another
  security's" (failed) and are "an issuer that cannot be told" (malformed). `QQKC.US` and `QQV.TO` are another security's, as before.

### The model, with an answer for each spelling

`test_u9_the_model_of_three_days_of_runs` asks as the workflow asks and draws, for every run: which spellings are on the plan's page;
what the primary says to EACH spelling's request (eight more kinds: a code that it does not know; the requested code with its venue
left off; two class signs, in the requested code and in another ticker; the requested code's letters with other signs; a list given
twice; a list under the field's name in another case; one entry under both spellings); the spelling that its entries carry; what the
fallback says of EACH spelling (to Yahoo the two are two tickers, `QQA.B` and `QQA-B`); what happened to the tab; when the run is; whether midnight falls inside it; and how the requests are
made (each spelling apart, or - the venues' batching off - both in one request). The account that it is held to (`Security`) knows
the five rules as before and, of the security, the spellings under which it has stood unread.

Three seeded parts of 800 sequences each (2,400 sequences of three runs). On 28a1adda's code they give **1,420 faults** of all five
rules (A 385, B 348, C 240, D 437, E 10) in 312 sequences; on this head **none**. A further 9,000 sequences on other seeds (3,000
of them four days long) give none. Ten deliberate breaks - each correction above undone by itself - are each caught by all three
parts of the drawn model, and each by at least one directed case; three more that lie outside what the model draws (the two
places of the last-report lane that walked through the marker, and a run without room that publishes anyway) by their own cases. The reviewed cases of the three reviews are draws of the model
(`test_u9_the_reviewed_cases_are_draws_of_the_model`, 42 draws; 15 of them fail on 28a1adda's code).

### Rulings

| Point | Ruling | Here |
|---|---|---|
| 1 a reading that is no report prevents replacement | Agree - "across the entire security" | `apply_sticky`: `replaced -= bad` |
| 2 a foreign issuer by the shape of its code | **Change** (P1-3) | a requested code with something amiss is nobody's |
| 3 the unread list has no expiry | Agree - "monitor its serialized size and preserve it on capacity failure" | the size is said; a record without room publishes nothing |
| 4 the ex-dividend clock | Agree - its own change before the freeze | not here |

### Checks on this tree

`tests/test_selection_evidence.py` holds 302 cases, unchanged; `tests/test_calendar_request_outcomes.py` 292. The CI lean list:
12,361 passed, 26 skipped, none failed. The 36 other test files that touch the changed scripts, with the request-outcomes file:
1,076 passed, 10 skipped. The repository's workflow audit: errors=0 warnings=0. No existing test outside
`tests/test_calendar_request_outcomes.py` changed in this step.

### Not covered here (before the O1 freeze)

- As before: the pick of the morning and a reading that is no report before its first economic seal; the three prerequisites of
  O1; the readers of the calendar outside the plan; the ex-dividend evidence with its clock.

## After the review of b3b9da28

ChatGPT ran 1,495 tests on the exact head: *"All four previous P1 cases and the P2 now pass. I reproduced three remaining
decision-changing defects."* All four points of the last step were ruled - the applicable spellings, both extensions of the shape
rule with the two changed expectations and the refusal for want of room agreed; the reading of a field in another case changed
(*"the marker itself is appropriate"*). Two P2 were allowed to follow and are built here; one matter is named for the O1 freeze.
For the model: *"Add the reverse of the duplicate-field tests, with a distant prior date and a newly reported near date, and test
permutations of harvested names mapping to the same provider code."* Still the same versions; no scoring weight, entry level or
order of the candidates changes.

### The cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh) | b3b9da28 | This head |
|---|---|---|
| **P1-1** QQA has an authenticated 24 Dec; the next answer holds a 12 Nov report: one ordinary earnings list | BLOCK | BLOCK |
| ... that list followed by an empty `earnings` field; an empty field followed by that list | failed: CLEAR on the 24th, bought | **malformed**, the 12th read: BLOCK |
| ... an empty `earnings` and the report under `EARNINGS`; the report under `Earnings` alone | failed: CLEAR, bought | **malformed**, the 12th read: BLOCK |
| **P1-2** QQA and QQB in one request, QQA has 24 Dec; a report of 12 Nov under the code QQB with `ticker` naming QQA | technical | technical |
| ... with `Ticker` naming QQA; with `ticker` given twice (QQA and QQB), in both orders | the marked name dropped: QQB's alone - QQA CLEAR, bought | **technical** for both |
| ... a readable code QQA beside a ticker `-` or `#N/A`, 12 Nov; an honest empty answer the next morning | the day given to nobody: bought | the day is QQA's: **BLOCK** (as with a null or a blank) |
| **P1-3** `QQA.B` and `QQA.B.US` are one request; the primary reports 12 Nov, Yahoo 22 Dec: `QQA.B` first | `QQA.B.US` CLEAR on the 22nd, bought | **BLOCK** on the 12th, both |
| ... `QQA.B.US` first | BLOCK | BLOCK |
| **P2** a spelling that left the pages before the report was unread, its row kept for a dividend; the provider turns the other away, Yahoo answers | technical until the provider's own request answers | CLEAR - it never stood on the pages unread |
| **P2** `QQV.L` asked in another batch; an entry under `QQV.LSE` in QQA's answer | malformed, technical | another request's (failed), as without it |

- **A field that is a marker was said, and is no ordinary failure** (`calendar_provider._earnings_read`): the list given twice or
  under another name is no report for the request (malformed - what was known does not clear on it), and every entry that its
  values hold is still read. A report date given twice keeps each day that is a date. *"Preserve unambiguously readable adverse
  dates for blocking. Otherwise require a technical decision."*
- **A name that is a marker leaves the entry nobody's**, for the whole request. A second name that is no code and points to no
  OTHER requested security (`-`, `#N/A`, the code's own ticker without its venue) is a missing value, as a null is: the entry is
  its code's, malformed, and **its day is read**. One that is cut from another requested code names two securities. A missing
  value is the same wherever it stands: beside another security's whole code the answer is another request's, with a dash as with
  a null.
- **Every symbol of one request has its answer** (`fetch_earnings_report`, `request_code`): the provider's map kept the first
  symbol that was harvested for a code; the others had no word of the provider's and were answered by the fallback alone. The
  calendar's run holds what it knows by the request's code (`run_calendar_sync.class_key`): `QQA` and `QQA.US`, `QQA.B`,
  `QQA-B` and `QQA.B.US` are one security.
- **The run's own list names the unread spellings** (P2; `apply_sticky`, `kept_dates`): where the last run's record names them,
  the rows add nothing.
- **"A requested code" is one of this request** (P2; `_earnings_read`): an untranslated alias counts only where its translated
  code is in the batch.

### Found beside them

| Found | b3b9da28 | This head |
|---|---|---|
| A name of the plan's qualified table without a venue (`QQA`, `QQA-B`) is asked about - and its row was purged from the prior tab at the next run by the ticker-shape guard. Known 12 Nov; the next day an outage, Yahoo names 22 Dec | the 12th forgotten overnight: CLEAR, bought | the row of a name that the run asks about, or whose days its last record holds, is read: **BLOCK** |
| The model's own harness: in a run with midnight inside, its wrapper handed the next run's record the unread list of an earlier call | hidden - the rows repeated the marks | corrected; it showed as soon as rows stopped speaking beside the record |

- One earlier expectation of this suite changed and is said here because it was reviewed: a code `QQA.US` beside the ticker `QQA`
  was "an issuer that cannot be told" with no day; it is "a name that is no name" and the day is read (the placeholder rule).
  The expectations of the last step's duplicate-field cases changed as P1-1 requires (malformed, and the days kept).

### The model

It draws the page's spellings **in their order** from four (`QQA.B.US`, `QQA-B.US`, and `QQA.B` and `QQA-B`, which are asked as
`QQA.B.US`), and nine more kinds of answer: the list before or after an empty one, under `Earnings` alone, a name under `Ticker`
beside the other name's code, that code beside this one's ticker without its venue, a dash and `#N/A` beside the readable code, a
report date given twice, the echoed symbols given twice. Its account holds the answers by the request's code.
Three seeded parts of 800 sequences: on b3b9da28's code **9,510 faults** of all five rules (A 5,518, B 1,422, C 808, D 1,680, E 82) in 1,550 sequences; on this head **none**, and none in 9,000 further
sequences on other seeds (3,000 of them four days long). Eleven deliberate breaks - each correction undone by itself - are each caught by a directed case, and eight of them by all three
parts of the drawn model as well. The three that the model does not see: the provider's binding of the symbols of one request (the
run's own key by the request's code closes the reviewer's table by itself - each of the two is sufficient there), the rows kept for
a dividend, and the aliases of other batches (the model draws neither dividends nor translated venues). The reviewed cases of the four reviews are draws of the model (63 draws; 17
of them fail on b3b9da28's code).

### Rulings

| Point | Ruling | Here |
|---|---|---|
| 1 the applicable spellings | Agree - "including previously unread spellings that disappear" | unchanged |
| 2 both extensions of the shape rule, the changed expectations | Agree "as conservative refusals. QQAB.US remains a distinct security when explicitly requested" | unchanged |
| 3 a field in another case | **Change** according to P1-1 and P1-2 - "the marker itself is appropriate" | malformed; the days kept; the doubt the request's |
| 4 a run without room publishes nothing | Agree - "preserve the previous page and record together" | unchanged |

### Checks on this tree

`tests/test_selection_evidence.py` holds 302 cases, unchanged; `tests/test_calendar_request_outcomes.py` 346. The CI lean list:
12,361 passed, 26 skipped, none failed. The 36 other test files that touch the changed scripts, with the request-outcomes file:
1,130 passed, 10 skipped. The repository's workflow audit: errors=0 warnings=0. No existing test outside
`tests/test_calendar_request_outcomes.py` changed in this step.

### Not covered here (before the O1 freeze)

- The reviewer's: **failed publication evidence.** A run that ends without publishing (exit 2 for want of room, at 4,357 unread
  names in the reviewer's test) may have just read a nearer report, while the page and record of the run before still stand and
  clear for their 36 hours. *"Include failed-publication freshness in the append-only calendar evidence already planned for O1. A
  preserved page remains useful for recovery, but a known failed publication must prevent fresh economic authorization."*
- As before: the pick of the morning and a reading that is no report before its first economic seal; the three prerequisites of
  O1; the readers of the calendar outside the plan; the ex-dividend evidence with its clock.

## After the review of d8e850a2

ChatGPT ran 1,549 related tests on the exact head and the 13 historical comparisons with pinned sources: *"The previous three P1
cases and both P2 cases are corrected on their original inputs. The five below are additional cases where the system permits an
economic BUY despite a known earnings report two days away."* Of the four points of the last step one was agreed with a correction
and three were changed. One P2 that was allowed to follow is built here; one matter joins the ex-dividend change. Still the same
versions; no scoring weight, entry level or order of the candidates changes.

### The cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh, the known report 12 Nov) | d8e850a2 | This head |
|---|---|---|
| **P1-1** `QQA.US` and `QQAB.US` in one request; an entry with the code `QQA.US` and the ticker `QQA`; the next morning's answer is empty | the day given to nobody - QQA is also how QQAB begins: bought | the code's own ticker: the day is QQA's, **BLOCK** |
| ... `QQA.US` with `QQB.US`; `QQA.US` and `QQAB.US` in separate requests | BLOCK | BLOCK |
| **P1-2** the code `QQA.US` and `Ticker` naming `QQA.US`; the next morning's answer is empty | the marked name left the entry nobody's: bought | malformed, the day kept: **BLOCK** |
| ... the code given twice, `QQA.B.US` and `QQA-B.US` - one security | bought | **BLOCK** |
| ... `Ticker` naming the other requested name; the code given twice, of two securities | nobody's | nobody's |
| **P1-3** an authenticated 24 Dec; then `earnings` holds ONE object with the 12 Nov report instead of a list | "not an earnings list", failed: CLEAR on the 24th, bought | **malformed**, the 12th read: BLOCK |
| **P1-4** the previous calendar holds `QQA` and 880 other dated names; `QQA.US` is asked, the primary answers 503, Yahoo names 22 Dec | the record's copy of the dates did not fit; the guard purged `QQA`: CLEAR, bought | **BLOCK** on the 12th |
| ... `QQA` and three dated names | BLOCK | BLOCK |
| ... with a day between on which no page names it | bought | **BLOCK** |
| **P1-5** `QQA-C`, then `QQA-C.US`; the primary out on both days; Yahoo names 12 Nov, then 22 Dec, under the one ticker | two securities: CLEAR on the 22nd, bought | one security: **BLOCK** |
| ... `QQA-L`, then `QQA-L.US` | bought | **BLOCK** |
| ... `QQA-B`, then `QQA-B.US` | BLOCK | BLOCK |
| **P2** unread under `QQA`; then `QQA.US` on the page, turned away (404), and the fallback answers | technical - "QQA" was away | CLEAR - the request was the same on both days |

- **Whose an entry is, is told by its readable code first** (`calendar_provider._earnings_read`; ruling 1). Beside a code that can
  be read, two kinds of second name are missing values and no more: an explicit placeholder (`-`, `#N/A`) and the code's **own
  ticker** without its venue. The own ticker is told before any weaker likeness: that `QQA` is also the beginning of `QQAB.US` does
  not make the entry two codes'. Any other text that is no code leaves the entry nobody's; one that is cut from another requested
  code names two. *"Genuine conflicting identities remain unresolved."*
- **A name that is a marker is read** (ruling 3). When every identity that can be read in the entry is one requested security the
  entry is its own - still malformed, and its day is kept for blocking. Identities that conflict give the day to nobody.
- **A report in the wrong place is read.** An object that gives a report date and is no entry of the earnings list makes the
  answer malformed, not an ordinary failure, and its day blocks. Beyond the reviewed input the same holds for a report under its
  code as a key (the key is its name when it gives itself none), a list under a key of that object or under another key of the
  answer, a list within the list, an object around the report, and an answer that is itself the one report. An error's words, a
  null or a word in the list's place are an ordinary failure, as before.
- **An authenticated page holds no junk** (`run_calendar_sync.main`, `parse_prior`; ruling 4). Every row of a tab that IS the page
  its last run's record speaks of - held to that record's digest - is read, with or without the record's optional copy of the
  dates. A tab that is not that page is read as before. The 40,000-letter limit of the copy is not changed.
- **A bare class spelling is a US class share** (`calendar_provider._us_class`, `request_code`; ruling 2). A class written with a
  dash and no venue - the plan reads a ticker without a dot as US-listed - is asked as that spelling with `.US`, the code of the
  page's own `QQA-C.US`, before any venue translation. `QQA.L`, with the page's dot, is still the London listing.
- **Absence is the request's, not the spelling's** (P2; `_asked_as`, `apply_sticky`).

### Found beside them

| Found | d8e850a2 | This head |
|---|---|---|
| *"An ambiguous mapping must establish no clearance."* A US class share written with a dot and letters that are also a venue's - `QQA.L.US`, `QQA.C.US`, `QQA.V.US`, `QQA.TO.US` - strips, for the fallback, to the ticker of that venue's listing (`QQA.L`). The primary out, the fallback names the listing's 22 Dec | the class share CLEAR on another security's date | the fallback is **not asked** under a ticker that is not the symbol's own: technical |
| A report in the list's place in the other shapes above | failed: CLEAR on what was known (a list within the list: technical, its day not read) | malformed, its day read: BLOCK |

- **The fallback is asked only under a ticker that is the symbol's own** (`calendar_provider._fallback_is_its_own`): one that, read
  as a page's spelling, this calendar asks about by the very same request code. With it, two spellings that share a source - one
  request code, or one fallback ticker - are one security to the run **by construction**; a case holds that over a grid of 34
  spellings. It applies to the ex-dividend fill of the same pass as well.
- Three earlier expectations changed and are said here because they were reviewed. `QQA-B` is asked as `QQA-B.US` (it was
  `QQA.B.US`), so the harvest-order case of the last step pairs it with `QQA-B.US`, and the model's table of codes follows. The
  code under `Code` alone, in another case, keeps its day (P1-2's rule; it was "names no code"). And a second name that is other
  text - neither a placeholder nor the code's own ticker - leaves the entry nobody's, where the last step read its day (ruling 1).

### The model

`QQA-B` is asked as `QQA-B.US`. Three more kinds of answer are drawn - one report in the list's place, the code again under
`Ticker`, the code's own ticker beside it - and a tenth choice: whether the last run's record keeps its copy of the page's dates.
Three seeded parts of 800 sequences: on d8e850a2's code **1,820 faults** of all five rules (A 954, B 241, C 216, D 343, E 66) in
341 sequences; on this head **none**, and none in 9,600 further sequences on other seeds (3,200 of them four days long). Twelve
deliberate breaks - each correction undone by itself - are each caught by a directed case. All three parts of the drawn model
catch five of them: the own ticker, the marker that agrees, the wrong container as a whole, the authenticated page and the bare
class spelling. The seven that it does not see: the four single branches of the wrong-container reading (the reviewed shape is
read by two of them, each sufficient), the fallback's ticker of a venue-lettered class and other text beside a code (neither is
drawn), and the P2, which errs on the cautious side - the model's rules see unsafe decisions only. The reviewed cases of the five
reviews are draws of the model (72 draws; 8 of them fail on d8e850a2's code).

### Rulings

| Point | Ruling | Here |
|---|---|---|
| 1 the wider reading of a missing value | **Change** - "Accept missing placeholders and an exact own ticker. Apply P1-1 before the wider ambiguity rule." | placeholders and the own ticker only, the own ticker first; other text leaves the entry nobody's |
| 2 binding, and the security keyed by the request's code | Agree with correction - "subject to P1-5" | bare class spellings are asked as US class shares |
| 3 a day inside a date marker is kept; inside an entry whose name is a marker it is nobody's | **Change** - "distinguish unanimous identity from conflicting identity" | unanimous: the day kept; conflicting: nobody's |
| 4 `parse_prior` keeps the rows of asked names and of the record's copy | **Change** - "extend preservation to authenticated prior-page rows even when the optional copy is absent" | every row of an authenticated page is read |

### Checks on this tree

`tests/test_selection_evidence.py` holds 302 cases, unchanged; `tests/test_calendar_request_outcomes.py` 399. The CI lean list:
12,361 passed, 26 skipped, none failed. The 36 other test files that touch the changed scripts, with the request-outcomes file:
1,183 passed, 10 skipped. The repository's workflow audit: errors=0 warnings=0. No existing test outside
`tests/test_calendar_request_outcomes.py` changed in this step.

### Not covered here (before the O1 freeze)

- The reviewer's **ex-dividend follow-up**: *"an order-dependent earnings result with QQA.NS and QQA.NSE when the real dividend
  reader was enabled"* - it joins the agreed ex-dividend change, before the freeze.
- As before: failed-publication freshness in the append-only calendar evidence; the pick of the morning and a reading that is no
  report before its first economic seal; the three prerequisites of O1; the readers of the calendar outside the plan.

## After the review of 013bbe3c

ChatGPT verified the exact head: *"All five previous P1 cases and the P2 are corrected on their original inputs. I found five
remaining P1 issues through the provider, calendar sync, publication record, plan cut and receipt calculation."* It supplied its
own suite - *"32 cases, 18 failures and 14 passing controls. Every failure produces a PICK and an economic BUY"* - and ruled on the
four points of the last step: three agreed, each with a condition, and one changed. Still the same versions; no scoring weight,
entry level or order of the candidates changes.

### The reviewer's suite

`tests/test_calendar_review_013bbe3c.py` is the reviewer's file byte for byte (7,553 bytes, sha256
`12daaa29c6dd7363b1c59a973c446d96f761bf558207e335c142ec9af428b3e3`, as stated in the review). Each case runs two publications of
the calendar, the producer's record, the plan's cut of 10 November and the receipt's calculation. On 013bbe3c: 18 failed, 14
passed, the reviewer's own baseline, reproduced here. On this head: **32 passed**. `tests/test_calendar_request_outcomes.py`
imports its cases, so that they run in the blocking job that runs that file; no workflow changes.

### The cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh, the known report 12 Nov) | 013bbe3c | This head |
|---|---|---|
| **P1-1** `NA.US` has an authenticated 24 Dec; the request holds `NA.US` and `QQA.US`; the answer: code `QQA.US`, ticker `NA`, 12 Nov. Also `NAN.US`, `N-A.US` | `NA` taken for a placeholder: NA clears on the 24th, bought (a regression against d8e850a2) | contradictory identities: **technical** |
| ... ticker `#N/A`, `-`, null | CLEAR for NA | CLEAR for NA |
| **P1-2** an authenticated 24 Dec; then `{"earnings": [], "data": [the 12 Nov report]}`; or a far report in `earnings` beside it; or inside an entry; or under its code beside the list | "answered": CLEAR, bought | malformed, the 12th read: **BLOCK** |
| ... a report six lists deep; a report after 5,000 empty elements | failed: CLEAR on the 24th, bought | the search says that it was cut short: **technical** |
| **P1-3** `{"earnings": {"QQA.US": {"ticker": null, "report_date": 12 Nov}}}`, then an honest empty answer. Also `-`, `#N/A`, `QQA`, a null code | the key ignored beside a name field: nobody's, bought | the key is a name: QQA's, **BLOCK** |
| **P1-4** `QQA-IS.US`, then `QQA.IS.US`; both primary requests fail; Yahoo names 12 Nov, then 22 Dec. Also `LS` | `QQA.IS.US` collapsed into the Istanbul listing: CLEAR on the 22nd, bought | one US security: **BLOCK** |
| ... `QQA-TO.US`, then `QQA.TO.US`; `L`; `C` | BLOCK | BLOCK |
| **P1-5** `QQA` has an honest empty answer; 12 Nov is written into its cell; the page lists `QQA.US`, primary 503, Yahoo 22 Dec. Also `QQA-B`, then `QQA-B.US` | the row purged as junk: CLEAR, bought | **BLOCK** on the 12th |
| ... `QQA.US` throughout; both spellings on the second page | BLOCK | BLOCK |

- **An exact requested ticker is a name, and a placeholder is literal** (`calendar_provider._earnings_read`; ruling 3). A text
  that is the exact ticker of a requested code names that code's security: its own code's ticker is a missing value, another
  requested code's makes the entry two securities'. A placeholder is recognized by a sign that no ticker holds (`#N/A`, `N/A`,
  `-`); `NA`, `NAN`, `NULL` and `N-A` have a ticker's shape, and such a text that is no requested ticker is other text.
- **A report beside the list is read too** (ruling 2). An empty earnings list, or one with a far date, does not answer for a
  report under another key of the answer, or inside one of its entries: each is opened, and what it holds is opened in turn.
- **The search is bounded and says when it was** (ruling 2: *"keep the search bounded and refuse incomplete evidence"*): six
  containers below the answer, 5,000 elements of one list or object, 20,000 nodes. An answer that could not be looked through is malformed - with its
  list or without one. An ordinary answer is not searched at all, whatever its length.
- **The enclosing key is a name** (P1-3): the code that a report stands under - directly, or further up - is read together with
  the names that the report gives itself. A missing value beside it keeps it the key's; a readable name of another security, or a
  second security's code among the keys above it, leaves the entry nobody's. A key that is no code names nothing beside a name
  of the report's own.
- **The page that writes `.US` is taken at its word** (`_explicit_us`, `_calendar_code`, `request_code`; ruling 4): the repair of
  `X.IS.US` and `X.LS.US` into the Istanbul and Lisbon listings is for a `.US` that the shared normalizer introduced (`X.IS`). A
  symbol that says `.US` itself is a US class share, is asked as written, and is one security with its dashed spelling. Both on
  one page are two requests. Its fallback ticker (`X.IS`) is the listing's, so the fallback is not asked for it (ruling 1).
- **Another spelling of a kept security is no junk** (`run_calendar_sync.parse_prior`; P1-5): on a tab that is not its run's page
  a row whose name is another spelling of a security that the run asks about is read. Its date is carried without its time, as
  every date that only the tab shows: it blocks when near and clears nothing.

### Found beside them

| Found | 013bbe3c | This head |
|---|---|---|
| A report date that stands in a list or an object (`["2026-11-12"]`, `{"date": "2026-11-12"}`) | "not a date", its day lost; cleared for buying by the next honest empty answer | still no report date - and the day in it is kept, as in a marker: **BLOCK** |
| A report inside a report inside an entry | not looked for | opened in turn |

- Four earlier expectations changed and are said here because they were reviewed. A text `NA`, `NAN`, `NULL`, `NONE` or `NIL`
  beside a readable code was a placeholder and is other text (P1-1). A whole date in a list under `report_date` was malformed
  without a day and keeps its day (above). The words of the wrong-container outcome are "the answer holds a report that is no
  entry of its earnings list". The model writes a changed date into a row without one as well (P1-5).

### The model

Two more kinds of answer are drawn - an empty list with the report under another key, and the report under its code with a
null for a name - and a date is written into a row that had none. Three seeded parts of 800 sequences: on 013bbe3c's code **769
faults** of four rules (A 550, B 48, C 65, D 106) in 139 sequences; on this head **none**, and none in 9,600 further sequences on
other seeds (3,200 of them four days long). Thirteen deliberate breaks - each correction undone by itself - are each caught by a directed case. The reviewer's own 32
cases catch seven of them, and all three parts of the drawn model three (an exact requested ticker, a report beside the list,
the enclosing key). The six that the reviewer's suite does not see are held by the cases here: a placeholder recognized
without its sign (alone it changes nothing for a requested ticker), a cut search beside a list that is there, the request of
the page's own `.US` spelling beside the listing, a boxed report date, a report opened in turn, and a code key further up. The reviewed cases of the six reviews are draws of the model (78 draws; 4 of them
fail on 013bbe3c's code).

### Rulings

| Point | Ruling | Here |
|---|---|---|
| 1 the fallback is asked only under a ticker that is the symbol's own | Agree, "subject to P1-4" | the explicit `.US` spelling keeps its own code, and its ticker is not its own |
| 2 a misplaced report is read wherever it stands | **Change** "under P1-2 and P1-3. Keep the search bounded and refuse incomplete evidence" | beside a valid list too; the key read with the names; a cut search refuses |
| 3 other text beside a readable code leaves the entry nobody's | Agree, "with exact requested identities taking precedence over placeholders" | exact requested tickers first; placeholders literal |
| 4 the bare-class rule: one dash, one letter | Agree; "preserve explicit venue provenance" | `.US` written by the page is kept |

### Checks on this tree

`tests/test_selection_evidence.py` holds 302 cases, unchanged; `tests/test_calendar_request_outcomes.py` 473, the reviewer's 32
among them. The CI lean list: 12,361 passed, 26 skipped, none failed. The 36 other test files that touch the changed scripts, with
the request-outcomes file: 1,257 passed, 10 skipped. The repository's workflow audit: errors=0 warnings=0. No existing test
outside `tests/test_calendar_request_outcomes.py` changed in this step; one test file is new.

### Not covered here (before the O1 freeze)

- As before: the ex-dividend change with its follow-up; failed-publication freshness in the append-only calendar evidence; the
  pick of the morning and a reading that is no report before its first economic seal; the three prerequisites of O1; the readers
  of the calendar outside the plan.

## After the review of d816c215

ChatGPT verified the exact head, its parent and the unchanged base: *"All five previous P1 cases are corrected on their original
inputs. Your copy of my regression suite matches the original SHA-256 and all 32 cases pass. However, I reproduced five remaining
P1 issues."* It gave 22 further cases as source (12 failed on that head) and described a fifth issue that needs three
publications. All five points of the last step were agreed, each with a condition. Its engineering recommendation: *"consolidating
misplaced(), the nested-entry queue and unboxed() into one bounded traversal that keeps the enclosing identities, report dates,
contradictions and examination status together. Three of these five findings arise because those paths currently interpret the
same evidence differently."* That is done here. Still the same versions; no scoring weight, entry level or order of the candidates
changes.

### The reviewer's second suite

`tests/test_calendar_review_d816c215.py` holds the 22 cases as they were given (they use the fixture of the first suite, which is
unchanged). On d816c215: 12 failed, 10 passed - the reviewer's baseline, reproduced here, group by group. On this head: **22
passed**, and the first suite's 32 as before. `tests/test_calendar_request_outcomes.py` imports both, so that they run in the
blocking job that runs that file; no workflow changes.

### The cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh, the known report 12 Nov) | d816c215 | This head |
|---|---|---|
| **P1-1** `QQA.IS` (12 Nov) and `QQA.IS.US` (24 Dec) are both asked; the next day the Istanbul request's answer holds an entry that names `QQA.IS.US`, 24 Dec. Also Lisbon; both harvest orders | the untranslated code read as the listing's own: its 12th replaced, CLEAR, bought | a code that names another security: the listing keeps the 12th, **BLOCK** |
| ... London, Toronto | BLOCK | BLOCK |
| **P1-2** one report in the list's place (24 Dec), and the nearer report under `data` | the search beside it skipped: bought the next day | the whole answer is examined: **BLOCK** |
| ... an entry whose `data` field is given twice, the report in either one | the marker not opened: CLEAR, bought | opened: **BLOCK** |
| **P1-3** `{"code": "QQB.US", "report_date": {"code": "QQA.US", "report_date": 12 Nov}}`, QQA having 24 Dec; also in a list | the 12th given to QQB, QQA CLEAR, bought | the inner report keeps its identity: QQA **BLOCK** |
| ... a date as the 51st value of a boxed report date; five boxes deep | lost at the box's own limits; bought after the next empty answer | read: **BLOCK** |
| **P1-4** `{"earnings": {"QQA.US": {"report_date": 24 Dec, "next": {"report_date": 12 Nov}}}}`, then an honest empty answer | the inner report lost the code above it: bought | QQA's: **BLOCK** |
| **P1-5** 8 Nov `QQA.US` has 24 Dec; its row is renamed `QQA` and dated 12 Nov by hand; 9 Nov the page lists `QQB.US` only; 10 Nov `QQA.US`, primary 503, Yahoo 22 Dec | the row purged on the 9th: CLEAR on the 22nd, bought | kept by the record's security: **BLOCK** on the 12th |
| ... the original spelling kept; `QQA.US` still on the second page | BLOCK | BLOCK |

- **One bounded examination** (`calendar_provider._earnings_read`, `examine`). Every report that the answer holds outside the
  entries of its earnings list is found by one function, which keeps with each report:
  - *the identities around it* - the names it gives itself and the keys above it that are a security's code, read together by
    the identity rule; one that has neither is the heir of the report, or the named object, that it stands inside (P1-4, ruling
    5), and only then stands for the key it is under;
  - *the days that are its own* - what its report date holds, opened when that is a marker, a list or an object, **except** a
    report inside that box, which keeps its own identity and takes its day with it (P1-3, ruling 3); an object in the box that
    names a security without giving a report date is no value of the date either;
  - *whether the examination was cut short* - one account for the whole of it (ruling 2): six containers deep from where it
    starts (the answer, or an entry of the list), 5,000 elements of one list or object, 20,000 containers in all. Where a bound
    stopped it, the answer is malformed for every code of the request.
  The list's place and what stands beside it are examined together (P1-2); a field that was given twice is opened like a list.
  An ordinary entry - nothing in it to open - is read as it stands, so an honest answer is not examined at all.
- **A requested code is no alias** (`fetch_earnings_report`; P1-1, ruling 4): the untranslated code of a listing is read as the
  listing's own only when that code is not itself asked in the run.
- **The record's securities are kept on a changed tab** (`run_calendar_sync.main`; P1-5): the securities that the last run's
  record names - by a date, or as unread - are kept by any spelling, whether a page lists them today or not.

### What this does not reach

A row that is renamed to a spelling without a venue AND newly dated by hand, of a security that the record does not name (it
had no date and was not unread) and that no page lists on the next run, is still purged: the run has nothing that tells it from
a leaked token (`FORECAST`, `402` - the purge's own cases). With its original spelling, or with a date in the record, or while a
page lists the security, it is kept.

### The model

Two more kinds of answer are drawn - a report date in a box, and an entry that holds its later reports inside itself without a
name. Three seeded parts of 800 sequences: on d816c215's code **395 faults** (A 391, C 4) in 79 sequences; on this head **none**,
and none in 9,600 further sequences on other seeds (3,200 of them four days long). Twelve deliberate breaks - each correction
undone by itself - are each caught by a directed case. The reviewer's 54 cases catch six of them, and all three parts of the
drawn model one (the heir). The six that the reviewer's suites do not see are held by the cases here: the heir inside a list
entry, a code key above a named report further down, the record's securities on a changed tab (the three-publication case),
a bound that says nothing, the security of a named object for what it holds, and a named object inside a report date.
The reviewed cases of the seven reviews are draws of the model (81 draws; 2 of them fail on d816c215's code).

### Rulings

| Point | Ruling | Here |
|---|---|---|
| 1 NA-like text, and the string "null" | Agree; "JSON null remains a missing value" | unchanged |
| 2 the bounds of the search | Agree "to the numerical limits. Apply them consistently across the entire examination, including nested reports and boxed values" | one account in one examination |
| 3 a day in a boxed report date is kept | Agree "when the security is established. Apply P1-3" | a report inside the box keeps its own identity |
| 4 an explicit `.IS.US` / `.LS.US` | Agree "to the outbound request and fallback rules. Correct the inbound alias collision" | a requested code is no alias |
| 5 a key that is no code | Agree; "preserve any established security context further up the structure" | the codes above, and the heir |

### Checks on this tree

`tests/test_selection_evidence.py` holds 302 cases, unchanged; `tests/test_calendar_request_outcomes.py` 532, the reviewer's 54
among them. The CI lean list: 12,361 passed, 26 skipped, none failed. The 36 other test files that touch the changed scripts, with
the request-outcomes file: 1,316 passed, 10 skipped. The repository's workflow audit: errors=0 warnings=0. No existing test
outside `tests/test_calendar_request_outcomes.py` changed in this step; one test file is new.

### Not covered here (before the O1 freeze)

- As before: the ex-dividend change with its follow-up; failed-publication freshness in the append-only calendar evidence; the
  pick of the morning and a reading that is no report before its first economic seal; the three prerequisites of O1; the readers
  of the calendar outside the plan.

## After the review of 6c6d7cee

Before ChatGPT's reply I had found three things on the head myself and named them first in my message: **A** - the examination
kept what it found with a report under two *text* keys (`"\u0000key"`, `"\u0000days"`) that a JSON answer can carry, so that a
field of the answer could hide a near report date behind its own values while the answer still read as answered; **B** - of the
code keys above a report only the innermost and the outermost were read; **C** - a name in a list or an object was no name and
nothing in it was read, so the report was nobody's and its day was lost. ChatGPT agreed with all three as P1 and held the head:
*"All five previous corrections pass their original cases, including all 54 tests from my two earlier suites. I found five further
issues beyond A-C. Four involve decisions that can become economic BUYs despite evidence that should prevent them. The fifth
concerns inconsistent interpretation of a changed calendar cell and also produces a BUY."* It gave 40 further cases as source (23
failed on that head). Its recommendation: *"Keep the single examination. Replace own_code()'s first-readable-code selection with a
shared identity resolver that returns a unique security, an absent identity or a conflict. Use that same result for inheritance,
marked names, boxed names and enclosing keys. The other correction belongs at the worksheet boundary."* That is done here. Still
the same versions; no scoring weight, entry level or order of the candidates changes.

### The reviewer's third suite

`tests/test_calendar_review_6c6d7cee.py` holds the 40 cases as they were given (they use the fixture of the first suite, which is
unchanged). On 6c6d7cee: 23 failed, 17 passed - the reviewer's baseline, reproduced here group by group (class alias 4 of 8, root
identity 2 of 3, child identity 5 of 7, conflicting parent 2 of 2, fiscal date 2 of 2, prior report replacement 2 of 4, unchanged
prior name 2 of 8, worksheet date 4 of 6). On this head: **40 passed**, and the 54 of the first two suites as before.
`tests/test_calendar_request_outcomes.py` imports all three, so that they run in the blocking job that runs that file; no workflow
changes.

### The cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh) | 6c6d7cee | This head |
|---|---|---|
| **P1-1** `QQA.IS` (12 Nov) and the US class share written `QQA-IS.US` (24 Dec) are both asked; the next day the Istanbul request's answer names `QQA.IS.US`, 24 Dec. Also Lisbon; both harvest orders | the alias excluded by its spelling only: the listing's 12th replaced, CLEAR, bought | excluded by the security it names: **BLOCK** |
| **P1-2 A** `{"code": "QQA.US", "earnings": [{"report_date": 12 Nov}]}`, then an honest empty answer; also under `Earnings` | the entry of the list was cut off from the answer's own name: UNKNOWN, bought | the entry inherits it: malformed, **BLOCK** |
| **P1-2 B** a report inside QQA's entry with `"ticker": null`, `""`, `"-"`, `"#N/A"` or `"QQA"` | the field's presence decided: nobody's, bought after the next empty answer | its parent's: **BLOCK** |
| **P1-2 C** `{"code": "QQA.US", "ticker": "QQB.US", "next": {"report_date": 12 Nov}}`, and the names exchanged | the child got the first readable code | of two securities: both malformed, the day nobody's |
| **P1-3** `{"code": "QQB.US", "report_date": {"code": "QQA.US", "date": 12 Nov}}` beside QQA's own entry (24 Dec), QQA having an authenticated 12 Nov | QQA answered: the 12th replaced, CLEAR, bought | QQA malformed too: the 12th stands, **BLOCK** |
| ... the keyed form `{"QQA.US": {"date": 12 Nov}}` inside QQB's report date | QQB took the fiscal date | neither takes it; both malformed |
| **P1-4** 8 Nov `QQA` alone, honest empty answer; a date is written into its row (the name untouched); 9 Nov `QQB.US` alone; 10 Nov `QQA.US`, primary 503, Yahoo 22 Dec. Also `QQA-B` | the row purged on the 9th: CLEAR on the 22nd, bought | kept - the record establishes the name: **BLOCK** |
| **P1-5** QQA.US has an authenticated 24 Dec; its cell is changed to `11/13/2026` or `2026-11-13 00:00:00`; the next primary answer is empty, or 503 | the plan read the 13th and blocked; the sync dropped it and restored 24 Dec: CLEAR, bought | the sync reads the cell as the plan does: `2026-11-13`, **BLOCK** |
| **A** `{"code": "QQA.US", "report_date": 12 Nov, "\u0000days": ["2027-01-05"]}` | answered with 5 Jan 2027; with `[]`, answered with no date | an unknown field: answered, the 12th |
| **B** `{"QQA.US": {"QQB.US": {"QQA.US": {"report_date": 12 Nov}}}}` | QQA's day | of two securities: nobody's |
| **C** `{"code": ["QQA.US"], "report_date": 12 Nov}` | names no code; the day nobody's | QQA's, malformed, the day kept |

- **One resolver for whose a report is** (`calendar_provider._earnings_read`). Everything that names a report goes, as it was
  given, to the one reading of names, which says: one requested security, nobody's, two securities', or a stranger's. That is
  - *the names it gives itself* - `code`, `symbol`, `ticker`; a name in a marker or in a box is opened there (C);
  - *every key above it that is a security's code* (B), not the innermost and the outermost alone;
  - *and, when none of its own names is a code, what it inherits*: the names of the object that it stands inside - a report, a
    named object, **the answer itself** (P1-2 A). A child whose name is there and is no code is its parent's by the placeholder
    and own-ticker rules (P1-2 B: "field presence alone cannot decide inheritance"); a parent that names two securities hands
    both names down, and its unnamed child is nobody's (P1-2 C: "only a uniquely resolved parent can pass its identity down"); a
    child that names a code inherits nothing ("an explicitly identified child can still establish its own identity"). A code key
    above a report and the parent around it are read together: where they are two securities, it is nobody's.
  `own_code()`, which took the first readable code, is gone. An entry of the list that is named by the answer around it is no
  entry as the supplier writes one: it is malformed, and its day is its security's.
- **A name in a box** (C): a name field that holds a list or an object is no name (malformed), and what the box holds is read with
  the other names: one requested security keeps the report's day; a second code, or the ticker of another requested security,
  leaves it nobody's. The ruling's caveat - *"retain the distinction between a name and arbitrary descriptive text inside an
  object"* - is read so: in a box, a text that is no code, names no requested security and is cut from none (`"exchange": "US"`,
  `"name": "QQA Corp"`) is description, and does not put the box's code in doubt; in a plain name field such a text leaves the
  entry nobody's, as before. The box has the examination's bounds.
- **An identified object that gives no report date** (P1-3, ruling 2) - one that gives a name which is a text, or stands under a
  security's code - is a report of its issuer *that has no date*: the issuer is malformed, and what was known of it does not
  clear on its own honest entry beside it. Inside a report date it is no value of that date either (the fiscal `date` dates
  nobody's report). This is applied wherever the examination finds such an object - inside a report date, beside the list, inside
  an entry - which goes beyond the reviewed case: the same object under `data` replaced an authenticated 12th in the same way. An
  error's own words (`{"code": 429, "message": ...}`) name nothing and stay an ordinary failure; the answer's own names are what
  its entries inherit, and do not make the answer an object of this kind.
- **The examination's marks are no text** (A): they are objects that no JSON text produces; a field of that name in an answer is
  an unknown field.
- **An alias is excluded by the security it names** (`fetch_earnings_report`; P1-1): by the normalized identity of every request
  of the run - dash and dot of a class are one - before the venue batches are made.
- **The record establishes the names of its harvest** (`run_calendar_sync.harvest_names`, `harvest_record`, `main`; P1-4, ruling
  4). The record keeps how many names its run harvested and the digest of their sorted list; a run writes its harvested names
  before the rows that it only carries. The names of the tab's symbol column - all of them, or the first that many - that have
  that count and digest are that harvest, whatever was written into the other cells, and their rows are no junk. From this
  version on the record also *names* its harvested names that have no venue (`"bare"`; only when there are any, and while the
  list is short), so that their rows are kept by name also where another row was renamed and the digest establishes nothing. A
  date that only the tab shows is carried without a time: "a manually added date has blocking authority only".
- **A cell of the tab is read as the plan reads it** (`run_calendar_sync._sheet_day`, `parse_prior`; P1-5): the prior tab's two
  date cells are read by `daily_plan.parse_date` and written back as `YYYY-MM-DD`; a day that has passed is carried by neither.
  The supplier's answers are read by the strict form, as before.

### Drawn checks

Three checks draw answers instead of listing them, 2,000 a seed on three seeds:
`test_za3_a_near_report_is_read_wherever_it_stands_within_the_bounds` - a report of `QQA.US` for the 12th in one of ten shapes
(two of them with its name in a box), wrapped up to three times in one of nine ways and put into the answer in one of seven
places: whatever stands around it, `QQA.US` holds the 12th, or the examination was cut short and says so. On d816c215's reader
2,146 of the 6,000 lose it, on 6c6d7cee's 996, here none. `test_za3_a_report_of_another_security_never_dates_this_one` - the same
around a report that names another security, a stranger or two at once: on d816c215's reader 506 of the 6,000 give its day to
`QQA.US`, on 6c6d7cee's 728, here none. `test_zc6_what_a_report_inherits_drawn` - a report that names no code itself (six shapes),
under nothing or something that names nothing, inside a parent of seven kinds: with `QQA.US` for a parent it is QQA's (6c6d7cee's
reader loses 3,673 of 6,000); with `QQB.US`, or a parent that names both, `QQA.US` never takes the day, and of a parent that names
both nobody does.

### What this does not reach

Where the tab's symbol column no longer has the harvest's names (a row inserted before them, a name changed) AND the record is of
an earlier version (it names no bare names), a row without a venue that the record names by no date, on a day when no page lists
its security, is still purged: ruling 4 - "a genuinely unidentifiable manual rewrite may follow with O1's append-only baseline".

### The model

The model's records are now those of the run that wrote the page - of the names *that* run harvested (they were built from the
next day's names, which no digest could match) - and three more kinds of answer are drawn: the answer names the security and its
entries do not; a null for a name in a report inside the entry; an object that names the security, with a fiscal date, inside the
report date of another's entry. Three seeded parts of 800 sequences: on 6c6d7cee's code **684 faults** (A 465, B 78, C 34, D 107)
in 136 sequences; on this head **none**, and none in 9,600 further sequences on other seeds (3,200 of them four days long). The reviewed cases of the eight reviews are draws of it: 87 draws, 4 of
them fail on 6c6d7cee's code.

Twenty-one deliberate breaks - each correction undone by itself - are each caught by a directed case. The reviewer's 94 cases catch
seven of them (the alias by its spelling; the answer's names; field presence; a parent's first name alone; the identified object
in a report date, and outside one; the tab's cells by the strict form), the drawn checks four and the model's reviewed draws
three. The fourteen that the reviewer's suites do not see are held by the cases here: the marks as texts, the middle code key, the
name's box (not opened; a boxed name taken for a name; its bound), the box's description, a day and an object under a code key
in a report date, an entry named by the answer taken for an honest one, an error's numeric code, the answer's own object, the
record's digest, its bare names, and the first names of the symbol column.

### Rulings

A, B, C: AGREE, each P1 - as above. 1 (inheritance): AGREE WITH CHANGE - "only a uniquely resolved parent can pass its identity
down. Apply the placeholder rules and include the named root object": P1-2. 2 (fiscal date): AGREE WITH CHANGE - "the fiscal date
dates neither report. A named issuer in the damaged report-date object must also be marked malformed": P1-3. 3 (depth): AGREE -
unchanged. 4 (prior identity limit): CHANGE - "preserve names where the existing harvest evidence establishes them": P1-4. 5
(boxed name): AGREE, with C and the same bounds.

### Checks on this tree

`tests/test_selection_evidence.py` holds 302 cases, unchanged; `tests/test_calendar_request_outcomes.py` 712, the reviewer's 94
among them. The CI lean list: 12,360 passed, 26 skipped, none failed (one case fewer than before: the parameter below). The 36
other test files that touch the changed scripts, with the request-outcomes file: 1,496 passed, 10 skipped. The repository's
workflow audit: errors=0 warnings=0. One test file is new, the reviewer's.

**One existing test changes, by one parameter.** `tests/test_calendar_sticky_contracts.py` (on main since #748) listed
`"2026-10-20junk"` among six bad earnings cells that the sync drops. The plan's reader finds a day inside a cell's text: that
cell is the 20th to the plan, which blocks on it. With one interpretation of the tab the sync reads it so too; the value left
the list (the other five stand) and is asserted where the rule is tested. The alternative - a strict reader of the calendar
cell in the plan - changes the plan, and is put to the reviewer.

### Not covered here (before the O1 freeze)

As before: the ex-dividend evidence with its follow-up (its clock, the binding of symbols to one request, the order dependence of
`QQA.NS` / `QQA.NSE`), and failed-publication freshness in the append-only calendar evidence. With ruling 4: a manual rewrite of
the tab that nothing identifies, with O1's append-only baseline.

## After the review of ac0eff29

ChatGPT confirmed the head and held it: *"All five previous P1 corrections and A, B and C pass their original cases. The single
identity resolver is the right direction. I found three remaining blockers and one capacity issue that may follow separately before
the O1 freeze."* Its copy check of the third suite matched by SHA-256. It gave 42 further cases as source (24 failed on that head)
and asked for a narrow step: *"Carry security-key context through list containers. Preserve the roles of fields inside boxed
identities. Use the plan's header selection for prior-calendar recovery and refuse unresolved ambiguity. The capacity correction
may accompany those if straightforward."* That is what this step does, and no more. Still the same versions; no scoring weight,
entry level or order of the candidates changes.

### The reviewer's fourth suite

`tests/test_calendar_review_ac0eff29.py` holds the 42 cases as they were given (SHA-256
`167d3d9466897ba4d98aff03a489848fec2eee8cd1e84ce3c81cc60b3ebb00f7`, the reviewer's own figure). On ac0eff29: 24 failed, 18
passed - the reviewer's baseline, reproduced here group by group (keyed fiscal objects 6 of 15, exchange metadata 6 of 8, boxed
names 2 of 3, conflicting boxed identities 1 of 2, worksheet headers 8 of 10, capacity 1 of 4). On this head: **42 passed**, and
the 94 of the first three suites as before. `tests/test_calendar_request_outcomes.py` imports all four.

### The cases

| Case (ChatGPT's words, shortened; the cut is 10 Nov 10:00 Riyadh) | ac0eff29 | This head |
|---|---|---|
| **P1-1** QQA.US has an authenticated 12 Nov; the answer is its entry (24 Dec) and `"QQA.US": [{"date": "2026-09-30"}]` beside the list; also under `data`, inside an entry, through two lists | a list between the key and the object lost the key: answered, the 12th replaced, bought | the key names the objects of the list: QQA malformed, the 12th stands, **BLOCK** |
| **P1-2 A** `{"code": {"value": "QQA.US", "exchange": "US", "name": "QQA Corp"}, "report_date": 12 Nov}` with `USB.US`, `US.US` or `USFD.US` asked beside it, then an honest empty answer | "US" read as a ticker or the beginning of one: nobody's, bought | the exchange's field is description, whatever else is asked: QQA's, **BLOCK** |
| **P1-2 B** `{"code": {"QQA.US": {"exchange": "US"}}, ...}`; and `{"code": {"QQB.US": {"code": "QQA.US"}}, ...}` | the key in the box ignored: nobody's, bought; the converse given to QQA | a key in the box names its security: **BLOCK**; two securities, nobody's |
| **P1-2 C** `{"code": {"value": "QQA.US", "next": {"code": "QQB.US", "report_date": 24 Dec}}, "report_date": 12 Nov}` | the inner report's name taken into the outer: two codes, QQA bought | the inner report is its own; the outer is QQA's: **BLOCK** |
| **P1-3** QQA.US has an authenticated 24 Dec, its cell changed to 12 Nov, and the header: D1 renamed `Next Earnings Notes`, or a second `Next Earnings Date`, or a row `Symbol, Comment` above it, or five blank rows above it | the sync chose another header or column than the plan: the 12th dropped, 24 Dec restored, bought | the plan's own selection: the 12th is read and kept, **BLOCK** |
| **P2** 251 names without a venue, a date written into one row and another row renamed, a day on which no page lists the first | the list of bare names left out above 2,000 letters: the row purged, bought | the list has the record's room: **BLOCK** |

- **A security's key names the objects of a list under it** (`calendar_provider._earnings_read`, `examine`; P1-1, ruling 1): what
  stands under a key that is a security's code is that security's - an object, or the objects of a list there and of a list
  within it. One that gives no report date is a report of its issuer that has no date. The fiscal `date` still dates nobody.
- **A boxed name is read by the roles of its fields** (`named`; P1-2, ruling 4). Of a marker or a list in a name field: each
  value, in the role of the field - they are names, as before. Of an object: a *key* that is a security's code names that
  security; what its identifier fields (`code`, `symbol`, `ticker`) hold are names; and of every other field (`value`,
  `exchange`, `name`) only a text that is a whole code is taken - an exchange's `US`, a company's name or a ticker without its
  venue under such a field is description, which neither names the report nor puts it in doubt, whatever other security is
  asked beside it. A report inside the box is no part of the name: it has its own identity and day, and the examination finds
  it for itself; of what else stands in a name's box the examination finds nothing (it is the name's). The boxed name is
  malformed all the same. The rule of the last step ("a text that is like no requested code is description") is gone: it made
  the reading of one security depend on which others were asked.
- **The tab's table is found as the plan finds it** (`run_calendar_sync._prior_table`, `_plan`, `parse_prior`, `harvest_names`;
  P1-3): `daily_plan.table_index` with the plan's two required headers - the first of the top eight rows that carries both
  `Symbol` and `Days To Earnings` - and the columns by the exact names that the sync writes, the first of a name that stands
  twice. The sync's own selection (the first row of five with a `Symbol`, the last column whose header holds "next earnings")
  is used only where the plan finds no table: the plan then reads nothing of the tab, no date and no block that could be lost.
- **The bare names have the record's room** (`harvest_record`; P2): no limit of their own. Where the record is short of room
  the copy of the dates is what goes; a record that is too long even without it is not written, and the run publishes nothing
  (the existing rule for the unread securities). The list is never left out silently.
- **The plan's file is part of the calendar producer's record** (`plan_publication.PRODUCERS`; the review's note for O1): the
  sync now reads the tab with `scripts/daily_plan.py`, and a calendar run's record names that file's digest with the sync's and
  the provider's.

### What this does not reach

`parse_prior_last`, the reader of the last-report columns (H:J, its own lane and switch), still finds its header itself: it
carries past reports, no upcoming day. A header that stands below the plan's eight rows is read by neither the plan nor the
sync. A record of an earlier version AND a symbol column that no longer has the harvest's names: as before (ruling 4 of the
last review).

### The model

Two more kinds of answer are drawn - a fiscal-only object in a list under the security's key beside the list, and the name in an
object with the exchange beside the code. Three seeded parts of 800 sequences: on ac0eff29's code **375 faults** (A 105, B 106,
C 29, D 135) in 46 sequences; on this head **none**, and none in 9,600 further sequences on other seeds (3,200 of them four days long). The reviewed cases of the nine reviews are draws of it: 90
draws, 1 of them fails on ac0eff29's code (the exchange case needs a security that begins with the exchange's letters, which the
model's page does not hold; the directed cases ask six such securities beside it).

Ten deliberate breaks - each correction undone by itself - are each caught by a directed case. The reviewer's 136 cases catch six
of them (the key through lists; every value of a boxed object taken for a name; a key in the box; a report in the box; the
sync's own header selection; the limit on the bare names), the model's reviewed draws two. The four that the reviewer's suites do
not see are held by the cases here: the examination not quiet in a name's box, a list under a security's key in a report date,
the harvest's names looked for by the sync's own header, and the plan's file in the producer's record.

### Rulings

1 (identified dateless objects everywhere): AGREE WITH CHANGE - "preserve the identity through intervening lists": P1-1. 2
(root-named answer): AGREE - unchanged. 3 (enclosing key and parent): AGREE - unchanged. 4 (descriptive text inside a box):
CHANGE - "preserve field roles. An explicit exchange field must not become an issuer merely because another ticker begins with
its text": P1-2. 5 (digest and bare names): AGREE WITH FOLLOW-UP - "correct the capacity behavior before O1 freezes": done here.
6 (the existing sticky-contract test): AGREE - "the replacement test is justified for blocking evidence. Keep supplier dates
strict and never grant clearance authority solely from a permissively parsed manual cell": a day that only the tab shows is
carried without a time, so it blocks when near and clears nothing.

### Checks on this tree

`tests/test_selection_evidence.py` holds 302 cases, unchanged; `tests/test_calendar_request_outcomes.py` 852, the reviewer's 136
among them. The CI lean list: 12,360 passed, 26 skipped, none failed. The 36 other test files that touch the changed scripts, with
the request-outcomes file: 1,636 passed, 10 skipped. The repository's workflow audit: errors=0 warnings=0. No existing test
outside `tests/test_calendar_request_outcomes.py` changed in this step - there, three expectations of the last step follow the
ruling on the box's roles (a text that is no code in a LIST is a name and leaves the entry nobody's; a box that holds only
description names no code; the bare names have no limit of their own). One test file is new, the reviewer's.

### Not covered here (before the O1 freeze)

As before: the ex-dividend evidence with its follow-up, failed-publication freshness in the append-only calendar evidence, and
a manual rewrite of the tab that nothing identifies. For O1's registry: the calendar producer's code identity now includes
`scripts/daily_plan.py`.

## After the review of a23f06d2

ChatGPT confirmed the head and held it: *"All three previous P1 corrections pass their original cases. The 251-name capacity case
passes, and the calendar producer now binds daily_plan.py as requested. The remaining failures comprise three P1 findings and one
P2."* It gave 27 further cases as source (13 failed on that head, 6 of them had passed on the head before). The first finding is a
regression that the last step introduced, and it is said so here. Still the same versions; no scoring weight, entry level or order
of the candidates changes.

### The reviewer's fifth suite

`tests/test_calendar_review_a23f06d2.py` is the reviewer's source as it was given (SHA-256
`ee81a7f2fff19ca41a14ac83339a8a9cabb78aeb8ec51d04ef22131e19d0bb03`, the reviewer's own figure; the pasted copy was checked line by
line against the reviewer's page). On a23f06d2 it gives 13 failed and 14 passed here too, group by group as in the reviewer's table
(worksheet count 4/2, fiscal-only objects 3/7, child keys 3/1, descriptive metadata 2/3, capacity 1/1). On this head all 27 pass,
with the 136 before them.

### P1-1 - a count that stands alone is carried or refused (a regression of the last step)

*"The new sync finds the plan's header, obtains -1 for the date column, discards the nearer report and restores 24 December from
the producer record."* The last step read the tab's table as the plan finds it and its earnings column by the plan's exact name.
With that header renamed ("next earnings date", "Next Earnings") there was no column at all: the nearer day in it was dropped and
the record's later one restored, while the plan - reading no date - had blocked on the row's count of two days. CLEAR, and a buy.
The head before had blocked.

*"A changed table with a readable near count and a missing or ambiguous date column must preserve the adverse evidence or refuse
publication. A uniquely recognizable spelling of the earnings-date column can be used for blocking only. Otherwise exit 2 with no
writes. Do not manufacture an announcement date from a count alone."*

- `_prior_table()`: where the plan's own name is not on the plan's header row, the ONE other column whose header says "next
  earnings" (any case and spacing) is read by likeness. Two such columns, or none, give no column. `parse_prior()` carries a day
  that was read by likeness without the time that the row's note gives: it blocks when near and clears nothing.
- `count_alone()`: a row that gives a count of nought or more and no date that the plan reads in its own column is resolved by
  (a) the day that the run carries for the symbol - from the column found by likeness, or restored from the record's copy - when
  that day is at least as near as the count says; or (b) the record itself: with the record's copy of its date put back on each
  such row, the tab is the page that the record speaks of (its digest), so only dates were taken off and the counts are the last
  run's own. A tab whose date was erased is restored from the record, as before. Every other such row is named.
- `main()`: when a row is named, nothing is published and the run exits 2; the tab and the last run's record stay as they are.
  No day is made from a count. Every row of the table is looked at, whatever its symbol's shape, since the plan reads them all.
- Where the plan finds no table at all, the tab is read as before (ruling: *"Agree conditionally. No blanket exit 2 is necessary.
  Refuse unresolved adverse evidence as in P1-1"*): the same check runs there on a column whose header is "days to earnings" in
  any case.

### P1-2 - a day in a name's box is a report without a report date

*"The new quiet flag suppresses the identified, dateless report throughout the name container. The primary's distant date
consequently obtains replacement authority."* The last step let nothing but a report (an object with a report date) be found
inside the box of a name field. `{"code": "QQA.US", "date": "2026-09-30"}` under the answer's own `symbol` - a report of the
security that says its fiscal day and no day of announcement - was hidden with the identity around it, and the list's far date
replaced the near one that was known.

*"Ordinary identity metadata may remain quiet. A separately identifiable report carrying a fiscal date without an announcement
date must still make the answer malformed."* In a name's box, an object that gives a calendar day in a field of its own
(`dated`: YYYY-MM-DD, also with a time after it) is such a report, whoever names it - itself, a security's key above it, the
box, the entry. The day dates nobody. A fiscal day cannot be told from another one, so every day there counts: an identity object
that carries, say, a listing date makes the answer malformed too. That is stricter than asked, and it is said to the reviewer.

### P1-3 - what a security is called and where it trades names nothing; a key over nothing but reports is their label

*"JD.com and U.S happen to pass the shape test for a foreign security. Their fields already establish their descriptive roles."*
*"named() adds the child's security key to the parent's identities before recognizing that the value is a separate report."*
Both are made in `named()`, the one reader of a name's box, and nowhere else:

- A. A field that says what the security is called or where it trades (`describes`: name, companyName, exchange, exchange_code,
  market, venue, country, currency, type, sector, industry and their like, by the letters of the key in any case) gives no
  identity, and nothing under it is read as a name. Every other field keeps the rule of the last step: a text that is a whole
  code is taken, asked or not (*"neither requested nor unrequested conflicting text establishes a clean identity"*), and an
  identifier field holds names by its role.
- B. A security's key that stands over nothing but report(s) - a report, a list of them, an object that holds nothing else
  (`reports_only`) - is the label of those reports, which the examination gives them; it is no name of the box. A key over
  anything else - description, a plain value, an empty list, a record with content of its own beside a report - names its
  security for the box as before, and a second security there is still refused.

### P2 - the record's room is looked at on every run of the evidence

*"The condition remains: if evidence_on and still_unread. A record can now exceed its capacity through bare alone."* The check
runs whenever the publication evidence is on. A record that is too long without the copy of the dates stops the publication: no
write, exit 2, and the last page and record stand.

### What is deliberately left, and said to the reviewer

- A descriptive OBJECT that gives a name field outside a name's box (an entry's `"exchange": {"code": "US"}`) is still read by
  the general rule for a named object without a report date: the answer is malformed and the entry's day is kept. Stricter.
- A child report under a security's key that names itself by the key alone still borrows the box's name and is of two: nobody's.
  The entry around it keeps its day.
- A key over a record with content of its own beside a report names the box: a second security there is refused, and the
  entry's day is not kept.
- The model of three days of runs was not widened in this step; directed cases carry it.

### Evidence

- The reviewer's 27 cases: 13 failed and 14 passed on a23f06d2; 27 pass here. The 136 before them pass.
- `tests/test_calendar_request_outcomes.py` holds 954 cases: the 852 of the last step, the reviewer's 27 and 75 of this step
  (ze1: twelve changes of the tab under an honest empty answer and under a 503, and the rows that count alone; ze2: twelve boxes
  with and without a day; ze3: nine kinds of description beside three other requested securities, in both orders; ze4: ten keys
  over reports and over other things; ze5: 4,800 names that are no ticker at the real limit).
- One existing expectation changed, in that file: the tuple that `_prior_table()` returns has two more members.
- Sixteen deliberate breaks of the new lines are each caught by a directed case of this file; the reviewer's 27 cases catch six
  of them, the 136 before them none.
- Local runs on this tree: the CI lean list - 12,360 passed, 26 skipped, none failed; the 36 non-lean files that touch the changed scripts, with the request-outcomes file:
  1,738 passed, 10 skipped.

## After the review of eb40a90f

ChatGPT confirmed the head and held it: *"All three previous P1 corrections and the capacity P2 pass their original cases. I found
three remaining blockers and two smaller findings."* It gave 32 further cases as source (18 failed on that head). The second
finding is a regression that the last step introduced, and it is said so here. Its direction for this step: *"I would keep the
next correction narrow. The important invariant is that a change of container alone cannot erase a uniquely attributable adverse
report, and a count cannot cease to matter merely because an earlier report has passed."* Still the same versions; no scoring
weight, entry level or order of the candidates changes.

### The reviewer's sixth suite

`tests/test_calendar_review_eb40a90f.py` is the reviewer's source as it was given (SHA-256
`9be7d22381a9a160ce9a69ff7fbd6e37e7c014270670cd9983731b4326bc81dc`, the reviewer's own figure; the pasted copy was checked line by
line against the reviewer's page). On eb40a90f it gives 18 failed and 14 passed here too, group by group as in the reviewer's table
(count across midnight 4/4, sole security key 8/4, fiscal values 2/2, descriptive names 3/2, two erasures 1/2). On this head all
32 pass, with the 163 before them.

### P1-1 - a count is answered by its own day or by the original publication

*"The remaining problem is the comparison days <= n ... The sync restores 9 November, accepts zero days as sufficiently near to
answer the count of three, and publishes. The restored date has passed by the cut. The unresolved count has disappeared."* The
last step let any carried day that was at least as near as the count answer it. *"An unproven count needs an independently
established matching day, or proof that the count belongs to the original publication. An earlier report can coexist with a later
one. It cannot dispose of the evidence of that later report."*

`count_alone()` now decides in this order:

- **The original publication.** With the plan's own name back on a header that was read by likeness, and the record's copy of
  its date back on every row whose date cell is blank, the tab is the page that the record speaks of (its digest). Then only the
  header's name or dates were taken off: every count is the last run's own, and the record restores what is still ahead. P2-2
  (*"it needs to restore every erased original date together"*) is closed by the same step: two erased dates no longer stop the
  run.
- **Else a matching day, row by row.** The day that the run carries for the symbol is exactly the count's own day: the run's day
  and the count's days after it. An earlier day, or a later one, answers nothing.
- Every other such row is named by its row and symbol (ruling 1), nothing is published and the run exits 2.

### P1-2 - the sole key of a box names its entry (a regression of the last step)

*"The parent ticker, security key and child code all agree. The only complete code available to establish the parent's identity
is removed because its value contains a report."* The last step made a security's key over nothing but reports the label of those
reports, and no name of the box. An entry whose only code was that key then named no code at all, and its near day was nobody's.
*"Retain the sole consistent security key for adverse evidence when the enclosing name has no independently established
conflicting identity. Preserve the separation of an independently identified child where the parent already has its own
established identity. This should be a two-stage resolution within the existing resolver."*

`named()` hands such keys to its caller apart, as labels. The one resolver decides in two stages: first what the report's names
establish without them; then, only where they establish no security at all, the labels are its names too. An entry with a code of
its own keeps the label apart, as in the last step; two labels of two securities with no other identity are still of two codes.

### P1-3 - a day in a list is a day

*"A list changes whether the distant report obtains replacement authority ... Carry the indication that a calendar day was
encountered through the existing bounded traversal, including scalar values inside lists. Avoid another independent search."* The
search of an object's own fields (`dated`) is gone. The mark that a calendar day stands in an object of a name's box is set by the
one examination, in the object's fields and in the lists under them, as deep as it goes (`seen`, `a_day`).

### P2-1 - every field that ends in "name" is description

*"issuerName, displayName, legalName ... Recognize these explicit descriptive roles. Keep actual identifier fields subject to the
conflict rule."* `describes()` takes every key whose letters end in "name", in any case. The identifier fields (code, symbol,
ticker) are no such key; they and every other field still put an entry in doubt when they hold a second code.

### Evidence

- The reviewer's 32 cases: 18 failed and 14 passed on eb40a90f; 32 pass here. The 163 before them pass.
- `tests/test_calendar_request_outcomes.py` holds 1,022 cases: the 954 of the last step, the reviewer's 32 and 36 of this step
  (zf1: six changes of a two-row tab under an honest empty answer and under a 503; zf2: eight entries with one key, two keys, and
  a code of their own; zf3: seven boxes with a day in a list, and without; zf4: nine keys beside the code).
- Expectations of the last step that changed, in that file: the rows that count alone are named by row and symbol, and one day no
  longer answers a count of 2 and a count of 5 together (the reviewer asked for that reconsideration); the diagnostic's words.
- Twelve deliberate breaks of the new lines are each caught by a directed case of this file; the reviewer's 32 cases catch
  eight of them.
- Local runs on this tree: the CI lean list - 12,360 passed, 26 skipped, none failed; the 36 non-lean files that touch the changed scripts, with the request-outcomes file:
  1,806 passed, 10 skipped.

## After the review of 61ac5169 (the seventeenth HOLD: three P1)

ChatGPT's ruling on `61ac5169`: "HOLD at 61ac5169 for three P1 findings ... All three previous P1 and both P2 are closed on
their original inputs." Its 36 cases (17 failed and 19 passed on that head, reproduced group by group) are in
`tests/test_calendar_review_61ac5169.py` as they were given (sha256
`39d46fc3663a45f35ebdd99acb3b7595086cb6d28ee6f0c94e5e0671b030f3fe`) and are imported at the end of
`tests/test_calendar_request_outcomes.py`. "Please keep the next commit narrow. I am not requesting another expansion of the
three-day model." The correction is the three changes that it named, and nothing else.

| Finding | What was wrong | What changed |
|---|---|---|
| P1-1 "A calendar with eight or nine columns loses evidence" | "The prior read chooses G or J. It never chooses H or I." On a tab of eight or nine columns the earnings date, or the count, that a person had moved to column H or I was not read: the nearer day was lost and the security was bought before its report; a count there stood unseen. | `scripts/run_calendar_sync.py`, `main()`: under the record of the cut the prior tab is read through its own allocated width, from G up to J - before anything is resized or written. Without that record the read is G, or J where the last-report columns are there, as before. A day in H or I is carried; a count there that no date answers stops the run (exit 2, no write). |
| P1-2 "The new identity rule is missing from inheritance" | The sole-label rule of the last step was in the final resolver alone. An entry named by the sole key of its box still borrowed the name of the answer around it and lost its near day; an object in another security's report date that was named so lent it its fiscal day. | `core/providers/calendar_provider.py`: one helper, `local_ids()`, gives the identities that names establish - each name by its role and, where those establish no security, the labels of the reports in their boxes. `says_a_code()`, `identified()` and the resolver all take it. Local identities are established before an enclosing one is borrowed. |
| P1-3 "A calendar day directly inside a name list escapes the examination" | `"symbol": ["QQA.US", "2026-09-30"]` put the day in no object of the name's box: nothing was marked, and the distant report replaced the known near one. As the name of an entry, the same list made the fiscal day a competing identity and the entry's near day nobody's. | The mark begins at the name field itself: a calendar day found under it, in no object between, makes the answer malformed (a report without a report date). A calendar day inside a name's list or object is no name. An entry whose names establish exactly one security keeps its announcement day. |

Rulings in the same reply: (1) a count that is not shown to be the original publication's is stale and stops publication -
"Agreed. Conservative and visible."; (2) a renamed header restored by the original digest - "Agreed."; (3) a day under a
security key marks its enclosing object - "Agreed, provided the whole affected request remains malformed and no fiscal date
becomes an announcement. Apply P1-3 to the outer list too."; (4) `tickerName` and `symbolName` are descriptions - "Agreed. Keep
ticker, symbol and code as identifiers."

What the correction does not change: scoring, ordering, selection thresholds, the model of three days of runs, the
ex-dividend lane and the freshness of a failed publication (both stay separate, with their commitments before the freeze).

Two consequences that follow from the rules and are pinned by cases:

- An object in a report date that names the entry's OWN security by its sole key is read as its plain-name form already was:
  it is identified, its day dates nobody, and the entry is malformed. The container no longer changes the word.
- On a tab of eight to ten columns under the record, a hand-written note in a further column makes the tab "not the page that
  its last run's record speaks of": the dates are restored from the record's own copy and the run publishes, as it already did
  for a ten-column tab.

My cases (89, in `tests/test_calendar_request_outcomes.py`): `zg1` the range that is asked for by width, with and without the
record and the last-report lane (14), and what stands in the tab's last column at widths 7 to 10 - a moved date, a moved date
under a header that is only like the plan's, a moved count, empty further columns, a note - each with an answer and with an
outage (40); `zg2` one collection of identities, both directions, with the controls for an entry that names nothing, an entry
with a code of its own and two labels (15); `zg3` a day in the list of a name under the answer's own symbol (12) and in an
entry's own name (8), with the others' status pinned.

Mutations (12, each applied alone to a scratch copy): the read is G or J again; no floor at G; no cap at J; the width is read
without the record too; `says_a_code` without the labels; `identified` without the labels; the labels are always names; the
labels are never names; a day in a name's list is a name again; no mark from a report's own name field; no mark from a name
field outside a report; the mark also for a name that is a day itself. All twelve are caught by my cases; the reviewer's 36
catch six of them.
