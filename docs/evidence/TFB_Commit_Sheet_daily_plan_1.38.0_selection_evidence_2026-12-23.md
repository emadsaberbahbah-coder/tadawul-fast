# daily_plan 1.38.0, plan_publication 1.1.0, decision_receipt 1.0.2 and run_calendar_sync 1.3.3: what is missing is not a pass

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
