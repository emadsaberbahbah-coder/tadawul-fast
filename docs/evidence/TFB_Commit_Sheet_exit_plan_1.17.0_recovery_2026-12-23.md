# exit_plan 1.17.0 and exit_recovery 1.0.0: a missing last close is read a second time, as evidence beside a row that stays CHECK

23 December 2026. Follows exit_plan 1.16.0 (what was not read gives no action), which named this as its first open item. The design
was reviewed by ChatGPT twice before any code (the acceptance rule, then the what-if, the page's words and the evidence record); its
corrections are in this change and each of its cases is a test here. **PROVISIONAL only: no recovered close gives an action, a stop, a
target, a ledger row, an instruction or a receipt line.** No rule, level or size changes.

## Why

On 23 December the provider's daily bar of the session of 22 December carried an open, a high, a low and no close, on every US share
and on the market's fund, and the index's bar was empty. Since 1.16.0 such a row reads CHECK with "NOT READ" and its stop of record
stands. That is the safe answer and it stays. But the owner then sees four CHECK rows and cannot tell whether the close that is missing
would have changed anything. The same morning the primary's own closing quote and a second vendor's record were both there, 1.8 basis
points apart on the fund.

## What changes

| | 1.16.0 | 1.17.0, `TFB_EXIT_RECOVERY` = observe (default) | 1.17.0, = on |
|---|---|---|---|
| The row's action, stop, target, stop check | CHECK, the stop of record | the same | the same |
| The row's Why | "NOT READ - ..." | the same | the same, and one sentence added last |
| The ledger `_Exit_Plan` | no row for a row not read | the same | the same |
| The mail, the action page, the receipt | VERIFY, no level | the same | the same (the sentence rides in the Why) |
| The log | | one line of counts | the same line, and how many evidence records were added |
| The tab `_Exit_Recovery` | | not written | records added |

### When a close is accepted (scripts/exit_recovery.py, rule "recovery 1.0.0")

Two independently delivered readings of the close of the last closed session that agree within **5 basis points** (exact arithmetic,
no cent floor):

- a share: the primary's own closing quote, stamped at the exchange's closing second of that session (13:00 New York on a half day),
  and a second vendor's end-of-day record;
- the index: its provider's own daily file and a second vendor's record. An index quote is never taken.

Refused, each with its reason kept in the evidence:

- another security (a class share is its own security: `QQA.B` is `QQA-B`, not `QQAB`), currency or venue;
- a reading of another session, a quote stamped at any other second (a trade 14 minutes after the close is not the close), a record
  already marked as recovered, a zero, an infinity, a duplicate day, a malformed record (refused whole);
- a record with a hole in the 20 sessions before the missing one, in the primary or in the second source - so two sessions missing in
  a row are not recovered;
- a dividend or a split that goes ex at the missing session or at the next one; a corporate-action record that was not read;
- two endpoints of one vendor: one delivery channel is one reading;
- readings more than 5 basis points apart. With three readings, each pair's distance is recorded.

Only the last closed session is ever filled. The adjusted close of that bar is its close.

### What a reading would lead to

The run is run again as a what-if on the answers and the sheet reads the pass itself got, kept in their order with refusals
included, with the close put into the one bar and nothing else changed: the same clock, settings, broker capture and offers, or their
absence. The what-if:

- cannot write, print, send or wait; an attempt to write, or to read anything the pass did not read, voids it (the attempt is
  recorded - the readers catch exceptions, so the record, not the exception, decides);
- with nothing put in must give the pass's own rows value for value, or no reading is given at all;
- takes the bar as one bar on one basis: the primary's own open, high and low when the close stands inside them, else one source's
  whole range - never a mixture, never a made-up range; the market's state is rebuilt from closes alone;
- is run for every combination of admissible readings, and the structured results (action, stop, target, the take-profit mark, the
  state's pause and floor, the stop check, what is still lacking) are compared before any formatting.

The whole of it has 90 seconds; past that no source is asked and no what-if is run.

### What the page says (mode `on`)

After the NOT READ sentence and everything else in the Why, one of:

- "RECOVERED PROVISIONAL — two sources agree within X basis points. All tested readings give the same calculation. Awaiting the
  primary daily bar." (X is rounded up)
- "... The tested readings do not give one calculation. ..."
- "... The calculation could not be completed for every tested reading. ..."
- "... The row lacks more than this close. ..."
- "RECOVERED PROVISIONAL — no second reading stands for the close of <session>. Awaiting the primary daily bar."
- "RECOVERED PROVISIONAL — no second reading of the close of <session> was available. ..." (no second source this run)

No action word and no level is in the sentence, also when every reading leads to the same result.

### The evidence tab

`_Exit_Recovery`, 14 columns, rows only ever added: `READING own | fund | index` (accepted or not, the value, each reading by its
source and channel, the distance in basis points, the reasons) and `RESULT` (the readings it stands on by their ids, the agreement
word, and what each tested reading would lead to). A record is known by a hash of its content: a repeated or an interrupted run
leaves each observation once, and a revised reading is a new result. The ledger `_Exit_Plan` is not read for this, not written by
it and not attached to it; a tab found under another header is refused.

When the primary's whole bar is back, the run that calculates on it adds one `COMPARED` record per earlier result of that position
and session: the primary's close, its distance from the recovered value, and `same` or `different` with the fields that differ -
also when the two closes agree within the limit.

### Two log lines

"dividend basis: 2 of 0 lot(s)" and the news-shadow line counted two populations; both now count the rows written. A stop that is not
given is not compared: "no stop-level comparison available (N holding(s) not read)" stands where "no holding with a stop" was printed.

## Settings

| Setting | Values | Where |
|---|---|---|
| `TFB_EXIT_RECOVERY` | `observe` (default, in the code and in the workflow) / `on` / `off`. Only the word `on` writes. | repository Variable, the owner's |
| `EODHD_API_KEY` | the second vendor's key, an existing secret, read by name | exit_plan.yml, the step that runs the page |

The receipt step records `TFB_EXIT_RECOVERY` with the other settings. Without the key the sentence says no second reading was
available. No address, key, body, candidate action or level is logged or mailed; the readers log a count and an error's type name.

With `TFB_EXIT_EVIDENCE=off` there is no NOT READ row, and nothing is recorded or recovered.

Rollback: `TFB_EXIT_RECOVERY=off` (nothing is read, the run is 1.16.0), or revert.

## The cases of the review, and where they are tested

tests/test_exit_recovery.py (21) - the rule and the parts:

| Case | Test |
|---|---|
| Exactly 5 basis points of the reference is inside, a hair more is out; $2.00 against $2.01 is out (no floor in cents) | a1 (two) |
| Three readings, one apart: a recorded contradiction | a2 |
| Two endpoints of one vendor are one reading | a3 |
| `QQA.B` is `QQA-B.US` and is not `QQAB.US`; another currency or venue | a4 |
| One of the 20 sessions before is missing or replaced: refused | a5 |
| A close already marked recovered vouches for nothing | a6 |
| A zero, an infinity, a text: no price | a7 |
| The closing second, the half day of 24 December, 14 minutes after the close, an index quote | a8 |
| Ex-dividend before, on and after; a split with a dividend; the record unread | a9, b4 |
| Which reading an accepted close takes; no word in a reason that the row's Why is read by | a10, a11 |
| The primary's quote and its stamp; a daily record refused whole (HTTP 200 with an error object, duplicates, malformed, a future stamp); one bar on one basis; the index provider's file | b1, b2 (two), b3 |
| The what-if's opener and workbook: the order, the refusals, the violations list, no write | c1, c2 |
| The close put into the primary's answer; a bar missing whole | c3 (two) |

tests/test_exit_plan_v1170_recovery.py (33) - through the run:

| Case | Test |
|---|---|
| The row stays CHECK; the sentence is last and carries no result word; evidence apart | R0 |
| R1: SELL, TAKE PROFIT, RAISE STOP and HOLD cannot escape - page, action page, final decision, receipt | R1 (four) |
| R2: whole, missing, revised, unavailable, whole again equals a run that never recovered | R2 |
| R3: partial restoration - the holding's bar back while the fund's or the index's close is missing; closes alone | R3 (two) |
| R4: an interrupted evidence write; a repeated run | R4 |
| R5: the primary returns inside the limit with another result: a COMPARED record | R5 |
| Off, observe and on on frozen inputs, one reading that would SELL and one that would not | R6 |
| P1-1: the broker capture and the offers given, or their absence; a broker-only holding; a registered manual cash offer | P1, P3 |
| P1-2: a read the pass did not make voids the what-if even when the reader catches it; a null replay that differs | P1 |
| P1-3: the index on either side of the stress line (24.99 and 25.00 are 4.0 bp apart and do not give one calculation) | X3 |
| Two sessions missing in a row | X1 |
| Corporate actions at the missing session, through the run | X2 (seven) |
| The half day through the run: 18:00 UTC is the close, 21:00 and 18:14 are not | X4 (three) |
| No second reading, a refused one, a source that fails | P2 |
| A what-if never waits and never retries; the 90-second budget | T1, T2 |
| The vendor is asked by its own codes, the key by name; a failing vendor leaves no address or key anywhere | S1 (two) |
| The two log lines | L1 |
| Version, workflow setting, receipt setting, pins, CI list; only `on` writes | V1 (two) |

Checked before the push: the two new files (54 tests), every `tests/test_exit_*.py` (362 more), the receipt, the pins and the workflow
audit; the lean job's whole list.

## Not in this change

- VERIFIED recovery: a recovered close that gives an action. Not designed, not approved.
- The record of the close a TAKE PROFIT was issued on, of its execution and of its withdrawal (the position that reads CHECK for it).
- The two-year request (a lot bought more than about ten months ago), a ledger cell beyond column U, the capture's persistence when
  it ages: carried over, each with its test, in the next change.
- A what-if that would need an address the pass did not read (a sector fund asked only when the recovered bar shows a fall) is void:
  the sentence says the calculation could not be completed.
- A close older than the last closed session.
