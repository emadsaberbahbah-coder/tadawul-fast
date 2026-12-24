# Commit sheet - daily_plan 1.39.0 [ENTRY-SEAL], decision_receipt 1.0.3 (24 December 2026)

Three things that the operating registry needs before it is frozen (31 December 2026, 21:00 UTC), ruled by ChatGPT in its reviews of
the paper ledger (81057265) and of the calendar (#1359). No pick, size, level, order, page or threshold changes.

## 1. The cut keeps the entry of every name

- **Why.** The paper ledger follows every name of a decision, bought or not, by one hypothetical ticket. A pick's row holds its entry,
  less a dividend that leaves the price on the session. The row of a name that waits holds the plain price, and the ledger worked the
  adjustment out later from the provider's list of that day: a dividend that is classed special gave the pick a limit of 98.98 and the same name
  in the pipeline 101.00. Ruling Q3: "Seal the calculated hypothetical entry and its adjustment inputs for every candidate before the
  freeze (dividend amount, ex-date, quote basis, whether applied)."
- **What.** `planned_entry()` is 1.15.0's rule in one place; `build_plan()` uses it for a pick as before. The record of the cut
  (`cut.sizing.names[SYMBOL].planned`) holds for each pick and each name that waits: `entry`, `price`, `price_at`, `amount`, `ex_days`,
  `offset`, `less`, `applied`, `word`. The receipt seals the record as it does today.
- **Size.** About 200 characters a name in a record that is cut into parts of 45,000.

## 2. A decision is of record from the registry's first session on

- **Why.** A frozen registry that names 4 January 2027 as its first session classed a receipt of 24 December as one of record.
- **What.** `registry_fault()` and `klass_of()` take the session. A frozen registry without a first session that the exchange has, or a
  session before it, makes a rehearsal, and the receipt says why. The daily plan asks for its plan day; the step after the open asks for
  the session that has begun. The registry is a draft today: nothing changes until it is frozen.

## 3. The calendar's run is a producer of the registry

- **Why.** The earnings rule of the main list reads the calendar's page. Its run leaves a record with its settings and files, and the frozen
  registry held neither: other code could make the page of a day of record.
- **What.** `PRODUCERS` names `calendar_sync`: a frozen registry without its settings makes a rehearsal. `calendar_fault()`: a cut of record that
  rested on a calendar made with other settings or files than the registry's is a technical day of the main list. A draft binds nothing.
- **The files too** (the bot's finding on #1364, a defect of this change). A frozen registry with the calendar's settings and without its
  files was accepted, and each of its days was of record and technical at once. `registry_fault()` now asks for the files of every producer.

## Evidence

- `tests/test_entry_seal.py` (23): the rule's nine cases; the record of a real cut with an ex-date on its session, for a pick and for a name
  that waits; the cut with the record taken out is the cut that was; the first session, on both sides of it, missing, unreadable and on
  a Sunday; the kinds of the seals; the calendar's run with other settings, other code, unknown settings, and a registry that lacks them or any one
  file of any producer.
- Twelve deliberate breaks of the new lines are each caught by a case.
- No existing expectation changed but for the version pins and the first session in the test's frozen registry.

## Merge and rollback

Not between a day's cut and its receipt, and not inside the receipt's window. `git revert` takes both back; a cut without `planned` is
read by the ledger as a name whose entry was not sealed.
