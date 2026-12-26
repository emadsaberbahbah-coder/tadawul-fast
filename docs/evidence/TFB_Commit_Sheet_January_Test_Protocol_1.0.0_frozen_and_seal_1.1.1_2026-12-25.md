# Commit sheet - the January test: protocol 1.0.0, frozen, and january_test_seal 1.1.1 [HALF-SILENT]

25 December 2026. The January test was to be "frozen as 1.0.0 before 31 December" (its commit sheet of 15 December). It was
still a draft when the year-end was checked today. Its first window is open from 31 December 21:00 UTC to 4 January 12:30 UTC.

**Merging this pull request is the freeze.** It needs the outside reviewer's word, and it is worth nothing after the window.

## Why now

- The test asks the question the owner put first: does the system choose the better stock? It holds two rankings of the same
  covered set of US shares as two paper books of 12 names for 20 sessions, twice. The comparator ranks by analyst upside, the
  measure on which the live plan's evidence rule rests. The challenger ranks by the change of the next year's earnings
  estimate and by momentum.
- It is built, it went through five rounds of outside review on 17 December (#1271), and it has been rehearsed: five complete
  dry runs on 15 to 19 December read 2,030 to 2,040 names each, none failed, 875 to 884 were ranked, in the same six sectors
  every day. The two books shared no name on any of the five days, so the two rankings do disagree.
- It is paper. It writes three private research tables. Nothing live reads them; no decision, order or page changes.
- While the protocol is a draft, a run inside the window is refused with exit 1. The workflow has 51 starts inside the first
  window: 51 red runs on the days of the go-live, in which a real failure would be missed.

If the reviewer prefers not to run the test, this pull request is closed and the owner sets the repository Variable
`TFB_JT_SEAL=off` before 31 December 21:00 UTC: every run then reads nothing and exits 0.

## A fault found while preparing the freeze

An answer without data is valid for one name: some companies have no analyst target. The code read a whole list the same way.
A provider that answers every request and leaves one field empty for most names would have made a "complete" capture of a
handful of covered names, and the first complete capture of a window is its seal for good. The same holds for our own list of
names, if most rows had lost their market value or price.

Two floors now belong to "complete". Both are decided before anything is locked, so the attempt ends on record as incomplete
and the next run of the window reads again.

| Floor | Value | What was measured |
|---|---|---|
| Names of the list inside the prescreen band (`min_band_names`) | 1,500 | 2,030 to 2,142 on each of the 46 days to 25 December |
| Share of the names read that carry each field a rule reads (`min_present_share`) | 80 % | 91.2 % or more of each of the 18 fields in the five dry runs |

A zero counts as absent, because the provider fills zeros in; a momentum of zero is a value.

## What changes

| File | Change |
|---|---|
| `config/january_test_protocol_v1.json` | 1.0.0, status frozen; the two floors and their reasons; dry-run days 29 and 30 December |
| `scripts/january_test_seal.py` | 1.1.1: `READ_FIELDS`, `there()`, the two floors in `read_inputs()`; the counts go into the manifest |
| `.github/workflows/january_test_seal.yml` | 1.0.1: starts on 29 and 30 December |
| `scripts/verify_deployment.py` | the version |
| `tests/test_january_test_seal.py` | 28 new cases; the protocol and the script are pinned by their SHA-256 |

The rules of selection, the factors, the books, the costs, the cohorts and the result rule are those of draft 0.9.3.

## After the first seal

The second cohort (1 February 21:00 UTC to 2 February 12:30 UTC) is refused under other bytes of the protocol or of the script
than the first seal's. The new pin in the tests stops a change of either file until then.

## Checks

| Check | Result |
|---|---|
| `tests/test_january_test_seal.py` | 148 passed |
| Every field that a rule reads is guarded | read from the source of the three rule functions; a new field fails the test |
| The least share itself | 28 of 35 names is enough; 28 of 36 is not |
| A half-silent run inside the window | on record, nothing locked, the next run seals and discloses it |
| Seeded faults | 18 of 18 caught |
| 217 suites that touch the changed files or their neighbours | 7,362 passed, 22 skipped, none failed |
| The two cohorts against NYSE's calendar | 20 sessions each |

## Still to build, before 1 February

The reading of the two books (returns, costs, dividends, the benchmarks and the verdict) by the rules of `result` in the
protocol. Nothing of it can change what is sealed.

Rollback: `TFB_JT_SEAL=off`, or git revert before the first seal.
