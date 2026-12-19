# Commit sheet: portfolio_evidence 1.0.4 (2026-12-19)

## Status

`scripts/portfolio_evidence.py` 1.0.3 → 1.0.4, and `config/portfolio_evidence_v1.json` 1.0.1 → 1.0.2 by a dated, hash-pinned amendment. The forward record stays held: `periods.forward_enabled` is false in the config. Nothing here switches it on.

This version builds item 5 of the scope ChatGPT approved on 19 Dec, as ruled in its review of 1570df7b: the B(i) scenario matrix and the B(ii) corporate-action veto. ChatGPT asked for them in a separate 1.0.4 PR with their own dated amendment, before 8 January 2027. The non-blocking owner-clock comparison from the review of 6740c651 is included.

## The amendment (config 1.0.2)

| Field | Value |
|---|---|
| Date | 2026-12-19 |
| Replaces | `c4c6d5bc23dc2bf245774b243ee0ee514e53f5471ca04b933faf4aa8517ac03b` (config 1.0.1) |
| New file SHA-256 | `d7341cf1836d50e43cbcd743196e475f4a82498ac5ace1ed8e71b99cad2b2596` (pinned in the script as `CONFIG_SHA256`) |
| Changed | `statistics.promotion.scenario_matrix` and `statistics.promotion.corporate_action_veto` (new), the status text and the amendment record |
| Unchanged | Every threshold, the arms, the window, the costs, the capital, the bootstrap, the freeze date and `forward_enabled` = false |

The script's `check_config()` now refuses a config whose matrix differs from the one it applies, or that lacks the corporate-action veto.

## Changes

| Item | Before (1.0.3) | Now (1.0.4) |
|---|---|---|
| B(i) scenario matrix | Only the primary D1/D1 comparison could qualify. D0 and D2 replays were reported as final returns per arm and decided nothing | `compute()` replays C-3 and C-2 independently under D0 and D2 at base cost in the forward period (`veto_sims`). `report_of()` reads three vetoes: optimistic D0/D0, pessimistic D2/D2 and adverse (C-3 at D2 against C-2 at D0). Each is measured against C-3's own matched book under its C-3 scenario and must meet every primary threshold, with the same window, the same cutoff and the same bootstrap seed |
| Doubled-cost tests | Applied to the primary only | Still D1 only: `reading(stress_tests=False)` drops `stress_vs_c2` and `stress_vs_matched` for a sensitivity and shows neither advantage |
| Final reading | All primary checks | All primary checks **and** `scenario_vetoes`, which is true only when every registered veto is present and every one of its checks passed. A veto with no checks (an incomplete replay) withholds. `with_vetoes()` holds this rule |
| Adverse comparison | n/a | Never reported as a return: each veto carries only its scenarios, reading and checks |
| B(ii) corporate-action veto | An unresolved corporate action locked the holding's mark and decided nothing | `simulate()` records `ca_events`: a holding entering the corporate-action state, and an SPY corporate action while matched units are held overnight or queued (C-3 and C-2 only). `report_of()` counts every event dated on or before the terminal cutoff, across C-3 and C-2, both cost levels and the four veto replays, and passes the count to every reading. Any count above zero fails `corporate_actions_resolved` |
| Owner clock (non-blocking) | The receipt and its batch were compared by count, digest, codes and coverage | `verify_owners()` also requires every owner row of a batch to carry its receipt's `recorded_on`, compared as UTC microseconds. `verify_published_owners()` requires the clock read back, on the receipt and on every row, to equal the one written. A missing or unreadable clock on either side never matches |
| Synthetic results | n/a | Results without `veto_sims` (the reviewer's synthetic books) are read as before, with no vetoes |

## Tests

- New: `tests/test_portfolio_evidence_v104.py`, 31 tests. Every code is synthetic.
- Changed inputs only, no assertion weakened:
  - `tests/test_portfolio_evidence.py::test_p1_the_config_is_pinned_and_checked` now expects config 1.0.2 and checks that both amendments stay recorded.
  - Seven receipts in `tests/test_portfolio_evidence_v103.py` used the placeholder stamps "x" and "y". They now use the batch's own clock, which the new rule requires.
- Local run: all evidence suites pass, 248 tests.
- Mutation checks: 30 guards mutated, 28 killed. The replay-evidence mutant first survived, because the only test removed a mark, which ends the replay before any check. A new test with a defective matched path inside a complete replay now kills it. Two survivors are equivalent:
  - The entry-date comparison `<` against `<=` for the benchmark event: events are read before the day's executions, so no position entered that day exists yet.
  - The `spy_bh` exclusion: only C-3 and C-2 books are counted.

## Review of 573aa119 (ChatGPT): HOLD R1–R4, fixed

The reviewer's file `tests/test_portfolio_evidence_review_573aa119.py` (SHA-256 `3ff2df8f590d62c787bea8366c34c404844b8a079c08695c29ca9d37c5b6e37d` as delivered) had 15 failures and 11 passes. All 26 now pass.

Two adaptations are made, both approved:
- The file's `_compute` adapter now passes `frozen_discrepancies` through, as its header allows.
- The shared synthetic fixture in `tests/test_portfolio_evidence_review_8eea6f2d.py` now supplies an explicit empty action record (`ca_events=[]`) and the four veto replays. This is amendment B, approved at 573aa119. The `ed5ef6d9` probe gives those replays the same extra session it gives the primary books.

No assertion is changed in either file.

| Ruling | Fix |
|---|---|
| R1, missing veto evidence | In the forward record, all four veto replays are required. A missing one withholds: `with_vetoes(required=True)` and no `KeyError`. A required book without its `ca_events` record makes the count unknown (`None`), and that is never clean |
| R2, discrepancies survive replay | New: `find_disputes()` compares the provider's current view with frozen evidence. A restated frozen open or close is a `bar` dispute on that session itself; it is never moved to the session after. A frozen event the provider now reports with another kind or amount is an `event` dispute, so a frozen dividend can no longer hide a later split. Disputes are frozen at first sight in the new append-only table `portfolio_evidence_discrepancies`, apart from the economic events. They change no price or cash flow. In `simulate()` they mark every holding carried into the session (its exit open included), a holding bought at a disputed open, and matched units held, queued or bought. A session with both kinds counts as a `bar` dispute |
| R3, the locked verdict | `decision_lock()`: once the window is complete, only evidence on record by the open of the session after the terminal cutoff (events, discrepancies and readjustment marks, by `recorded_on`, or now for new ones) decides it. A later discovery is counted in the forward period's `audit` record (`decision_lock`, `late_discoveries`) and never changes the verdict. Frozen evidence without a readable clock stops a locked run |
| R4, registered exposures | Counted: C-3 and C-2 holdings at base and stress and in the four replays, and C-3's matched benchmark. Gross books and C-2's matched book are diagnostic. The reading also shows `unresolved_corporate_actions` |

Dispute tolerance: the registered veto has no monetary de minimis, so a price or amount counts as restated beyond a relative 1e-6. That figure only absorbs float noise.

New own tests (17, for 48 in `tests/test_portfolio_evidence_v104.py`):
- required vetoes;
- per-session bar disputes and float noise;
- event kind and amount;
- the dispute map;
- the lock;
- exposure on the carry, the exit open, the entry open and the benchmark;
- the withheld holding;
- freezing once;
- the clockless stop and the audit record;
- registered exposures only.

All evidence suites: 295 passed locally.

Mutation checks on this round: 34 guards mutated, 31 killed.

Three survivors are first killed now by new tests:
- the event kind;
- the bar-over-event merge;
- re-freezing a known dispute.

Three survivors are equivalent:
- reading `ca_events` after the presence guard;
- `<` vs `<=` on the carry, because no position entered that day exists yet at the event step;
- the `spy_bh` exclusion for a benchmark dispute, because only C-3/C-2 books are counted.

## Review of 86899234 (ChatGPT): HOLD, four corrections, fixed

The reviewer's file `tests/test_portfolio_evidence_review_86899234.py` (SHA-256 `8dc0bad786d051c89cc6a1accf3454c682faaf4adebfaf5aadd0ae54712a9856` as delivered) had 13 failures and 7 passes. All 20 now pass, and so do all 26 of 573aa119.

One input-only adaptation is made, as approved: the 573aa119 `_compute` adapter, which this file reuses, also passes `frozen_decisions`. No assertion is changed.

| Ruling | Fix |
|---|---|
| 1. Freeze the complete decision record | The first run that sees the fixed window complete writes a decision record to the new append-only table `portfolio_evidence_decisions` (cutoff, evidence cutoff, run, clock). Every later run decides that window only from evidence on record by that clock: frozen lists (each session row's `recorded_on`, now read back) and frozen bars. A list or bar first seen later is counted in the audit record and left out. Absences stay absences. Each member row now freezes its venue (`venue`, bound in the member digest), and the forward replays take the provisional haircut's venue from the frozen lists, never from a later lookup. A frozen row without a readable clock, or a decision record without one, stops a locked run |
| 2. The evidence cutoff | `decision_lock()` is now the terminal formation close. Events, discrepancies and readjustment marks recorded after it never decide the window |
| 3. Withdrawn dividends | A frozen event that the provider no longer reports, on a complete price pair (the ex-date bar and the bar before it), is an `event` dispute. A missing bar is unavailable evidence and never a dispute |
| 4. Affected decisions | A dispute row is `bar` (with a field: `open`, `close` or `open_minor`) or `event`. A validity change counts: an open that becomes or stops being executable, or a bar that loses or regains its close or volume (both fields). The simulator marks:<br>- an execution at a disputed open: a sale, a purchase, an unfunded or unexecutable pick, an exit due there that failed, and matched purchases, sales and deferred fills;<br>- a valuation at a disputed close: holdings and matched units still held;<br>- an event carried into its session: holdings and matched units held or awaiting sale (a queued purchase is still cash).<br>A close-only correction after an unchanged, completed exit open marks nothing. An `open_minor` change counts only when it changes the whole shares bought or the affordability |

Tolerance: 1e-6, kept as ruled. Any crossing of a whole-share or validity boundary counts regardless.

New own tests: 26, for 74 in `tests/test_portfolio_evidence_v104.py`. They cover:
- withdrawn versus unavailable evidence, and validity changes in both directions;
- every exposure hook: an exit open, a close after an exit, an open with no execution, a failed exit, an unfunded pick, the whole-share boundary, queued sales against queued purchases, and each matched decision;
- frozen venues and session clocks, bound by the digest;
- the decision record: made once, then binding, with a clockless record or row stopping the run.

All evidence suites: 337 passed locally.

Mutation checks on this round: 30 guards mutated, 23 killed at once. The seven survivors are now killed by new tests:
- a clockless frozen row;
- the venue frozen with the lists;
- an open that becomes executable;
- the matched sale, the deferred fill, the matched valuation and the matched purchase at a disputed price.

## Review of 25c90b1f (ChatGPT): HOLD, six corrections, fixed

The reviewer's file `tests/test_portfolio_evidence_review_25c90b1f.py` (SHA-256 `b0ac71cb9845b98d32e6c9faffc246553e6fc4e1400f9ae344722ec7d121805e` as delivered) had 14 failures and 8 passes. All 22 now pass. The earlier review files also all pass: 573aa119 26/26 and 86899234 20/20.

Input-only adaptations, as approved:
- Two 573aa119 tests supplied every input at the first complete run. Under the new rule that evidence about earlier sessions must be on record by the terminal formation close, they now keep the store current with a run on 2029-01-04 first.
- The 573aa119 adapter passes `frozen_decisions`.

No assertion is changed.

| Ruling | Fix |
|---|---|
| 1. The gap before the first record | `decided()` binds each row by the session it is about. Lists and prices about a session before the terminal one count only if on record by the terminal formation close. The terminal session's own prices and lists (the delayed closing price) and anything later count by the decision record's clock. Backfills that arrive after the close never enter the decision |
| 2. Decision integrity | The record now carries counts and SHA-256 digests of the lists (every member line, venue included), prices, events and discrepancies the decision used, plus `record_sha256` over every field. `check_decision_record()` stops on any of these: a record for a window the calendar does not complete, more than one record, an evidence cutoff other than the terminal formation close, a run id that is malformed or does not carry the record's clock, a clock at or before the close or after now, a broken seal. Every later run recomputes the digests from the evidence on record and stops on any difference (lost or changed rows). `verify_published_decision()` reads the record back by run after writing and stops before any book is written |
| 3. Effective-dated venue | Each holding carries the venue frozen in its own formation's list. The forward replays never consult a live venue map |
| 4. Withdrawal | A withdrawal needs the event session and its actual predecessor exchange session, each with a close and an adjusted close. An older bar never substitutes |
| 5. Minor revisions | Every distinct `open_minor` value is its own frozen row (`dispute_key()`), and every one is tested against the whole-share boundary |
| 6. Restoration | Bar disputes now split price from validity: `open` / `close` for a restated price, `open_valid` / `close_valid` for a validity change. A provisional holding, on any session, and a locked one at an execution open, is marked when its open validity is in dispute. A restated price of a still-valid open is not marked, because no restoration depends on it |

New own tests: 25, for 99 in `tests/test_portfolio_evidence_v104.py`.

All evidence suites: 384 passed locally.

Mutation checks on this round: 31 guards mutated, 23 killed at once. Five survivors are now killed by new tests:
- the cutoff session's own prices after the close;
- a future clock;
- a clock before the close;
- the read-back in `write()`;
- the holding's own venue.

Four survivors are equivalent:
- a record while the window is incomplete (the same stop through the cutoff comparison);
- the read-back field comparison (the seal already covers every field);
- the live venue map in forward replays (forward holdings always carry a frozen venue);
- an unexecutable pick under a price dispute (a price dispute needs two valid opens).

## Review of a1859e8b (ChatGPT, HOLD with five items)

The reviewer's file `tests/test_portfolio_evidence_review_a1859e8b.py` (SHA-256 `510ccefa9ef4fa05a43d7267c3e3d0010fd1588ba1dff2e1f1164654eb8f3eb7` as delivered) had 9 failures and 8 passes. All 17 now pass, unmodified: no adapter was needed. The earlier review files also all pass: 573aa119 26/26, 86899234 20/20 and 25c90b1f 22/22.

| Item | Fix |
|---|---|
| 1. Ownership bound to the decision | A decided window reads ownership as it was on record by the terminal formation close. An owner row first frozen later never decides the window, whatever session it is about, the terminal ones included; each code keeps its last owner on record. A later ownership change is counted in `late_discoveries["owners"]` for the audit. The owners on record by the close, each with its issuer and clock, are bound to the decision record as `owners` and `owners_sha256`. A lost, altered or re-timed owner row, or a whole batch with its receipt, stops every later run |
| 2. The decision and its originating run | `check_decision_origin()` runs in `main()` before anything is computed. A committed run that reported a decision needs that record, so a lost row or table never lets a later run decide again. A record needs its originating run row, made at the record's clock and reporting it, so an orphan stops. Any committed run reporting another decision clock also stops. The claims come from `sql_decision_claims()`, which projects the reported clock from each run's report |
| 3. Restoration at an execution open | Open validity is checked before an execution open restores a provisional or locked holding to normal, so the dispute is no longer lost to the reset |
| 4. Revised events | A revision of kind or amount, like a withdrawal, needs the actual aligned predecessor pair: the event session and its predecessor exchange session, each with a close and an adjusted close. A live event computed against an older bar is unavailable evidence, never a revision |
| 5. Ineligible purchases | An unexecutable pick is disputed only where an executable open could have filled it. Its code must still belong to the formation's issuer. Nothing that does not depend on the open may exclude it: an issuer or code already held, a full book, or a full sector (for example after a failed exit) |

New own tests: 26, for 125 in `tests/test_portfolio_evidence_v104.py`. Three existing own tests now supply a complete live price pair or the new record fields, because of items 1 and 4.

All evidence suites: 427 passed locally. CI-reading suites: 2844 passed, 6 skipped.

Mutation checks on this round: 28 guards mutated, 27 killed. One survivor is equivalent: for a code first owned after the lock, the view uses its own frozen rows rather than leaving the code out. Leaving it out falls back to the same run's episodes, which wrote those rows. Such a code is first listed at the terminal formation, whose purchases execute after the window.

## Review of 4006fb6b (ChatGPT, HOLD on R1, R2 and R4)

ChatGPT confirmed R3 and R5 as closed. It also confirmed Codex P2 thread 4985951062 as closed and approved resolving it.

Its independent file `tests/test_portfolio_evidence_review_4006fb6b.py` (SHA-256 `635e1c44059b544081b90c4c64264b30e1442afbdf46e8c7e3eb4070bf290eab` as delivered) had 7 failures and 7 passes. All 14 now pass, unmodified. Every earlier review file also passes.

| Item | Fix |
|---|---|
| R1. Ownership integrity | Every member of a list that decides the window about a session before the terminal one must have its owner on record by the terminal formation close. Owners and members are published together, so a gap means an inconsistent archive, and the run stops instead of deciding |
| R2. Decision origin | `check_decision_origin()` now builds each run's entry (claimed clock and run clock) and rejects a second row of the same run with different contents before keeping any row, so row order no longer matters. A blank, whitespace or non-string reported clock stops. An unparseable report stops. `sql_decision_claims()` now reads every run row, with no filter, so duplicates of any content are seen. It returns the reported value as JSON text (`JSON_QUERY`) and a parse flag (`SAFE.PARSE_JSON(report) IS NULL`), so the archive path detects malformed reports exactly as the in-memory path does. My test fixture for the projected row follows the new projection |
| R4. Dividend duplication | `detect_events()` takes the exchange sessions. New forward events are frozen only from calendar-adjacent pairs, so a missing adjusted close, or a missing row, never lets an older bar bridge to the next session and re-date a frozen dividend. The history keeps its own reading |

R5 clarification (non-blocking): a material open restatement (field `open`) stores no restated value, only the dispute. The replay therefore cannot prove that a pick unaffordable at the frozen open would also be unaffordable at the restated one, so the veto stays fail-closed. Within-tolerance revisions (`open_minor`) carry their value, and each is tested against the whole-share boundary.

New own tests: 14, for 139 in `tests/test_portfolio_evidence_v104.py`.

All evidence suites: 455 passed locally. CI-reading suites: 2844 passed, 6 skipped.

Mutation checks on this round: 11 guards mutated, 11 killed.

## Review of 55420bee (ChatGPT, HOLD on R4 only)

ChatGPT confirmed R1, R2 and R3 as closed and accepted R5 as is: the conservative veto stays, and material-open affordability can be handled separately. It approved resolving Codex thread 4985951062.

Its file `tests/test_portfolio_evidence_review_55420bee.py` (SHA-256 `2e7fc6c4363f6e858b1edaf91f6b11aa5beeb61f2f96331ccdfd0769c12a8111` as delivered) had 4 failures and 4 passes. All 8 now pass, unmodified.

| Item | Fix |
|---|---|
| R4. Off-calendar rows | With the exchange sessions given, `detect_events()` drops every row whose date is not a session before it builds pairs. A row dated off the calendar (such as a holiday copy, often with zero volume) can therefore neither hide a corporate action nor move a dividend. `compute()` reads one session-pair event map and uses it both to freeze new events and for `find_disputes()`. The history keeps its own reading |

New own test: 1, for 140 in `tests/test_portfolio_evidence_v104.py`.

All evidence suites: 464 passed locally. CI-reading suites: 2844 passed, 6 skipped.

Mutation checks on this round: 3 guards mutated, 3 killed. These were the session filter, the dispute map and the freezing map.

## Review of 11520c98 (ChatGPT, HOLD on the remaining R4 path)

ChatGPT confirmed the session-pair event map. R1, R2, R3 and R5 stay closed, and Codex thread 4985951062 stays approved for resolution.

The remaining path: holiday bars were still frozen, and `readjusted()` still compared them. Its file `tests/test_portfolio_evidence_review_11520c98.py` (SHA-256 `fbeb5dbaab870168d88a69d49685bfa6e1fde65b420b493379f26252fd8b824a` as delivered) had 4 failures and 4 passes. All 8 now pass, unmodified. Without the fix it gives 4 failures and 4 passes, reproduced locally.

| Item | Fix |
|---|---|
| R4. Off-calendar prices | `compute()` restricts the forward record's prices to exchange sessions: `fwd_live` holds the live rows on a session, and `fz_bars` holds the frozen rows on a session. New bars are frozen only from `fwd_live`. Both sides of `readjusted()` and of `find_disputes()` use only session rows. A row dated off the calendar (such as a holiday copy) is therefore never frozen and never compared, restatements included. A zero-volume bar on a real exchange session is still frozen for audit; it never executes a trade or values a holding. If an older archive holds an off-calendar row, it is never decision evidence. A genuine exchange-session restatement still withholds |

New own tests: 3, for 143 in `tests/test_portfolio_evidence_v104.py`:
- a holiday row is never frozen or compared, whether its close is restated or not;
- a frozen off-calendar row leaves the decision's price count, digest and late counts unchanged.

Mutation checks on this round: 2 guards mutated, 2 killed. These were the live session filter and the frozen session filter.

All evidence suites: 475 passed locally. CI-reading suites: 2844 passed, 6 skipped.

## Wording follow-up after the merge (ChatGPT's non-blocking note at b1f6f5f3)

The documentation said that holiday or zero-volume rows are ignored. Precisely: only rows dated off the exchange calendar are ignored. A zero-volume bar on a real exchange session is still frozen for audit, and it never executes a trade or values a holding. This follow-up changes comments, the docstring and this sheet only, with no change in behaviour.

## Not changed

- No forward activation; the calendar guard still refuses until the 2029 NYSE calendar is published.
- No live system, workflow, schedule or Render setting.
- No real-money action.
