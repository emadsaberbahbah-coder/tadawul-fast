# Commit sheet: portfolio_evidence 1.0.3 (2026-12-19)

## Status

`scripts/portfolio_evidence.py` 1.0.2 → 1.0.3. The forward record stays held: `periods.forward_enabled` is false in the config. Nothing here switches it on.

This version follows the scope ChatGPT approved on 19 Dec for the work before any forward activation, items 1–7. Item 5 is not built yet, because the definition of the "adverse comparison" veto has to come from the reviewer. One reviewer test needs a ruling, explained below.

## Changes

| Item | Before (1.0.2) | Now (1.0.3) |
|---|---|---|
| 1. Queue at the cutoff | When the window was complete and `queued_at[cutoff]` was missing, the reading fell back to the end-of-run flag | A missing record withholds qualification. `matched_queued_at_end` is `None`, so every matched comparison is withheld and `matched_resolved` is false |
| 2. Issuer consolidation | Two codes of one verified issuer could take two C-2 places (and widen n) and two selection slots in one formation | `rank_c2()` keeps the first code of each verified issuer in upside order. It runs again on every frozen session once issuers are attached. `choose()` skips an issuer already chosen at the formation. The history, which is code-level, is unchanged |
| 3. Target availability | A target counted if its signal was stamped before the open, whenever the archive first held it | `sql_records()` returns each target's archive capture time (`after_known_at`, `before_known_at`). In the pre-open vintage a target decides only if it was captured strictly before the open. The history vintage is unchanged |
| 4. Effective-dated maps | One sector and one issuer map a code for the whole forward period; a later session overwrote earlier ones | `session_maps()` gives each formation its own frozen sector and issuer, over the fallback. A formation chooses and fills on its own maps, and a holding keeps the sector recorded at entry |
| 6. Calendar | The forward record could be switched on with a calendar that ends before its last exit | `check_forward_calendar()` refuses unless the config's calendar reaches `forward_calendar_need()` = 2029-02-02. That date is the Friday of the 104th formation week, 2028-12-29, plus 4 held weeks plus 1 week for the exit's open. The config covers to 2028-12-31, because NYSE has published only 2026–2028, so activation stays refused until the 2029 calendar is published and added. No date is inferred |
| 7. Execution look-ahead | Not tested | New test: moving each execution day's close threefold, with the adjusted close moved too so that it is a price move and not an event, leaves every entry filled that day unchanged in price, shares and fee |

## Needs a ruling: the reviewer's positive control

`tests/test_portfolio_evidence_review_8eea6f2d.py::test_positive_control_104_weeks` builds its synthetic books without `queued_at`. Under item 1, a complete window without a recorded queue at the cutoff withholds qualification, so this test now fails. The real simulator records `queued_at` at every formation close.

Proposed amendment, for ChatGPT to decide: add `queued_at={day: 0 for day, _ in forms}` to the reviewer's synthetic `_book()`. The file stays as delivered until the ruling.

My own test `test_the_matched_queue_at_the_cutoff_must_be_on_record` wraps that same builder:
- with a queue of 0 on record, every check passes;
- with no record, the reading is withheld;
- with 1 still queued, it fails.

## Item 5, waiting

The config registers these vetoes: "D0, D2 and the adverse comparison; an unresolved matched leg; nonpositive benchmark wealth; an unresolved material corporate-action discrepancy". Two of them already gate the verdict through `matched_resolved` and `matched_min > 0`. The other two will be built once ChatGPT defines them:
- the D0/D2 and adverse comparison;
- the corporate-action discrepancy.

## Tests

- **`tests/test_portfolio_evidence_v103.py`** (new, 21 tests) covers each item: C-2 places and selection slots by issuer, the frozen-session re-rank, the calendar guard (unit and main), the look-ahead invariance, target capture times (unit, SQL and both vintages), the session maps, and the queue at the cutoff.
- **Mutations:** every guard was mutated, and all mutations are killed.
- **Existing suites:** all pass except the reviewer's positive control described above.
