# Commit sheet: portfolio_evidence 1.0.3 (2026-12-19)

## Status

`scripts/portfolio_evidence.py` 1.0.2 → 1.0.3. The forward record stays held: `periods.forward_enabled` is false in the config. Nothing here switches it on.

This version follows the scope ChatGPT approved on 19 Dec for the work before any forward activation, items 1–7, and its review of 1570df7b (amendment A and R1–R6, below). Item 5, the registered vetoes, was ruled on in that review and follows in 1.0.4 with its dated amendment.

## Changes

| Item | Before (1.0.2) | Now (1.0.3) |
|---|---|---|
| 1. Queue at the cutoff | When the window was complete and `queued_at[cutoff]` was missing, the reading fell back to the end-of-run flag | A missing record withholds qualification. `matched_queued_at_end` is `None`, so every matched comparison is withheld and `matched_resolved` is false |
| 2. Issuer consolidation | Two codes of one verified issuer could take two C-2 places (and widen n) and two selection slots in one formation | `rank_c2()` keeps the first code of each verified issuer in upside order. It runs again on every frozen session once issuers are attached. `choose()` skips an issuer already chosen at the formation. The history, which is code-level, is unchanged |
| 3. Target availability | A target counted if its signal was stamped before the open, whenever the archive first held it | `sql_records()` returns each target's archive capture time (`after_known_at`, `before_known_at`). In the pre-open vintage a target decides only if it was captured strictly before the open. The history vintage is unchanged |
| 4. Effective-dated maps | One sector and one issuer map a code for the whole forward period; a later session overwrote earlier ones | `session_maps()` gives each formation its own frozen sector and issuer, over the fallback. A formation chooses and fills on its own maps, and a holding keeps the sector recorded at entry |
| 6. Calendar | The forward record could be switched on with a calendar that ends before its last exit | `check_forward_calendar()` refuses unless the config's calendar reaches `forward_calendar_need()` = 2029-02-02. That date is the Friday of the 104th formation week, 2028-12-29, plus 4 held weeks plus 1 week for the exit's open. The config covers to 2028-12-31, because NYSE has published only 2026–2028, so activation stays refused until the 2029 calendar is published and added. No date is inferred |
| 7. Execution look-ahead | Not tested | New test: moving each execution day's close threefold, with the adjusted close moved too so that it is a price move and not an event, leaves every entry filled that day unchanged in price, shares and fee |

## Ruled: the reviewer's positive control (amendment A, approved)

`tests/test_portfolio_evidence_review_8eea6f2d.py::test_positive_control_104_weeks` builds its synthetic books without `queued_at`. Under item 1, a complete window without a recorded queue at the cutoff withholds qualification, so this test now fails. The real simulator records `queued_at` at every formation close.

ChatGPT approved adding `queued_at={day: 0 for day, _ in forms}` to its synthetic `_book()` at 1570df7b. The change is made with a comment that names the approval, and every assertion is unchanged. My `queue(None)` helper now also removes the inherited evidence explicitly, as the reviewer asked.

My own test `test_the_matched_queue_at_the_cutoff_must_be_on_record` wraps that same builder:
- with a queue of 0 on record, every check passes;
- with no record, the reading is withheld;
- with 1 still queued, it fails.

## Review of 1570df7b (ChatGPT): HOLD R1–R6, fixed

The reviewer's file `tests/test_portfolio_evidence_review_1570df7b.py` (SHA-256 `f7b46b3321d7e8c537ca4c0a41d1e8a1911247ba6e7e31669cf80370cba5646e` as delivered) had 17 failures and 6 passes. All 23 now pass.

The reviewer allowed one adaptation, which is made: its `_target()` SQL adapter now runs each side's join condition and ORDER BY exactly as the query writes them, and `record_upside()` makes the choice. The assertions are unchanged.

| Ruling | Fix |
|---|---|
| R1, latest capture | `latest_per_issuer()` runs on every frozen session before eligibility and ranking. A verified issuer is what its latest capture says; simultaneous captures are resolved by upside, then code. Every other code of the issuer is marked not eligible (`alias_of`), so an older, higher-upside alias never revives an issuer whose latest capture is ineligible |
| R2, availability before the choice | `sql_records()` returns every candidate of each side, in the side's order, as JSON with its stamp, capture time and upside. The pre-open rule keeps only candidates captured before the open and then takes the side's first. The history takes the side's first, as before. The input digest binds both capture times and both candidate lists |
| R3, identity | The empty-book diagnostic uses the formation's own sectors. A code already held under any identity is never chosen or filled again (in `choose()`, the equal-weight filter and `fund()`), so a reassigned code cannot open a second position on one price series |
| R4, vintages | The history always uses the first-appearance vintage (`HISTORY_VINTAGE`); the config's vintage governs the forward sessions only |
| R5, stress path | `weekly()` gives no matched return after a missing or nonpositive matched wealth; the week is a matched failure, never a division. `reading()` verifies the doubled-cost matched path on its own: its queue at the cutoff, its unresolved weeks and its minimum matched wealth. If any fails, `stress_advantage_vs_matched` is withheld and `stress_vs_matched` fails |
| R6, provisional marks | At a close without an executable open, a provisional holding keeps its mark; it is restored only with an open |

## Item 5: ruled on 19 Dec, built in 1.0.4

ChatGPT defined two vetoes on 19 Dec: the scenario matrix (Primary D1/D1, Optimistic D0/D0, Pessimistic D2/D2, and Adverse veto C-3 D2 against C-2 D0, each against C-3's matched book) and the material corporate-action discrepancy. Each scenario is a full independent replay that must meet the primary thresholds; the doubled-cost tests apply to D1 only. Both vetoes are to be recorded in a dated, hash-pinned config amendment before 8 Jan 2027. That work is a separate version, 1.0.4, so that this one stays reviewable.

## Tests

- **`tests/test_portfolio_evidence_v103.py`** (new, 29 tests) covers each item: C-2 places and selection slots by issuer, the frozen-session re-rank, the calendar guard (unit and main), the look-ahead invariance, target capture times (unit, SQL and both vintages), the session maps, and the queue at the cutoff.
- **Mutations:** every guard was mutated, and all mutations are killed.
- **Existing suites:** all pass, including both reviewer files.
