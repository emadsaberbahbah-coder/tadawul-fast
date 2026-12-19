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

## Review of 98d98010 (ChatGPT): HOLD R1–R4, fixed

The reviewer's file `tests/test_portfolio_evidence_review_98d98010.py` (SHA-256 `8a7cd4ca91dbf08810d1b0b9a6b73933b5c526d77ed6832e58c2ab782e7dea0c`) is added unchanged. It had 17 failures and 10 passes; all 27 now pass. Removing the cap also required one adaptation, which the reviewer approved: the regex of the 1570df7b `_target()` adapter no longer expects a `LIMIT`. Its assertions are unchanged.

| Ruling | Fix |
|---|---|
| R1, issuer continuity | `simulate()` takes the effective-dated episodes in the forward period. Each day, before anything else, a holding whose code now belongs to another issuer moves to state `identity`. It keeps its last mark, and no price, dividend, corporate action, restoration or exit of the new owner reaches it (counted in `identity_withheld`). A pick whose code changed hands between the formation and the execution open is not filled (counted in `identity_unfilled`) |
| R2, no cap | The candidate lists carry no `LIMIT`, so no truncation can act before the availability filter |
| R3, every arm | `issuer_aliases()` gives one representative per verified issuer: the latest capture, then the higher upside, then the code. The champion and equal-weight lists use it, including after a frozen reload, so an alias neither takes a place nor a budget share |
| R4, the window | The terminal cutoff is the fixed formation calendar's 105th close, never the marks that happen to be present, and each arm's weeks stop there. C-3 must hold every mark of the window, with a complete, finite and positive matched wealth, at each cost level, and C-2 must hold every mark at both levels. Otherwise the comparisons that lean on the gap are withheld and the new check `evidence_complete` fails. A gap in the matched record after the cutoff changes nothing |

## Review of ed5ef6d9 (ChatGPT): HOLD R1–R4, fixed

The reviewer's file `tests/test_portfolio_evidence_review_ed5ef6d9.py` (SHA-256 `289bff57c30767daf09e50874edfb8b5c3a842c544aaac059a49d1dbb74b3bae`) is added unchanged. It had 15 failures and 9 passes; all 24 now pass, and no fixture adaptation was needed.

| Ruling | Fix |
|---|---|
| R1, frozen identity | Superseded by the next review (below): ownership now has its own frozen store |
| R2, membership clocks | `member_line()` adds `recorded_at` and `known_at` in UTC microseconds, so the same instant in another offset verifies and a one-microsecond change stops the read |
| R3, every day | Each period records `session_dates`: the exchange sessions from its first formation close to its end. At a complete window, C-3 at each cost level must value exactly those sessions through the cutoff, in order and once each; otherwise `evidence_complete` fails and the dependent comparisons are withheld. An empty cost path is reported as missing, never a crash |
| R4, shadow | The C-2 shadow selection calls `fund(count=False)` and never touches the book's counters |

## Review of e28b567d (ChatGPT): HOLD R1–R2, fixed

The reviewer's file `tests/test_portfolio_evidence_review_e28b567d.py` (SHA-256 `b52f8fb5103dce32e1128de00df39711c3655444f0c168b8e65e45a1fc971441` as delivered) had 8 failures and 8 passes. All 16 now pass.

The reviewer approved one plumbing adaptation, which is made in three places: its `_run()` and the ed5ef6d9 replay pass the separate ownership store, and the 1570df7b `_compute()` helper gains an optional `owners` argument whose default changes nothing. All assertions are unchanged.

| Ruling | Fix |
|---|---|
| R1, ownership without look-ahead | Bars no longer carry identity. A new append-only table, `portfolio_evidence_ownership` (symbol, date, issuer, issuer_basis; not yet created), freezes at first sight the owner of every code of the forward universe on every forward session, whether or not that session has a price. Continuity reads exactly that session's frozen owner, with no carry-over and no dependence on any later bar. The current episodes are read only for sessions not yet frozen. A frozen owner row without an issuer stops the run. Missing-price sessions stay missing in the price series, and an unchanged issuer still gets the registered missing-price haircut |
| R2, summary | `summary()` shows an unavailable stress result as "unavailable" instead of failing to format it |

## Review of 4616d91d (ChatGPT): HOLD R1–R2, fixed

The reviewer's file `tests/test_portfolio_evidence_review_4616d91d.py` (SHA-256 `278c876d09d7929b7e97428d5e8ff391b08cc0071d68015658d1cf3ac1dc6466`) is added unchanged. It had 10 failures and 5 passes; all 15 now pass.

As approved, plumbing alone carries the new receipts through the earlier adapters, never resealing: the e28b567d `_run()`, the 1570df7b `_compute()` (optional `receipts`), the ed5ef6d9 replay, and the frozen replays in 1570df7b, 98d98010 and the original suite. All assertions are unchanged.

| Ruling | Fix |
|---|---|
| R1, ownership before membership | `verify_owners()` runs first in `compute()`. A session frozen now takes each code's issuer from that session's frozen owner where one exists, so a later mapping cannot re-own a code whose owner was frozen before its membership. Ranking follows |
| R2, ownership publication | `write()` loads the owners and then their receipt (`portfolio_evidence_ownership_runs`: run, count, digest, coverage, codes) before any membership, session, bar or event row. A reader stops on any of the following: a batch that differs from its receipt; rows without a receipt; a receipt written twice; a code frozen twice for a session; a gap in the rectangle of codes over every forward session up to the last one covered; or a frozen member whose issuer lacks, or conflicts with, its session's owner. New sessions and newly introduced codes still extend the coverage |

## Review of 6740c651 (ChatGPT): HOLD R2.1–R2.2, fixed

The reviewer's file `tests/test_portfolio_evidence_review_6740c651.py` (SHA-256 `313c58895269829fe9f3da94dc4ddb175b513c48bee56a5e50828b48bb6d6a9f`) is added unchanged. It had 11 failures and 5 passes; all 16 now pass. The reviewer also attached a reference patch. The equivalent was implemented independently here; the patch was not applied.

| Ruling | Fix |
|---|---|
| R2.1, coverage | New owners cover the union of the actual member codes, including the benchmark when it is itself a call, and every code already owned. A retry after an interruption, or a code no longer listed, therefore cannot open a gap. A calendar read that ends before the frozen coverage stops the run. `verify_owners()` also checks each receipt's distinct-code count |
| R2.2, read-back | `write()` reads this run's ownership batch and receipt back by run (`WHERE recorded_run = …`, run id validated) and checks the exact count, the digest, every row's run and every receipt field. Only then does it publish membership, sessions, bars, events or the books. A failed read stops the run with its type only |

## Item 5: ruled on 19 Dec, built in 1.0.4

ChatGPT defined two vetoes on 19 Dec: the scenario matrix (Primary D1/D1, Optimistic D0/D0, Pessimistic D2/D2, and Adverse veto C-3 D2 against C-2 D0, each against C-3's matched book) and the material corporate-action discrepancy. Each scenario is a full independent replay that must meet the primary thresholds; the doubled-cost tests apply to D1 only. Both vetoes are to be recorded in a dated, hash-pinned config amendment before 8 Jan 2027. That work is a separate version, 1.0.4, so that this one stays reviewable.

## Tests

- **`tests/test_portfolio_evidence_v103.py`** (new, 47 tests) covers each item: C-2 places and selection slots by issuer, the frozen-session re-rank, the calendar guard (unit and main), the look-ahead invariance, target capture times (unit, SQL and both vintages), the session maps, and the queue at the cutoff.
- **Mutations:** every guard was mutated, and all mutations are killed.
- **Existing suites:** all pass, including the seven reviewer files.
