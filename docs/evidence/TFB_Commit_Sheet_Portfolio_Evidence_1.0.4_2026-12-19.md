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

## Not changed

- No forward activation; the calendar guard still refuses until the 2029 NYSE calendar is published.
- No live system, workflow, schedule or Render setting.
- No real-money action.
