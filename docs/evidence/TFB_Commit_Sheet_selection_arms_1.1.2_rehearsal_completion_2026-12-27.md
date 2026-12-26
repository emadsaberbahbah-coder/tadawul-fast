# Commit sheet: selection_arms 1.1.2, and that its pass held, in another row (27 December 2026)

## Why
Since 1.1.1 a rehearsal whose two second passes found their records writes a pass and that pass's commit row, reads the commit back, and stops if it does not say what the load's own answer said. The pass and the commit are in the store before that last check. ChatGPT's review of the freeze tool (ebb87771, P1-2) changed one word of the stored commit at a time (the job, that job's end, the clock of the read-back): the rehearsal ended red, and the freeze took its rows. A reader of the two tables cannot know what the load's answer said. The ruling takes "a durable acknowledgment written after successful validation, binding the exact pass and commit details".

This is the producer's half, on main by itself, as 1.1.1 was, so that the rehearsals before the entry of 28 December leave it themselves. The freeze tool reads it in #1366.

## What changes
`scripts/selection_arms.py` 1.1.1 -> 1.1.2, `--rehearse` only. When every check of `keep_pass()` has held, and as the last thing that a rehearsal writes, `complete()` writes one row to `selection_arms_rehearsal_completions` (a new table, partitioned by formation, append-only):

| column | what |
|---|---|
| `run`, `formation`, `made_at` | the row's own id, the rehearsed week, and the runner's clock read anew after the last check |
| `pass_run`, `pass_sha256` | the pass, by id and digest |
| `pass_job_id`, `pass_ended_at`, `pass_read_at` | the words of the pass's commit row, as it was read back and held against the load's own answer |
| `run_id`, `code_commit`, `script_version` | whose run it was |
| `payload_sha256` | the SHA-256 of `completion_text()`: the canonical text of all the above but `run`, `made_at` and the version |

It is read back: exactly one row of that id or of that pass, with the same words, digest and clock. Its clock and its load's end, by BigQuery's word, must lie before the entry open; the reading that confirms it may end later. Only then does the step say "REHEARSAL PASSED".

A completion that is stored and not read back, because the store does not answer, leaves the step red and the row there. The row is still true: it was written after the pass had held every check.

## What does not change
A week's record, its verdict, the pass and its commit row are as in 1.1.1; the real tables, `--record`, `--reconcile`, the measurement and the registry are untouched. No row is written for a rehearsal of an earlier run: the one of 26 December has none, and none is made for it.

## Tests
`tests/test_selection_arms_record.py`, section R10: 24 cases. 15 deliberate faults, all caught. The suites of the selection arms: 277 passed.

## Rollback
Revert the commit. The table may stay; nothing reads it until the freeze tool does.
