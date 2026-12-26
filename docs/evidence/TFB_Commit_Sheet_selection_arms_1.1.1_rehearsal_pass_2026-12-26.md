# Commit sheet: selection_arms 1.1.1, a rehearsal that passed says so in a row (26 December 2026)

## Why
The freeze of the operating registry takes one whole rehearsal of the selection arms as a prerequisite: the weekly reading's row, score v6's row a second later, and for each the second pass that finds the first one's record. ChatGPT's review of the freeze tool (1596cfe6, P1-2) found that the tables could not tell a whole rehearsal from an interrupted one: "With the v6 second pass interrupted the producer raised ... and never printed REHEARSAL PASSED", and the two rows were there all the same. "Require durable evidence of completion of both second passes, tied to the actual rehearsal attempt and the two recorded rows."

This is the producer's half, on main by itself so that the rehearsals before the entry of 28 December leave the evidence themselves. The freeze tool's half stays in its own request.

## What changes
`scripts/selection_arms.py` 1.1.0 -> 1.1.1, `--rehearse` only.

When both second passes have found their first one's record, and only then, `keep_pass()` writes one row to `selection_arms_rehearsal_passes` (a new table, partitioned by formation, append-only):

| column | what |
|---|---|
| `run`, `formation`, `made_at` | the pass's own id, the rehearsed week, and the runner's clock read anew after the last second pass |
| `weekly_run`, `weekly_sha256`, `v6_run`, `v6_sha256` | the two rows of `selection_arms_rehearsal_weeks` that this rehearsal wrote and found again, by id and by their text's digest |
| `repository`, `run_id`, `run_attempt`, `code_commit` | GITHUB_REPOSITORY, GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT, GITHUB_SHA |
| `payload_sha256` | the SHA-256 of `pass_text()`: the canonical text of all the above but `run` and `made_at` |
| `script_version` | selection_arms |

The row is read back whole. Its load job's id and end then go to `selection_arms_rehearsal_commits` under the pass's own `run` and digest, as a week's row has them. The clock that was read for the pass and that end, by BigQuery's word, must both lie before the entry open, and the end not more than the allowed five minutes before that clock. Only then does the step say "REHEARSAL PASSED".

It stops, says nothing of having passed and ends red when: the entry has opened; the run does not know its own repository, run, attempt and commit; one of the two rows is not a row of the open week, or carries another run or commit than this one; the pass is not read back whole; or its load is not proved before the open. A rehearsal in part, or one that an error ends, writes no pass, as it wrote none before.

## After the review of 499ec9de (HOLD: 9 of the reviewer's 13 cases failed)
P1-1, the records that were confirmed. `rehearse()` kept the two ids, and `keep_pass()` took their digests from a later reading: a row that had changed after the second passes was named with its new digest. Each second pass now hands on the reading's table, the id and the digest that it confirmed (`io.sha` beside `io.run`), and the pass names those. The last reading must hold each id exactly once, in the open week, of the expected reading, with this run's id and commit, and with a text whose digest, worked out anew, is the stored one and the confirmed one.

P1-2, the pass's own proof. The clock that is read for the commit row is the end of the read-back, and must lie before the entry open; else there is no commit row. The stored `made_at` must be the instant that was sent. The commit row takes the job and the end from the load's own answer, which must name both, and is read back: exactly one, with that digest, job, end and clock. The load's end is judged from its answer, not from the commit.

The reviewer's suite stands byte for byte in `tests/test_selection_arms_review_499ec9de.py` (sha256 a6b16b79...): 13 passed. 24 deliberate faults, 23 caught; the other one leaves the last look's digest standing when a look ends without a record, which no caller reads.

## What does not change
A week's record, its commit rows and its verdict; the real tables, which a rehearsal still cannot name; `--record`, `--reconcile` and the measurement. The registry (`config/selection_arms_v1.json`) is untouched. No switch: `TFB_SELECTION_ARMS_WRITE` is the owner's, as before, and `rehearse` is the only mode in which this code runs.

No row is written for a rehearsal of an earlier run: the pass names rows of its own run only.

## Tests
`tests/test_selection_arms_record.py`, section R9: 49 cases. A whole rehearsal leaves one pass bound to its run and to both rows, with a clock read anew and its own commit row; each rehearsal has a pass of its own pair; a rehearsal in part leaves none; one that is interrupted at the weekly reading's second pass, at score v6's first or at its second leaves its rows and no pass, and the next whole rehearsal's pass names its own pair; a second pass that does not find the first one's record; each of the four names of the run missing or blank; the clock at the open, and the pass's load ended at the open or long before its clock; a pass that is gone, doubled or changed in any bound column when it is read back; rows of another run, of another week, one row twice, a table that is not a rehearsal's; the text of a pass; and the step's word and its exit.
The fixture gives every case a run of its own, as GitHub does.

## Rollback
Revert the commit. The table may stay; nothing reads it until the freeze tool does.
