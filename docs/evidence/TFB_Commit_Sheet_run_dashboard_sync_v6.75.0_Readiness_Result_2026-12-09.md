# Commit sheet: the sync result says whether the readiness keys were committed (run_dashboard_sync 6.75.0, 9 Dec 2026)

This is the last item of the accepted small-fix list. Built under the owner's standing instruction to go ahead with the recommended step. Merging is the owner's.

## Why

The readiness write is fail-open. It runs last in the sync, after the pages are written, and a failure in it never changes the run's exit code. That is by design: the pages are good either way.

The cost showed on 8 and 9 December. Three syncs in a row ended with their readiness keys not written. The cockpit was never asked to render those runs, the final audit vetoed each one and no decision feed could be released. 6.74.0 fixed the cause that morning: the write is now tried again on a busy workbook.

One gap was left. A run whose keys were not written produced the same report as a run whose keys were. The only sign was an annotation in the log. Nothing a reader, an audit or a later tool could pick up from the run's own result.

## What was read first

Read in the code and in the log of the clean sync of 9 Dec (run 48289361760), before anything was changed.

- `_write_upstream_verdict` returned nothing on every path.
- The run's result is the report that `--json-out` writes: `{"summary": ..., "results": [...]}`. The workflow names it `sync_runner_<group>_<market|portfolio>_<run>_<attempt>.json` and uploads it with the leg's logs.
- The inline recovery reads only `results` from that report. Nothing reads `summary` by its keys.
- The handshake and Release After Sync do not read the report at all. They read the key block of the workbook.
- A healthy leg prints `[UPSTREAM-VERDICT v6.74.0] upstream=EXECUTABLE | ...`, then the capacity line, then `SYNC DONE | ...`.

## What changes

`scripts/run_dashboard_sync.py` 6.75.0:

1. **The writer says what happened.** `_write_upstream_verdict` returns one of three values.

   | Value | Meaning |
   |---|---|
   | `True` | every readiness key of this run was written |
   | `False` | the write was tried and a key is not known to be written |
   | `None` | the writer did not run |

   The readiness keys of a run are one `TFB Feed <page>` key for each required page among its results, and `TFB Upstream Feed Diagnostic`.

   `False` covers four cases: the key block was never read, a write failed, the layout self-check refused the write, or a key had no free slot in the block. `None` covers a gate that is off and a run with no Sheets service.

   The final feed key, `TFB Decision Feed`, is not a readiness key. A final veto that is kept, as it must be, does not make the result `False`. Nor does a failed page: its key is written and says so. The value is about the write, not the verdict.

2. **The report carries it.** `summary.readiness_committed` is `true` or `false` when the writer ran. When it did not run, the key is absent and the report has exactly the keys 6.74.0 wrote.

3. **One log line says it**, after the capacity line and before `SYNC DONE`:

   `[UPSTREAM-VERDICT v6.75.0] readiness_committed=true | run=<run id>`

   It is an INFO line for `true` and a WARNING line for `false`. No line is printed when the writer did not run. `SYNC DONE` is unchanged, so the workflow's own reading of it is too.

4. **The one-attempt unit lists what it could not place.** `_write_upstream_verdict_once` takes an optional list and adds the readiness keys that found no free slot. Each attempt is judged on its own: a key missed on a failed attempt and placed on the next one counts as written. The unit's own return value is 6.74.0's.

## What does not change

- Nothing is read or written that 6.74.0 did not read or write. A test pins the same three calls on a clean run.
- No annotation is added or changed. The `::error::` line for keys that were not written is 6.74.0's.
- The exit code is read from the page results alone, as before. A `false` here does not turn a run red.
- No gate, wait, retry or variable. No workflow file changes apart from the test lane in `ci.yml`.
- No function was removed. One was added (`_readiness_line`).

The log tags carry the script version, so `[UPSTREAM-VERDICT v6.74.0]`, `[STATUS-STAMP v6.74.0]` and `[STAMP-REPAIR v6.74.0]` now read `v6.75.0`, as with every version of the script. The export audit reads the version out of the stamp tag, whatever it is, to say which sync wrote a page; after the next sync it reads 6.75.0.

## A proposal, not built

The field is for reading, by a person or an audit. It is not what would have saved the 30 minutes the handshake waited on each of the three red runs.

The handshake reads the key block itself on every poll. It could end at its first poll when the block does not name this run, as Release After Sync already does with `gm_feed_not_this_run`. That needs no new field. It does change how long the final job waits and when the final audit runs, so it is a decision for the owner and a separate change.

## Tests

- `tests/test_sync_readiness_committed.py`: 21 test functions, 22 cases, on a synthetic workbook. It runs in the lean lane (`ci.yml` 1.1.155).
  - a clean write, a write that heals on a retry, and all four pages of a run: `True`;
  - a key block never read, a write that never lands, a non-transient fault, a refused layout: `False`;
  - a page key or the diagnostic with no free slot: `False`, the other keys still written, the unit names the key;
  - a key missed on a failed attempt and placed on the next: `True`;
  - gate off, no writer, no service: `None`, and nothing read;
  - a kept final veto and a failed page: still `True`;
  - the real main flow, with only the outside clients replaced: the report and the log line for `True`, `False`, a writer that did not run and a writer that crashes; the exit code stays 0 in all four.
- The 6.74.0 suite passes unchanged apart from its version pins: `tests/test_sync_verdict_retry.py` (42 cases).
- `scripts/harness_w1a6.py --deterministic`: 94 of 94.
- Every test file that touches the sync script: 1,758 passed. The whole suite: 9,592 passed, with one failure that is the build sandbox's own (a library one patch version behind the pin; the pinned CI lane passes it).
- Version pins moved to 6.75.0 in six older sync suites and in `scripts/verify_deployment.py`.

### Mutation run

20 changes were made to the new code, one at a time. Each one failed at least one test.

| Area | Mutants | Killed |
|---|---|---|
| what the writer returns on each path | 7 | 7 |
| the keys the unit could not place | 5 | 5 |
| the summary key and the log line | 4 | 4 |
| the main flow (value kept, crash, line logged) | 3 | 3 |
| the unit's own return | 1 | 1 |

Two mutants survived the first pass. One showed a missing case: the unit called without the list on a block with no slot for the diagnostic. The other showed that the first test of the main flow only read the source. It now runs the real main flow.

## For the owner

1. Merge the pull request. Nothing else is needed and no variable changes.
2. Read-back after the next sync: each leg's log should carry `readiness_committed=true | run=<that run>`, and the leg's report the same under `summary`.
3. Rollback: `git revert`.
