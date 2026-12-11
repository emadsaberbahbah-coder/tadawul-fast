# Commit sheet: a slot with nothing to release ends green, and the log says why a release failed (release_decision_feed 1.5.0, 11 Dec 2026)

Development item D5 of the 11 December review, first part. Merging is the owner's.

## Why

Of the 61 release runs of 1 to 10 December, 11 ended red.

| Runs | Trigger | Reason | Is it a fault? |
|---|---|---|---|
| 3 | schedule | `newer_run`: the key was already owned by a newer run | no |
| 3 | schedule | `release_window_consumed`: the run's one release window was already used | no |
| 3 | dispatch | not accepted, `cockpit_run_stamps_missing` | yes |
| 1 | dispatch | not accepted, `decision_findings_present` | yes |
| 1 | dispatch | not accepted, `coverage_failed` | yes |

A red run that is no fault hides the red run that is one.

For the five real failures the log gave the audits' exit codes and a blocker word. The finding that failed was nested in an uploaded file.

## What changes

**`scripts/release_decision_feed.py` 1.4.4 -> 1.5.0.**

1. On a scheduled slot, the two refusals above end exit 0. The outcome is `stepped_aside` (a newer run owns the key) or `nothing_to_release` (the window was used). The result keeps `prior_class: refused` and the reason, carries `stepped_aside: true`, and one `::notice::` line says it in words. Nothing is read further, audited or written, exactly as before.
2. A dispatched run keeps exit 3: the owner asked for a release and did not get it. Every other refusal keeps exit 3 on every event.
3. When the verdict has failing decision findings, the log prints `[RELEASE-DIAG] failing decision findings: CODE@surface, ...` and the result carries them under `failing_findings`.
4. When the coverage audit failed pages, the log prints `[RELEASE-DIAG] coverage failures: Page: first failure line (+N more); ...` from the audit's public form, which names no holding. The result carries them under `coverage_failures`.
5. A verdict with neither prints and carries exactly what 1.4.4 did.

Switch: `TFB_RELEASE_STEP_ASIDE`, default on, mapped in the release step. `0` restores exit 3 on the slot.

**`.github/workflows/release_decision_feed.yml` 1.5.0.** The header entry and the one env line. No step, slot or gate changes.

No gate, rule, audit, value or slot changes. Sweep and kill are untouched.

Pins moved, no assertion weakened: `scripts/verify_deployment.py`, `tests/test_release_decision_feed.py`, `tests/test_release_render_hold.py` (version, and the base comparison names the second env line), `tests/test_decision_audit_read_retry.py`.

## Not in this change

The digest that carries the action page's orders (the second part of D5) is its own change.

## Tests

`tests/test_release_step_aside.py`: 16 functions, 33 cases, on the harness of the release tests. They cover the rule's matrix (reason, event, switch), both neutral outcomes with nothing written, audited or probed, a dispatched run, the switch off, every other refusal, a normal release on the slot, sweep, the notice, both diagnostic lines (the coverage line without a holding), the bound on the coverage line, and a verdict with nothing to say.

Undoing each part, 31 ways, fails a test each time. Every suite that touches the release script: 218 passed, 10 skipped.

## Read-back after merge

A scheduled slot that has nothing to do ends green with:

`::notice::[RELEASE v1.5.0] no release this slot: a newer run owns the decision feed (newer_run). Nothing was audited or written.`

A release that is not accepted prints one or both `[RELEASE-DIAG]` lines above its outcome line.

## For the owner

1. Merge. Nothing to set, nothing to deploy.
2. Rollback of the step-aside alone: repository variable `TFB_RELEASE_STEP_ASIDE` = `0`.
