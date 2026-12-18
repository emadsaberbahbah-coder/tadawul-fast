# Commit sheet — sel_q4_seal 1.0.0 (18 Dec 2026)

## 1.0.4 and chain_dispatch 1.2.0 — R17, chaining after watchdog syncs

**Why.** ChatGPT ruled on registration (on 369453f1) that the sealer should be chained, with one correction. The problem it solves: a sync that the watchdog starts runs with the workflow token, so it raises no `workflow_run` event. Without a chain:
- the sealer would not capture after that sync;
- its 11:47 UTC backstop falls inside the morning sync, so it refuses too;
- that evening's formation would be `MISSING`.

**What changes.**

- **chain_dispatch 1.2.0.** The `daily_sync.yml` chain now also dispatches `sel_q4_seal.yml` with:
  - `write=true`, still gated by `TFB_SEL_Q4_SEAL` and `TFB_SEL_Q4_SEAL_WRITE`;
  - this run's `run_id`;
  - `run_attempt`. The new placeholder `{run_attempt}` is filled from `GITHUB_RUN_ATTEMPT`. Without an attempt, nothing is started.

  The sealer leaves `NOT_CHAINED`. The other dispatches are unchanged.
- **sel_q4_seal 1.0.4** adds `--after-run` and `--after-attempt`. A chained run first waits, up to `AFTER_RUN_WAIT_S` (30 min, polling every 20 s), for that exact run and attempt to complete. Only the run's record is read while it waits. It refuses the capture without reading the page when:
  - a later attempt exists (`UPSTREAM_ATTEMPT_SUPERSEDED`);
  - the run is another workflow (`UPSTREAM_NOT_THE_SYNC`);
  - the attempt cannot be read (`UPSTREAM_ATTEMPT_UNKNOWN`);
  - the run is still incomplete at the end of the wait (`UPSTREAM_NOT_COMPLETE`).

  The seals that are due still run.
- **Workflow 1.1.0.**
  - It takes the dispatch inputs `run_id` and `run_attempt`. They reach the shell only through the environment.
  - The weekday backstop gains 10:47 UTC. That is 05:47 New York in winter and 06:47 in summer, before the 07:30 cutoff in both seasons; the old 11:47 slot is already past the cutoff in summer.
- **Unchanged:** the cutoff, the deadlines and the protocol.

**ChatGPT's HOLD on f9ed2deb.** It found two problems and sent a failing suite, `tests/test_sel_q4_seal_review_f9ed2deb.py` (`9c09082c…`); 6 of its 8 cases failed. Its candidate patch `sel_q4_seal_f9ed2deb_candidate.patch` (`e8c093c8…`) is applied unchanged:

- **Due seals come first.** A chained run waits only while the capture window is open. Example: a chained run at 09:00 New York no longer waits until the open and records `LATE`.
- **A GitHub outage cannot stop a seal.** A failed status request becomes `UPSTREAM_UNAVAILABLE`: the run exits 1, but the seals that are due still run.
- **The wait has a hard deadline:** the earlier of 30 minutes and the cutoff. Network time counts: a "completed" answer that arrives after the deadline cannot authorize a capture.
- **When the window is already closed,** the seals run first and the upstream run is only reported afterwards.

**Tests.** Ten new R17 cases in `tests/test_sel_q4_seal.py`, the updated `test_chain_dispatch` cases K2, K6 and K7, and ChatGPT's suite, which is now in CI. All 182 tests pass.

## chain_dispatch 1.1.1 — table only

CI's chain test K1 needs every workflow that follows an upstream by `workflow_run` to be listed. It must sit either in `CHAIN` or in `NOT_CHAINED`, with a reason.

`sel_q4_seal.yml` follows the sync, so it now sits in `NOT_CHAINED`:
- it is off until the trial is registered;
- its own weekday slots run it;
- the registration PR decides whether a sync started by the watchdog should also start it.

Nothing that `chain_dispatch` dispatches changes. The pin and the test move to 1.1.1.

## 1.0.3 — ChatGPT's candidate patch on 93c95f45 (R13–R16)

ChatGPT reviewed 93c95f45 and returned HOLD with a third suite, `tests/test_sel_q4_seal_review_93c95f45.py` (SHA-256 `8d1a559b…`). On 1.0.2, 16 of its 23 cases failed.

ChatGPT also supplied a candidate patch, `sel_q4_seal_93c95f45_candidate.patch` (SHA-256 `dbef64bf…`). It is applied exactly as written with `git apply`; the only other changes are the version, the pin, CI and these notes. All four suites pass: 151 tests.

- **R13: which writer counts.**
  - Writers are ordered by their exact end time, which is never rounded.
  - A `_Status` stamp is written in whole seconds. A writer that ended within the stamp's second therefore counts as before the stamp.
  - The stamp must also fall inside the writer's own report interval (summary start to end).
  - Every report must lie inside the run attempt. This is checked at the live adapter, so a stale recovery report cannot qualify.
- **R14: the seal's capture.**
  - A seal's capture is verified through its exact capture row: one row, complete, the same mode, and the same manifest and page digests.
  - It is also verified through its stored rows.
  - `--verify-all` now also covers seals without members, such as INVALID days.
- **R15: commit order.**
  - Membership and seal commits must come after the cutoff.
  - Membership must commit before the open and before the seal.
  - The membership commit times are bound into the seal manifest.
- **R16: `LATE_COMMIT` evidence.**
  - Each detail carries its own evidence digest.
  - Its commit time must be at or after the deadline, and must equal BigQuery's own record.
  - A null time marks a commit that could not be verified.

## 1.0.2 — ChatGPT's HOLD on b712b538 (R8–R12)

ChatGPT's second suite, `tests/test_sel_q4_seal_review_b712b538.py`, is added byte for byte (SHA-256 `78f58d96…`). On 1.0.1, 22 of its 27 cases failed; on 1.0.2 all 27 pass. The three suites together give 128 passing tests.

- **R8. The page must be the final writer's payload.** The writer results come from the run's own artifacts.
  - Main artifact: only `sync_runner_<group>_<kind>_<run>_<attempt>.json` for this run and this attempt.
  - Recovery artifact: its `sync_runner_receipt.json` reports.
  - The final applicable writer is the latest one that ended at or before the `_Status` stamp. It must have succeeded and written the page's rows, and its receipt must match the page.
  - Each of these refuses the read:
    - a writer that ended after the stamp;
    - equal end times;
    - an unknown attempt;
    - an unreadable report;
    - an artifact of another run;
    - an artifact listing shorter than its own total (pages are followed).
- **R9.** The capture row must read back exactly once, equal to what was written. A capture id that appears twice stops the run.
- **R10.**
  - A commit before its own read is impossible, and stops the run.
  - If a capture would be eligible but its commit time cannot be proven, the seal stops. It does not let another capture decide.
  - A proven late commit simply leaves that capture out.
- **R11.** A `LATE_COMMIT` record must read back once. Every run checks it against the seal it names: date, mode, the seal's manifest digest and its deadline. The log shows the effective status as LATE.
- **R12.** The registration check now runs before any table is touched.
- **Checks on every run, and `--verify-all`.**
  - Every run reads back the membership of the latest 10 seals and recomputes the captured page of the latest 2.
  - `--verify-all` (also a workflow dispatch input) does this for every seal, then stops. This is the full check before a preflight day is relied on.

## 1.0.1 — ChatGPT's HOLD on f5fcb4fc (R1–R7)

ChatGPT's review suite `tests/test_sel_q4_seal_review_f5fcb4fc.py` (byte for byte, SHA-256 `a4e6a660…`) had 38 of 41 cases failing on 1.0.0. On 1.0.1 all 41 pass, with the 58 cases of `tests/test_sel_q4_seal.py`.

- **R1, publication identity.**
  - The GitHub run record must be the exact run named by `run=` (its id).
  - The `_Status` time must fall inside that attempt (run start ≤ stamp ≤ run end), and the run must have ended before the read began.
  - The status must be exactly OK or SUCCESS.
  - `data=` and `acquisition=` must be the whole token COMPLETE.
  - An impossible date is a refusal.
- **R2, the page is the run's own payload.**
  - The page's typed digest must equal a `written_payload_sha256` of that run's own Global_Markets write receipt, with the same rows and width. The receipt is read from the sync's `--json-out` report in its artifact (`tadawul-sync-logs-<run>-global-markets` or `page-refresh-<run>-global-markets`).
  - An unchanged stamp no longer skips a read.
  - The same page again is kept as a `repeat` row, with no rows stored.
  - A changed page under the same stamp is recorded as `PAGE_CHANGED_AFTER_CAPTURE`, and the first capture is never replaced.
- **R3, commit times.**
  - Commit times come from BigQuery's own job end times.
  - If the membership committed at or after the open, the seal is LATE.
  - A seal committed at or after the open gets a persisted `LATE_COMMIT` row in the new table `selq4_discrepancies`. This holds even when the acknowledgment was lost. Readers treat such a seal as LATE.
- **R4, stored rows checked against themselves.**
  - Every capture and seal row's columns are copied from its digest-checked manifest and compared on every read.
  - The seal is read back as exactly one row equal to what was written.
  - Every run audits all seal rows of the mode (one per seal id) and reads back the latest seals' membership. Any mismatch stops the run.
- **R5, trial activation.**
  - Trial activation is disabled in this build: a `registration.json` stops the run.
  - Seals take only captures of their own mode.
  - The registration receipt table is gone. The registering change will add trial mode together with the readiness manifest and the scoring and action-policy identity.
- **R6, duplicate identities.** A US identity given twice is compared on every trial input before any exclusion: class, currency, price, scores, action, sector, refresh stamp and scoring version.
- **R7, exact ordering and age counts.**
  - The size diagnostic orders exact decimals without arithmetic, so no 28-digit rounding.
  - Stale and missing stamps are now also counted for the matched control M.

The workflow no longer asks for `pull-requests: read`.

## What this adds

- `scripts/sel_q4_seal.py` 1.0.0: the formation sealer of trial SEL-Q4-LR-01 (C-4, "Q4 low-risk").
- `.github/workflows/sel_q4_seal.yml` 1.0.0.
- `config/sel_q4_lr_01/TFB_SEL_Q4_LR_01_v1.0.0.json`: the trial protocol, byte for byte as ChatGPT issued it.
  - SHA-256 `d0d6972de70b7bacd5ae56ae6a76faf9f9f5c6765c5afa62b3bddc6a293b67a7`.
  - The script checks this digest on every run.
- `config/sel_q4_lr_01/verify_sel_q4_lr_01.py`: ChatGPT's offline numeric verifier, byte for byte.
  - SHA-256 `04d4fd9a9fe40b40b6cba52f6f8d6fa060561a782d276c7715b13e3981507248`.
  - It passes on the protocol: the calendar, the pricing examples, and all four looks' schedules and bootstrap hashes.
- `tests/test_sel_q4_seal.py`: 58 tests in 1.0.1, all offline with fakes, plus ChatGPT's 41-case review suite.
- CI 1.1.191 runs the four suites.
- `verify_deployment` pins `sel_q4_seal` 1.0.3.

**This merge does not register the trial.** It adds no `registration.json` and no formation-readiness manifest. Under the protocol (`activation.registration_event`), an unarmed code-only merge is not registration.

## Why

This is step 1b of ChatGPT's build order of 18 Dec: "a separate C-4 formation sealer".

The trial compares three things over 20 sessions:
- the INVEST calls;
- the whole fourth overall-score quintile inside the two lowest risk quintiles (Q);
- a low-risk control matched to Q's sector and risk-decile mix (M).

That comparison means something only if each day's groups come from the page as published, are fixed before the next open, and are never rebuilt later.

## How a formation is sealed

### 1. Capture

A capture runs while formation t's window is open: from close(t) to 07:30 New York on t+1. Each read follows this order: `_Status`, page, page, `_Status`.

A read is kept only when all of these hold:
- The `_Status` row for Global_Markets is a single row.
- It has status OK or SUCCESS, `data=COMPLETE`, `acquisition=COMPLETE`, and a single numeric `run=` token.
- Its time carries an offset.
- Its rows, its acquired denominator and the page's symbol rows are equal.
- Its columns equal the header width.
- The run is a completed run of `daily_sync.yml` in GitHub's own record, and no sync was in progress before or after the read.
- Both page reads match, and both status reads match.
- The header holds each trial field exactly once.
- No row is wider than the header.
- No row without a symbol carries values.
- No row was stamped after the read.

A kept read is stored as it was read: every row as typed JSON. It is then read back and its digest compared. The manifest row is written last.

A refused read is recorded with its reason code.

### 2. Seal

The seal runs after the 07:30 cutoff and at least two minutes before the open of t+1.

**Choosing the capture.** It takes the latest eligible capture, following `capture.cut`:
- The source run began at or after close(t).
- The publication, the read and the storage all completed before the cutoff. "Storage completed" uses the load job's end time on BigQuery's clock.
- Captures are ordered by source completion, then read time, then run id, all descending.

**Forming the groups.** It recomputes the digest from the stored rows, then forms:
- the raw set: `.US`, EQUITY, USD, price above 0, with every exclusion counted, INVEST rows included;
- U: overall and risk scores in [0, 100];
- mid-percentile ranks, using integer cross-products at the 0.6, 0.8 and 0.4 bounds;
- arms I, Q and L;
- the matched weights M, using exact fractions that sum to 1;
- the size diagnostic.

Stale and missing row stamps are counted by arm.

**Invalid days.** A day is INVALID when any of these hold:
- an unverified action label;
- an INVEST row without a score;
- U is below 95% of the raw set;
- a duplicate security with conflicting inputs.

**Writing.** It writes one membership row per member of U and reads them back. The seal row is written last, once per day, under a deterministic job id.

**Day status.** Each day is one of:
- VALID_ACTIVE;
- VALID_INACTIVE (N = 0);
- SHORTFALL (N > 0 and Q is empty);
- INVALID;
- MISSING (no eligible capture);
- LATE (reached only after the open).

Nothing is substituted, re-sealed or replaced.

### Modes

- **Preflight.** This applies while there is no `config/sel_q4_lr_01/registration.json`. Every seal is marked preflight and counts toward nothing. The protocol (`freeze.preflight`) asks for this readiness evidence before registration.
- **Trial.** Not part of this build (1.0.1, R5): a `registration.json` stops the run. A separate reviewed change adds trial mode. With it:
  - the registering merge's `merged_at` fixes t1 (the first session whose 09:30 open is strictly after the merge) and the 240 formations;
  - a receipt is appended once;
  - the pinned readiness manifest and the scoring and action-policy identity are required;
  - trial seals read only trial captures.

## Tables

All tables are private, append only, and in the research dataset. No code path in this script truncates or deletes them.

| Table | Contents |
|---|---|
| `selq4_captures` | one row per read, complete or refused |
| `selq4_capture_rows` | a capture's rows as read |
| `selq4_membership` | one row per member of U per sealed formation |
| `selq4_seals` | one row per scheduled formation |
| `selq4_discrepancies` | later evidence about a seal (`LATE_COMMIT`), never a replacement (1.0.1) |

## What it never does

- It writes nothing to the workbook, the archive tables, `research_stock_bars`, or any live system.
- No page, gate, plan, order or count reads its tables.
- It measures no return.
- The public log prints counts, codes, times and digests, never a symbol.

## Gates (both off by default)

- Repository variable `TFB_SEL_Q4_SEAL=on` lets the sealer read.
- `TFB_SEL_Q4_SEAL_WRITE=on` lets it write.
- A manual dispatch writes only with `write=true` and the variable on.

## Triggers

- Every completed Advanced Sync: the capture.
- Every Consistency Check, hourly from the dispatcher: the seal after 07:30.
- A weekday cron backstop.

The script decides what is due. Runs queue and never cancel.

## Owner steps (after merge, when agreed)

1. Set `TFB_SEL_Q4_SEAL=on`, then `TFB_SEL_Q4_SEAL_WRITE=on` after a clean dry run:
   https://github.com/emadsaberbahbah-coder/tadawul-fast/settings/variables/actions
2. Collect several preflight days. Then a separate pull request adds `registration.json` and the formation-readiness manifest. Its merge is the registration event.

## Rollback

Set `TFB_SEL_Q4_SEAL=off`, or revert this commit. Nothing else depends on it.
