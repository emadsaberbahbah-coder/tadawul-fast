# Commit sheet: sheets_backoff 1.1.0 [READ-RETRY]

Sunday 6 December 2026, Riyadh. Owner request of 10:48: build the five improvements of the morning review; this is
improvement 4, "retry the workbook-busy answer when a job opens the workbook".

## What was wrong

Daily Plan run 47608022196 (6 Dec 2026, 04:24 UTC) ended at its first call:

    ERROR: cannot open workbook: APIError [409]

Opening the workbook is one read: gspread's `open_by_key` sends a GET for the spreadsheet's metadata. Google Sheets
answered 409 (status ABORTED), its "another request is changing the workbook right now" answer. The request was not
carried out, and the same request a few seconds later normally succeeds. The run did not try again, so the plan was
not cut or refreshed on that slot.

The shared client (`scripts/sheets_backoff.py` 1.0.0) already waited out the per-minute quota (HTTP 429) on every
request. Every other answer, 409 and the passing server faults (500, 502, 503, 504) included, was raised at once.
`scripts/sheets_quota.call` around the open covered the quota answer only.

## What changed

`scripts/sheets_backoff.py` 1.1.0, used by `run_calendar_sync._open_book` and so by the 28 scripts that open the
workbook through it:

- A READ (an HTTP GET) that meets 409 or a passing server fault is sent again after 15 s, 30 s, then 60 s (each plus
  up to 10 s of jitter): at most three more tries, then the answer is raised as before.
- A WRITE (POST, PUT, PATCH, DELETE) is never sent again on anything but the quota answer: a write that met a
  conflict or a server fault may have been applied, so repeating it could apply it twice.
- The quota answer keeps its own count and its 1.0.0 waits (65 s x 3, plus up to 20 s of jitter), on reads and
  writes alike. A request that meets both kinds of answer is counted separately for each.
- 400, 401, 403, 404 and every other answer are raised at once, as in 1.0.0.
- New pure helpers: `read_retry_on`, `is_conflict`, `is_read`, `read_wait`.

The longest added wait is about 135 s for one read, only when Google keeps answering 409 or 5xx.

## Switch and rollback

- `TFB_SHEETS_READ_RETRY` = `on` (default) | `off` (= 1.0.0 exactly). A repository variable; no Render change. Codex P2
  on #1195: the variable reaches a script only through its workflow's env, so the 27 workflows that run a script
  opening the workbook through `_open_book` now pass it in their top-level `env:` (a test checks every one). Three
  older tests that list a workflow's variables accept the shared client's switch.
- `TFB_SHEETS_BACKOFF = off` still turns the whole shared client off, as before.
- Rollback: set `TFB_SHEETS_READ_RETRY` to `off`, or revert this commit.

## Verification

- New tests: `tests/test_sheets_backoff_v110_read_retry.py`, 26 tests, no network (the gspread request is scripted).
  They cover: the open retried after a 409; each of 409/500/502/503/504 on a read tried three more times, then
  raised; a write never repeated on 409/500/503; other answers on a read raised at once; the method given by name;
  quota and conflict answers mixed in one request; the off switch; the pure helpers; the version, manifest and CI pins.
- Hand mutants: 23 of 23 caught (one survived the first pass, the 409 found from the response code alone; a test was
  added for it).
- Existing tests: `tests/test_sheets_quota_client.py` and `tests/test_sheets_quota.py` pass unchanged except the
  version pin; `tests/test_verify_manifest_pins.py` passes.
- Pins moved: `verify_deployment` to 1.1.0; one test pin to 1.1.0; the new test file added to `ci.yml`.

## Limits

- A read that keeps meeting 409 for more than about two minutes still fails the run, as before; the next slot tries
  again.
- This covers requests made through the shared client. A script that builds its own gspread client without
  `_open_book` does not get the retry.
