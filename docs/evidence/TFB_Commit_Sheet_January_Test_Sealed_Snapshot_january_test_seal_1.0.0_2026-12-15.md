# Commit sheet - the sealed snapshot of the January test (january_test_seal 1.0.0)

Date: 2026-12-15. Request: the owner's go-ahead of 15 Dec 2026 09:25 Riyadh for the preparation of the January test.

## What this adds

| File | What it is |
|---|---|
| `config/january_test_protocol_v1.json` | Every rule of the paper experiment, version 0.9.0, status draft. A draft can be dry-run and never seals. |
| `scripts/january_test_seal.py` 1.0.0 | Takes one capture of the inputs, decides complete or not, then ranks. |
| `.github/workflows/january_test_seal.yml` 1.0.0 | Schedules that cover the dry-run dates and both seal windows; the script decides what a run does. |
| `tests/test_january_test_seal.py` | 78 tests, invented symbols only. |
| `scripts/verify_deployment.py` | Pin `("january_test_seal", "1.0.0")`. |
| `.github/workflows/ci.yml` 1.1.167 | Runs the new test file. |

## What a capture is

1. The universe list: every US equity on the archive's latest universe snapshot.
2. The calendar: the daily bars of the protocol's calendar symbol; its last completed session is the price date.
3. For each name inside the prescreen band: its daily bars, and one fundamentals answer (type, country, currency, exchange, issuer number, market cap, consensus target, last split, and the next-fiscal-year EPS record with its analyst count).

Every answer is stored as downloaded with its request, times, status and SHA-256. Each request gets three attempts. "No data" is a valid answer; "failed" is not.

## Complete, defined before any ranking

A capture is complete when the universe list is long enough, the calendar answered, failed names are at most 1.0% of the names read, it took at most six hours, and (for a seal) the price date found is the cohort's and the capture ended before the deadline. Ranks are computed only for a complete capture. An incomplete one is still recorded, with its reason.

## Seal

| Cohort | Price date | Window (UTC) | Entry | Exit |
|---|---|---|---|---|
| 1 | 2026-12-31 | 31 Dec 21:00 to 4 Jan 12:30 | 2027-01-04 | 2027-02-01 |
| 2 | 2027-02-01 | 1 Feb 21:00 to 2 Feb 12:30 | 2027-02-02 | 2027-03-02 |

The first complete capture inside the window is the seal. A later run finds it and reads nothing. A capture that finishes while another seal has appeared is recorded as not the seal. The second cohort ranks inside the sectors of the first seal and is refused without it. A draft protocol is refused inside a window (exit 1, so the run shows red).

## Tables (BigQuery, research only, append-only)

- `jt_capture_raw`: every answer.
- `jt_capture_names`: one row a screened name: fields, first failing rule, factors, percentiles, ranks, the two marks.
- `jt_capture_attempts`: one row a capture, written last: complete or not, counts, the canonical manifest and its SHA-256.

The script has no truncate, replace or delete path; a test pins that. The loader refuses a table whose columns differ from the schema, so the columns are pinned by a test and new facts go into `extra` or the manifest.

## Privacy

The log prints counts, sector labels, times and digests. It never prints a symbol, a ranking or a selected name; a test runs a full capture and searches the log and the manifest for every symbol. The provider key never appears in an answer or an error; two tests pin that.

## What it does not do

It writes nothing to the workbook. The live system never reads these tables. No decision, gate, order, size or exit depends on it. It places no order.

## Checks

- `tests/test_january_test_seal.py`: 78 passed.
- Fourteen undo checks, each caught: the history window taken from the name's last 252 bars; a second seal allowed; ranked though incomplete; dollar volume averaged over bars present; a zero estimate treated as missing; the race check removed; fixed sectors ignored; a draft may seal; "no data" counted as failed; a 404 retried; the deadline ignored; ties by ticker only; a spike kept; a symbol in the log.
- 205 test files that read workflows, the deployment pins or the scripts folder: 4,926 passed, 31 skipped.
- Not run here: the live providers. This session cannot reach them, so the first real read is the first dry run.

## Review finding, fixed before merge

The automated review of the first commit found that the bad-price bar rule could not fire: the bar reader drops a bar whose close is missing, zero or negative, and the rule looked at the name's last 252 bars, so older bars filled the gap. The history window is now the calendar's last 252 sessions ending at the price date, and a session of that window with no bar for the name is a price error. A test pins the case the review described (299 bars, one gap 60 sessions back) and the window's two edges.

## Open until the dry run

- Whether the provider accepts the five-part fundamentals filter in one request, and under which key it returns the EPS trend (the parser reads both).
- The exchange labels the provider uses for the three US exchanges.
- Counts through the funnel on the full universe, and how long one capture takes.

These are settled from the dry runs of 16 to 19 December, then the protocol is frozen as 1.0.0 before 31 December.

## Rollback

Set the repository Variable `TFB_JT_SEAL=off`: every run reads nothing and exits 0. Or revert this commit. The three tables can stay; nothing reads them.
