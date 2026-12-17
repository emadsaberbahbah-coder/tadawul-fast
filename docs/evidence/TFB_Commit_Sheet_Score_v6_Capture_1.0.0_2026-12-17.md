# Commit sheet - scripts/score_v6_capture.py 1.0.0: the capture of each v6 formation

Date: 2026-12-17. Paper research. Built on the v6 calculation (PR #1267), which must be merged first.

## Why

The score v6 shadow protocol (v1.0.1, main 0db4a3a6) starts each of its twelve windows from one formation: the inputs of every name after the formation close, captured once and never replaced. The first formation is the close of 31 Dec 2026. ChatGPT approved the full coverage collection and set what it must record. This change is that collector and its schedule.

## What it does

| Step | Rule |
|---|---|
| When | Twice a day, at 04:17 and 10:17 UTC, after production's daily snapshot (about 03:12 UTC). Inside a window - from 16:15 New York on the formation day to 07:30 New York on the trade day - it seals, once. Before the first window it takes one dry run a day. Otherwise it reads nothing. |
| The list | Production's latest snapshot of US equities (at least 3,000 names). A name is read when its listed market value is at least 1.6 billion USD and its price at least 4 USD; the protocol's own lines (2 billion, 5 USD) are applied by the scorer to the captured values. |
| v6 inputs | Daily bars from the same reader as the January test (SPY gives the sessions) and one EODHD fundamentals answer a name, with the protocol's provider fields. |
| Prices | The close is the traded close of the formation day (a bar with a close and a volume). A session without a bar carries the last adjusted price, the registry's rule. T1 needs 253 session dates through the formation day and T2 needs 252; the name's first bar must come on or before the first of them. Dollar volume is the median of close x volume over the last 63 sessions, a session without a bar counting as zero. |
| v5 | ChatGPT's option A: production's own stored monthly score, valid for a name only if production's snapshot was taken after the formation close and before 07:30 New York on the trade day, production's scorer is the pinned 5.12.0, the row carries a score, and the row's price is the formation close within 0.5%. Matching timestamps alone is not enough. A name that fails has no v5 and stays out of the matched pool, with its reason. If the snapshot or the version fails, the whole formation's v5 is invalid and the capture is not a seal; nothing is substituted. |
| Complete | Fixed before anything is scored and independent of coverage: the list and the calendar answered, at most 1% of the names read failed after three attempts, at most 6 hours, and for a seal the formation day found is the window's and the capture ended before the deadline. A failed request is never an absent input and is never retried later. |
| Scoring | Only a complete capture is scored, by `score_v6_shadow.seal`: both books and the sizes of a first formation. The three checks run on it: one capture (records, days and protocol bound to the result), analyst targets halved, doubled, reversed and removed, and the removal of each input from 12 pooled names. A seal needs every check to pass. |
| Stored | `v6_capture_raw` (every answer as downloaded with its SHA-256, and production's row of each name read), `v6_capture_names` (one row a listed name: why it is out, its record, the scorer's detail, v5 and its reason, pool and book marks, requested shares) and `v6_capture_attempts` (written last: complete, v5 valid, sealed, counts, the canonical manifest and its SHA-256). Append only. |
| Log | Counts, times and digests. Never a symbol, a score, a ranking or a book. |

## What ChatGPT asked to be recorded before the first seal, and where it is

| Item | Where |
|---|---|
| Raw responses, payload hashes, source and capture times | `v6_capture_raw` |
| The exact v5 rows, the version and the vintage test | production's row in `v6_capture_raw`; versions, snapshot time and the reasons by count in the manifest |
| Completeness, retry and failure rules fixed in advance and independent of the 1,000 | this file and the script's header; the manifest records which applied |
| Exclusion and identity records, unmatched v5 names included | `v6_capture_names`: prescreen, status, reason, v5 reason |
| Target independence on the captured records, with the matched pool | check 2 on every formation; the manifest records the result |

## Decided here (open to ChatGPT's correction before 31 Dec)

1. The prescreen band (1.6 billion USD and 4 USD on the listed values), so that a name whose listed value lags is still read.
2. The price-vintage tolerance of 0.5%.
3. The window opens at 16:15 New York, a quarter of an hour after the close.
4. Check 1 is run on 12 pooled names a formation, chosen by a hash of the capture id and the name, because putting every name through it would take hours.

## Not here

The return engine against registry 1.0.2; the replay of production's native rows (option B), which needs a parity test before it can replace option A; the reports. No page, plan, gate or order reads anything written here.

## Tests

`tests/test_score_v6_capture.py`, 13 tests on invented names (ZV..., ZW...): the decision and the window in winter and summer, the price fields, the provider fields, v5 for a name, a complete capture scored after reading, failed names and a short list, the formation day and the vintage of v5, an invalid v5 is not a seal and a later valid capture in the window seals once, the manifest without symbols, the workflow and the CI list. 15 wrong versions of the collector were tried; 14 were caught, and the fifteenth (T1 from the 252nd date) is equivalent, because the carried price before a name's first bar is empty.

## Files

| File | Change |
|---|---|
| `scripts/score_v6_capture.py` | New, 1.0.0. |
| `tests/test_score_v6_capture.py` | New, 13 tests. |
| `.github/workflows/score_v6_capture.yml` | New: cron 04:17 and 10:17 UTC; dispatch inputs mode, write, limit; kill switch TFB_V6_CAPTURE. |
| `.github/workflows/ci.yml` | 1.1.175: the new test joins the listed research tests. |

## Rollback

Set the repository variable `TFB_V6_CAPTURE` to `off`, or revert the commit. The tables are research tables; nothing live reads them. Research only; not a forecast and not advice to trade.
