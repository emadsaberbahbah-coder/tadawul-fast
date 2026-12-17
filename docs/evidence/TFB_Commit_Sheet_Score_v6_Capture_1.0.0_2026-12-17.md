# Commit sheet - scripts/score_v6_capture.py 1.0.3: the capture of each v6 formation

Date: 2026-12-17. Paper research. Built on the v6 calculation (PR #1267), which must be merged first.

## Why

The score v6 shadow protocol (v1.0.1, main 0db4a3a6) starts each of its twelve windows from one formation: the inputs of every name after the formation close, captured once and never replaced. The first formation is the close of 31 Dec 2026. ChatGPT approved the full coverage collection and set what it must record. This change is that collector and its schedule.

## What it does

| Step | Rule |
|---|---|
| When | Twice a day, at 04:17 and 10:17 UTC, after production's daily snapshot (about 03:12 UTC). Inside a window - from 16:15 New York on the formation day to 07:30 New York on the trade day - it takes the window's capture, once. Before the first window it takes one dry run a day. Otherwise it reads nothing. |
| The list | Production's latest snapshot of US equities (at least 3,000 names). Bars are read for every name; fundamentals for every name whose captured close is 5 USD or more. The 2 billion USD line is applied by the scorer to the captured value. |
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

## ChatGPT's corrections of 17 Dec, made before any run

ChatGPT reviewed the first version (b2dc1ffe), reproduced two failures and asked for these before the first seal. Dry runs may start; sealing waits for the protocol amendment below.

| Correction | Now |
|---|---|
| A prescreen on listed values cannot guarantee inclusion | Bars are read for every listed name; fundamentals for every name whose captured close reaches 5 USD; the 2 billion USD line is applied to the captured value. |
| The snapshot's time records the table's rebuild, and its rows can be days old | v5 needs the row itself refreshed after the formation close and before the deadline (its last update time), on the snapshot's day, by the pinned scorer. The 0.5% price test stays as a check of discrepancy. |
| The workflow's 4-hour limit did not match the 6-hour allowance | The capture may take 5 hours; the job's limit is 345 minutes, inside GitHub's six. |
| Twelve names are not enough for check 1 | The twelve stay for the full check; every scored name also gets a light check (each declared input removed from its record must leave that input missing in the scorer's reading). The twelve are chosen by formation day and issuer, not by capture id. |
| A failed check let another capture be taken | The first complete capture of a window is locked as its capture whatever its checks say. It qualifies only if v5 is valid and every check passes; otherwise it is visibly not qualified and nothing cures it. |
| Validate answers and the calendar; count a name once | An answer that is not a list of dated bars, or not an object with a General section, fails its name; the calendar must hold 254 sessions with no gap over four days; a name counts once among the failed. |

ChatGPT's second review of the corrected version (016f2885) found three more defects, now fixed:

| Defect | Now |
|---|---|
| A capture with zero matched issuers could still qualify | Qualification also needs the matched pool at the protocol's floor of 1,000. |
| An interruption during scoring left no lock, so a later capture could replace it | The complete raw inputs and the lock (mode `seal`) are written before scoring; the result follows in a `seal_result` row. |
| A missing Wednesday passed the continuity test, and an error answer could become an empty bar list | A second listing (QQQ) must give the same sessions as SPY over the last 320; an empty bar list is a failed answer. |

Still open, and required before the first seal: **the protocol must be amended** (v1.0.2), because its clause for a production change still calls for a separate replay, which conflicts with option A. ChatGPT accepted the wording with two additions: option A needs a verified full monthly scoring run under the pinned code, settings, switches and sources on the formation's closing prices (no quote-only refresh, no preserved score), and option B must show exact parity before the first seal and is frozen then. **And v5 must be read later:** production's daily publication of its main page ran from 03:23 to 04:18 UTC on 17 Dec, after the archive's snapshot (03:10). ChatGPT asked for a research-only capture of production's rows triggered by that publication's success and bound to its run id, before 07:30 New York, with row-level vintage and matched coverage verified in a dry run. A live change is to be asked of the owner only if that fails and option B is unproven.

## Codex's review of 17 Dec (on 12483dc2), fixed in 1.0.1

| Finding | Change |
|---|---|
| P1: a quote-only refresh passes the vintage checks while keeping an old score. `scripts/intraday_quote_refresh.py` moves the price and every retrieval stamp but keeps the model's scores, and marks the row `acquisition_status:preserved` and `intraday_quote_model:preserved`. On 17 Dec the snapshot held 18 such US equity rows (3 still scored by 5.11.4); 7,485 came from the full run (`success`, scored by 5.12.0). | A name has v5 only when its row came from production's full run (`acquisition_status:success`, one status only, no `intraday_quote_` mark; reasons `v5_preserved` and `v5_not_full_run`) and its recommendation was made by the pinned scorer (`scoring_reco_source` = `scoring.py v5.12.0`). And no seal qualifies until production's full scoring run is bound to the formation (`run_binding()`; the binding is the next build, with protocol v1.0.2, as ChatGPT ruled): until then a seal is locked and recorded as NOT qualified, never qualified on row times alone. The attempts table carries `v5_run_bound`; the manifest carries the row rule and the binding. |
| P2: the universe read kept the first page of the query's answer only, and did not wait for an unfinished query (the shared reader of `archive_symbol_deep`). The snapshot holds 9,693 rows. | `query_all()` waits until the job is complete, follows every page and refuses a read shorter than the result's row count, an error, or a further page without a job. Every read of this script goes through it. |

## ChatGPT's review of 35345a12 (17 Dec), fixed in 1.0.2

ChatGPT reproduced three problems with synthetic inputs.

| Finding | Change |
|---|---|
| Calendar: removing the same trading Wednesday from both SPY and QQQ passed (the 252-session input moved from 40.77 to 40.76), and 430 calendar days cannot supply 320 sessions. | The sessions are NYSE's, frozen in the script by value from NYSE's published calendar (full-day closures July 2025 to December 2027, 24 dates, checked on nyse.com on 17 Dec; early closes are sessions). Both listings must hold exactly those sessions over the last 260 sessions to the last completed one (16:00 New York); a missing day or a day that is not an NYSE session stops the capture. 430 calendar days hold at least 290 sessions. A span outside the table stops the capture. |
| Lock recovery: an interruption after the raw upload but before the lock allowed a replacement capture. | A reservation row (mode `reserved`) names the capture before any input is written. A window with a reservation is taken; if its lock never follows, the window is inconclusive and no later capture replaces it. |
| BigQuery reads: an HTTP 503 or an unfinished query read as an absent lock; a paginated answer of 3,100 of 4,000 names passed. | The table check is `table_present()`: True on 200, False on 404, and any other answer stops the run. With 1.0.1's `query_all()` (wait, every page, reconciled count) no failed or partial read is taken for an answer. |

## Sealing is not armed (1.0.3; ChatGPT, 17 Dec)

ChatGPT confirmed the three fixes of 1.0.2 and asked that automatic sealing stay off until an end-to-end dry run has shown at least 1,000 matched issuers, a verified common data vintage and every check passing: as built, a capture on 1 Jan would reserve and lock window 1 as not qualified (production's scoring run is not yet bound), which cannot be undone. `SEALING_ARMED` is False: inside an open window the collector takes only its daily dry run, with no reservation, lock or seal. Arming is a reviewed change of the script, never a repository variable, made after protocol v1.0.2 binds production's run (the run and its attempt, both source pages, mixed reads prevented, the deployed scorer and its settings proved throughout the scoring) and after that dry run. Test K20; 3 wrong versions tried (armed by default, the gate skipped, unlimited dry runs), all caught.

## Not here

The return engine against registry 1.0.2; the replay of production's native rows (option B), which needs a parity test before it can replace option A; the reports. No page, plan, gate or order reads anything written here.

## Tests

`tests/test_score_v6_capture.py`, 23 tests on invented names (ZV..., ZW...): the decision and the window in winter and summer, the price fields, the provider fields, v5 for a name, a complete capture scored after reading, failed names and a short list, the formation day and the vintage of v5, an invalid v5 is not a seal and a later valid capture in the window seals once, the manifest without symbols, the workflow and the CI list; (1.0.1) every page of a query or a refusal (K15), and a full-run row and a bound scoring run for v5 (K16); (1.0.2) the frozen NYSE calendar (K17), an interrupted reservation (K18), a table-check outage (K19). For 1.0.2, 12 wrong versions were tried (the holiday table ignored or one holiday dropped, the 16:00 close ignored, a mismatch or an extra day allowed, QQQ unchecked, the table's edge ignored, no reservation or one written after the inputs, a reservation not blocking, an inconclusive window not idle, a 503 read as absent); all 12 were caught. For 1.0.1, 13 more wrong versions were tried (no paging, no row count check, no wait, preserved or quote-marked rows accepted, no status required, two statuses accepted, the recommendation's scorer ignored, the binding ignored or always bound, the row check skipped, the universe read from one page); all 13 were caught. For 1.0.0, 15 wrong versions of the collector were tried; 14 were caught, and the fifteenth (T1 from the 252nd date) is equivalent, because the carried price before a name's first bar is empty.

## Files

| File | Change |
|---|---|
| `scripts/score_v6_capture.py` | New, 1.0.3. |
| `tests/test_score_v6_capture.py` | New, 23 tests. |
| `.github/workflows/score_v6_capture.yml` | New: cron 04:17 and 10:17 UTC; job limit 345 minutes; dispatch inputs mode, write, limit; kill switch TFB_V6_CAPTURE. |
| `.github/workflows/ci.yml` | 1.1.175: the new test joins the listed research tests. |

## Rollback

Set the repository variable `TFB_V6_CAPTURE` to `off`, or revert the commit. The tables are research tables; nothing live reads them. Research only; not a forecast and not advice to trade.
