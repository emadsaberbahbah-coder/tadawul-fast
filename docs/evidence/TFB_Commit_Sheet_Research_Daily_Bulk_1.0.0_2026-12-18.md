# Commit sheet — research_daily_bulk 1.0.0 (18 Dec 2026)

## Why

`research_history.py` is a one-off backfill. It reads each name once, up to the day it reads it, and its schedule ends on 31 Dec 2026.

Every forward test the project registers is scored on prices after that day:
- paper recommendations;
- the selection trials;
- the shadow scores.

Without a forward price record, those tests stop in January. ChatGPT flagged this dependency in its review of 18 Dec, and approved the design below with merge-ready requirements.

## What

`scripts/research_daily_bulk.py` 1.0.0 reads, one session at a time, the provider's bulk answers for the whole US exchange:
- `eod`: open, high, low, close, adjusted close and volume for every code;
- `splits` by ex-date;
- `dividends` by ex-date.

That is three bulk requests a session. The provider counts each bulk request as 100 calls, so a session costs 300 calls. The provider's day is checked first, with `TFB_RESEARCH_BULK_SHARE`: 0.10 by default, never above 0.30.

**Checks** (ChatGPT's requirements):
- **Dates.** Every row must carry the session's own date. One row dated otherwise refuses the whole answer (`date_mismatch`), because the provider can answer another trading day without saying so.
- **Rows.**
  - Each row needs a code and a close above zero.
  - A code given twice with the same numbers counts as one row.
  - A code given twice with different numbers counts as none (`conflict`).
- **Partial days.** An `eod` answer with fewer than 4,000 kept rows is a partial day and is refused (`thin`).
- **Evidence.** Every answer is kept as downloaded, with its SHA-256 and size, refused answers included (`research_bulk_bodies`).
- **Read-back and manifest.**
  - Rows are appended to `research_bulk_bars` and `research_bulk_events`.
  - The run then reads back in BigQuery:
    - the bar and event counts;
    - each body's SHA-256, which must appear exactly once.
  - The manifest row (`research_bulk_manifest`) is written **last**, carrying the fetch ids, SHA-256 values, counts and a digest of itself.
  - A mismatch stops the run before the manifest is written.
  - A second manifest for the same session stops the run.
- **Pricing.** Prices are kept as traded, with the provider's same-day adjusted close beside them. A later split leaves that adjusted close stale, so a return across a split or a dividend must be computed from the close and the verified events.
- **Separation.** Nothing is written to `research_stock_bars` or `research_fund_bars`, so their reader rule is untouched.

**Reader rule.** A session's data are the rows whose `fetch_id` is one of that session's manifest fetch ids. A session without a manifest has no data.

**Data only.** Nothing is ranked, no return is measured, and nothing live reads these tables. The log prints counts and dates, never a code or the key.

## Workflow `.github/workflows/research_daily_bulk.yml` 1.0.0

- **Schedule.** 06:41 UTC, Tuesday to Saturday. The backlog from 1 Dec 2026 is caught up at five sessions a run.
- **Write gate: off.** A scheduled run reads the latest due session, prints its counts and loads nothing. To arm loading, the owner sets the repository Variable `TFB_RESEARCH_BULK_WRITE` = `on`. A manual dispatch loads only with `write=true`.
- **Kill switch.** `TFB_RESEARCH_BULK=off` reads nothing.

## Tests

`tests/test_research_daily_bulk.py` (B1 to B14) has 19 tests, all passing:
- sessions and calendar;
- date mismatch;
- rows and conflicts;
- partial days;
- splits and dividends;
- provider retries and the key;
- write order with the manifest last;
- read-back mismatches;
- refused answers;
- completed and duplicate manifests;
- the dry look;
- the budget;
- `main`;
- the log, pin, workflow and append-only rules.

The research history suites also pass, 57 tests in all. The workflow audit reports errors=0. The pin reads `research daily bulk 1.0.0`.

CI moves to 1.1.190, with the new suite added to the research history step.

## Owner step (after merge)

When you choose to start keeping the data, set this repository Variable: https://github.com/emadsaberbahbah-coder/tadawul-fast/settings/variables/actions — key `TFB_RESEARCH_BULK_WRITE`, value `on`.

Until then, the scheduled runs only read the latest session and print counts. That run is the integration check.

## 1.0.1: ChatGPT's HOLD on 144d5039

ChatGPT's suite `tests/test_research_daily_bulk_review_144d5039.py` (39 tests) failed 36 times against 1.0.0. The suite is now in the repository and in CI, byte-identical to the file ChatGPT sent (SHA-256 starts `dfc44e49eb7a779e`). All 39 tests pass, plus 28 of mine.

- **R1 (off by default).** `TFB_RESEARCH_BULK` must be `on`. If it is unset or misspelled, nothing is read and no provider call is made. The workflow default is `off`.
- **R2 (budget).**
  - The usage counter must be present, not negative and dated no later than today.
  - The calls a run may make are a single run-wide total, reserved before each attempt, retries included. A run whose answers keep failing therefore makes no more calls than it was allowed.
- **R3 (answers).** An answer is refused if any of these holds:
  - a row's date is not exactly the session;
  - a row belongs to another exchange (`exchange_short_name` for prices, `exchange` for splits and dividends);
  - a row contains an error at any depth;
  - a split or dividend row is invalid (a price list sent as splits is refused, never read as "no splits");
  - a code appears twice with different numbers.

  A refusal keeps its counts. Bytes that are not UTF-8 are kept losslessly in `body_b64`.
- **R4 (read-back).** The read-back recomputes each body's SHA-256 from the stored bytes. It also recomputes the digests of the bars and of the events (fetch id included) from the stored rows. The manifest carries both digests.
- **R5 (one manifest per session).**
  - Every load has a deterministic BigQuery job id (the chain base, base_r1, and so on). A retried or late load can never be applied twice, and the manifest's id is fixed by its session.
  - The manifest is read back field by field and must be present exactly once.
  - Every run re-checks the digest of every manifest and re-verifies the rows of the five latest completed sessions before it reads on.
- **R6 (reads).** Reads use `capture_safety.query_all`, which waits, follows every page and checks the row count, and `table_present`, so an outage stops the run.
- **R7 (backlog).**
  - The latest due session is always read first.
  - The backlog goes next, never-tried sessions first, then failed ones with the least recently tried first.
  - Any refusal, in a look or a write, makes the run fail.

**Owner step:** two repository Variables, at https://github.com/emadsaberbahbah-coder/tadawul-fast/settings/variables/actions.
- `TFB_RESEARCH_BULK` = `on` starts the reads.
- `TFB_RESEARCH_BULK_WRITE` = `on` starts the loading, after a clean read.

## 1.0.2: ChatGPT's HOLD on a21f893e

ChatGPT's second suite, `tests/test_research_daily_bulk_review_a21f893e.py`, had 21 tests; 18 failed against 1.0.1. All 21 now pass, as do the 39 tests of the first suite and 29 of mine.

One line was adapted, as the suite's own docstring invites. Its docstring says: "Adapt the receipt lookup to the chosen durable job-completion evidence." The completion evidence is kept in `research_bulk_commits`, so `evidence_time` reads `committed_at` from that table, not from the manifest's `made_at`. The rest of the file is ChatGPT's exactly (SHA-256 of the original: `b31f0592d9dc9647…`).

- **R8 — dates and the UTC day.**
  - The usage counter's date must be a real calendar date; 2026-02-31 is refused.
  - The allowance belongs to the UTC day on which it was granted. No call is made after that day ends.
- **R9 — whole answers only.** Each answer must be HTTP 200 and contain every byte it announced. A 206 or a short body is refused, and the answer is still kept.
- **R10 — strict content.**
  - `NaN`, `Infinity`, or a key given twice refuses the answer.
  - A code must be a plain ticker string.
  - A dividend row may not carry a split. A split row may not carry a dividend, a value or a price.
- **R11 — what the manifest digest binds.**
  - It binds the provenance: made_at, script version, commit and run.
  - It binds `receipts_sha256`, every field of the three stored answer rows.
  - The three receipts must be three distinct answers, one of each kind, with byte counts that match.
- **R12 — completion evidence.**
  - After the manifest reads back, `research_bulk_commits` records `committed_at`. That is the time the run saw the manifest stored and verified, so it is never earlier than the commit.
  - If a manifest is found without a commit row, the next run writes one.
  - A trial's cutoff must read `committed_at`, not `made_at`.

## 1.0.3: ChatGPT's HOLD on 24633ad4

ChatGPT's third suite is `tests/test_research_daily_bulk_review_24633ad4.py`, byte-identical to the original (SHA-256 begins `93c179f11ce93fd3`). It has 12 tests, and 9 failed on 1.0.2. All 12 now pass. With the earlier suites, 101 tests pass in total.

- **R8: date check.** The usage counter's date is now validated as a whole, with no truncation. A value such as `2026-12-17-garbage` is refused.
- **R9: error evidence.** When the provider returns an HTTP error, the bytes that arrived are kept with the real status. When a read is cut off (`IncompleteRead`), the partial bytes are kept too. In both cases the body is evidence only, and the answer is refused. Statuses 400 to 404 are not retried.
- **R10: number overflow.** Strict JSON parsing now also refuses a number that overflows to infinity, such as `1e309` (through `parse_float`).
- **R12a: commit rows are checked in full.**
  - A commit row carries its own `commit_sha256` and is read back in full.
  - Each session may have exactly one commit row. It must match what was written, field by field, and must name the session's own manifest.
  - Its `committed_at` must not fall before the manifest's `made_at`.
  - Each run checks this, including look-only runs.
  - A commit row that is backdated, doubled, conflicting or edited stops the run.
- **R12b: verification first.** A manifest receives its first commit row only after `verify_session` passes on it, however old the manifest is.

## 1.0.4: ChatGPT's candidate patch on 2325d260

ChatGPT's fourth review found one confidentiality issue and two problems with retry evidence. The tests were synthetic, and no real credential was exposed. ChatGPT also prepared the fix, which is applied exactly as written: `research_daily_bulk_2325d260_candidate.patch` (SHA-256 `eee4b9df952c1755…`).

The suite `tests/test_research_daily_bulk_review_2325d260.py` (SHA-256 `c9c95b29249ccf7d…`) is added unchanged. 8 of its checks failed on 1.0.3. All 123 tests across the five suites now pass, matching ChatGPT's own count for the patch.

- **Key echoes.** An answer that echoes the API key is withheld before it is parsed or stored. This covers the key written plain, URL-encoded or JSON-escaped, and any `api_token=` in the answer. The answer gets the status `credential_echo`, and only its size and SHA-256 are kept.
- **Usage check.** The usage check no longer puts any provider or request text into the log.
- **Cut-off errors.** When an HTTP error's read is cut off, the partial bytes are kept together with that error's status.
- **Retry evidence.**
  - Each attempt's bytes stay paired with that attempt's own status.
  - Earlier attempts are kept as separate retry receipts (`<fetch_id>-try<n>`). They are evidence only and sit outside the manifest.
  - Each charged attempt is counted once.

## 1.0.5: the ceiling the other archive jobs use

Both scheduled runs so far (18 and 19 Dec) read nothing. The provider's counter is one for every job, and it stood at 168,303 and 130,260 calls by then. The ceiling was 10% of the day's 400,000 calls, and the highest allowed setting (30%) is below both counts, so no setting could have let a run read.

- The ceiling is now 60%, for the default and the maximum, as in `archive_symbol_deep` and `archive_econ_calendar`.
- What a run itself may spend is unchanged: 300 calls a session, five sessions at most, and the reserve. That is at most 1,600 calls in a scheduled run (0.4% of the day). A run started by hand with `--max-sessions 20` could make 6,100.
- Every other rule of R2 and R8 stays.
- Both gates stay off by default. Loading still starts only when the owner sets `TFB_RESEARCH_BULK_WRITE` = `on`.
