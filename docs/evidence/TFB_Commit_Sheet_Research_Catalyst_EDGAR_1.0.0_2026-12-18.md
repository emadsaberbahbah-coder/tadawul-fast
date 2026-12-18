# Commit sheet — research catalyst EDGAR collector 1.0.0 (catalyst path 1)

Date: 18 December 2026
Script: `scripts/research_catalyst_edgar.py` 1.0.0
Workflow: `.github/workflows/research_catalyst_edgar.yml` 1.0.0 (11:17 UTC on weekdays; `TFB_RESEARCH_EDGAR` on by
default; concurrency group `tfb-sec`)
Conventions bound by SHA-256: `config/research_catalysts_v1.json` 1.0.0
(`2488283627ace4603ad3c622e19df4eccb17cdf2b0bb0cbe990937dfcd1a6733`).
Design: E1–E9, approved by ChatGPT with amendments on 18 December 2026.

## What it does, by ruling

**E1 — Discovery.**
- Every weekday not yet final, the daily master index is read whole and kept as gzip/base64 with its SHA-256.
- It is complete only when the column line and rule are present, every row has a numeric CIK, a file name naming that
  CIK and an accession, and the day's date, and Last Data Received names the day.
- Index completeness, reconciliation and collection completeness are separate fields.
- The day is reconciled against the quarter's full index (`master.gz`, a gzip file, which uses `YYYY-MM-DD` dates and
  full month names) once that index covers the day. Accessions of the frozen forms missing from the daily index are
  collected too (`source = full`).
- A day is final only when the index is complete, it is reconciled with no difference, and every selected accession
  has a complete stored revision.

**E2 — Forms.** Every filer, for these forms: 8-K, 8-K/A, 6-K, 6-K/A, SC 13D, SC 13D/A, SCHEDULE 13D, SCHEDULE
13D/A, SC TO-T, SC TO-T/A, SC 14D9, SC 14D9/A, DEFM14A, PREM14A, S-4, S-4/A and 425. An accession listed under several
CIKs is read once.

**E3 — Inventory.**
- One request per accession: the complete submission. Its `<DOCUMENT>` blocks are the inventory, and they must number
  exactly PUBLIC-DOCUMENT-COUNT.
- The primary document and every `EX-*` document are kept, image-based exhibits included.
- `EX-101.*` documents, GRAPHIC and other technical files are listed only.
- A kept document over 25 MB is `over_cap`, and the filing is `incomplete`.
- Text and HTML are hashed on their visible text; anything else on its raw block. Empty visible text falls back to the
  raw block, so two different files never share one hash.

**E4 — Verification.** The submission's own header must confirm the accession, the form, the filing date (the
index's day), a 14-digit acceptance time, and every CIK the index lists. FILER, FILED-BY and SUBJECT-COMPANY parties are
kept apart. A submission that is not whole fails.

**E5 — Items.** Every ITEMS value is kept, and items 1.01, 2.01, 2.02, 5.02, 7.01, 8.01 and 9.01 are flagged.

**E6 — Timing.** These are kept apart:
- `accepted_at`: acceptance, Eastern converted to UTC;
- `published_at`: the filing date;
- `first_seen_at`: the index's retrieval;
- `verified_at`;
- `decided_at`: sampled after collection;
- `publicly_available_at`: NULL.

**E7 — Records.**
- Tables are append-only: index days, filings, documents, then the run row.
- Every attempt is logged, and a failed filing is its own row.
- Each table is read back and compared before the run row is written.
- Tables are created before they are first read.
- The committed state (final days and complete filings) is trusted only through runs that verify whole:
  - exactly one run row;
  - its `manifest_sha256` over every other field, `edgar_run` included;
  - its report hash and the conventions pin;
  - digests equal to the index-day and filing tables as read back now, and to the documents through their metadata.
    A document's body is bound by `body_sha256`.
- An unverified run proves nothing, so its work is done again. An archive read that fails stops the run before any
  request (an outage is not damage).

These lessons came from the news collector's four review rounds and were applied before review.

**E8 — Fair access.**
- One request at a time, 0.2 s apart.
- The declared contact comes from `TFB_SEC_USER_AGENT`; without it nothing is read.
- The workflow shares concurrency group `tfb-sec`.
- A response is accepted only when its completeness is proven: one matching Content-Length with no transfer coding,
  or one whole gzip member whose CRC and length check with nothing after it.

**E9 — Not done here.** Litigation releases, issuer releases outside 8-K and 6-K exhibits, text extraction, links to
triggers, and any scoring. The December backfill is dispatch only and never part of C6.

## Public surface

The log and the report hold counts only: days, final days, filings and documents by status, and requests. They contain
no filer, accession or contact.

## Tests

`tests/test_research_catalyst_edgar.py` has 49 tests, all offline with invented filers and accessions. Mutation check:
39 guards were removed one at a time, and 38 were caught. The survivor is the SQL join to run rows in the state
read, which is layered behind run verification.

## Review of 335ae6cc (ChatGPT: HOLD, R1–R7) — what changed

ChatGPT's regression file `tests/test_research_catalyst_edgar_review_335ae6cc.py` (SHA-256
`826aeba3458983b4c4543e7889c07cdc98937cd2762ac6ef4e0762bac3fc4fef`) is added unchanged; its 42 tests pass. The fake
archive in `tests/test_research_catalyst_edgar.py` was taught the new reads (the state's new columns, the newest
scheduled runs, and the payload hash BigQuery computes), as the file asks.

**R1 — The real header.** The public `.txt` uses colon fields and indented party blocks, unlike `.hdr.sgml`. Both
layouts are read. ITEM INFORMATION descriptions map to official item numbers, and the description is kept. FILER,
FILED BY and SUBJECT COMPANY stay apart, each with its own FILING VALUES form type. Genuine headers of an 8-K and a
SCHEDULE 13D/A are kept in both layouts under `tests/fixtures/edgar` (provenance and hashes in its README) and must
read identically. Document bodies are not stored: one ran to 143 KB, and the other names private individuals with
their telephone numbers.

**Supersession of `index.json` (accepted by ChatGPT).** The frozen conventions say a filing is verified when
"index.json lists it". This collector does not read `index.json`. The complete submission's own `<DOCUMENT>`
inventory, checked against its own PUBLIC DOCUMENT COUNT and header, replaces that clause for path 1.
`config/research_catalysts_v1.json` is not edited, and its pin is unchanged. The substitution is recorded in the
script's docstring (E3), in this sheet, and in the review record.

**R2 — Integrity.**
- Structure checks:
  - The first document must be a non-blank primary document of the submission's own type.
  - Each block names exactly one TYPE, SEQUENCE and FILENAME, and all are unique.
  - Blocks open and close in balance, with nothing after `</SEC-DOCUMENT>`.
  - CRLF submissions read with their bytes unchanged.
- Failed rows, not crashes: an impossible acceptance time, a non-ASCII digit count, or any unreadable submission
  becomes a failed row, and the sweep continues.
- Canonical content: HTML by its visible text, plain text with whitespace collapsed, XML by C14N 2.0 (the `<XML>`
  wrapper removed, DTDs refused), and the raw block otherwise. A changed figure or attribute now changes the revision.

**R3 — Bindings.**
- An accession's binding is its filing date plus every (CIK, form) pair the index lists. Reconciliation compares
  bindings, not accession sets.
- No lexical choice of form: a combined filing (SC TO-T with SC 13E3, eight in Q4 2026) is verified pair by pair
  against its parties.
- A full index cannot certify a day if it has an impossible date or a row dated after its own Last Data Received.
  The real Q4 index checked clean (246,747 rows, latest date equals Last Data Received).
- A stored filing is reused only for the same binding.

**R4 — Payload and dependencies.**
- Document read-backs, at publication and at verification, select metadata plus
  `LOWER(TO_HEX(SHA256(body_gz_b64)))`. No body crosses BigQuery's 20 MB result-row limit, and a replaced, removed
  or injected body is caught, NULLs included.
- A final day records `[accession, run, revision]` for every filing it reused. It is trusted only while those runs
  verify.
- The run row's `edgar_run` is compared at read-back.

**R5 — Evidence of timing.**
- `first_seen_at` is the receipt of the index that listed the accession: the full index for full-only accessions.
- It is never later than the earliest verified sighting of an earlier run, failed downloads included.
- Day rows keep the daily and the quarterly index attempt logs.

**R6 — HTTP.**
- `HTTPError` is a status, so a 404 is absent once and not retried.
- A 429, or any Retry-After, pauses every later request. A 429 without one (the SEC's ten-minute block) or a pause
  over 120 s stops the run.
- gzip needs one whole member and either one matching Content-Length or a completed chunked transfer. Conflicting,
  duplicated or unsupported framing is refused.

**R7 — Calendar and carry-over.**
- `config/edgar_closures_v1.json` (version `edgar-closures-1.0.0`, SHA-256 pinned) lists official closures, including
  the SEC's announced closure of 24 December 2026. 2027 dates come from OPM until the SEC posts its calendar.
- A closed day is recorded once per calendar version and never requested. A 404 is never read as a closure.
- Each run records its open days and its trigger. Scheduled runs carry the open days of the latest verified scheduled
  run, oldest first and at most 40 a run; the rest stay listed.
- Dispatch backfills are never carried.

**Tests.** The suite (79 tests) and the review file (42) pass together: 121 tests. Mutation check on the
reworked collector: 76 guards removed one at a time, and all 76 were caught. Every survivor of the first pass was
given a test that fails without its guard.

## Review of 5418eba0 (ChatGPT: HOLD, R1–R7; Q1–Q3 accepted) — what changed

ChatGPT's second regression file `tests/test_research_catalyst_edgar_review_5418eba0.py` (SHA-256
`487e092e4a07e0876086260e283e6e63ee92cb51b2dbe9560bb0f9d35cc7425f`) is added unchanged; its 29 tests pass. The fake
archive now pages the checkpoint search (`LIMIT … OFFSET …`) and returns each filing's documents' run.

**R1 — Field boundaries.** A tagged header with any colon line, or a colon header with any tagged field other than
`<SEC-HEADER>` and `<ACCEPTANCE-DATETIME>`, is refused. CIK and name come only from COMPANY DATA. A party's form
comes only from its FILING VALUES, never from an address block, in either layout.

**R2 — Integrity.** Exactly one `<SEC-DOCUMENT>` envelope, whose first line is followed directly by the SEC header.
No document text may hold submission markup (a nested document or envelope). Every substantive document must be
non-blank. Canonical forms and the inventory are built inside the per-filing failure boundary, so an exception in a
converter fails that filing only.

**R3 — Index binding.**
- Scope is decided across both indexes first. A companion form listed by one index only (SC 13E3 beside SC TO-T) is
  kept in the binding and must be confirmed by the header.
- A blank form makes the index incomplete, and a padded form is stripped explicitly.
- An index with more than one Last Data Received line certifies nothing.

**R4 — Revision uniqueness.** When a corrected binding re-reads a revision already stored, the new filing row is
kept as binding evidence with `documents_run` naming the run that holds the documents. No document row is appended
again. The day's origins name that run, and a filing whose documents' run no longer verifies is not reusable.

**R5 — Sightings.** `first_seen_at` is the earliest receipt of any index listing the accession, the cached quarterly
index included. A filing deferred by `--max-filings` is written as a `deferred` row carrying its sighting.

**R6 — HTTP.** A chunked gzip response is accepted only when the HTTP layer itself decoded the chunks
(`http.client`'s `.chunked`). Empty transfer-coding tokens are refused. A Retry-After of any length is read, and a
long or zero-padded one stops the run before another request.

**R7 — Durable forward coverage.**
- Each scheduled run records `forward_through`, `open_days` and `open_tried`.
- The next scheduled run takes every weekday after the checkpoint's `forward_through` as well. It rotates the backlog
  by last attempt: never-attempted days first, then the least recently attempted. At most 40 a run.
- The checkpoint is the newest scheduled run that verifies, searched page by page up to 200 runs. If scheduled runs
  exist but none verifies, the run stops before any request instead of resetting the backlog.
- Dispatch runs are never checkpoints.

**Tests.** 158 pass: the suite (87), the first review file (42) and the second (29). Mutation check: 94 guards
removed one at a time, and all 94 were caught. One guard (text after `</SEC-DOCUMENT>`) was unreachable once a
single envelope is required, and was removed.

## Review of 40fa024c (ChatGPT: HOLD, four fixes; R2, R6, R7 closed) — what changed

ChatGPT's third regression file `tests/test_research_catalyst_edgar_review_40fa024c.py` (SHA-256
`776c4909954e90cf1f4e31fb0e37aa98e13d9620a82073d2a05bd2e10b478581`) is added unchanged; its 16 tests pass.
ChatGPT also offered a tested patch (SHA-256 `9a4a01d5…`). It was not applied: the four fixes were written here from
the review, and the regression file is the check.

1. **R3 — Cross-date reconciliation.** An accession the daily index lists is checked against every date the
   quarterly index gives it. A second date is a date conflict, and the forms listed on that date count for scope and
   binding. Accessions absent from the daily index keep the day filter.
2. **R4 — Incomplete inventories.** A verified revision holds its documents whether it is complete or incomplete. A
   repeat attempt of the same revision (over-cap included) is recorded as its own filing row with `documents_run` set
   to the holder, and appends no documents. A new revision, a revision that now fits, or a holder that no longer
   verifies stores the documents again.
3. **R5 — Receipt integrity.** Only an accepted (complete) quarterly index supplies a sighting. `retrieved_at` is
   NULLABLE and stays NULL on a deferred row, where no request was made.
4. **R1 — Colon sections.** A colon party block needs exactly one COMPANY DATA section and at most one FILING VALUES
   section, the same rule as the tagged layout.

**Tests.** 175 pass: the suite (88) and the three review files (42 + 29 + 16). Mutation check: 100 guards removed one
at a time, and all 100 were caught.

## Review of 017067fb (ChatGPT: HOLD on R5 only; R1–R4, R6, R7 closed) — what changed

ChatGPT's fourth regression file `tests/test_research_catalyst_edgar_review_017067fb.py` (SHA-256
`816fc83b0f4ce3735a3ccca10032d6cf11f3fd49771593a07bda101e9a15034d`) is added unchanged; its 9 tests pass. It runs the
committed-state SQL in SQLite, so the date predicates are real. The optional patch was again not applied.

**R5 — The earliest sighting across filing dates.**
- Within one sweep, the sighting is updated at once on every accepted listing, including listings whose submission
  then fails or is deferred.
- Across runs, a new read (`sql_sightings`) asks for each run's earliest `first_seen_at` per accession on any filing
  date. It is batched 500 accessions at a time, and a sighting counts only through a run that verifies.
- Filing reuse still requires the same binding.

**Tests.** 184 pass: the suite (88) and the four review files (42 + 29 + 16 + 9). Mutation check: 104 guards removed
one at a time, and all 104 were caught.
