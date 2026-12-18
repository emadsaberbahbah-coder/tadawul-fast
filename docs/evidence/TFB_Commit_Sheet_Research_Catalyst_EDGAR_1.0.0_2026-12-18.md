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
