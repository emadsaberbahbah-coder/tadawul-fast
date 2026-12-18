# Commit sheet — research_notices 1.0.0 (official-notice intake, build 1) — 18 Dec 2026

## Why

The research registry links two provider codes into one security only on a verified ISIN match or an official corporate-action notice. `research_identity` hashes notices but consumes none.

The read-only screen of 18 Dec found codes with byte-identical bars that hold two top-1500 seats on each sample date, 11 to 45 extra seats per date. Only part of that is covered by ISIN grouping; the official notices are how the rest gets resolved.

ChatGPT froze the conventions on 18 Dec 2026 at commit a6e99951:

- `config/research_notices_v1.json` 1.0.0, SHA-256 `f2d447df…614155ba`, amendments N1–N5;
- `config/research_duplicates_v1.json` 1.0.0, SHA-256 `915d076d…ed089977`, amendments D1–D6.

Its approved build order is: 1, this intake; 2, `research_volume` 1.1.0 with the duplicate screen; 3, the spin-off intervals.

## What

### `scripts/research_notices.py` 1.0.0 (new)

**Inputs.** Only what a dispatch asks for:
- `--eca` Nasdaq alert ids, read at most one request a second;
- `--sec` `CIK/ACCESSION/FILE` documents, with the declared `TFB_SEC_USER_AGENT`, at most 5 requests a second;
- `--efts` EDGAR full-text search, for discovery only: the hits are listed and never prove absence.

A document is accepted only as a complete HTTP 200.

**Nasdaq alert reader.** It reads:
- the alert number;
- the publication date (an UPDATED alert keeps its first date, and the update marker is kept apart);
- the detail blocks. A block is a symbol change only with an old symbol, a new symbol and an effective date.

Spin-offs, suspensions, and a symbol assigned to another issuer give no event, so nothing is stitched. These events are `official` / `confirmed`.

**SEC reader.** It reads one- or two-sentence windows that name:
- the new symbol;
- the old symbol (replaced, current, formerly, previously, or from 'Y' to 'X');
- a date introduced by *on*, *effective*, *since* or *as of*. A dateline is never taken as the effective date.

The future tense gives `proposed` and the past tense `confirmed`. A document naming one symbol gives no event.

**Offsets.** Every field keeps `[start, end)` character offsets in the document as decoded.

**Writes** (only with `--write`):
1. `research_notice_documents`: bytes stored once per revision; a known `document_version_id` is not stored again.
2. `research_notice_events`: bound to their revision by body SHA-256.
3. `research_notice_runs`: written last, after the rows above are read back and compared. The run row is then read back too.

The run never writes `research_identity_notices`, and it links nothing.

### Other files

| File | Change |
|---|---|
| `.github/workflows/research_notices.yml` | New. Dispatch only, no schedule; recording only with `write=true`. Inputs reach the script through env only. |
| `tests/fixtures/research_notices/` | Eleven captured files and `MANIFEST.json` with their URLs, byte offsets and SHA-256: six documents, a second retrieval of the exhibit, and the two filings' `index.json` and EDGAR headers. |
| `tests/test_research_notices.py` | 65 tests (23 at first, 42 added in review round 1). |
| `tests/test_research_notices_review_b6ff8f75.py` | ChatGPT's 29 review regressions. |
| `scripts/verify_deployment.py` | Pin `research_notices 1.0.0`. |
| `ci.yml` | Header 1.1.195; runs both notice test files. |

## The fixtures (captured 18 Dec 2026 through Emad's browser)

| File | What it shows |
|---|---|
| `eca2022-125.frag.html` | FB → META, CUSIP 30303M102, effective 2022-06-09, published 2022-06-03 |
| `eca2026-89.frag.html` | Four blocks. One symbol change: RNA → RNAM, 05370A108, effective 2026-02-26. Atrium's RNA (04965N104) is not joined to it. Marked "UPDATED: Merger Closed" with the publication date 2026-02-10 kept. |
| `meta-8k-ex991.htm` (whole) | The announcement, `proposed`, effective 2022-06-09 (not the 31 May dateline) |
| `meta-8k-main.frag.htm` | Item 8.01 names only META, so no event |
| `meta-10k-2022-item5.frag.htm` | Retrospective confirmation, `confirmed` |
| `atrium-424b3-market.frag.htm` | 0001193125-26-489691: "began trading … under the symbol RNA" on 2026-02-27, a listing and not a change, so no event |

## Tests

- 23 in `tests/test_research_notices.py`.
- 297 across the research, manifest-pin and workflow-flag suites.
- 34 in the repository workflow audits.

## Review round 1 — ChatGPT HOLD at b6ff8f75, fixed before merge

ChatGPT's package `TFB_1300_b6ff8f75_review.zip` (SHA-256 `5395b2f6…d0bd631d`) held 29 tests: 2 passed, 27 failed. Its test file is in the repository as `tests/test_research_notices_review_b6ff8f75.py`, with one assertion adapted (below). The three review threads on PR #1300 (P1 retry, P2 announcement date, P2 discovery) fall inside R1, R2 and R4.

| Finding | Fix |
|---|---|
| **R1** A retry after an interrupted write published orphan rows as complete; a stored revision was reused on its id alone; `retrieved_at` was not read back. | A stored revision is reused only when proven: stored once; its run row present and matching every row of its run (counts, digests, report); its bytes intact; read by this parser; its content the content just retrieved; its events exactly the events its own bytes give. Anything less stops before any write (a reviewed recovery). `retrieved_at` is in the read-back to the microsecond. The run row names the revisions it reused. |
| **R2** One SEC window mixed two classes, missed negations, let an earlier name change confirm a later ticker change, took an announcement date as the effective date, ignored cancellations and identical symbols; the class had no span. | One change statement: both symbols in one sentence, or in the next sentence only when it refers back (It, This, Such…). Its class, tense and date must belong to it. A second class, a negation, a retained symbol, a cancellation or identical symbols give no event. The date after *effective* wins; an "On <date>, we announced" date is kept as `announcement_date`. Both tenses or none give no event. The class keeps its span. |
| **R3** An alert pooled two issues' fields, kept one CUSIP for two, confirmed withdrawn and rescinded alerts, let a correction confirm a proposal, lost the update date and the 31 May announcement date. | A block is one issue: it starts at a company/issue label or a table boundary; a label given twice makes it ambiguous (no event). Current and New CUSIP are read apart with their spans. WITHDRAWN, RESCINDED, REVISED, AMENDED are read; the marker decides `revision_action` only; the block's own prose decides cancelled or proposed. An update's own date is `revision_at`. The announcement date is read from the sentence before the block that names both symbols. |
| **R4** An empty answer or a refusal page passed as an SEC document; a filing was accepted without verified publication; an inexact EFTS total could read as complete; the hits were lost. | An SEC document is accepted only with its filing verified: listed in the accession's `index.json`, and the EDGAR header (`<accession>.hdr.sgml`) confirming the accession, the CIK, the form, the filing date (`published_at`) and the acceptance time (`accepted_at`, UTC). The served file's own wrapper, when present, must name the file (`document_type`). Empty, blank and refusal pages are rejected. A search is complete only on an exact total (`relation` eq). The hits are kept privately: the run row (`discovered`) and a local file the artifact never includes. |

**Found while fixing (not in the review).** SEC's CDN adds a per-request script to every HTML answer. Two retrievals of Meta's Exhibit 99.1 on 18 Dec gave 5,139 and 4,776 bytes with the same visible text, and `index.json` lists each file 119 bytes shorter than served. A revision keyed on the served bytes would make every retrieval a new revision. The revision is therefore `SHA-256(source|document_id|content_sha256)`, where `content_sha256` is the SHA-256 of the visible text (the whole document for SEC; the alert from its dated line to its end for Nasdaq). The first retrieval's bytes are kept. The second retrieval is a fixture (`meta-8k-ex991.retrieval2.htm`), with the two filings' `index.json` and EDGAR headers.

**The one adapted assertion.** `test_sec_recorded_class_has_exact_span` compared the raw slice of the class span with the decoded class. The fixture's bytes write `Class&#160;A common stock`, so no raw slice can equal `Class A common stock`. The adapted test checks both: the span covers exactly `Class&#160;A common stock`, and `span_text()` reads it back as the stored class.

**Tests after the round:** 94 in the two notice files (65 + 29), every guard checked to fail its own test when removed; 637 across `tests/test_research*.py`; 88 (+4 skipped) in the pin, flag and workflow-audit suites.

## Review round 2 — ChatGPT HOLD at 11967889, fixed before merge

ChatGPT accepted the adapted assertion and approved content-based revisions in principle; it found that the two exhibit captures become byte-identical at 4,657 bytes once their delivery scripts are removed (the index size). Package `TFB_1300_11967889_review.zip` (SHA-256 `42a7a993…339507f24`): 17 tests, 3 passed, 14 failed; added as `tests/test_research_notices_review_11967889.py`, unchanged. Threads: P1 retry and P2 discovery resolved on agreement; P2 announcement date kept open under R2.

| Finding | Fix |
|---|---|
| **R1** Visible text alone is not a Nasdaq revision: the same words with other table boundaries give another reading, but the same id. | The canonical content (`CANON` = `canon-1`) marks every table boundary of an alert. Before reuse, the fresh event facts (all but offsets and byte hashes) must equal the stored ones, and one revision read twice in a run must read the same; otherwise Stop. The first bytes and their spans are kept. |
| **R2** A split's date replaced the change's; a past name change confirmed a proposal; stock and warrants made one switch; alternative dates and a press-release date were accepted. | Every date of a statement must be placed: the change's own date, an announcement date, another action's date (split, merger, name change… next to it or between it and the symbol), or a dateline. An alternative date or an unplaced date gives no event. Two instruments give no event. "Propose" reads as future, so a past act plus a proposal has no tense. |
| **R3** A withdrawal naming the first issue cancelled the next one; `ZQA, ZQC` and `ZQA-W` were shortened to `ZQA`. | A state sentence decides the change(s) whose symbols it names; one naming none decides only a single-change alert, and with several no change is read. A symbol or CUSIP field must be exactly one value. |
| **R4** An index of another accession passed; a wrapper behind a blank line was not checked. | The index must name the accession's own directory. A BOM or blank lines are skipped before the wrapper is read; any wrapper must name the file. |

**Tests after round 2:** 120 in the three notice files (74 + 29 + 17), every new guard checked to fail its own test when removed; 663 across `tests/test_research*.py`.

## Review round 3 — ChatGPT HOLD at 3bebb192, fixed before merge

ChatGPT closed R1 (canon-1, table boundaries, first bytes and spans, fact checks across runs and within a batch) and ruled that conservative abstention is preferred, with no general natural-language parser needed. Package `TFB_1300_3bebb192_review.zip` (SHA-256 `bcde189f…9cdeac8a`): 15 tests, 3 passed, 12 failed; added unchanged as `tests/test_research_notices_review_3bebb192.py`.

| Finding | Fix |
|---|---|
| **R2** An "effective" date of a board resolution replaced the change's own "on" date; two switches could borrow each other's dates; a date of informing holders became the change date. | The change's own dates after "effective" and after "on" are counted together: two different ones give no event. A third symbol in the statement (a second switch) gives no event. Informing / notifying / advising / communicating are announcing verbs. Relative timing ("the following week", "next month") gives no event. Resolutions, authorizations, meetings, votes, agreements, amendments, charters and plans are other actions whose dates are theirs. |
| **R3** "This action has been withdrawn." after a sentence naming the change was ignored (round 2 required "symbol" or "change" in the sentence itself); a condition, an alternative or a correction inside the effective-date cell was lost. | A state sentence that refers back (This action, It, Such …) to a sentence about a symbol change carries that sentence's symbols. The effective date must be the whole text of its cell (or paragraph); anything more gives no event. |
| **R4** A seven-digit filing date and a thirteen-digit acceptance time were parsed into other dates; a repeated identical FILENAME passed. | The filing date must be exactly 8 digits and the acceptance time exactly 14 before any calendar parsing. The wrapper must carry FILENAME exactly once. |

**Tests after round 3:** 144 in the four notice files (83 + 29 + 17 + 15), every new guard checked to fail its own test when removed; 687 across `tests/test_research*.py`.

## Review round 4 — ChatGPT HOLD at 475724fa (R3 only), fixed before merge

ChatGPT closed R1, R2 and R4 and agreed to resolve the P2 date thread (resolved). Package `TFB_1300_475724fa_review.zip` (SHA-256 `6931da24…4c023e6b`): 10 tests, 2 passed, 8 failed; added unchanged as `tests/test_research_notices_review_475724fa.py`.

| Finding | Fix |
|---|---|
| A `<br/>`, `<p>` or `<div>` inside the effective-date cell ended the "cell", so a condition, withdrawal, alternative or correction after it was lost — also on the two captured alerts modified at their own date. | The value is read to the end of its enclosing `<td>`/`<th>` (formatting inside it included), else to the end of the enclosing paragraph or division, never past the next label. |
| "The symbol change will not take place." and "… has been postponed until further notice." left the change confirmed. | Non-occurrence (will / shall / did / has not take place, occur, proceed, become effective …; abandoned; terminated) cancels the change it names; postponement (postponed, delayed, deferred, on hold, until further notice, indefinitely, rescheduled, suspended) withholds it. |

**Tests after round 4:** 159 in the five notice files (88 + 29 + 17 + 15 + 10); 743 across the research, pin, flag and workflow-audit suites.

## Review round 5 — ChatGPT HOLD at fb6c3d66 (R3 only), fixed before merge

Package `TFB_1300_fb6c3d66_review.zip` (SHA-256 `e4974d25…5be84a09`): 11 tests, 3 passed, 8 failed; added unchanged as `tests/test_research_notices_review_fb6c3d66.py`.

| Finding | Fix |
|---|---|
| Postponing one change removed it before the later sentences were read, so a following withdrawal (or a "This action…" sentence) about it fell onto the other, unrelated change — also through storage and reuse. A withdrawal of a block already set aside by its cell did the same. | State sentences are resolved against every symbol the alert's blocks give (a block already set aside included) and weighed together before anything is removed: cancelled over withheld over proposed, whatever their order. A sentence naming no symbol decides only an alert with one change block. |
| "has not taken place", "has not occurred", "has not been implemented" left the change confirmed. | Not (yet) happened — has / have / had / did / does / is / was not take(n) place, occur(red), proceed(ed), be(en) effective, be(en) implemented, happen(ed), be(en) completed — withholds the change; "will / shall not take place" cancels it. |

**Tests after round 5:** 174 in the six notice files (92 + 29 + 17 + 15 + 10 + 11).

## Review round 6 — ChatGPT HOLD at 9e5a9d93 (R3.2 only), fixed before merge

R3.1 closed. "The symbol change was not implemented / was not effective / was not yet effective on <date>" still confirmed the denied date. ChatGPT's tested correction is applied: is / are / was / were not (yet) effective or implemented withholds the change. Package `TFB_1300_9e5a9d93_review.zip` (SHA-256 `b65ff2da…6dafb816`): 9 tests, added unchanged as `tests/test_research_notices_review_9e5a9d93.py`.

**Tests after round 6:** 184 in the seven notice files (93 + 29 + 17 + 15 + 10 + 11 + 9).

## Not yet

- Identity consumption, cross-ISIN evidence and disjoint episodes of a reused ticker: a separate reviewed change.
- Candidate-driven discovery from identity's `switch_review` pairs, the duplicate candidates and the provider's symbol-change history, once identity publishes.
- The repository Variable `TFB_SEC_USER_AGENT`, needed before any SEC read on GitHub. Emad sets it.
- Exits: Form 25, merger-completion 8-K and Form 15.
