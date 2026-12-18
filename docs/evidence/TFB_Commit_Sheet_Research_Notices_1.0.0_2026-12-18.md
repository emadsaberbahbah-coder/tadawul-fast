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
| `tests/fixtures/research_notices/` | Six captured documents and `MANIFEST.json` with their URLs, byte offsets and SHA-256. |
| `tests/test_research_notices.py` | 23 tests. |
| `scripts/verify_deployment.py` | Pin `research_notices 1.0.0`. |
| `ci.yml` | Header 1.1.195; runs the new test file. |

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

## Not yet

- Identity consumption, cross-ISIN evidence and disjoint episodes of a reused ticker: a separate reviewed change.
- Candidate-driven discovery from identity's `switch_review` pairs, the duplicate candidates and the provider's symbol-change history, once identity publishes.
- The repository Variable `TFB_SEC_USER_AGENT`, needed before any SEC read on GitHub. Emad sets it.
- Exits: Form 25, merger-completion 8-K and Form 15.
