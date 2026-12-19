# Commit sheet: v6_bind_publication 1.0.0 (B1, diagnostic), 19 Dec 2026

## Why

On 19 Dec the owner asked for a full-project review with ChatGPT to improve performance. As part of it, ChatGPT asked for a check that the score-v6 capture would be ready for window 1 (formation close 31 Dec). The check found that every dry run pairs no name.

- Production's stored rows (v5, option A) reach the archive before the post-close sync. The scheduled archive copies the workbook at about 02:05 UTC, while the sync runs from about 03:23 to 04:14 UTC and `TFB_BQ_AFTER_SYNC` is off. Every row therefore predates the formation close.
- ChatGPT's rulings of 19 Dec are as follows. B1 is a research-only record of which sync published which rows. B2, the protocol amendment and capture binding, comes after B1. Sealing stays disabled. A production schedule change is deferred.

## What B1 does

`scripts/v6_bind_publication.py` 1.0.0 is read-only on the workbook, GitHub and production, and append-only on its own research tables. For one completed production sync it records:

1. **Identity.** The run, its attempt and its head_sha come from `release_decision_feed`'s provenance check. The run must have succeeded and its final publication job must have succeeded. A named attempt that is not the current one is recorded as `ambiguous_attempt`.
2. **Publication.** Both cockpit receipts must name this run. `_Status` must show a `TFB Feed <page>` line for each of the four market pages, written (OK or PARTIAL_FRESH) by exactly this run and stamped. This is checked before and after the page reads, with no production writer in flight around them, within a bounded wait. A newer run means `superseded`, and a feed line that changes during the reads means `unstable`.
3. **Pages.** Each of the four market pages is read twice. The two reads must hash identically, otherwise the result is `unstable`.
4. **Rows.** Every row is kept with its page and row ordinals, the archive's own row JSON and its SHA-256. Duplicates are reconciled before any asset-class filter. The kept copy is the first by page order (the universe view's order) and then by row ordinal, never the copy that qualifies. Conflicting classes, scores and update times are counted.
5. **Diagnostics (counts only).** Over the kept US equities it counts:
   - full-run rows against preserved or quote-refreshed rows;
   - rows with the pinned scorer 5.12.0;
   - rows updated after the formation close, and rows updated inside [run start, page publication];
   - rows eligible on vintage;
   - publication latency after the close;
   - minutes left before the 07:30 New York deadline.
   The formation close comes from the frozen NYSE calendar in `config/portfolio_evidence_v1.json`, early closes included. A day outside that calendar is refused, never assumed.

**Flags.** These are nullable booleans that ChatGPT froze on 19 Dec. `publication_verified` is TRUE or FALSE (NULL when a writer was active or a read failed). `scorer_verified` is NULL with reason `producer_receipts_unavailable`, because production emits no scoring receipt yet. `common_vintage_verified` is NULL, since B2 decides it. `bound` is FALSE. A diagnostic binding is never promoted to a qualifying capture.

**Tables.** All three are append-only. They are written rows first and the run row last, and each is read back and compared with what was kept before the next is written:
- `v6_bind_rows`
- `v6_bind_pages`
- `v6_bind_runs`, which holds the manifest and its SHA-256; the binding id is a content address.

**Workflow.** `v6_bind_publication.yml` has three triggers:
- workflow_run after a successful sync on main, from the same repository, with a schedule or dispatch event;
- a research catch-up at 06:41 and 11:41 UTC, because a sync the watchdog starts raises no workflow_run;
- a dispatch naming a run and its attempt, which is read-only unless write=true.

Automated runs need the repository Variable `TFB_V6_BIND=on`, which defaults to off and is to be enabled only after review. `chain_dispatch.py` 1.2.1 lists the workflow under NOT_CHAINED with its reason; this is a table-only change.

## Unchanged

- The workbook and production.
- The shared archive and `TFB_BQ_AFTER_SYNC`.
- The v6 protocol, the capture script, `SEALING_ARMED` (False), the twelve windows and the session-240 decision.
- No purchase is made.

## Tests

`tests/test_v6_bind_publication.py` has 48 tests. They cover:
- a published sync;
- the kept duplicate, and reconciliation before the class filter;
- superseded, pending, not-written, missing or duplicated feed lines, and late publication;
- unstable pages, a changed feed line, and a writer seen before or after the reads;
- attempts, identity and a failed final job;
- read faults;
- the calendar with early closes and holidays, and outside its range;
- time parsing, the row-run rule and each vintage condition on its own;
- the read-back of every table, a lossy or altered read-back, and an idempotent rewrite;
- the gate, a named run needing its attempt, a read-only main, and the catch-up selection.

All 31 mutations of the guards are killed.

## Review of d0b4c415 (ChatGPT): HOLD R1–R6, fixed

The reviewer's regression file `tests/test_v6_bind_publication_review_d0b4c415.py` (SHA-256 `1e3315c98ec34a3a8271156dda8df8efb3b5da18ccb5993b28e84caa4d507fc9`) is added unchanged. It had 30 failures and 4 passes; all 34 now pass.

| Ruling | Fix |
|---|---|
| R1, read-back | The page count column is renamed `row_count` (ROWS is reserved), and every read-back column is quoted. Timestamps are read back as `FORMAT_TIMESTAMP` in UTC. Each value is normalised by its schema type, so the REST strings `"true"`, `"false"` and `"3"` compare equal to Python's values. Every selected field must be present; an absent nullable field does not count as NULL. |
| R2, attempt identity | The run and the jobs of its current attempt are read from `/actions/runs/{id}/attempts/{n}/jobs`. Each writer leg must be exactly one completed, successful job of this attempt and head, and must run inside the run: core-pages (Commodities_FX and Market_Leaders), global-markets and mutual-funds. Otherwise the result is `ambiguous_attempt`, or `unpublished` on a first attempt. |
| R3, receipts | Every feed line needs exactly one stamp: the last field, with an explicit offset. Both cockpits' embedded status must be OK. Each page's own `_Status` row must exist exactly once, say OK or PARTIAL_FRESH, name exactly this run, carry an explicit-offset stamp and give the published row count. Every stamp, from the feed line and from the page row, must fall inside its writer leg's interval and never after now. The **whole** evidence (feed-line and page-row text) must stay identical before, between and after the sweeps. |
| R4, completeness | Each required header (Symbol, Asset Class) must appear exactly once. Data rows must equal the count `_Status` says the sync published. The two complete sweeps are 60 s apart, and the evidence and the writer check are re-read between them. |
| R5, existing binding | A binding is reused only when exactly one run row exists, its manifest hashes to its `manifest_sha256` and binding id, and the run, page and row tables read back equal to the evidence. Otherwise the run Stops. |
| R6, operations | The listing pages back 30 hours, at most 10 pages of 100. `writer_active` and `read_failed` stay eligible for retry. Catch-up bindings do not wait, and the whole run keeps a 45-minute budget inside its 60-minute job. An unexpected exception logs only its type. |

Own tests have grown to 62 test cases. Mutations of the round-2 guards were checked: all are killed except `a <= b` on a writer interval, which the stamp-in-interval check already covers.

## Review of e3543e8d (ChatGPT): HOLD R1–R4, fixed

The reviewer's regression file `tests/test_v6_bind_publication_review_e3543e8d.py` (SHA-256 `950e1891cee549d2d05c470ddf79a4a385d74a6a71407bef821f5fc006ab0768`) is added unchanged. It builds its `_Status` rows with the producer's own `_status_stamp_row` and `_uv_page_state`. It had 10 failures and 5 passes; all 15 now pass.

| Ruling | Fix |
|---|---|
| R1, producer vocabulary | A page's own `_Status` row (column C) is accepted as SUCCESS, which the producer writes, or OK or PARTIAL_FRESH. The feed line keeps its own vocabulary: OK or PARTIAL_FRESH only, so SUCCESS in a feed line is refused. Failed, skipped and unproven are refused in both. |
| R2, clocks | Every stamp must match the strict format, and its offset is checked before conversion: hours up to 14, minutes up to 59, so `+02:60` is refused. Both cockpits' render times (Riyadh) must fall between the first writer's start and now. Otherwise the result is `ambiguous_attempt` on a rerun and `unpublished` on a first attempt, so a rerun cannot inherit yesterday's cockpit for the same run id. |
| R3, completeness | The header must be exactly as wide as `_Status` column H says the sync published. Symbol, Asset Class, Overall Score, Scoring Schema Version, Scoring Reco Source, Last Updated (UTC) and Warnings must each appear exactly once. A data row may still omit trailing blanks. |
| R4, manifest | The manifest now holds the publication evidence digest, the verified writer interval of each leg and both cockpit render times. A different feed line, page message or writer interval gives a different manifest; identical evidence and clocks give an identical one. |

Own tests have grown to 79 test cases. Each round-3 guard was mutated and every mutation is killed.

## Recheck of 86074c47 (ChatGPT): HOLD, one item, fixed

A cockpit's render time could change between the sweeps, or on the final read, and publication was still verified, so the manifest could hold a time that was never stable. The reviewer's file `tests/test_v6_bind_publication_review_86074c47.py` (SHA-256 `feb50c05a4c656567156c40834c7742ab38528e46a5aa14669e06a285199aeff`) is added unchanged. At 86074c47 it had 16 failures and 2 passes; all 18 now pass.

Fix: `_same()` now also requires `cockpit_at` to be identical on all three observations, as the review asked. In addition, each cockpit's run and render time, as the receipt reader normalises it (`run_riyadh`), are part of the compared evidence digest, so a change from a valid to an invalid value is also caught. (Corrected after merge: an earlier wording said "raw render text".) The two cockpits may differ from each other; each must stay the same. Own tests add one case for each cockpit, between the sweeps and on the final read (83 own test cases in all).
