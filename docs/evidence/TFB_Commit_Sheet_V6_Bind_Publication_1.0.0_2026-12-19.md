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
