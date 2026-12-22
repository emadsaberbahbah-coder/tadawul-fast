# Commit sheet: paper_recommendations 1.0.0, 18 Dec 2026

## Why

The owner wrote on 18 Dec 2026 at 00:58 Riyadh: a buy recommendation should not disappear after one day, and the system should measure whether our buys achieved the best return.

The audit that night found the page's INVESTABLE label short-lived:

| Measure (31 Oct–17 Dec) | Value |
|---|---|
| Buy episodes | 682, on 317 names |
| Median life | 2 sessions |
| Episodes that lasted one session | 44% |
| Episodes that lasted three sessions or fewer | 73% |

On US names, using USD liquidity and exact sessions, the buys had no edge:
- 5 sessions: −0.02 pp, 53% beat the median name.
- 10 sessions: −0.16 pp, 51% beat it.

ChatGPT's P1 ruling, the same night:
- Formation on the last US session of each week, with entry at the next scheduled open.
- A four-week hold.
- No duplicate positions and no reset of the holding clock.
- The daily label history is kept apart from the active paper recommendations.
- Stop- or SELL-triggered exits are separate registered experiments.

## What it does

`scripts/paper_recommendations.py` 1.0.0 reads only the archive.

**Formations.** The weekly formations come from portfolio_evidence's frozen NYSE calendar, starting 30 Oct 2026.

**The label.** At each formation, the page's own INVESTABLE label is read from the latest capture of each page between the formation close and the next open.
- A name qualifies if it is US-listed, an equity, priced above 0, and has a 30-day dollar volume of at least 1,000,000 USD.
- A name labelled on Global_Markets or Market_Leaders counts.
- If no Global_Markets capture falls in that window, the formation adds nothing. A later capture is never used instead.

**A recommendation.**
- **Entry:** at the adjusted open of the next session.
- **Exit:** at the entry open of the fourth formation that follows.
- **Re-selection:** if a held name is labelled again, it is counted as re-selected. Nothing is added and the clock is not reset.
- **After exit:** the name may enter again.

**Its result.**
- Gross, and net of 0.30% a side (the research registry's base cost).
- SPY and RSP over the same two opens.
- An open recommendation is marked at its last close.

**States.** Each recommendation is in one of these states:

| State | Meaning |
|---|---|
| pending | Its entry session has not yet come |
| no_bars | The price data are missing; this is not counted as unfilled |
| unfilled | There is no valid bar at the entry open; it is never filled later |
| open | Held, marked at its last close |
| closed | Held four weeks and exited |
| open_unpriced | Open, but it cannot be marked at a close |
| exit_unpriced | Its exit open has no valid bar |

**Prices.** The deep set's daily bars where they reach the entry session, otherwise the research history. One source is used for the whole of a recommendation.

**Writes.** Both tables are append-only:
- `paper_rec_runs`: one row per run, with the report (counts only) and its SHA-256.
- `paper_rec_episodes`: every recommendation as it stood at that run.

**The log.** Counts and averages only, never a symbol.

**Workflow.** `paper_recommendations.yml` runs Tuesday to Saturday at 07:37 UTC. Kill switch: `TFB_PAPER_RECS=off`.

## Known limit, and the next step

The deep set (`symbol_bars_daily`) holds bars for about half of the names the page has labelled. The research history stops being collected after 31 Dec.

The next change adds the active paper recommendations to the deep set. Their bars will then continue, so no recommendation is left unpriced after December. Until then, a name without bars is recorded as no_bars, never as a loss or a gain.

## Tests

`tests/test_paper_recommendations.py`, 7 tests:
- the formations, including Thanksgiving week and the Christmas Friday;
- the label window;
- re-selection without reset or duplicate;
- the exit at the fourth formation;
- re-entry after the exit;
- a formation without a capture;
- Market_Leaders-only labels;
- prices, costs and benchmarks;
- every state;
- the source choice;
- no symbol in the report or the log;
- `main()` on stand-in queries;
- the workflow, the pin and the CI list.

Results:
- 10 of 10 mutations caught (the zero-volume filler case was added for the one that first survived).
- 30 tests pass with the portfolio evidence suite.

## What stays unchanged

No page, gate, plan, label or order changes. Nothing live reads the two new tables.

The page wording that ChatGPT recommended, "Selection skill unproven. Historical and forward validation in progress", is a separate display change.

## 1.1.0: ChatGPT's review of 1.0.0 (head 370f250f)

ChatGPT returned a P1 suite, `tests/test_paper_recommendations_review.py`: 10 of its 11 cases failed on 1.0.0. The suite is now in the repository as ChatGPT sent it, and all 11 pass. Recording stays off until ChatGPT's recheck passes.

**1. Weekly membership.**
- A formation is final only once its entry open (its deadline) has passed. Before that, its names are provisional. They are counted apart and are never recommendations. A later weekend capture can no longer remove a recommendation that was already counted.
- A final formation reads, on each page, the latest complete capture after its close and before its deadline. A capture is complete if it holds at least 95% of the page's median rows. The capture times and row counts are its evidence.
- The first complete run that records a formation as final freezes its captures. Later runs read the same captures. If a different latest capture or a different membership appears, it is flagged (`capture_changed`, `membership_changed`) and never silently used.
- Both pages are kept. A name labelled on both pages is one recommendation, and both pages are recorded on it. Names are sorted.
- Each formation has a membership digest. It is kept in the archive, not in the public report, because a digest of a short list of names can be reversed by trial.
- Each recommendation has a stable episode id, built from the formation and the name.
- Every formation before `FORWARD_START` is a replay and is labelled as such. `FORWARD_START` is None for now: the forward trial is not armed, so everything is a replay.

**2. Fills.**
- An entry is resolved before it can block a later selection.
- A verified non-trading day at the entry (a bar with zero volume) makes the recommendation unfilled. It holds nothing, and the name may be selected again.
- Missing evidence (`no_bars`) is unresolved. It is neither a holding nor a fill. A re-selection of the same name is deferred and counted as blocked, never added as a duplicate.
- `pending` is used only when the entry session has not yet completed.
- An exit whose session has passed without a price (`exit_unpriced`) keeps the name blocked.
- A closed holding's age stops at its exit: four weeks.

**3. Prices.**
- A valid close is kept even when the open is missing.
- Each recommendation and each benchmark chooses its source by the exact dates it needs: the entry open, plus the exit open or the mark's close.
  - The deep set is used when it decides all of them.
  - Otherwise one complete alternative, the research history, is used for all of them.
  - Two sources are never mixed in one return, and the source is never chosen by outcome. A verified non-trading day is never overridden by another source.
- Flags: `source_conflict` when a second source decides differently, and `stale_mark` when a mark is older than the last session.
- Closed and unfilled outcomes are final. Later runs carry the archived outcome, so a deep-set rotation cannot undo it. A recomputation that differs is flagged (`stored_conflict`) and never applied. A benchmark that the archived row lacked may be filled in, but never changed.

**4. Reporting.**
- Every figure states its denominator: the paired count, the missing count, mean net, mean and median excess, and wins among the pairs. There is no bare win rate.
- With `--universe`, each closed recommendation is ranked within its formation's eligible universe over identical opens, reporting its percentile, its excess over the universe median, and the coverage (priced / eligible).

**5. Publication.**
- The episodes are loaded, then read back and matched by count and digest. Only then is the run row written, and the run row is read back too.
- A zero-row or short load records no run.
- An episode write without a run row is ignored by every later run.
- A run whose report equals the last complete run's is not written again.

**Workflow** (`paper_recommendations.yml` 1.1.0):
- Scheduled and dispatched runs pass `--universe` and do not record.
- Recording needs the repository Variable `TFB_PAPER_RECS_WRITE=on`, which defaults to off. With it set, a scheduled run, or a dispatch with `write=true`, records.

**Tests:**
- `tests/test_paper_recommendations.py` was rewritten for 1.1.0 (PR1–PR10, 10 tests).
- ChatGPT's 11 cases pass unchanged.

## 1.2.0: ChatGPT's recheck of 45b4e3e6

ChatGPT sent three suites: `tests/test_paper_lifecycle_45b.py`, `tests/test_paper_publication_45b4e3e6.py` and `tests/test_paper_rank_review.py`. 21 of their 25 checks failed at 45b4e3e6. All three suites are now in the repository as ChatGPT sent them, with byte-identical sizes. All 25 checks pass, with its 11 earlier cases, our 10 tests and the portfolio suite: 69 in all.

**ChatGPT's ruling on missing entry evidence.**
- A later signal is recorded as blocked while the earlier outcome is unknown.
- An unresolved entry is not a fill, not a holding and not a scored return. It is never released by elapsed time.
- A verified unfilled entry releases the name.
- A confirmed purchase is released only by an evidenced exit.

**Membership.**
- The roster itself is frozen. Each run row keeps every final formation's names, pages and capture evidence privately, in the `membership` column, with its SHA-256. Later runs restore it.
- A changed capture, a missing capture or a different list is flagged. It never replaces or erases the roster.
- Completeness is judged against the median rows of the page's last 20 captures available by the deadline. A lone first capture is its own reference.
- A missing row count is used but flagged `capture_unverified`.
- Two rows of one name with the same snapshot date and different values are a label conflict. The name is left out and counted. (The real archive has 0 such rows in 42 captures and 1,328 labels.)

**Lifecycle.**
- A confirmed entry is immutable. If its source rotates out, the episode becomes `exit_unpriced`, or keeps its last mark flagged stale. It never becomes `no_bars`.
- Conflict flags are kept as history.

**Prices.**
- A day without volume in any source, at any needed date, is a verified halt. This holds for episodes, benchmarks and the universe alike. A source that prices that day is flagged `halt_conflict`.
- An open episode is marked by the source with the latest complete pair.

**Benchmarks.**
- Benchmarks are resolved on the episode's own frozen dates, even after the name leaves the data.
- Excess is always the episode's own net less the benchmark.

**Ranks.**
- An episode is ranked only if its name is in the formation's eligible universe with the same gross over the same opens. Otherwise it is unranked, with the reason: absent, unpriced, conflicting, eligible_changed or no_universe.
- The universe reads stock and fund history, as the episodes do, with the same halt veto.
- The eligible roster's size and digest are pinned at the first ranking. A later difference withholds that formation's ranks.

**Publication.**
- The episodes digest covers every field, and episode ids must be unique.
- The run row carries the report, the membership and a content key, each with its SHA-256. The content key covers the report and the episodes, without run ids or the carried mark. All are read back before commit.
- They are verified again on restore. A committed run that no longer verifies stops every later run for reconciliation. Orphan episode writes are still ignored.
- A run is skipped only when the report, the content key and the membership all match the last committed run.
- The `--out` file says `committed: true` only after both read-backs.

**Reporting.** Per formation, the report gives:
- labelled = new + reselected + blocked;
- the fill outcomes;
- closed = ranked + unranked;
- the ranked mean gross, universe median, mean percentile, the above-median and top-quartile counts, and coverage.

**Checked on the real archive (read-only, counts only).** The new label SQL and universe SQL run in seconds. The 30 Oct formation has 3,685 eligible names, 3,558 of them priced.

**Before arming.** Recording stays off. ChatGPT also asks for:
- a read-only integration check of the real SQL;
- an isolated test write before scheduled writes are enabled;
- for any forward use, proof that the page read completed before the open.

## 1.2.1: ChatGPT's recheck of 4b21f4ee

ChatGPT accepted the no_bars blocking rule. Its three new suites found 11 failing checks, out of 14 at 4b21f4ee:
- `tests/test_paper_endpoint_evidence_4b21f4ee.py`
- `tests/test_paper_freeze_4b21.py`
- `tests/test_paper_rank_consistency_4b21.py`

The three suites are now in the repository as ChatGPT sent them, with byte-identical sizes. All 14 checks pass. Every paper suite and the portfolio suite pass: 151 tests.

**Endpoint evidence.**
- Every source's evidence at every needed date is read before a complete pair is chosen.
- A zero-volume exit in a source that lacks the entry still halts the exit. Before, such an episode could close at a gain and open a second position.
- A mark never falls on a day that another source shows without volume (`halt_conflict`).

**Immutable evidence.**
- A verified exit halt is carried like a final outcome.
- A confirmed entry that the same source later restates is flagged `stored_conflict`. So is a fresh basis that disagrees over the stored span.
- An open mark never goes back to an older one.

**Freeze.**
- Empty weeks (`no_capture`) are frozen too. A capture backfilled later cannot add a formation behind committed episodes, and that case is flagged.
- A run that would drop a committed episode stops.
- `capture_unverified` survives restoration.

**Recovery.**
- Restoring needs exactly one run row for the last run.
- If runs are recorded but the episode table is missing, the run stops, a dry read included.

**Ranks.**
- A pick is ranked on its own matched universe value, with exact ties, so it cannot beat itself.
- The universe's eligibility treats same-snapshot conflicts the way the labels do. On the real archive the 30 Oct counts are unchanged: 3,685 eligible, 3,558 priced.

Recording stays off.

## 1.2.2: ChatGPT's recheck of 8b4b15e3

ChatGPT's two suites found 10 failing checks, out of 11 at 8b4b15e3:
- `tests/test_paper_halt_rotation_8b4b15e3.py`
- `tests/test_restore_8b4.py`

The two suites are now in the repository as ChatGPT sent them, with byte-identical sizes. ChatGPT's candidate patch is applied as written. All 11 checks pass, and 162 paper and portfolio tests pass.

**Exit halts.** A known exit halt is kept even when no source has the entry. Before, a later backfill could close the position at a false gain and allow a second purchase.

**Dated halt evidence by role.**
- Halt evidence is kept for the stock, SPY and RSP separately, in the episode's private, digested flags (`halt_day_<role>_<date>`).
- A halted endpoint stays unavailable after its source rotates out. A missing benchmark can still be filled.
- These flags are not counted in the report.

**Mark floor.** A carried mark passes the same halt test as a fresh one. A mark never rolls back to, or before, a date found halted (`mark_floor_<date>`). A later usable pair is valid.

**Restore.**
- A changed row count at the same capture time is flagged `capture_changed`.
- The content key binds the private roster.
- Every run marker's time must agree with its run id before the latest run is chosen.

Note: the content key changed, so no earlier committed key exists to reconcile; nothing has been recorded yet. Recording stays off.

## 1.2.3 — Frozen benchmark returns against later halts

This answers ChatGPT's note on d60314f5: "before activation, flag later benchmark halts that contradict frozen prices."

A carried SPY or RSP return can lose its basis later. If a source now shows a verified halt (zero volume) on the episode's entry or end date, the return is withdrawn:
- it is flagged `benchmark_conflict` and `stored_conflict`;
- its value, source and excess are removed.

The halted date is then kept in the episode's private, dated evidence, so a later clean bar cannot bring the return back. The stock's own result and the other benchmark are unchanged. A halt that does not fall on an endpoint changes nothing.

Tests are in `tests/test_paper_bench_frozen_halt.py`: 4 tests, of which 2 fail on 1.2.2. All 166 paper and portfolio tests pass. Recording stays off.

## 1.3.0: what had to exist before recording is switched on

On 22 Dec 2026 ChatGPT ruled 1.2.3 "NOT READY" for recording, then accepted the design below with changes. Recording is still off.

**Proof that a page was read before the open.**
- `captured_at` is stamped before the page is read, so it proves nothing about the end of the read.
- A replay now reads the last write of the capture's daily partition from `INFORMATION_SCHEMA.PARTITIONS`.
- A forward week needs the row that the archive job appends when its load is done (`capture_completions`, `archive_to_bigquery` 1.4.0). The stored page must still have that row's count and digest.
- A capture finished at or after the open is dropped before the completeness median is taken. In ChatGPT's case, a late capture of 50 rows would have pulled the median from 950 to 900 and let a 900-row capture through.

- The choice is made on what was there at the open. A capture that was lost or altered later still counts in the median, with the number of symbols it had when it was loaded.

**Lost captures.** A second archive run on the same UTC day replaces that day's partition. Each completion row names the captures that its load replaced, so a lost capture is known. The week is `unverified` for good (no roster, no episode) in any of these cases:
- the page to use is empty, is no longer stored as it was, or holds another number of symbols than its row says;
- a capture is not accounted for anywhere in the range that the choice rests on. That range runs from the oldest of the twenty reference captures to the open, because a hole there can move the median and so the choice. While there are fewer than twenty, it runs from the start of the evidence.

An older capture never takes its place.

**One reading.** The evidence, the labels and the eligible names are separate queries. A run that makes a week final reads the evidence again after the last of them. If anything changed, it records nothing and the next run tries again.

**Frozen universe.** The eligible names of a week are written once to `paper_rec_universe` by the run that freezes its roster, and read back. Ranks use those names only. If any of them is missing later, the run stops. A week recorded without its names is never ranked. On the real archive the new query gives 3,685 names for 30 Oct, as before.

**Forward trial.**
- `FORWARD_EVIDENCE` is 2026-12-24. From that day on, every capture of the two pages must have its completion row. Nothing older counts for a forward week. This change must therefore be merged before that day's first archive run.
- `FORWARD_START` is 2026-12-31. That week closes on 31 Dec at 21:00 UTC, enters on 4 Jan 2027 and exits on 1 Feb.
- A week counts as forward only if a run had been seen recorded before its close. The new table `paper_rec_commits` keeps that time, written after the read-back. A run that starts before the close and is recorded after it does not count.
- Otherwise the week is a replay, flagged `not_prospective`.
- The forward trial has its own book, and the report never adds replay and forward figures together.

**Rehearsal.** The owner's Variable `TFB_PAPER_RECS_WRITE` has a new word, `rehearse`. The run then uses four tables of its own (`paper_rec_rehearsal_*`):
- Pass 1 starts from nothing and must record a new run with at least one episode, read back.
- Pass 2 has the same clock and the same archive answers, prices included. It must restore pass 1's run and give the same digests. It is stopped before it can send a load.
- An earlier rehearsal does not count. A query or a load that names a real paper table stops the run.

**Schedule.** Two more runs, on Monday and Tuesday at 16:37 UTC, record a week's roster after the open and before that night's archive run.

**The replay had no look-ahead.** For the eight weeks from 30 Oct to 18 Dec, all 48 captures between the close and the open finished 3 to 107 seconds after their stamp. The latest one finished 3.8 hours before its open, and no partition was written after its open.

**Cost of a missing row.** One completion row that could not be written leaves up to about three forward weeks unverified. The archive therefore tries that row twice, under one fixed job id, so it is never written twice.

**ChatGPT's reviews**
- HOLD on de978e8e: six P1 and three P2 findings, all fixed, each with its case as a test. Ten of the fixes were also broken on purpose, one at a time, and a test failed each time.
- HOLD on 686a4088: three more P1 findings, all fixed: a hole before the apparent winner's day, an empty or shrunken page, and commit rows left without any run.
- HOLD on 39f4bf2c: two more P1 findings, both fixed with its cases as tests: a hole before the first of fewer than twenty captures, and a page without a symbol column.
- HOLD on 0d5942a3: one more P1 finding, fixed with its case as a test. A page with only a header has no row in `v_universe`, so it was not seen when its completion row was missing too. The captures now come from the archive tables themselves. On the real archive the new query gives the same 53 captures a page.

ChatGPT's file `tests/test_paper_review_686a4088.py` is in the repository as sent (SHA-256 starts `9db98e0da342e548`). 7 of its 16 tests failed on 686a4088, and all pass now.

**On the real capture times.** With the archive's own capture list, all eight past weeks stay final. With one recorded capture a day from 24 Dec, 31 Dec becomes the first forward week.

**Tests.** `tests/test_paper_forward_130.py` (44 tests). Two lines of `tests/test_paper_recommendations.py` changed: the version pin, and one expected flag list, because a roster without completion evidence is now flagged. ChatGPT's own suites are unchanged and pass.

**Order of steps**
1. Merge.
2. The owner sets `TFB_PAPER_RECS_WRITE` = `rehearse` at https://github.com/emadsaberbahbah-coder/tadawul-fast/settings/variables/actions.
3. The next scheduled run rehearses and prints `REHEARSAL PASSED` or `REHEARSAL FAILED`.
4. After a pass and ChatGPT's approval, the owner sets the value to `on`, before 31 Dec 21:00 UTC.
