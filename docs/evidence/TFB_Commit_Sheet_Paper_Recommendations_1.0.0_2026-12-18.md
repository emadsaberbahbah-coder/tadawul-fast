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
