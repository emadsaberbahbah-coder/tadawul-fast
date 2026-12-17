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
