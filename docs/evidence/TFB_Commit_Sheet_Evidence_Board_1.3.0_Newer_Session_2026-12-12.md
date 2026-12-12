# Commit sheet: a newer session in the archive rebuilds the Evidence Board inside its gap (evidence_board 1.3.0, 12 Dec 2026)

Found in the weekly review of Saturday 12 December 2026 (owner, 11:19 Riyadh: make the full review and do the required improvements).

## Why

The Evidence Board runs after every successful Daily Plan. So that it is rebuilt about four times a day and not eighteen, a run that finds a board younger than six hours returns before any query (1.2.0, `TFB_EVIDENCE_MIN_GAP_H`).

On Saturday 12 December the board was built at 07:29 Riyadh, in the minutes after the morning sync, on bars to 10 December. Friday's bars had not reached the archive yet. They arrived later in the morning. The three runs that followed the day's Daily Plan cuts (08:22, 09:21 and 10:21 Riyadh) each found "the board was built N h ago (under the 6 h gap)" and returned. The market-state row of the page, and the chance figures the Today Action Plan copies from it, stayed one session behind until the afternoon schedule.

The page is shadow: nothing on it changes a recommendation or an order. It is still read, and a market state dated two sessions back on the morning after a 2.9 % fall is the wrong picture.

## What changes

**`scripts/evidence_board.py` 1.2.2 -> 1.3.0.** A run that finds the board younger than the gap asks the archive one question before it returns: the last date on which 200 or more names of a market have a bar.

- `sql_last_session(ds)`: one SELECT on `symbol_bars_daily`, the date-partitioned table behind `v_symbol_candles`, for the last 14 days. Measured on 12 December: 23 MB a question. The same question through the view read 935 MB, which is why it asks the table.
- `page_bars(values)`: the board's own "Bars to" date per market, read from its MARKET STATE table. The run reads `A1:B12` once where it read `A1:A3`.
- `newer_sessions(page, archive)`: the markets whose date in the archive is later than the page's.
- `fresh_reason(head, age_h, ask)`: the decision. It rebuilds when a newer session is in and the board is at least `TFB_EVIDENCE_FRESH_MIN_H` old (1 hour).

**One session rebuilds the board once.** The board's own state query asks more of a name than the question can at that price: 250 bars of history, and 150 such names on the date. So a session the archive shows may not move the page's "Bars to", and the same question would then ask for a rebuild on every run (the outside review's finding on the first commit, and a fair one). A rebuild made for a session therefore writes it in the page's third row, which was blank: `Archive sessions seen: Tadawul 2026-12-10 · US 2026-12-11`. `page_seen()` reads the row back, later builds on follow-runs carry it forward, and a date counts as newer only when it is later than both that row and "Bars to" (`later_of`). The readers of this page find its tables by their headers, so the row moves nothing for them.

The run returns as the gap did, and says which, when: the board is younger than the floor (no question asked); the page shows no bars date; the archive holds no newer session; the archive does not answer. A fault in the question never ends the run.

Log lines:

- `the board was built 2.0 h ago (under the 6 h gap); no newer session in the archive: nothing written`
- `the board was built 2.0 h ago (under the 6 h gap) and the archive holds a newer session - US 2026-12-11 (the board: 2026-12-10): rebuilding`

**`.github/workflows/evidence_board.yml` 1.3.0.** One environment line, `TFB_EVIDENCE_FRESH_MIN_H: ${{ vars.TFB_EVIDENCE_FRESH_MIN_H || '1' }}`. Rollback: repository variable `TFB_EVIDENCE_FRESH_MIN_H=48` (any value at or above the gap switches the rule off).

**What does not change.** Past the gap, and by hand (gap 0), the run is 1.2.2 value for value and asks no question. The five queries, the page, the ledger and every figure are unchanged. No pick, level, decision or other page changes.

## Cost

One 23 MB question on each run held by the gap, about fourteen a day: roughly 0.3 GB a day. A rebuild that would not have happened before costs the board's five queries, at most once a market session.

## Checks

- `tests/test_evidence_board_v130_fresh.py`: 15 functions, 25 cases. The page reader (a market without a date, an unknown market, a look-alike table above and below the real one, the table's end); what is newer and what is not; the question's SQL and that it passes the SELECT-only check; the decision in each case; the row the page keeps (written, read back, only in the top rows, the later date kept, the 1.2.2 page when there is none); a run inside the gap on the 12 December case (the question, then the five queries, the page and the ledger written); an up-to-date board (one question, nothing written); the outside review's case (a session that does not move "Bars to" rebuilds once and never again, and a later session rebuilds once more); a build past the gap carries the row forward; the floor and its setting; by hand and past the gap (no question); a page without the table; three kinds of fault in the question (the run ends 0, nothing written, no ERROR line); version, header, workflow line and pins.
- The existing gap test (`test_e5`) passes unchanged.
- 41 undo checks, each removing or reversing one part of the change and run from source with no cached bytecode: 41 fail a test.
- Whole suite: see the pull request.

## Read-back after the merge

The first morning after a US session on which the board was built before the session's bars arrived: a later run prints the "newer session ... rebuilding" line and the page's "Bars to" moves. On other runs inside the gap: "no newer session in the archive: nothing written".
