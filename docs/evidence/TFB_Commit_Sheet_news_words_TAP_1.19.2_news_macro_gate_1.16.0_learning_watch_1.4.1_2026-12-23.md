# today_action_plan 1.19.2, news_macro_gate 1.16.0, learning_watch 1.4.1 - what is not known is not a GO

- **Why:** joint review with ChatGPT, 23 Dec 2026. A gate row dated ahead read as just written, a GO past its limit stayed GO, an empty latest row let an earlier GO stand, and a BLOCK on a company reached no pick. The first version read the BLOCKs out of a cell that is cut at 1,500 characters: of fifteen it found thirteen, and words in a headline could make one.
- **Gate:** each run writes one whole record to `_News_Gate_Names` before its own row: the companies it looked at, those whose SEC filings were read, every BLOCK, whether the list was read, the company sources that failed. The list takes the latest plan's picks after the holdings, inside the same limit.
- **Page:** the latest row alone counts, with a verdict and a real time not after this run. The companies come from the record by the run's id and time. Without a whole record the tile reads GO, MACRO ONLY. A paper pick says what the gate says of its company, or that the gate did not look at it.
- **Learning:** the page says POSITIVE EVIDENCE - REVIEW REQUIRED where it said PROVEN; the stored word stays.
- **Unchanged:** the gate stays observe-only; no decision, order, size, verdict rule or public log changes (the public report holds a count of the filings read, no name).
- **Tests:** `tests/test_tap_v1192_news_word.py` and the gate's suites. **Rollback:** git revert.
