# today_action_plan 1.19.2, news_macro_gate 1.16.0, learning_watch 1.4.1 - what is not known is not a GO

- **Why:** joint review with ChatGPT, 23 Dec 2026. A gate row dated ahead read as just written, a GO past its limit stayed GO, an empty latest row let an earlier GO stand, and a BLOCK on a company reached no pick. The first version read the BLOCKs out of a cell that is cut at 1,500 characters: of fifteen it found thirteen, and words in a headline could make one.
- **Gate:** each run writes one whole record to `_News_Gate_Names` before its own row: the companies it looked at, those whose SEC filings were read, every BLOCK, whether the list was read, the company sources that failed. The list takes the latest plan's picks after the holdings, inside the same limit.
- **Page:** the latest row alone counts, with a verdict and a real time not after this run. The companies come from the record by the run's id and time. Without a whole record the tile reads GO, MACRO ONLY. A paper pick says what the gate says of its company, or that the gate did not look at it.
- **Learning:** the page says POSITIVE EVIDENCE - REVIEW REQUIRED where it said PROVEN; the stored word stays.
- **Unchanged:** the gate stays observe-only; no decision, order, size, verdict rule or public log changes (the public report holds a count of the filings read, no name).
- **Tests:** `tests/test_tap_v1192_news_word.py` and the gate's suites. **Rollback:** git revert.

## After the review of 232c7d94

- "Filings read" needs the SEC's own answer for that issuer: its number, every list of the same length, a form and a time for each filing, the items of each recent 8-K. Anything else is a failed source; what such an answer does hold is still read.
- A GO speaks of the companies only when at least two company-news sources, beside the SEC, answered without a fault and with something. Else GO, MACRO ONLY, with the failed sources named. A known BLOCK is always shown.
- Both tabs are read to their last row. The record is one row, written over the last one, and the gate's row carries its SHA-256 (new last column, named in an existing tab too). A record without that digest, or with a key twice, clears nothing.
- Every reason of a BLOCK is kept. A time counts only in the exact form that the gate writes.
