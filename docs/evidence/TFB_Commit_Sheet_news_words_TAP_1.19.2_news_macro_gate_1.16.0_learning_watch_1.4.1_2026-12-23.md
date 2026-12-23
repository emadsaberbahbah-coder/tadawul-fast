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

## After the review of 581773f8 (five P1, two P2)

1. A company is covered by news of its own: two sources, each asked about that company and each with an article about it. The record holds, for each name, the articles by source; 0 is a search without a match, and a search that failed is listed apart. Macro articles and articles about others count nowhere.
2. An article counts when it is of this run, matched to the issuer, dated, inside 72 hours and not in the future (`name_news()`).
3. `edgar_fault()` checks each cell: text, the accession format, a form spelt as the SEC spells it, items as codes, two dates that agree and are not in the future. An adverse item that can still be read in a damaged answer is kept; the company is not "read".
4. One filing written twice keeps every item in any order, and is not a whole answer. A ticker given to two issuers, or once without a readable CIK, clears nobody.
5. A working purchase and a ticket that waits for verification say what the gate knows, in the paper mode and outside it. The instruction stays; a BLOCK follows it and the rest is among the reasons. The tile counts the companies read whole among those looked at and today's open picks: GO, GO PART READ, or GO MACRO ONLY.
6. (P2) The scope takes the picks of the plan's own last day; a last day without a pick adds none.
7. (P2) A record with a name or a source twice, an unknown source, or a source both answered and failed is refused.

Live effect: words on the Today page and the gate's own record. No verdict, order, size or decision changes.

## After the review of 0f8568d9 (five P1)

1. Every purchase working at IBKR is asked about. One without an open pick (its pick waits, was withdrawn, or there is none) gets a step of its own when there is a BLOCK on it; the order and its cash stay. The tile counts it among the companies and names each known BLOCK apart from the coverage.
2. A ticker beside an exchange's name links on the listing's own exchange alone and as the whole symbol. For coverage a ticker without an exchange is not enough; the issuer's name still is.
3. A JSON answer counts only with its list of articles and each field in its own type; what can be read in a damaged one is kept and covers nobody. An error under HTTP 200, a source without its key and a name over the number of requests are failures of that company's search.
4. A CIK is a whole number or one to ten ASCII digits. Filings speak for a company only when the answer carries its CIK.
5. A form that begins like a current report and is none of the SEC's other forms is taken for one, and the answer is not whole. Items are ASCII codes that Form 8-K has. A filing accepted after the run is no evidence and has no other date to stand on.

Agreed with the reviewer: a quiet company, searched without a match, is not covered, and reads apart from a failed search.

## After the review of 9b2e01a8 (six P1, P2)

1. The capture keeps the day part of every purchase. The step of a BLOCK names the shares in day orders of a session that has closed as to be verified, on every path.
2. The ticker is read as the whole symbol: any other mark or class after it is another security (`^P`, `-1`, `/1`, `_UN`, ` PR A`).
3. Each article is read by itself. A damaged time costs the source its credit for that company and never the adverse headline beside it.
4. An answer that says an error is a failure, also with articles beside it. The address must be a web address, the time readable, and the other fields that are read must be text.
5. The SEC's other 8-K forms are current reports under their exact spelling and their items are read. Another form with items of Form 8-K is a contradiction: the answer is not whole and the item stands.
6. One cutoff, the run's own time, for coverage and for a company's flags. A filing whose time names a later moment in any spelling gives no evidence and has no date to fall back to. Macro stories keep their hour of tolerance.
7. (P2) The tile of the buys names purchases of other names; no company checked and no purchase is GO, MACRO ONLY; a further part of the SEC's list that reaches the 30 days makes the answer not whole.

## After the review of 40f69ed7 (three P1)

1. Stories about a company are held to the 72 hours before the run before copies are folded and stories are clustered (`usable_now()`, `usable_first()`). A copy with a damaged time, an old one or one to come is recorded and puts nothing out. The macro window is its own, as before.
2. Marketaux articles beside an error are read; the source has no credit for that company.
3. The RSS sources are held to the same fields as the JSON ones (`feed_fault()`): no error in the feed, and a title, a web address and a time on each item. What can be read stays.

## After the review of 50070892 (four P1)

Storage identity, evidence and independence are three things now.

1. A story that may not speak at its run is recorded under an ID of its own, so a good copy of a later run is new and is remembered. Rows written before this version block nothing.
2. A story about a company is one observation for each address and headline (`observation_id()`), fresh or remembered, in any order. Independence is still counted by publisher. In the first 72 hours a story of the old kind may be recorded once more under its new ID.
3. An error of a feed is recognized in its attributes too, and an address needs a host's name, in the RSS and in the JSON sources.
4. A time at the edge of the calendar is no time: the fault is that article's alone.

## After the review of 24a9c940 (two P1, two P2)

1. A publisher has one voice on an event of a company (`one_voice()`), for the denials, the grade and the direction: the story that asserts the event before its own denial, the falling reading before another. All observations stay on record. Macro stories count as before.
2. The time of publication is part of a story's ID, and a copy with a later time is not folded away: a story given out again is remembered from its last publication. It confirms nothing more.
3. (P2) A company story's time is rounded up to the minute in the cell, so memory never speaks before it was published. A feed whose status says an error has no credit.

## After the review of 14e59e9b (two P1, one P2)

1. `one_voice()` chooses the independent voices on an event of a company from all its stories at once: each publisher once, each headline once, as many as can be had. A publisher asserts before it denies, and says it as a fact before as a rumour. No order of the stories changes a grade or a direction; every permutation of the reviewer's four stories is a test.
2. (P2) The stored time of a company's story keeps its seconds. Readers that take the first 16 characters read the minute as before.

## After the review of 2f69196b

1. The same short headline (under 25 characters after normalising) on two sites was two voices, so a short denial copied once removed a BLOCK. `one_voice()` now compares headlines of any length (`headline_key()`). Macro stories keep the 25-character rule of `origin_key()`.
2. The headline shown for an event of a company is one of the voices its grade and direction rest on (`event_headline()`): a denial is shown only when the denials carry the event. The macro page is as before.
