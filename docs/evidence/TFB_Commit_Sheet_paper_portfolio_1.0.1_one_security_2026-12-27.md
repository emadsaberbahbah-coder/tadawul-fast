# paper_portfolio 1.0.1: one position a security (27 Dec 2026)

**What was wrong.** The registry's line is "One position a name. A name that is held is not bought again." The portfolio compared the letters of the decisions. The reviewer bought 22 shares of QQA-B.US at 100 dollars with 20,000 dollars, and on the next session 22 of QQA.B.US: two positions of 11 %, the largest told as 11.0025 % of the equity, and one security at 22 % where the line of a name is 12 %. Found in the review of ef1a6536 (message 101).

**What changes.** Two questions are asked of the security and not of its letters, by `core/symbols/security.py`, the rule that the plan, the calendar and the receipt already have: is the name held in this portfolio, and has one source decided it twice for a session. A second spelling of a held security is turned away with the same words as before ("already held in this portfolio"). Two spellings in one session are one name decided twice, which ends the calculation with an error, as two equal names did; the receipt refuses such a day before that.

**What does not change.** Prices, evidence, rows and their ids keep the letters of the decision. Every size, line, fill, stop, cost and sale is as it was; a portfolio without two spellings of one security gives the same rows. No setting. The ledger is off (`TFB_PAPER_LEDGER_WRITE`), so no stored row is told again.

**The file is a parent of the operating registry (draft).** It is to be on main before the designated rehearsal.

## Tests
`tests/test_paper_portfolio.py`, P14: the reviewer's case in both orders of the two spellings with QQAB.US, another company, bought beside it; two spellings in one session, both orders; a security that was sold may come back under either spelling. Three of the cases fail on 1.0.0.

**Rollback:** git revert.
