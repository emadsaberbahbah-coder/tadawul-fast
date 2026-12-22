# paper_portfolio 1.0.0 - the executable paper portfolio of O1

- **Why:** O1 (section O3) measures the system on a portfolio that executes on paper what was decided before each session. The paper book's arm A decides a session's cash with that session's later prices; it stays as it is for comparability.
- **Change:** a pure engine, no reading and no writing: orders of sealed receipts, reservations before the open at the limit with the commission, DAY limit fills (the low strictly under the limit), the buy day's stop, gaps, whole-share half sales, dividends and splits in cash, the volume cap, and after each close the live exit rule itself (`exit_plan.exit_levels`). Ledger rows with an id that does not hold their figures, so a restatement is found and never written over.
- **Evidence:** on 400 random histories one position equals `exit_replay.walk()`, the reviewed replay of the live rule, to 1e-9. Cutting the prices at any session leaves every earlier row the same.
- **Not here:** the runner that reads receipts and prices and appends the ledger; the names passed over (O5); seat and risk limits of its own (the plan's row already carries the plan's).
- **Unchanged:** everything live. Nothing calls this file. **Tests:** `tests/test_paper_portfolio.py`. **Rollback:** git revert.
