# paper_ledger 1.0.0 - what became of every sealed decision

- **Why:** O1 (sections O3 and O5) follows every decision, executed or not, from the start of the year. The receipt says what was decided and the portfolio engine how it executes; this runs both on the stored prices and appends the result.
- **Change:** `scripts/paper_ledger.py` and `.github/workflows/paper_ledger.yml` (Tuesday to Saturday, 09:41 UTC). Two accounts, never added together: the paper portfolio of each source with the registered sensitivities, and every name, bought or passed over, by one hypothetical ticket, after 1, 5, 20 and 60 sessions beside SPY and by the exit rule.
- **Append-only:** a row's id is made of what it is about. A second run adds nothing; a figure that changed is one restatement row and the first row stays.
- **Late is not missing:** a run tells only what happened up to the last session that every followed name is stored for; a name whose prices stopped is waited for ten sessions.
- **Rehearsals** are never in one portfolio with decisions of record.
- **Not here:** the feasibility arm F1, withdrawals after the seal, the comparison of selected names with the eligible names at equal weights.
- **Switch:** `TFB_PAPER_LEDGER_WRITE`, the owner's repository Variable, off by default: the run then says what it would append.
- **Unchanged:** every page, the plan, the exit rule, every order. **Tests:** `tests/test_paper_ledger.py`. **Rollback:** the Variable, or git revert.
