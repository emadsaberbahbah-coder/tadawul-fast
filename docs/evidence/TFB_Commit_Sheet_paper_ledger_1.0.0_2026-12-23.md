# paper_ledger 1.0.0 - what became of every sealed decision

- **Why:** O1 (sections O3 and O5) follows every decision, executed or not, from the start of the year. The receipt says what was decided and the portfolio engine how it executes; this runs both on the stored prices and appends the result.
- **Change:** `scripts/paper_ledger.py` and `.github/workflows/paper_ledger.yml` (Tuesday to Saturday, 09:41 UTC). Two accounts, never added together: the paper portfolio of each source with the registered sensitivities and the feasibility arm F1, and every name, bought or passed over, by one hypothetical ticket, after 1, 5, 20 and 60 sessions beside SPY and by the exit rule.
- **Append-only, in streams:** a portfolio by one way, or one name of one decision. A second run adds nothing. A figure that changed tells the whole stream again as its next revision, with the session from which it changed; the earlier telling stays. The highest revision counts, so no two events contradict each other.
- **Late is not missing:** a run tells only what happened up to the last session that every followed name is stored for; a name whose prices stopped is waited for ten sessions.
- **Rehearsals** are never in one portfolio with decisions of record.
- **Not here:** the comparison of selected names with the eligible names at equal weights.
- **Switch:** `TFB_PAPER_LEDGER_WRITE`, the owner's repository Variable, off by default: the run then says what it would append.
- **Unchanged:** every page, the plan, the exit rule, every order. **Tests:** `tests/test_paper_ledger.py`. **Rollback:** the Variable, or git revert.
