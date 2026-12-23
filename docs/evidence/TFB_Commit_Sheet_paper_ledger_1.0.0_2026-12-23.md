# paper_ledger 1.0.0 - what became of every sealed decision

- **Why:** O1 (sections O3 and O5) follows every decision, executed or not, from the start of the year. The receipt says what was decided and the portfolio engine how it executes; this runs both on the stored prices and appends the result.
- **Change:** `scripts/paper_ledger.py` and `.github/workflows/paper_ledger.yml` (Tuesday to Saturday, 09:41 UTC). Two accounts, never added together: the paper portfolio of each source with the registered sensitivities and the feasibility arm F1, and every name, bought or passed over, by one hypothetical ticket, after 1, 5, 20 and 60 sessions beside SPY and by the exit rule.
- **Append-only, in streams:** a portfolio by one way, or one name of one decision. A second run adds nothing. A figure that changed tells the whole stream again as its next revision, with the session from which it changed; the earlier telling stays. The highest revision counts, so no two events contradict each other.
- **Late is not missing:** a run tells only what happened up to the last session that every followed name is stored for; a name whose prices stopped is waited for ten sessions.
- **Rehearsals** are never in one portfolio with decisions of record.
- **Not here:** the comparison of selected names with the eligible names at equal weights.
- **Switch:** `TFB_PAPER_LEDGER_WRITE`, the owner's repository Variable, off by default: the run then says what it would append.
- **Unchanged:** every page, the plan, the exit rule, every order. **Tests:** `tests/test_paper_ledger.py`. **Rollback:** the Variable, or git revert.

## After the review of c138a6f8

1. A dividend or a split dated on a day without trading ends a horizon of a name and of SPY, as it ends the portfolio. A bar with a volume on a verified day without trading stays in the evidence, so the contradiction is told; it is no price of a name.
2. The hypothetical ticket is a tenth of the equity of the source's OWN portfolio at the last close before the session. When that portfolio has ended, the ticket is not measurable.
3. The ledger is bound (`row_kind = bound`) to its settings (start, limits, ways, horizons, exit rule, versions) and to the receipt and the withdrawals of each session. Other settings, a decision that cannot be proven any more, or another decision: the run stops and writes nothing. Prices may be told again; a decision may not.
4. A stream is not told again when the new telling would end before the one that stands, or lacks evidence that an earlier run had. The run says how many were left and why.
5. The read-back compares every column and the number of rows. A row twice in the table stops the run.
6. The summary keeps apart: rehearsal or of record, the source, recommended, recommended and withdrawn, not recommended, and what the SIMULATED order did.

7. One price source for a name: the deep history when it holds every one of the 22 days up to the first decision's session, else the research tables when they do, else the one that holds the most of them. Nothing after that session moves the choice. Measured on 23 December: in the days from 1 September that were asked for, the deep history holds 1,212 US names and SPY to 21 December; the research tables are one load that ends on 16 December. By "the most days" a name with a short deep history was followed on prices that stop there.
8. The entry of a name that waits (`PIPELINE`) is the plain price before the open, so the ticket takes off the dividend of that morning. A pick's entry has it off already.

9. The source of a name is bound at its first decision (`row_kind = bound`, event `source`) and read from there afterwards: a history that is filled in later does not move the name, and a bound source that holds nothing of the name any more leaves it without prices.

Still open before the freeze: the way a dated amendment changes the settings, the registry's list, and one rehearsal on the frozen configuration.

## After the review of 81057265 (P1-8 and P1-7)

10. **Bound before anything is said (P1-8).** Three cases went through: the only receipt's proofs were removed and the run said "no decision" and ended well; a session's receipt was left out and put back, and the session was bought afterwards with six streams told again; the settings row was removed and the capital changed, and the run ended well with seven streams told again. The run now reads the ledger first and holds it to its ties (`check()`) before the first return, the first figure and the first row:
    - a finished session that has no decision is bound as that (`missing`, or `conflict` when its seals contradict each other), once. A receipt that turns up for it later is never a purchase: the run stops;
    - each run that binds something adds one row that seals the ties (`ties`: how many they are, the digest of their ids, the seal before it). `verify()` needs nothing but the table's own rows: the seals are one chain and the last one seals exactly the ties that are there; the settings stand once; every order and every name has the decision of its session; every name has its price source. A tie that was taken away is therefore not made again: the run stops;
    - a decision that cannot be proven, another decision, other settings: as before, and now also when no receipt is left at all.
11. **Each class of evidence is a ledger of its own (P1-7).** A later decision of record changed the sizes of the rehearsal's names, and the counts were of both. A run now follows the decisions of record and the rehearsals one after the other, each with its own receipts, portfolios and equity, its own price source for each name, its own settings, sessions without a decision, ties and counts. What stops one class writes nothing of it and leaves the other as it is; the run then ends with a failure. The rehearsals begin at `TFB_PAPER_REHEARSAL_FROM` (blank: where the decisions of record begin).

Still open from that review: P1-1 to P1-6 and P1-9 to P1-11, the registered way to go on after a stop (an amendment), and what the ruling asked of evidence that stays away (marked at once, "withdrawn" after ten sessions).
