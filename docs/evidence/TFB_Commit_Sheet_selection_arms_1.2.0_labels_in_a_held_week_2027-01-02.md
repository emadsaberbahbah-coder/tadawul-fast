# selection_arms 1.2.0: the page's own labels in a week on market hold (2 Jan 2027)

**What was wrong.** The recorder of the selection arms stopped twice on the open week of formation 31 Dec 2026 (entry 4 Jan 2027, the first of the 52 confirmation weeks): run 53184401594 (schedule, 1 Jan 18:59 UTC, at bfd2e09b) and run 53241257818 (follower, 2 Jan 03:20 UTC, at 9cd9f4d9), both with `Contradiction: the rule does not give the page's own labels: the live rule has changed, or a row was read wrong`. Neither wrote a row. Nothing was rerun, dispatched, switched or backfilled.

**Why it stopped.** The registry asks two things of the live rule. `live_rule.check`: from 8 Dec 2026 on the rule must give the page's own labels, name by name. `live_rule.not_applied`: the market-hold gate is left out of the rule, as a question of timing that is the same for every arm. While the engine's market-hold tier is enforcing, an equality of the two sets cannot meet both: that tier takes the buy label from every row that still has it, before the selection tier is asked. The page then labels fewer names than the rule gives, and the rows that it holds include some that the selection tier would have taken out anyway. Recorder 1.1.2 compared for equality and stopped, as its stop rule says.

**The ruling.** ChatGPT on message 205 (2 Jan 2027): a strengthened version of the one-sided check, before the entry; the 52-week confirmation and the operating freeze stay. `config/selection_arms_v1.json` is a frozen parent of the operating registry and is not edited. A separately versioned, reviewed research clarification, pinned to the registry by digest, says how the check is read in such a week, and the recorder enforces it. No further owner decision was required; the owner was informed on 2 Jan.

## What changes

1. **`config/selection_arms_clarification_v1.json` 1.0.0 (new).** Its id, the date of the ruling, the two runs and the contradiction, the digests of the selection registry (941c1a13...) and of the operating registry (284e185c...), the effective week (formation 31 Dec 2026, entry session 4 Jan 2027), the disclosure (the formation had closed and its captures had begun; no record, commitment, verdict or outcome of a confirmation week existed; the correction precedes the entry), what is unchanged, and the terms that the recorder reads. Its own SHA-256 is pinned in the recorder; the digest of its terms is inside it.
2. **`scripts/selection_arms.py` 1.2.0.**
   - `label_check()`. I: the names that the paper ledger holds as labelled. R: the names that the registered rule gives, market timing left out. H: the eligible names every archived row of which, on every selected page and in every copy, is proven to be on a US market hold. Required: I within R; R within I and H together; no name in both I and H. Without a held row this is the registry's own check, I = R.
   - `hold_of()`. The reason's first words are not enough. A hold is proven by the held row's status, recommendation and final action (WATCHLIST, HOLD, WATCH), the engine's whole sentence for a hold of the US market in one of its four states, and a day that it can be as of: a session, not before the session that precedes the formation and not after the UTC day of that page's selected capture. A row that speaks of a hold and does not prove it stops the look.
   - `after_the_hold()`. The engine takes the label for the market before its selection tier and before its cap on a score that did not settle. So on every row that is proven on hold, the rule must say what those later checks would have said. A held row that the rule leaves out needs one of them to take it out: no analyst target above zero, the target over the price under the registered upside line (computed as the engine does, to four places, and equal to the archived figure), a risk score at or over the registered line, or the unsettled-score warning. A held row that the rule labels must pass them all. A held row that fails only an earlier line of the rule (the score floor, the confidence, the forecast) is a contradiction. Where the archive cannot say (two figures for one upside; no risk score), there is no record.
   - `formation(told=...)`. Today's label, its book and the count of labelled names left out of the pool are the page's own labels. In a held week the reference is empty, whatever the arms hold. The matched and floor books B0 to B4 are made by the rule, as registered.
   - The record gains three keys: `clarification` (id, version, digest), `label_rows_sha256` (one digest of what every archived row of the week's captures says of its own label: status, recommendation, final action, reason and warnings word for word, and the analyst target, under its page, that page's capture and its symbol; every row, eligible or not) and `label_check` (counts, no name). The query reads those five texts and the target beside the figures.
   - `verdict()` compares every key of either side. A record without the clarification's name, of another clarification, or without the digest of its rows' words is not the same again. A reason that changes while every count stays the same moves `label_rows_sha256` and loses the week.
3. **`scripts/verify_deployment.py`**: the pin follows the version.
4. **Tests** (below).

## What does not change

The registry and its digest; the five arms, their weights, gates and ranking; the common pool; the costs; the 52 weeks; the missing-week rule; the statistical decision. The three tables and their schemas (the payload is one JSON text). The workflows and their triggers. What the public log says (counts of the books; no count of labels, no symbol, no digest). The reading of the past weeks (`measure()`, `same_labels()` and the eight fixed digests: the new texts are in no digest of the figures). Every switch.

**Not a parent of the operating registry.** `scripts/selection_arms.py`, `scripts/verify_deployment.py`, the new file and the tests are not among the 36 parents of `config/operating_registry_v1.json`. On this branch all 36 parent digests equal the registry's pins and the operating registry is byte for byte the frozen file; a test of this change asserts each of them.

## Limits, said plainly

- In a capture in which every row that had the label is held, the page shows no label to compare with. A change of the selection tier's own lines could then not be seen in that capture; it is seen in the first capture without a hold. On every row that is not held the check is the registered one; on every held row it is the rule's verdict against the later checks.
- A held row that lacks a fundamental and is also taken out by a later check counts as explained by the later check. The engine excuses some rows from the fundamentals requirement, and the hold itself shows that the row passed the earlier tiers; the rule's verdict on it (not labelled) is the engine's without market timing.
- The first record of a week is a stage. A later complete capture before the open takes its place, and the week is judged against the paper ledger's final membership. If the labels cannot be read under these terms, the week has no record and is lost under the registry's rule: no extension, no reconstruction afterwards.
- A week is judged under the clarification that recorded it. A later version of the clarification must not be merged between a week's record and its verdict, or that week would not come out the same.
- This text cannot change the registered experiment. If that were needed, the work stops and a formal operating amendment is asked for.

## Read on the archive, 2 Jan 2027 (read-only, counts only)

- The recorder's three real tables (`selection_arms_weeks`, `selection_arms_commits`, `selection_arms_verdicts`) do not exist: no record, commitment or verdict of any confirmation week. Only the rehearsal tables are there.
- The check, written out in SQL, on each of the two complete captures of Global_Markets taken after the formation's close (1 and 2 Jan): no labelled name outside the rule; no name by the rule that is neither labelled nor proven on hold; no row that speaks of a hold without proving it; no held row on which the archive cannot say; no held row that the rule leaves out without a later check that takes it out; no held row that the rule labels and a later check would have taken out. Each eligible name has one row. No US row of Market_Leaders was archived in that window.
- Since 8 Dec 2026, over every US row of both pages: every reason that begins with the hold's words is the whole sentence, with the held row's status, recommendation and final action, exactly; the warnings are always parts separated by semicolons; every mention of the unsettled score is a part that begins with `settle_unresolved:`; no labelled row carries a reason or that warning.
- The capture of 31 Dec taken before that day's close was read for diagnosis only; it is before the formation's close and is no evidence of the week.

**The engine as read.** `core/data_engine_v2.py` at a6326251 (data engine 5.169.0) and at main 9cd9f4d9: the market-hold tier, then the selection tier, then the cap on a score that did not settle, each only taking a label away; the selection arithmetic, its seven fund industries and `core/market_condition.py` `describe()` are the same at both.

## Tests

`tests/test_selection_arms_record.py`, section R10 (ChatGPT's own held week: 240 eligible, 65 by the rule, 10 more on hold, none labelled):
- the week is recorded with an empty reference, the arms as the rule makes them, and is kept at reconciliation;
- without a held row, and with one label more or less, it is the registry's check;
- a week that is held in part;
- 23 things that a hold does not excuse, each with its own message and nothing written: a status, recommendation or final action that is not a held row's; another market; a word that is no state; no day; a day two sessions before the formation, after the capture's or without a session; more after the sentence; a sentence cut short; a rule's name without a word, with another reason, or held in one copy only; a held name under the floor, without a confident forecast, or a fund left out for its risk; a held rule's name without an analyst target or with an unsettled score; two upsides that differ; no risk score; a labelled name on hold; a labelled name without the rule;
- what takes a held name out after the market tier (four cases, with their counts);
- a hold on one page excuses nothing on the other, and each page has its own capture's days;
- the rows' words and the clarification are asked again at reconciliation (eight cases; in the four where only a word moved, no other key of the record differs);
- the clarification is the approved text of this registry and is enforced: its digest, its pins, all 36 parents, the effective week, the engine's own sentences through `describe()`, the engine's order and arithmetic, and that the recorder stops on a text that is not the approved one, reads its terms from it, and does not begin before the confirmation's first week;
- the days that a hold may be as of; the digest of what the rows say;
- the first week's own order with the paper ledger's code: a held capture after the close, then Monday's capture before the open, held or not, to the verdict.

`tests/test_selection_arms.py`: `formation(told=...)` leaves every arm as it is and makes today's label the page's.

Run here: the three selection-arms files, the freeze-registry and operating-registry files, the two freeze reviews, the manifest pins and the bulk bars: 1,164 passed. `ruff check --select E9,F63,F7,F82 .`: clean.

**Not done here.** No dispatch, no rerun, no switch change, no backfill. The recorder runs by its own schedule and as a follower of the archive and of the readings. The whole script against the real archive needs the workflow's credentials.

**Rollback.** Before a week is recorded under it: git revert. After that, a revert would leave those weeks without the code that their verdict asks for; they would be lost.
