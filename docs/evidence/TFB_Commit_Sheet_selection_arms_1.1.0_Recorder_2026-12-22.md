# selection_arms 1.1.0 and selection_arms_capture 1.0.0: the lists of a week, written before its entry open

Date: 22 Dec 2026. Follows `selection_arms` 1.0.0 (the past weeks). Registry 1.1.0 is unchanged. ChatGPT accepted the design the same day with four safeguards; each of them is below.

**Why.** The decision about the four ways to choose rests on 52 weekly lists from 31 Dec 2026, each recorded before its entry open. Lists that are rebuilt later prove nothing.

**Nothing is recorded yet.** Both workflows do nothing until the owner sets the repository Variable `TFB_SELECTION_ARMS_WRITE`: `rehearse` first, then `on`. Any other word is off.

**The recorder (`--record`)**
- Between a week's formation close and its entry open it writes all lists of the week with their scores, one private text with its SHA-256, to `selection_arms_weeks`.
- **It binds what it rests on:** the digests of every archived row, the input records, the issuer map, the peer groups, the registry, the peer protocol and the three scripts that make the lists.
- **Stages, then the freeze.** The paper ledger takes the pages' last complete capture before the open. So an early row is a stage; every later capture that changes anything adds a row, and the last row before the open is the week's record.
- **Proof of time.** The clock is read right before the load. The load job's id and its end, as BigQuery gives them, go to `selection_arms_commits`, and BigQuery is asked when that week's partition last changed. Both must lie before the open. A row without its commit row is written again.
- **When it starts.** After every run of the archive, of score v6's capture and of the weekly reading; whichever comes last completes the week. An archive run that the catch-up started raises no event, so `chain_dispatch` 1.3.0 starts the recorder too. Clock slots on Sunday, Monday and Tuesday catch the rest (five of the 52 entries fall on a Tuesday). Outside an open week a look asks nothing at all.

**The weekly reading (`selection_arms_capture.py`)**
- The forward weeks need score v6's quality inputs at the formation's close. Score v6's own capture reads only two of the 52 closes, because it stays idle outside its registered windows.
- This script reads the other weeks with score v6's own functions and its definition of complete, into three tables of its own. It writes nothing into score v6's tables and computes no score. In a week that score v6 has read it does nothing.
- About 6,000 names and 61,000 units of the provider's 400,000 a day, once a week, within the 60 % share that score v6's dry run has too.
- **What counts as a reading:** its manifest carries its own digest and says that every listed name was read, at that close, with nothing limited; and the stored records have the manifest's digest. Score v6's collector calls a dry run that was limited to some names complete, so the word "complete" alone is not taken.

**The verdict (`--reconcile`)**
- Once the paper ledger has recorded the week, its captures, labels and eligible names must be those of the record, it must have begun before that close, and the lists must come out the same again from the same evidence.
- The verdict, kept or lost with its reason, goes to `selection_arms_verdicts`. A week that is lost once is lost for good, and a week without a record is lost. By the registry one lost week makes the test inconclusive.

**The rehearsal (`rehearse`)** runs all of it on tables of its own, the record twice at one moment, and stops if anything names a real table. The weekly reading then reads 60 names and is never complete.

**Checked on real evidence (22 Dec, read only, nothing written).** The recorder was run in memory for the formation of 18 Dec as of Monday 05:00 UTC: the pages' capture of 01:58 UTC, and score v6's dry run of 19 Dec (6,029 records, whose digest is its manifest's). Of 3,689 eligible names 793 have no issuer number and stay out, 97 have no peer mark, 4 no sector; 2,795 form the common pool. Every arm holds nine names. The rows' digest is the one that 1.0.0 has for that week.

**Also**
- `archive_symbol_deep` 1.5.3: `load()` can hand back the finished job's id and end. Nothing changes for its other callers.
- The entries of the 52 weeks are in the calendars. The last cohort ends on 24 Jan 2028, after the last day of the daily tables' calendar (31 Dec 2027). That calendar has to be extended by then; it does not touch any record.

**What it needs from the paper ledger.** Its recording must be on before the close of 31 Dec 2026 (21:00 UTC). If it begins later, the first week is lost.

**Tests.** `tests/test_selection_arms_record.py`: 56, offline, with invented names: both orders of the evidence, retries, a run cut between its two rows, two records of one moment, empty weeks, missed deadlines, limited and damaged readings, each way in which a week is lost, the rehearsal, and the reading through score v6's own code.
