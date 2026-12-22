# selection_arms 1.1.0 and selection_arms_capture 1.0.0: the lists of a week, written before its entry open

Date: 22 Dec 2026. Follows `selection_arms` 1.0.0 (the past weeks). The registry goes to 1.2.0 by a dated amendment about the forward readings alone (below); arms, books, samples and decision are unchanged. ChatGPT accepted the design the same day with four safeguards; each of them is below.

**Why.** The decision about the four ways to choose rests on 52 weekly lists from 31 Dec 2026, each recorded before its entry open. Lists that are rebuilt later prove nothing.

**Nothing is recorded yet.** Both workflows do nothing until the owner sets the repository Variable `TFB_SELECTION_ARMS_WRITE`: `rehearse` first, then `on`. Any other word is off.

**The recorder (`--record`)**
- Between a week's formation close and its entry open it writes all lists of the week with their scores, one private text with its SHA-256, to `selection_arms_weeks`.
- **It binds what it rests on:** the pages' captures and the end of their loading, the digests of every archived row, the input records, the issuer map, the peer groups, the registry, the peer protocol and the three scripts that make the lists.
- **Stages, then the freeze.** The paper ledger takes the pages' last complete capture before the open. So an early row is a stage; every later capture that changes anything adds a row, and the last row before the open is the week's record.
- **Proof of time.** The clock is read right before the load. The load job's id and its end, as BigQuery gives them, go to `selection_arms_commits`, and BigQuery is asked when that week's partition last changed. Both must lie before the open and after all that the row rests on, and that is asked at every later look too. A row without its commit row is written again.
- **When it starts.** After every run of the archive that was not skipped, of score v6's capture and of the weekly reading; whichever comes last completes the week. An archive run that the catch-up started raises no event, so `chain_dispatch` 1.3.0 starts the recorder too. Clock slots on Sunday, Monday and Tuesday catch the rest (five of the 52 entries fall on a Tuesday). Outside an open week a look asks nothing at all.

**The weekly reading (`selection_arms_capture.py`)**
- The forward weeks need score v6's quality inputs at the formation's close. Score v6's own capture reads only two of the 52 closes, because it stays idle outside its registered windows.
- This script reads the other weeks with score v6's own functions and its definition of complete, into three tables of its own. It writes nothing into score v6's tables and computes no score. In a week that score v6 has read it does nothing.
- About 6,000 names and 61,000 units of the provider's 400,000 a day, once a week, within the 60 % share that score v6's dry run has too. About 75,000 are reserved, for every listed name, because a listed price can be stale; every attempt is paid from the reservation, and what it cannot carry is not asked.
- **What counts as a reading:** its manifest carries its own digest, agrees with its row on the capture, its kind, its end and its protocol, and says that it began after that close and that every listed name was read, with nothing limited; at least 1,000 different issuers, each with its number, have both quality inputs; the stored records have the manifest's digest, each under its own symbol. Score v6's collector calls a dry run that was limited to some names complete, so the word "complete" alone is not taken.

**Registry 1.2.0 (22 Dec, before any week of the confirmation).** Two sentences are added to the forward definition. The same reader, run for the arms at the closes that score v6 does not read, counts equally. And a reading with both inputs for fewer than 1,000 different issuers is none. The figure is score v6's floor for its pool; the condition is the arms' own, because score v6 defines a complete capture without coverage, and its study does not change.

**The verdict (`--reconcile`)**
- Once the paper ledger has recorded the week, its captures with the proof of their loading, its labels and its eligible names must be those of the record, the ledger's first commit row must still prove that it had begun before that close, the same reading must still be the first one of both sources, and the lists must come out the same again from the same evidence.
- Evidence that contradicts itself or cannot be read (a changed or damaged input, a damaged manifest, two records under each other's symbol) loses the week for good, also when the first value comes back. A question that fails is asked again.
- The verdict, kept or lost with its reason, goes to `selection_arms_verdicts`. A week that is lost once is lost for good, and a week without a record is lost. By the registry one lost week makes the test inconclusive.

**The rehearsal (`rehearse`)** runs all of it on tables of its own and stops if anything names a real table. The weekly reading then reads 60 names. The recorder goes its whole way with that reading and with score v6's: each time the first pass must write and prove a new row, and the second must find that very row and write nothing. An old row never passes, and one reading alone is said to be a rehearsal in part.

**Checked on real evidence (22 Dec, read only, nothing written).** The recorder was run in memory for the formation of 18 Dec as of Monday 05:00 UTC: the pages' capture of 01:58 UTC, and score v6's dry run of 19 Dec (6,029 records, whose digest is its manifest's; 2,985 different issuers with both inputs). Of 3,689 eligible names 793 have no issuer number and stay out, 97 have no peer mark, 4 no sector; 2,795 form the common pool. Every arm holds nine names. The rows' digest is the one that 1.0.0 has for that week.

**ChatGPT's review of 32f1360e (HOLD, accepted).** Five P1 and one P2: symbols of two records swapped under one digest; a manifest's own end, and a reading that turned up later; a week kept after its input had changed and come back; times that proved nothing on a second look, and a rehearsal that passed on an old row; units reserved by stale prices; a rehearsal that read nothing and passed. Each is in the tests.

**And of c04b76f8 (HOLD, accepted).** Three P1 and two P2: a stored record cut off or replaced by `null` stopped the verdict instead of losing the week; the end of a page's loading was not bound; a provider that answered nothing at all made a complete reading; a rehearsal with the weekly reading alone was lost at its verdict; a reading that ended before the close it claimed was taken. Each is in the tests.

**And of 45864c33 (HOLD, accepted).** Three P1 and two P2: a proof of loading that changed after the ledger had frozen the week was not seen; proofs that contradict themselves stopped the run and could heal; quality pairs without issuer numbers counted as a reading; an empty weekly reading passed the rehearsal; a row's start was not held against its manifest. Each is in the tests, the first two with the real paper ledger and only BigQuery stood in for.

**And of 1b79f062 (HOLD, accepted; registry 1.2.0 approved and frozen).** Three P1: the commit row that proves the ledger's beginning could vanish or move past the close; `N/A` or a zero counted as an issuer; a list of replaced captures that was no list was read as empty, or stopped the run. An issuer's number is now digits alone and above zero. Each is in the tests.

**And of 641bbfd5 (HOLD, accepted).** One P1: the runs were read before their commit rows, so a run published between the two questions looked like a commit row without its run, and the week was lost for good. The commit rows are now read first.

**And of 8db8c074 (HOLD, accepted).** One P1: the archive loads a page and then writes its completion row, and a look between the two saw a page without a proof. The ledger froze such a week as unverified, and a verdict lost it, for good. A page loaded less than 15 minutes ago whose row is missing now stops the ledger's run and leaves the recorder waiting; after that the missing row counts as before.

**Found in my own check of the same kind: `archive_to_bigquery` 1.4.1.** A day has one partition, and a second run of the day replaces it. That is what happened on 2, 3 and 15 December, when the nightly slot came 13 to 18 hours late (18:07, 22:03, 16:40 UTC), after the catch-up had written the day. On the day a week is entered it would take away the capture from before the open, on which the ledger and the arms rest: 3 of 53 days so far, so over 52 weeks it would very likely happen, and one lost week makes the confirmation inconclusive. On that day, from two hours before the open to the end of the UTC day, the two market pages are not loaded over a capture from before the open, nor when it cannot be read whether there is one. When the calendar cannot be read, every day counts as such a day. Every other tab, day and hour is as before. Switch: `TFB_BQ_ENTRY_GUARD=off`. The coherent path (`TFB_BQ_AFTER_SYNC`, off) does not have the rule and must get it before it is ever armed.

**And of f616f03e (HOLD, accepted).** Two P1: a completion row that contradicts itself was waited for, or hidden by another page that waited; and the archive's guard asked the partition twice and could go by two answers. A contradiction now comes before any waiting, and one answer serves both. Three P2: a page loaded long after a slow look began is waited for too, and one whose last write is not known by its own stamp; a lost calendar no longer lets the capture go; a page named in another spelling is refused.

**And of 3c677e3a (HOLD, accepted).** One P1: a page that waited still hid the other losses. The week is now read and judged to the end as if that page were not there. What is wrong without it is lost; only a week that would be kept waits.

**Also**
- `paper_recommendations` 1.4.2: a recorded week whose capture is now said to have been loaded at another time is flagged `completion_changed`. `read_weeks()` names the weeks whose completion rows contradict themselves; a run of the ledger still stops on them.
- `archive_symbol_deep` 1.5.3: `load()` can hand back the finished job's id and end. Nothing changes for its other callers.
- The entries of the 52 weeks are in the calendars. The last cohort ends on 24 Jan 2028, after the last day of the daily tables' calendar (31 Dec 2027). That calendar has to be extended by then; it does not touch any record.
- The registry binds score v6's protocol 1.0.2 for all 52 weeks. If score v6 moves to another version, the arms need 1.0.2 kept beside it: a reading under another protocol is none here.

**What it needs from the paper ledger.** Its recording must be on before the close of 31 Dec 2026 (21:00 UTC). If it begins later, the first week is lost.

**Tests.** `tests/test_selection_arms_record.py`: 145, offline, with invented names: both orders of the evidence, retries, a run cut between its two rows, two records of one moment, empty weeks, missed deadlines, limited and damaged readings, each way in which a week is lost, the rehearsal, and the reading through score v6's own code.
