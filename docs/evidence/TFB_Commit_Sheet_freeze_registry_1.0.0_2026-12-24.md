# freeze_registry 1.0.0 - the operating registry is frozen from what the last rehearsal recorded

**Date:** 24 Dec 2026. **Class:** a tool for one step, the freeze that is due by 31 December 21:00 UTC. It writes one file, `config/operating_registry_v1.json`, and only with `--write`. It is run by hand, and its result goes through a reviewed pull request.

## Why
From the freeze on one digest or one setting that differs makes a day a rehearsal or a technical day. Some thirty digests and two hundred settings copied by hand would be a fault that nobody sees before 4 January. Building it found one: the registry's own test forbids the names of currencies, and the producers' settings hold them - the freeze would have been red on the day itself.

## What it does
| Part | Rule |
|---|---|
| the draft | no open question, every parent in the checkout, every file of a decision named, a first session that is open and ahead, not after `freeze_by` |
| the prerequisites | one reference for each that the registry names, no more and no fewer: `run:<number>`, a run of this public repository, and the one that the store itself names for it (`arms_of`) |
| the rehearsals | each one counts by the receipt's own rule (`decision_receipt.decision_of`): a whole body, sealed, and the seal read back before the open. It has the name of its own session and body, and its session is over. Every session that the registry designates (`starts.rehearsals`) is there and decided every list that is on, by the code and with the settings that are frozen. None that counts is left out |
| the settings | as the last receipt recorded them, for all five producers; a setting that moved between two rehearsals is named |
| the code | each producer names every file of its own, and they are the files that are frozen. The parents that no producer runs are, byte for byte, those of the commit that the rehearsal ran on, and that commit is one of this checkout's history |
| the public | a setting has a name that its producer's workflow declares and a value of a permitted form: a switch, a mode, one of its own words, a number under 1,000, a day, an enumerated currency (USD, SAR) in a setting that is for one, or the very value that a workflow of this public checkout gives it by default. A name that reads like a secret's takes a switch and nothing else. The whole of what the freeze has written is held to its forms before it is given (`public_fault`). What is refused is named by its place and never printed |
| the result | `decision_receipt.registry_fault()` takes it for the first session, else nothing is written |

The text of the draft is kept: the change that is reviewed shows the freeze and nothing else.

## A body is no rehearsal
On 25 December the reviewer was testing "whether the freeze tool can distinguish a proved rehearsal from a receipt body left by an interrupted run". It could not. The query took the last body of each session, whatever had become of the run that wrote it, and the tool took any JSON that looked like a receipt. Now:
1. The query gives every seal and proof of the session, and of each body that a seal names: its digest, taken anew in the store, what it says it is, the day of each list, the code and the settings. The bodies themselves stay in the store.
2. `receipt_of()` puts these rows before `decision_receipt.decision_of()`, the one rule that the ledger and the plan use too. A body without a seal, a seal without a proof, a proof that was read after the open, a torn body or two seals on two receipts are no basis, and the session is named.
3. Each list may have its decision from a run of its own. Their code and their settings have to be the same.
4. The rehearsals that the registry designates have to have decided: the same code, the same settings, every list that is on. The last one may be a technical day beside them, for want of an answer of a provider say; its code and its settings are the ones that are frozen all the same, and every other one is held to them.
5. Each row comes with its digest. A letter that is lost between the query and the file is refused, and so is anything that is not a row of the query.
6. The query also names the sessions after the first one that have a proof and were not asked for. A freeze that leaves out a later rehearsal could write settings that the system no longer runs with; the first session would then be a rehearsal or a technical day. It is refused, and the session is named. A later run that broke off has no proof and holds nothing up.

The query was run read-only on the store on 25 December: the technical day of the 23rd and the whole one of the 24th come out as such. On rows made from the 24th - a body alone, seals without proofs, a torn body, a second body without a seal - it gives what the tests' copy of it gives.

## After the review of 15a0899f (26 December; HOLD: 10 of the reviewer's 12 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | A body without a seal, or a body and its seal without a proof, froze the registry. | See above, `receipt_of()`: the store's own rule decides what counts. Now also: every session that the registry designates has to be there and to have decided every list. The registry names 28 December (`starts.rehearsals`); where that day does not serve, another takes its place by a reviewed change of the line. When the seals of the two lists are of two receipts, both bodies are read, both have to agree on code and settings, and both stand in what is frozen. The bodies stay in the store. |
| P1-2 | A receipt with the name of another session, one of a closed day and one of a day still to come were taken. | The name is made again from the session and the digest of the stored body. The day is a session of the calendar, and it is over: its close, 18:00 UTC on a half day, comes before the freeze. |
| P1-3 | The cut had not named `scripts/daily_plan.py`; the action plan's step had, and their union was whole. | What each of the five has to name is asked of its own record, before the union. |
| P1-3 | Eighteen parents are run by no producer of the day, the paper ledger among them. A change after the rehearsal was frozen with its new digest. | All 36 are read out of the commit that the receipt names (`at_commit`), for each designated rehearsal and for the last one. A file that differs is named. A commit that the checkout does not come from is no reviewed checkout. |
| P1-4 | An empty line among the evidence was counted out and then written; the last line was dropped. | As many references as prerequisites, none empty, each of the public form, and each the run that the store names. `arms_sql()` is a second read-only query, on the selection arms' rehearsal tables. RECORDED: a row of each of the two readings, whose text is its digest's, there before the week's entry opened by its own commit. KEPT: every verdict on the week says so of its last row, after that open. |
| P1-5 | An address in the evidence and `qqa.us=1` in a setting reached the frozen document. | The forms are named, not what is private: declared names, permitted values (`form_fault`), and the whole of the written part once more by place (`public_fault`). A name that no workflow declares is counted and not said. |

The reviewer's suite stands in `tests/test_freeze_review_15a0899f.py`, all 12 pass. As it asked, the positive controls have the genuine proved export: the basis is read from the store's rows by the query's rule, the evidence is the store's. The cases of the interrupted store are as they were.

**The chain on its own days.** `test_c9` is one line of time, as the review asked: the calendar's run of 27 December; the 28th, 29th and 30th as rehearsals, each by the receipt's own step into one store; the registry of this checkout, not a word of it changed, frozen on the 30th after the close from what the store proves; the 31st under it; the closed Friday and the weekend; 4 and 5 January of record, for both lists, and the ledger's run of each evening. Then the five writes of the receipt's step on the 28th, each failing at every step of that day, refused or written without an answer: the freeze has its rehearsal exactly where the store proves a decision of both lists. The other tests of the chain stay as they were, with a day of theirs in the place of the designated one.

On the real store, read-only, 26 December: three rows of the arms' week of the 24th, all of one reading. The tool says that the week is not recorded whole. The second reading is due today at 13:17 UTC, the verdict after Monday's open; its table is made with the first verdict, and the query fails until then. The settings of the receipt of 24 December pass the forms, all but the calendar's, which it does not hold.

## After the review of 42a34637 (26 December; HOLD: 11 of the reviewer's 17 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | Two partial rehearsals of the selection arms made a whole one. The tool took a row of each reading wherever it found one: a weekly reading of one run and score v6's of another, a weekly row whose times were out of order, one whose commit named no job. None of these runs had printed REHEARSAL PASSED, all were reconciled as kept, and all froze. | ONE rehearsal: the week's last row is score v6's reading, and the weekly reading's row is of the same run of this repository and exactly one second older, as `rehearse()` writes the two. A run that is started again keeps its number and not its moment. Each of the two rows is proved by itself as `selection_arms.proven()` and `untimely()` prove a row: its commit names a job; its load, the last change of the week's rows and its own making were before the entry opened; what it rests on was there before all three; and the three are no further apart than five minutes. The query hands over what that takes: the last moment of what a row rests on, whether a commit names a job, and BigQuery's word on when the week's rows were last touched. |
| P1-2 | Several exports of one week were read into one dictionary: an older export with a verdict of kept and a newer one with kept and lost froze, in either order. A verdict of 5 January froze a registry on 31 December. | The basis holds exactly one export for each week that the registry names, and no other. No row, commit, verdict or change of the week's rows is later than the moment of the freeze. |
| P1-3 | A row that was lost between the query and the tool left no trace: the list of what was left out held only what had not been asked for. | Every row carries the whole list of the sessions that the store has proved a rehearsal of, from the first one asked on. A row names its own session there, and every session that any row names has to be handed in. One row that knows of a lost one is enough. |
| P1-4 | The code and the settings were checked on the designated rehearsal and on the last one. A rehearsal between them froze with a commit outside the history, a changed decision file, or no settings of the exit plan. | Every proved rehearsal from the first designated one on ran the code that is frozen, with the settings that are frozen, every producer naming every file of its own, by a commit of this history. A receipt of before the first designated one may be older than that. |

The three choices that the review confirmed are as they were: a later change of a parent takes another designated rehearsal by a reviewed change of the registry's line; one whole rehearsal with both readings proved and every later verdict kept; completeness that survives the export.

**The timetable.** A rehearsal that is proved on 31 December could not be frozen from before that session closes at 21:00 UTC, which is the hour by which the registry has to be frozen, and it may not be left out. So the freeze is made after the close of 30 December (21:00 UTC) and before the first receipt of 31 December is proved (the first look is at 07:00 UTC; a proof comes from about 10:45 UTC on).

**Read on the live store on 26 December.** The new query of the arms runs on BigQuery (the verdicts' table does not exist yet: no verdict was due). It shows what the old rule would have passed over: four rehearsal rows of the week of 24 December, every one of score v6's reading, none of the weekly reading, whose first run is due this weekend. The prerequisite is not met yet, and the tool says so.

## How it is used
1. After the close of the last rehearsal, `python scripts/freeze_registry.py --sql 2026-12-28 2026-12-29 ...` prints the read-only queries: one for the receipts of all these sessions together, and one for each week of the selection arms that the registry names. Their rows, as they come, are the basis: `{"receipts": [{"basis": ..., "sha256": ...}, ...], "arms": [{"basis": ..., "sha256": ...}]}`, one row of the arms for each week.
2. `python scripts/freeze_registry.py --basis basis.json --passed run:... --passed run:...` in a whole clone (it reads the rehearsals' commits) says what would be frozen, or why not.
3. With `--write`: the pull request. After it is merged no parent may change; the registry's test holds every pull request to that.

The settings of 23 and 24 December were compared in the store: the exit plan's 42 and the action plan's own are the same on both days. The plan's and the rebound list's are on one receipt so far; the calendar's come with its first run on the merged code (27 December). The settings on the receipts of 23 and 24 December that name a currency or an amount are seven, and every one of them passes the rule.

**Run for real on 25 December, without `--write`.** The query's rows of the 23rd and the 24th were given to the tool. It refused what it had to: the calendar's settings, which no receipt has yet, and nine files that the open requests change. And it refused `TFB_EXIT_MAIL`, a switch that is 1, for the MAIL in its name: it would have refused the freeze on the 31st. A name that reads like a secret's is now taken when its value is a switch (on, off, true, false, 1, 0) and never otherwise, and a case holds every setting that the five producers have by their workflows, more than 350, to the rule. With that, the files of this checkout and the calendar's own switches in the place of the receipt's, the 24th froze a copy of the tree.

**The request that freezes the registry has to be green.** The whole line of suites was run on that frozen copy: 486 cases of ten suites failed. The suites read the registry of the repository where they name none; frozen, it makes their 4 January a day of record, and a day under settings that are not the ones of the freeze. No rule would have let such a request be merged. The suites read the draft now, also after the freeze (`tests/registry_draft.py`, a fixture in `tests/conftest.py`); while the registry is a draft the fixture does nothing. What a frozen registry does stays tested on registries that the tests freeze themselves, and the tests of the freeze and of the chain are no longer left out once it is done. On the frozen copy every suite passes, and `test_f4` freezes a copy and runs three of them on it in every pull request.

## After the review of 1596cfe6 (HOLD: two P1)
P1-1, the receipt's authority. The export said how many decisions a receipt holds, not which ones, so the tool could not repeat the receipt's own decision. The basis now carries the symbol and the decision of every purchase, wait and executed row of each list, and the tool gives them to `decision_of()`, the receipt's own function. The test is that both say the same of the same stored rows, with the source days and with an authority that was refused.

P1-2, the arms' last rehearsal was not proved to have been completed. The export carries the pass rows that the record workflow writes after both second passes. Exactly one pass has to belong to the LAST pair of the week: its digest, its run, commit and attempt, its repository, its job in the record of commits, and its times, all before the open. A pair without one is refused, and so is one whose pass was loaded late. A rehearsal that wrote newer rows and did not complete cannot fall back on an older success.

The first whole rehearsal of 26 December ran before the pass row existed. No exception for it is built in: the scheduled rehearsals after it write newer pairs, and those need their own pass.

**When the freeze is run.** The registry names the window, 30 December 21:00 UTC to 31 December 10:30 UTC, and the tool refuses to freeze outside it. The absolute deadline, 31 December 21:00 UTC, stays as it was.

The five-minute allowances between clocks are directional; the text now says which way each one goes.

27 deliberate faults in these corrections, all caught.

## After the review of ebb87771 (HOLD: 11 of the reviewer's 15 cases failed)
P1-1, what decided the rehearsal. The tool read the code and the settings at five places of a receipt; the decision rests on more. The basis now carries the plan's own record and the calendar of the authorization, whole, and `rests_on()` asks the receipt's own rules of them twice, as in the rehearsal and under the registry that would be frozen: `settled()` (an earlier or standing empty cut has to settle the same list under both), `cut_faults()` (the cut and every look since it), `producer_fault()` for the rebound list's page as it was read at the cut, and `calendar_fault()` for the calendar at the cut and at the authorization. A list that was bought from with the seats that the main list left is held to the main list's calendar too, as the receipt holds it. It is asked of the designated rehearsal and of every later one. Nothing of it becomes public.

P1-2, a pass that its own rehearsal rejected. The pass and its commit row are stored before the last check of them. Since selection_arms 1.1.2 (#1381) a rehearsal writes, after that check and as its last act, a completion that binds the pass and the commit row word for word. Exactly one has to speak of the pass, with its own digest, the stored commit row's job, end and read-back clock, the pass's run and commit, a time after the read-back, and both that time and the last change of the week's completions before the entry open. The basis carries the job's name for that, and it stays private.

P1-3, order and identity. The pass's load ends no earlier than the loads of the two records, on BigQuery's one clock, and no more than five minutes after the clock of its read-back. Each of the two records has one row and one commit row, the pass and the completion one row each. The case of F6 that had the pass's load a second before that of score v6 is corrected.

Rehearsals of before #1381 have no completion and do not count. The query stops when the table of the completions does not exist yet, and so nothing is frozen.

The reviewer's suite stands byte for byte in `tests/test_freeze_review_ebb87771.py` (sha256 5a8babeb...): 15 passed. F9 and F10: 70 own cases. 39 deliberate faults, all caught.

## After the review of d3cfbc1d (HOLD: 11 of the reviewer's 17 cases failed)
P1-1, who granted it, and on what. A receipt holds what was read when it was built; its seal and its proof rest on later readings of the calendar, and a proof may complete another run's seal. Since decision_receipt 1.0.6 (#1382) a proof names the receipt of the run that writes it and each of that run's readings of the calendar. The tool takes the first proof that qualified by the receipt's own rule (`granted()`), and it is no evidence when that one says nothing or when two can be the first. It has to name the very receipt that it proves: a rehearsal that a later run completed does not count for the freeze. For the main list there have to be three readings at least, and every one, however many, of the settings and the files to be frozen.

P1-2, the cut that decided. The tool asked `settled()` again without the class and the rights of the run, and could take another cut than the receipt had. A receipt names it now, `settled_by`. The field has to be there: null is the day's own cut, a time has to name exactly one earlier or standing cut, and that one has to settle the list by itself, in the rehearsal and under the registry to be frozen.

P1-3, the order of a rehearsal. On the store's clock: the weekly row's load, score v6's, the pass's, the last change of the completions. On the runner's: the beginning, both read-backs and the pass, with the one second that `rehearse()` puts before score v6's. Both read-backs before the open. Between the two clocks the five minutes stand; within one there is no allowance, and equal times are taken.

A decision that is refused here stands for every other reader. A receipt or a proof of before 1.0.6 does not count for the designated rehearsal or for a later one.

**What this costs.** Every proved rehearsal from the designated one on is held to it. If a run of the receipt's step is interrupted between its first write and its proof on one of those days, and a later run completes it, the freeze stops, and the way on is the reviewed change of the registry that was agreed.

The reviewer's suite stands byte for byte in `tests/test_freeze_review_d3cfbc1d.py` (sha256 8791bf4b...): 17 passed. In his suite for 15a0899f the receipt is recorded as the step records it, with the calendar's readings (`Z.record`, three places); its cases and what they expect are his. F11: 66 own cases. 32 deliberate faults, all caught. The new part of the query ran on the live store.

## After the review of 4c8ff454 (HOLD: 11 of the reviewer's 18 cases failed)
P1-1, the receipts beside the decision. A list that is OFF or technical has its word from the technical receipt, and the freeze looked at the deciding receipt alone: a list could be taken as off under settings that have it on, and a technical day could rest on another run's proof. A receipt that the day's word rests on is named now, `beside`: the technical one, or that of a list whose decision was refused for the other list's sake. It is held to the same code and the same settings as the deciding ones, and it has to be proved by its own run. No calendar and no cut are asked of it. A technical receipt that both lists' decisions came after contributes nothing and is not asked.

P1-2, the first proof. `granted()` chose by the time of the proof's row, the receipt's rule by the time of its reading. It takes the reading from `_proved()` itself now, on the rows as they were rebuilt; the one proof of that reading says who granted it, and two of them say nothing.

P1-3, the order of a rehearsal. Each record's read-back is no earlier than the record; equal times are taken.

The strict rule stands as ruled: every proved rehearsal from the designated one on, and a properly proved technical day after it is acceptable.

The reviewer's suite stands byte for byte in `tests/test_freeze_review_4c8ff454.py` (sha256 8e03c0c5...): 18 passed. In F6 the read-backs move with their records, F9's technical receipt has its proof, and two expectations of F11 on equal readings follow the ruling. F12: 18 own cases. 18 deliberate faults, all caught.

## After the merge ruling on d21101b4: when the store was asked
An automated review of the head that was ruled MERGE ON GREEN opened one thread (P2), and it is right: nothing in an export said when it was read. An export of the evening of the 28th, used inside the freeze window, agreed with itself and hid a rehearsal that was proved on the 29th or 30th, other settings in it, or a `lost` verdict. The ruling on 4c8ff454 had left that to the operator ("Obtain both private exports afresh").

Both queries give `read_at` now, the store's own `CURRENT_TIMESTAMP()`, under the digest of the row. `export_fault()` refuses a row without it, and one that was not read within the registry's `freeze_window` and no later than the freeze. The tool asks it of every row of both exports. No receipt, no rule of the receipt and no registry field changes. The live store gives it as an integer, one moment for all rows of a query.

F13: 19 own cases, the whole tool among them with an old export of the receipts, of the arms and of both. 13 deliberate faults, all caught.

## Tests
`tests/test_freeze_registry.py`: 649 cases, 40 of them days at random whose basis has to say what the receipt's rule says (6,000 more outside the repository without a difference), with a dress rehearsal on a copy of the tree - 4 January is a decision of record, the day before a rehearsal, one changed parent makes every day one. The arms' evidence is made by the arms' own code on their own test store. 59 deliberate faults of the first version, 83 of the second and 36 of the correction after 42a34637, all caught. The reviewer's suites stand byte for byte: `tests/test_freeze_review_15a0899f.py` and `tests/test_freeze_review_42a34637.py` (sha256 040cdf42...), whose 17 cases pass; its positive fixtures carry the new evidence, and its failures keep their causes.
`tests/test_chain_o1.py`, 77 cases: one day through every link by its own code - the calendar's requests, its run and record, the plan's cut and looks, the day's receipt, the freeze, a decision of record, the paper portfolio and the ledger. Then the store between the receipt and the ledger: the rows that the receipt's own step stored are the ones that the ledger's own run reads - a purchase, a stop that was crossed and came back, a seal that nobody proved, no receipt at all - and twenty-four days at random (a store that fails before or after any write, the price under or over the stop, a calendar run in between). The paper portfolio holds the purchase when, and only when, the store holds it as one of record that nothing withdrew. Outside the repository 2,000 more such days were run without a difference. And the first day of record as a whole: the registry frozen from the rehearsal, the receipt of record stored, the ledger's own run on that evening and on two later ones, and its stop when the first session is moved.

### Days that follow each other
`Week` in the same file runs the system on one workbook and one store for six sessions and the weekend between them, at its own hours: the calendar's run at 12:16 UTC, the cut at 07:00, three looks with the receipt's step after each, one step after the open, the ledger's run in the evening. At random: reports and dividends that move, calendar runs that are refused, half answered or never recorded, prices that cross a stop and come back, a store that fails before or after any write. The rebound list is on in half of the weeks: a falling market, two seats, one list beside the other, as in production. The witnesses are the provider's own words, the prices and the rows of the store, not what the plan says of them. What has to hold of every week:
1. No purchase of the main list within seven days of a report, or within three of a dividend of 16 %, that a run had read at the cut or when the decision was first proved.
2. No decision without a body, a seal and a proof in the store. A purchase whose price crossed its stop is withdrawn by the next step that goes well.
3. No place is kept without a proved right of the session before, of the same class.
4. The two lists together buy no more names than there are seats. The portfolio holds what stands and nothing else, the ledger follows every decision, and evening by evening it says what one run at the end says.
5. The first day on which nothing goes wrong decides, for both lists, whatever the days before it were.

`test_c8`: two days of rehearsal with both lists, the freeze from what the store proves of them, and four days of record by the same code; the first of them inherits nothing. Outside the repository 2,100 weeks and 1,900 with the freeze in them were run without a difference; that is about 24,000 days. Deliberate faults: the last look at the calendar taken out is seen in 13 of 300 weeks, the three tests of the calendar's mark and record together in 2 of 300; four of these weeks are named in the test. The step after the open, which leaves the last word of a day for the next cut, was missed by 1 of 800 and has a case of its own. A fault that one other rule still holds (one test of the mark alone, the grounds of a kept place) is not seen here; its own suite has it.
