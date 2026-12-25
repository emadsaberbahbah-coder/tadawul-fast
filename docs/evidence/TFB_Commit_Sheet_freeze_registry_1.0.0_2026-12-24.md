# freeze_registry 1.0.0 - the operating registry is frozen from what the last rehearsal recorded

**Date:** 24 Dec 2026. **Class:** a tool for one step, the freeze that is due by 31 December 21:00 UTC. It writes one file, `config/operating_registry_v1.json`, and only with `--write`. It is run by hand, and its result goes through a reviewed pull request.

## Why
From the freeze on one digest or one setting that differs makes a day a rehearsal or a technical day. Some thirty digests and two hundred settings copied by hand would be a fault that nobody sees before 4 January. Building it found one: the registry's own test forbids the names of currencies, and the producers' settings hold them - the freeze would have been red on the day itself.

## What it does
| Part | Rule |
|---|---|
| the draft | no open question, every parent in the checkout, every file of a decision named, a first session that is open and ahead, not after `freeze_by` |
| the prerequisites | one line of evidence for each that the registry names |
| the rehearsals | each one counts by the receipt's own rule (`decision_receipt.decision_of`): a whole body, sealed, and the seal read back before the open. One of those that ran the frozen code with the frozen settings decided every list that is on. None that counts is left out |
| the settings | as the last receipt recorded them, for all five producers; a setting that moved between two rehearsals is named |
| the code | the last rehearsal ran the very files that are frozen |
| the public | no setting whose name is a secret's with a value that is more than a switch, or whose value looks like a security, an address or an account. A currency is named by an enumerated code (USD, SAR), and only in a setting that is for currencies. An amount of money, or any number of 1,000 and more, is taken only when that very value already stands in a workflow of this public checkout as the setting's default (the reviewer's ruling of 24 December) |
| the result | `decision_receipt.registry_fault()` takes it for the first session, else nothing is written |

The text of the draft is kept: the change that is reviewed shows the freeze and nothing else.

## A body is no rehearsal
On 25 December the reviewer was testing "whether the freeze tool can distinguish a proved rehearsal from a receipt body left by an interrupted run". It could not. The query took the last body of each session, whatever had become of the run that wrote it, and the tool took any JSON that looked like a receipt. Now:
1. The query gives every seal and proof of the session, and of each body that a seal names: its digest, taken anew in the store, what it says it is, the day of each list, the code and the settings. The bodies themselves stay in the store.
2. `receipt_of()` puts these rows before `decision_receipt.decision_of()`, the one rule that the ledger and the plan use too. A body without a seal, a seal without a proof, a proof that was read after the open, a torn body or two seals on two receipts are no basis, and the session is named.
3. Each list may have its decision from a run of its own. Their code and their settings have to be the same.
4. A rehearsal of what is frozen has to have decided: the same code, the same settings, every list that is on. The last one may be a technical day beside it, for want of an answer of a provider say; its code and its settings are the ones that are frozen all the same, and every other one is held to them.
5. Each row comes with its digest. A letter that is lost between the query and the file is refused, and so is anything that is not a row of the query.
6. The query also names the sessions after the first one that have a proof and were not asked for. A freeze that leaves out a later rehearsal could write settings that the system no longer runs with; the first session would then be a rehearsal or a technical day. It is refused, and the session is named. A later run that broke off has no proof and holds nothing up.

The query was run read-only on the store on 25 December: the technical day of the 23rd and the whole one of the 24th come out as such. On rows made from the 24th - a body alone, seals without proofs, a torn body, a second body without a seal - it gives what the tests' copy of it gives.

## How it is used on 31 December
1. `python scripts/freeze_registry.py --sql 2026-12-24 2026-12-28` prints the read-only query; its rows, as they come, are the basis (`{"receipts": [{"basis": ..., "sha256": ...}, ...]}`).
2. `python scripts/freeze_registry.py --basis basis.json --passed "..." --passed "..."` says what would be frozen, or why not.
3. With `--write`: the pull request. After it is merged no parent may change; the registry's test holds every pull request to that.

The settings of 23 and 24 December were compared in the store: the exit plan's 42 and the action plan's own are the same on both days. The plan's and the rebound list's are on one receipt so far; the calendar's come with its first run on the merged code (27 December). The settings on the receipts of 23 and 24 December that name a currency or an amount are seven, and every one of them passes the rule.

**Run for real on 25 December, without `--write`.** The query's rows of the 23rd and the 24th were given to the tool. It refused what it had to: the calendar's settings, which no receipt has yet, and nine files that the open requests change. And it refused `TFB_EXIT_MAIL`, a switch that is 1, for the MAIL in its name: it would have refused the freeze on the 31st. A name that reads like a secret's is now taken when its value is a switch (on, off, true, false, 1, 0) and never otherwise, and a case holds every setting that the five producers have by their workflows, more than 350, to the rule. With that, the files of this checkout and the calendar's own switches in the place of the receipt's, the 24th froze a copy of the tree.

**The request that freezes the registry has to be green.** The whole line of suites was run on that frozen copy: 486 cases of ten suites failed. The suites read the registry of the repository where they name none; frozen, it makes their 4 January a day of record, and a day under settings that are not the ones of the freeze. No rule would have let such a request be merged. The suites read the draft now, also after the freeze (`tests/registry_draft.py`, a fixture in `tests/conftest.py`); while the registry is a draft the fixture does nothing. What a frozen registry does stays tested on registries that the tests freeze themselves, and the tests of the freeze and of the chain are no longer left out once it is done. On the frozen copy every suite passes, and `test_f4` freezes a copy and runs three of them on it in every pull request.

## Tests
`tests/test_freeze_registry.py`: 160 cases, 40 of them days at random whose basis has to say what the receipt's rule says (6,000 more outside the repository without a difference), with a dress rehearsal on a copy of the tree - 4 January is a decision of record, the day before a rehearsal, one changed parent makes every day one. 59 deliberate faults, all caught.
`tests/test_chain_o1.py`, 65 cases: one day through every link by its own code - the calendar's requests, its run and record, the plan's cut and looks, the day's receipt, the freeze, a decision of record, the paper portfolio and the ledger. Then the store between the receipt and the ledger: the rows that the receipt's own step stored are the ones that the ledger's own run reads - a purchase, a stop that was crossed and came back, a seal that nobody proved, no receipt at all - and twenty-four days at random (a store that fails before or after any write, the price under or over the stop, a calendar run in between). The paper portfolio holds the purchase when, and only when, the store holds it as one of record that nothing withdrew. Outside the repository 2,000 more such days were run without a difference. And the first day of record as a whole: the registry frozen from the rehearsal, the receipt of record stored, the ledger's own run on that evening and on two later ones, and its stop when the first session is moved.

### Days that follow each other
`Week` in the same file runs the system on one workbook and one store for six sessions and the weekend between them, at its own hours: the calendar's run at 12:16 UTC, the cut at 07:00, three looks with the receipt's step after each, one step after the open, the ledger's run in the evening. At random: reports and dividends that move, calendar runs that are refused, half answered or never recorded, prices that cross a stop and come back, a store that fails before or after any write. The rebound list is on in half of the weeks: a falling market, two seats, one list beside the other, as in production. The witnesses are the provider's own words, the prices and the rows of the store, not what the plan says of them. What has to hold of every week:
1. No purchase of the main list within seven days of a report, or within three of a dividend of 16 %, that a run had read at the cut or when the decision was first proved.
2. No decision without a body, a seal and a proof in the store. A purchase whose price crossed its stop is withdrawn by the next step that goes well.
3. No place is kept without a proved right of the session before, of the same class.
4. The two lists together buy no more names than there are seats. The portfolio holds what stands and nothing else, the ledger follows every decision, and evening by evening it says what one run at the end says.
5. The first day on which nothing goes wrong decides, for both lists, whatever the days before it were.

`test_c8`: two days of rehearsal with both lists, the freeze from what the store proves of them, and four days of record by the same code; the first of them inherits nothing. Outside the repository 2,100 weeks and 1,900 with the freeze in them were run without a difference; that is about 24,000 days. Deliberate faults: the last look at the calendar taken out is seen in 13 of 300 weeks, the three tests of the calendar's mark and record together in 2 of 300; four of these weeks are named in the test. The step after the open, which leaves the last word of a day for the next cut, was missed by 1 of 800 and has a case of its own. A fault that one other rule still holds (one test of the mark alone, the grounds of a kept place) is not seen here; its own suite has it.
