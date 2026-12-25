# freeze_registry 1.0.0 - the operating registry is frozen from what the last rehearsal recorded

**Date:** 24 Dec 2026. **Class:** a tool for one step, the freeze that is due by 31 December 21:00 UTC. It writes one file, `config/operating_registry_v1.json`, and only with `--write`. It is run by hand, and its result goes through a reviewed pull request.

## Why
From the freeze on one digest or one setting that differs makes a day a rehearsal or a technical day. Some thirty digests and two hundred settings copied by hand would be a fault that nobody sees before 4 January. Building it found one: the registry's own test forbids the names of currencies, and the producers' settings hold them - the freeze would have been red on the day itself.

## What it does
| Part | Rule |
|---|---|
| the draft | no open question, every parent in the checkout, every file of a decision named, a first session that is open and ahead, not after `freeze_by` |
| the prerequisites | one line of evidence for each that the registry names |
| the settings | as the last receipt recorded them, for all five producers; a setting that moved between two rehearsals is named |
| the code | the last rehearsal ran the very files that are frozen |
| the public | no setting whose name is a secret's or whose value looks like a security, an address or an account. A currency is named by an enumerated code (USD, SAR), and only in a setting that is for currencies. An amount of money, or any number of 1,000 and more, is taken only when that very value already stands in a workflow of this public checkout as the setting's default (the reviewer's ruling of 24 December) |
| the result | `decision_receipt.registry_fault()` takes it for the first session, else nothing is written |

The text of the draft is kept: the change that is reviewed shows the freeze and nothing else.

## How it is used on 31 December
1. `python scripts/freeze_registry.py --sql 2026-12-24 2026-12-28` prints the read-only query; its rows are the basis.
2. `python scripts/freeze_registry.py --basis basis.json --passed "..." --passed "..."` says what would be frozen, or why not.
3. With `--write`: the pull request. After it is merged no parent may change; the registry's test holds every pull request to that.

The settings of 23 and 24 December were compared in the store: the exit plan's 42 and the action plan's own are the same on both days. The plan's and the rebound list's are on one receipt so far; the calendar's come with its first run on the merged code (27 December). The settings on the receipts of 23 and 24 December that name a currency or an amount are seven, and every one of them passes the rule.

## Tests
`tests/test_freeze_registry.py`: 62 cases with a dress rehearsal on a copy of the tree - 4 January is a decision of record, the day before a rehearsal, one changed parent makes every day one. 33 deliberate faults, all caught.
`tests/test_chain_o1.py`: one day through every link by its own code - the calendar's requests, its run and record, the plan's cut and looks, the day's receipt, the freeze, a decision of record, the paper portfolio and the ledger. Then the store between the receipt and the ledger: the rows that the receipt's own step stored are the ones that the ledger's own run reads - a purchase, a stop that was crossed and came back, a seal that nobody proved, no receipt at all - and twenty-four days at random (a store that fails before or after any write, the price under or over the stop, a calendar run in between). The paper portfolio holds the purchase when, and only when, the store holds it as one of record that nothing withdrew. Outside the repository 2,000 more such days were run without a difference. And the first day of record as a whole: the registry frozen from the rehearsal, the receipt of record stored, the ledger's own run on that evening and on two later ones, and its stop when the first session is moved.
