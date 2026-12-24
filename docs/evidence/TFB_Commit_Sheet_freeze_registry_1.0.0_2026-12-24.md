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
| the public | no setting whose name is a secret's or whose value looks like a security, an address or an account |
| the result | `decision_receipt.registry_fault()` takes it for the first session, else nothing is written |

The text of the draft is kept: the change that is reviewed shows the freeze and nothing else.

## How it is used on 31 December
1. `python scripts/freeze_registry.py --sql 2026-12-24 2026-12-28` prints the read-only query; its rows are the basis.
2. `python scripts/freeze_registry.py --basis basis.json --passed "..." --passed "..."` says what would be frozen, or why not.
3. With `--write`: the pull request. After it is merged no parent may change; the registry's test holds every pull request to that.

The settings of 23 and 24 December were compared in the store: the exit plan's 42 and the action plan's own are the same on both days. The plan's and the rebound list's are on one receipt so far; the calendar's come with its first run on the merged code (25 December).

## Tests
`tests/test_freeze_registry.py`: 33 cases with a dress rehearsal on a copy of the tree - 4 January is a decision of record, the day before a rehearsal, one changed parent makes every day one. 20 deliberate faults, all caught.
