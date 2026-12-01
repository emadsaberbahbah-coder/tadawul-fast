# TFB Commit Sheet — pre_open_check 1.2.0 [PLAN-PICKS] (the check reads the Daily Plan's picks)

Date: 2026-12-01 (Tuesday) · Lane: GitHub Actions (Pre-Open Check) · Gate: `TFB_PREOPEN_PLAN` **off in the code, on in the workflow** — the tab is a checklist and nothing else reads it · No Render change

## Why
Owner, 30 Nov 2026: a check before the US open of whether the plan's stocks and their buy price still stand. Owner, 1 Dec 2026 at 09:33 Riyadh: "ok let's build all needs and requreimnts".

The check read only the main page's tickets, and the main page sizes none of the names the owner buys: those are the Daily Plan's picks. On 30 Nov the run of 16:42 Riyadh marked every pick of the day "SKIP - not an executable ticket". All of them were bought within the hour, unchecked.

## What
**`scripts/pre_open_check.py` 1.2.0** — `TFB_PREOPEN_PLAN = off | on`:
- `on` reads today's rows of the plan's ledger (`_Daily_Plan`: Kind PICK, the Riyadh plan date, a Status other than EXECUTED or INVALIDATED) and checks each pick first, against its own entry price. Same verdicts as a ticket: GO inside the band, WAIT on a gap or a weak market, CHECK when no quote printed. Each reason starts "plan pick:".
- A pre-market last above the pick's top limit (Zone High) reads WAIT: a limit order there would not fill.
- The board guard does not turn a plan pick into CHECK. The plan, not the board, is its order.
- A board row for the same name is not listed twice. The board's other rows follow, guarded as before.
- A ledger that cannot be read leaves the 1.1.0 rows and the run log says so.

**`.github/workflows/pre_open_check.yml`** maps `TFB_PREOPEN_PLAN` to `on`. **`scripts/verify_deployment.py`** pins 1.2.0.

## Not changed
- `off` is 1.1.0: the ledger is not read and the rows are the same (test P9c, with a ledger that raises when read).
- The window, the futures rule, the gap band, the board guard on board rows, the tab's size and columns.
- Nothing here decides, sizes or places anything.

## Review (Codex on #1135), fixed in this PR
- **P1, the plan's own doubt.** A plan cut from unverified source pages keeps its picks at CHECK, and the plan can set a pick to CHECK for an old price. The reader dropped both, so a pre-market price near the entry read GO. A pick with Cut Quality UNVERIFIED or Status CHECK now never reads GO: it reads CHECK with "the plan was cut from unverified source pages - a quote does not clear it" (or "the plan's own status reads CHECK"). A WAIT stays a WAIT. Test P9f.

## Evidence
- `tests/test_pre_open_check.py`: P9 to P9f added (the ledger reader; each pick against its own entry and top limit; off and an unread ledger; a weak market; the plan's own doubt; version, workflow and pin). 17 passed, 1 skipped as before.
- Hand mutants: 18 of 18 killed.
- Workflow audit and manifest pins: passed. `ruff --select E9,F63,F7,F82`: clean.

## After the merge
The next pre-open run (about 16:40 Riyadh on a US session day) prints "plan picks on: N open pick(s) of today's Daily Plan" and lists the picks first on the Pre_Open_Check tab.

## Rollback
Repository variable `TFB_PREOPEN_PLAN=off` (the owner's own action), or `git revert`.
