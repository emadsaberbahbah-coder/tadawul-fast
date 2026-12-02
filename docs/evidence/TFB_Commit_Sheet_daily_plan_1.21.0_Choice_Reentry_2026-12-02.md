# TFB Commit Sheet — daily_plan 1.21.0 [CHOICE][RE-ENTRY] (how many names the pick was chosen from, and whether it is a re-entry)

Date: 2026-12-02 (Wednesday) · Lane: GitHub Actions (Daily Plan) · Gates: `TFB_PLAN_CHOICE` and `TFB_PLAN_REENTRY`, **off in the code, observe in the workflow** — two labels and two run-log lines of counts; no pick, size or reason changes · No Render change · No Apps Script change

## Why
Full review of 2 Dec 2026, lessons 2 and 3. Owner, 2 Dec 2026 at 09:21 Riyadh: "the lessons that can get and developed from today plan".

**The ticket read like a selection and was not one.** On 2 Dec the day's pick was the only qualified name the account could buy. Of the names that qualified on merit, one was already held, one was inside its cool-down, and the rest were priced in a currency the account does not fund. Nothing on the ticket said so.

**The plan has no memory of a sale beyond the cool-down.** The same pick had been stopped out twelve days earlier and came back on the first morning its cool-down allowed. Whether second entries do worse than first entries is not known, because nothing marks them.

## What
**`scripts/daily_plan.py` 1.21.0**
- **[CHOICE] `TFB_PLAN_CHOICE = off | observe`.** Each pick says "[observe] choice: N of M qualified name(s) could be bought today (A already held, B sold inside the cool-down, C in a currency the account does not fund, D held by another rule)". "Could be bought" is the picks plus the names left only for their place in line or for cash; a name next in line counts only if the sector limit with holdings would let it in had it stood first. When the picks are all of them the label ends "- no other name to choose from".
- **[RE-ENTRY] `TFB_PLAN_REENTRY = off | observe`.** `read_ledger_lots()` returns one new value, `sold`: each closed name's latest sale, with its age in days and the ledger's realised result of the lots sold that day. A qualified name that is not held and is past its cool-down says "[observe] re-entry: last sold N day(s) ago at a loss" (or "at a gain", or neither when the ledger holds no result). A name still inside its cool-down is not labelled: its reason already says when it was sold.
- For a rule that only writes a label, `on` reads as `observe`.
- **The run log** gives counts only: "choice observe: N of M qualified name(s) could be bought today; ..." and "re-entry observe: N of M pick(s) were held and sold before; K qualified name(s) in all". No symbol, no figure.

**`.github/workflows/daily_plan.yml`** 1.18.0 maps both variables to `observe`. **`scripts/verify_deployment.py`** pins 1.21.0. **`.github/workflows/ci.yml`** 1.1.117 runs the new test file.

## What this is for
These are labels, not rules. They put two facts on the ticket the owner reads, and they leave a record in the plan's ledger: every pick from now on says how many names it was chosen from and whether it is a second entry. A rule on re-entries, or a decision not to make one, can then be measured on that record instead of argued.

## Review (Codex on #1139), fixed in this PR
- **P2, next in line is not always a choice.** `choose()` says "next in line" as soon as the picks are full, before it reads a sector. A name next in line that the sector limit with holdings would keep out even if it stood first was counted as one that could be bought, which hid the "no other name" ending. Such a name is now counted only when that limit would let it in; otherwise it is held by another rule. The reviewer's case, the limit with room left, the limit unset and a holding in another sector are held in C1.

## Evidence
- `tests/test_daily_plan_v1210_choice_reentry.py`: 6 tests, S1, R1, C1, C2, W1, K1 (the latest sale of each closed name and what is never a sale; the re-entry label in each of its forms and where it is not written; the counts of the choice label and when it says there was no other name; off and observe against each other; a whole run; knobs, workflow, pin, lane). Synthetic names and figures only.
- Hand mutants: 53 of 53 killed, four of them on the review fix. A first run left five alive; each got a test.
- Off is 1.20.0: `decide()` over 3,000 random cases with sales of every age in the ledger and the account-value rule in each of its three modes, the reader over 3,000 random ledgers, and six whole runs with the gates unset, off and misspelt: 0 differences.
- Read on the workbook's own ledger of 2 Dec: the day's pick reads as last sold 12 days ago at a loss, which is what the broker's trade list shows. The ledger holds 40 closed names; the latest sale was at a loss for 27 of them and at a gain for 13.
- The eight Daily Plan suites: 175 passed. `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings.

## Not covered
- The qualified list is the engine's merit list as the main page publishes it. A name the engine never qualified is not in the count.
- "At a loss" is the ledger's realised result of the lots sold on the latest sale day, dividends and fees as the ledger books them. It is not the result of the whole holding period when a name was sold in parts on different days.
- The weekly learning report does not yet count re-entries separately. The label is what it will read.
- Names the account cannot fund still take numbered places in the pipeline. The label counts them; it does not move them.

## After the merge
The next cut prints the two lines and writes the labels on its picks. No pick or size changes.

## Rollback
Repository variable `TFB_PLAN_CHOICE=off` or `TFB_PLAN_REENTRY=off` (the owner sets them), or `git revert`.
