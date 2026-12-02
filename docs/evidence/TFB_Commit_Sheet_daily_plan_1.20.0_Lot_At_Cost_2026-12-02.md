# TFB Commit Sheet — daily_plan 1.20.0 [LOT-AT-COST] (a holding with no market value yet counts at its cost)

Date: 2026-12-02 (Wednesday) · Lane: GitHub Actions (Daily Plan) · Gate: `TFB_PLAN_LOT_AT_COST` **off in the code, observe in the workflow** — a label on each pick and one run-log line; no pick, size or reason changes · No Render change · No Apps Script change

## Why
Full review of 2 Dec 2026. Owner, 2 Dec 2026 at 09:21 Riyadh: "let's make full review for what happend yesterday in IBKR And the lessons that can get and developed from today plan".

The plan gave the same pick two sizes on two mornings with the same cash: on 1 Dec close to twice the size of 2 Dec. The pick was not bought, so nothing was lost. Had it been, the cash would have ended under the owner's 10 % floor with no page saying so.

The cause is one line. The account value is the ledger's market value plus the cash, and `read_ledger_lots()` read an empty `Market Value SAR` cell as zero. On the morning after a buy the ledger lists the new holdings as Active before its own refresh has priced them. At the cut of 1 Dec three holdings bought the session before had no market value; the ledger priced them 21 minutes later. The account value was understated by about a quarter, the cash floor with it, and the cash to spend overstated.

The fault appears on one kind of morning only, the one after a buy, which is the morning the cash figure matters most. The group cap of 1.18.0 read the same zero, so a name bought yesterday was missing from its group on the morning the group had grown.

## What
**`scripts/daily_plan.py` 1.20.0** — `TFB_PLAN_LOT_AT_COST = off | observe | on`.
- **The reader.** `read_ledger_lots()` returns three new values beside the five it always returned, which are unchanged: `unvalued`, the cost in SAR of each Active lot whose market value is empty, not a number, or not above zero; `replaced`, the below-zero figure such a lot carried in its place; and `unpriced`, the number of such lots that cannot be costed.
- **The cost.** Shares × buy price × the lot's rate to SAR. The rate is the ledger's own `FX→SAR` cell when the row holds one, else the plan's rate for the lot's currency, else the rate its listing implies (.US dollars, .SR riyals). A lot with no shares, no price, or a currency the plan has no rate for is counted and said. It is never guessed.
- **on.** The cost is added to the account value, so the cash floor, the per-pick caps and the sizes are taken from the whole account. A below-zero figure in the cell is replaced by the cost, not added to it. The holding is also in its economic group for the group cap. Each pick says "account value: N holding(s) with no market value at the cut counted at cost".
- **observe.** No figure changes. Each pick says "[observe] account value: N holding(s) had no market value at the cut; at cost the account is ..., not ..., and the cash to spend ..., not ... - this size may be too large".
- **The run log** gives two counts and nothing else: "lot at cost observe: N holding(s) with no market value at the cut; M could not be valued". No figure, no symbol.
- **off** reads none of the new values.

**`.github/workflows/daily_plan.yml`** 1.17.0 maps the variable to `observe`. **`scripts/verify_deployment.py`** pins 1.20.0. **`.github/workflows/ci.yml`** 1.1.116 runs the new test file.

## Why observe and not on
The rule changes the size of a buy, so by the owner's rule of 21 Nov it starts as a label. It differs from the other observe rules in one way: it corrects an input, it does not add a judgement. Its only effect is a smaller buy and a stricter group reading, on the morning after a buy. The recommendation with this sheet is to switch it on as soon as the label has been seen once.

## Review (Codex on #1138), fixed in this PR
- **P2, a below-zero market value.** A lot whose cell held a figure below zero was costed, but the figure stayed in the ledger's total and in the holding's own value, so the cost was added to it instead of replacing it and the account value was still too low. The reader now keeps that figure aside (`replaced`), and `on` takes it out of the total and out of the holding's group value before the cost goes in. The reviewer's own case is the first of the new decision tests; a lot priced in part, a lot that cannot be costed, and the group reading are held beside it. Off still reads the ledger as 1.19.0 did.

## Evidence
- `tests/test_daily_plan_v1200_lot_at_cost.py`: 38 tests, A1 to A9 (what counts as no market value; how a lot is costed and what is never guessed; the rate; off, observe and on in the decision; the cash floor kept after the buys; the group cap; lots that cannot be costed; whole runs in the three modes; knobs, workflow, pin, lane). Synthetic names and figures only.
- Hand mutants: 60 of 60 killed, nine of them on the review fix. A first run left one alive; it was an equivalent mutant, a guard that could not change the result, and the guard was removed.
- Off is 1.19.0:
  - `decide()` over 3,000 random cases, 2,381 of them with an unpriced lot in the ledger, the rule absent or off: 0 differences;
  - `read_ledger_lots()` over 3,000 random ledgers: the five values 1.19.0 returned are the same;
  - six whole runs, on the fixture book and on a book with an unpriced lot, with the gate unset, off and misspelt: the ledger, the page and the log are the same.
- Replay on the workbook's own ledger of 1 Dec, the three lots unpriced as they were at the cut:
  - off gives the size the plan published on 1 Dec, share for share and to the riyal;
  - on gives the size the plan published on 2 Dec;
  - cash left after the buy, as a share of the whole account: 7.7 % with off, 10.2 % with on. The floor is 10 %.
- Every test file that names a touched file, 77 files: 1,872 passed, 41 skipped. Three files did not run on this machine because they import fastapi or httpx; the change touches none of them, and the CI runs them.
- The CI's decision-layer lane, run locally on the first commit of this PR: 6,007 passed, 38 skipped. After the review fix the seven Daily Plan suites were run again: 169 passed.
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings.

## Not covered
- The cost is not the market value. A holding that moved on its first day is a little off until the ledger prices it. The error is the day's move on the new holdings, against a quarter of the account before.
- Other pages keep their own account value. The main page takes its reserve from the broker account alone, the plan from the broker account plus the holding kept elsewhere. Bringing them to one figure is the page-truth build.
- The ledger still lists a holding before it prices it. That is the ledger's own order of work (Apps Script) and is left as it is; the plan no longer depends on it.
- Nothing compares the plan's account value with the broker's own figure. That check belongs in the Consistency Check and is on the build list.

## After the merge
The next Daily Plan run prints "lot at cost observe: 0 holding(s) with no market value at the cut; 0 could not be valued" on an ordinary morning. The first morning after a buy, the count is the number of new holdings and each pick carries the label.

## Rollback
Repository variable `TFB_PLAN_LOT_AT_COST=off` (the owner sets it), or `git revert`. Turning the rule `on` is the owner's switch.
