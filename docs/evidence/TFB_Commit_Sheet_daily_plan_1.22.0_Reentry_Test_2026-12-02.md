# TFB Commit Sheet — daily_plan 1.22.0 [RE-ENTRY-TEST] (a name back after a loss has to pass a test before it is bought again)

Date: 2026-12-02 (Wednesday) · Lane: GitHub Actions (Daily Plan) · Gate: `TFB_PLAN_REENTRY_TEST`, **off in the code, observe in the workflow** — one label on a tested name and one run-log line of counts; in observe no pick, size or reason changes · No Render change · No Apps Script change

## Why
Owner, 2 Dec 2026 at 12:37 Riyadh (in Arabic): he does not mind buying again a share the account lost on, but it has to be shown to be more attractive than before, and the account must not fall into the same trap.

1.21.0 says that a pick is a re-entry. It does not ask whether anything is different from the last time. On 2 Dec the day's pick was a name the account had sold at a loss twelve days earlier, back as soon as its cool-down allowed, with the same label and at a price below the one it was last bought at.

**What the record says.** The test was chosen from the record, not from a rule of thumb. Of the 771 matured one-month calls on INVESTABLE names (28 Jun to 28 Oct 2026):

| A name called again 10 to 60 days after an earlier call | Calls | Rose | Mean return |
|---|---|---|---|
| standing above the earlier call's price | 229 | 48.9% | -0.56% |
| standing at or below the earlier call's price | 181 | 38.7% | -2.33% |

The one-week calls say the same (898 calls: 50.9% against 43.9%, 281 and 223 repeat calls), and so do the few three-month calls. By market it holds in the Saudi and US calls and not in the other markets, where the two groups are equal. In the US alone it is 50.8% against 46.2% (132 and 78 calls), which is not conclusive by itself. A second buy below the first has been the weaker repeat: it is the same trade made again at a lower price. The account's own ledger cannot test this: it holds four re-entries.

Two things were looked for and not found. A higher score at the second call than at the first: 3 calls, too few to read. A name that had fallen 8% or more between the two calls: 12 calls, too few to read.

## What
**`scripts/daily_plan.py` 1.22.0**
- **`read_ledger_lots()` returns one new value, `last_trip`**, built by the new `last_trips()`: for each closed name, the share-weighted price paid for the lots of its latest sale, and how many of its latest sales in a row closed at a loss. A sale is the lots sold on one day. The price is not given when a lot of that sale has no shares or no buy price.
- **[RE-ENTRY-TEST] `TFB_PLAN_REENTRY_TEST = off | observe | on`.** A qualified name that is not held, is past its cool-down and whose latest sale closed at a loss is tested:
  1. not passed if its last `TFB_PLAN_REENTRY_LOSSES` (2) sales in a row closed at a loss;
  2. not passed if today's price is at or below the price it was last bought at;
  3. otherwise passed.
  The first check reads the sales' results and needs no price. When the second cannot be read (the ledger does not give the last buy price, or the name has no price today) the name is "not read", and the test does not hold it.
- **observe** writes one label on the name: "[observe] re-entry test: passed | not passed | not read - ...". **on** makes a name that did not pass wait with the reason "re-entry test: ...", after the currency rule and before the earnings rule; the next name in line takes its place.
- **The run log** gives counts only: "re-entry test observe: N name(s) back after a loss; A passed, B not passed, C not read; D pick(s) today did not pass". No symbol, no price.

**`.github/workflows/daily_plan.yml`** 1.19.0 maps `TFB_PLAN_REENTRY_TEST` to `observe` and `TFB_PLAN_REENTRY_LOSSES` to 2. **`scripts/verify_deployment.py`** pins 1.22.0. **`.github/workflows/ci.yml`** 1.1.118 runs the new test file.

## What this is for
In observe the ticket says whether a re-entry passed, and the plan's ledger keeps it, so passed and not-passed re-entries can be compared on their outcomes. `on` is the owner's switch: it keeps a name that did not pass out of the picks.

## Review (Codex on #1140)
- **P2, a name with two losing sales in a row and no buy price on the ledger reads "not passed", not "not read".** The order is meant: the first check reads results the ledger does give, and a missing price should not open a way around it. The sentence that described "not read" was too wide and read as a promise for the whole test. It is now written as the price check alone, in the script, the workflow and this sheet, and a test pins the case in observe and in on.

## Evidence
- `tests/test_daily_plan_v1220_reentry_test.py`: 6 tests, T1, T2, T3, T4, W1, K1 (the price paid and the losing sales in a row, and what is never a sale; the label in each of its forms and the names it never speaks about; on, with what wins over the test and what the test wins over; off and observe against each other, and the counts; a whole run in observe and in on; the settings, the workflow, the pin, the CI lane).
- Hand mutants: 55 of 55 killed, one of them on the review point. A first run left one alive (two counts that happened to be equal in the test); the test now tells them apart.
- Off is 1.21.0: `decide()` over 3,000 random cases with sales of every age in the ledger, the reader over 3,000 random ledgers, and six whole runs with the gate unset, off and misspelt: 0 differences.
- Read on the workbook's own ledger of 2 Dec: 40 closed names, the latest sale at a loss for 27 of them, none with two losing sales in a row, and the last buy price given for all 40. The day's pick reads "not passed": it stands about 3% below the price it was last bought at.
- The nine Daily Plan suites: 181 passed. `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings.

## Not covered
- The record's comparison is between calls, not between trades, and its prices are those of the days a call was recorded. It covers four months, its windows overlap, and the calls of one name are not independent. It supports the direction of the test; it does not prove it.
- The record could not say whether a name back above the price it was sold at, and still below the price it was bought at, is different from one below both. The test uses the buy price because that is the level the record could read.
- Two losing sales in a row is a judgment, not a finding: the ledger has no such name yet.
- A split or a reverse split between the last buy and today moves the price and not the ledger's buy price. The test would then compare two different units.
- The weekly learning report does not yet count re-entries by their test result.

## After the merge
The next cut writes the label on any tested name and prints the count line. No pick or size changes while the variable is `observe`.

## Rollback
Repository variable `TFB_PLAN_REENTRY_TEST=off` (the owner sets it), or `git revert`.
