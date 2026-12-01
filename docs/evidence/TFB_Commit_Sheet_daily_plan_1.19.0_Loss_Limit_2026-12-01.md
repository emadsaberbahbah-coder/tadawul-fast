# TFB Commit Sheet — daily_plan 1.19.0 [LOSS-LIMIT] (a loss limit on the account itself)

Date: 2026-12-01 (Tuesday) · Lane: GitHub Actions (Daily Plan) · Gate: `TFB_PLAN_LOSS_LIMIT` **off in the code, observe in the workflow** — a label and one run-log line; no pick, size or reason changes · No Render change · No Apps Script change

## Why
Full review of 1 Dec 2026, improvement plan: no new buys after a set loss. Owner, 1 Dec 2026 at 09:33 Riyadh: "ok let's build all needs and requreimnts plus ... do other recommdadtions that you recommended".

Every rule of the plan reads a stock or the market. None reads the account. The plan would go on buying through any loss of the account's own.

## What
**`scripts/daily_plan.py` 1.19.0** — `TFB_PLAN_LOSS_LIMIT = off | observe | on`. Once per cut the plan reads the account's time-weighted return from `_IBKR_NAV_History` (written by `scripts/ibkr_history.py` from the broker's daily file) and holds every new buy while either limit is passed:
- **The window.** The return over the last `TFB_PLAN_LOSS_WINDOW_DAYS` (30) days is `TFB_PLAN_LOSS_WINDOW_PCT` (4) % down or more. It is the last reading against the reading at least that many days before it, or against the start of the record when the record is shorter.
- **The drawdown.** The last reading is `TFB_PLAN_LOSS_DD_PCT` (10) % or more under the record's highest reading. The start of the record counts as a high.
- `observe` labels every candidate "[observe] loss limit: the account is ... - would hold". `on` keeps every candidate in the pipeline with that reason; a reason found earlier (the market hold) stands.
- A record that is missing, empty, or ends more than `TFB_PLAN_LOSS_MAX_AGE_DAYS` (6) days before the plan is said on the picks and never holds a buy. A rule that cannot be read is not applied.
- The run log gives the state and a count: "loss limit observe: inside both limits; 0 name(s) labelled". No figure.

**`.github/workflows/daily_plan.yml`** 1.16.0 maps the five variables, the gate to `observe`. **`scripts/verify_deployment.py`** pins 1.19.0. **`.github/workflows/ci.yml`** 1.1.115 runs the new test file.

## Found while building
The first replay on the real record held every day after 2 Oct. One cell of the return column reads `4.3e-05`, and `num()` — written for prices and percents on a page — reads that as 4.3, which made the account's high 430 %. A sheet shows a return near zero the same way ("4.3E-05"). The column is now read with `fraction()`: a number, exponent notation, or a percent, and nothing else. The second L1 test; six mutants on the parser are killed.

## Review (Codex on #1137), fixed in this PR
- **P2, the limit itself.** "10 % or more" includes 10 %, but a return of exactly -10 % computes as -9.999999999999998, so the bare comparison read "inside" at the threshold. The two comparisons now carry a tolerance of 1e-9 of a percentage point. The second L4 test holds the reported case, the same at the window limit, and every whole and half limit an owner may set; a return a hair inside still reads inside.

## Evidence
- `tests/test_daily_plan_v1190_loss_limit.py`: 14 tests, L1 to L8 (the reader; each limit and its base; the states; an unreadable record; off, observe and on in the decision; whole runs with the tab, without it, with a failing read and with the gate off; the owner's limits through a run; knobs, workflow, pin, lane).
- Hand mutants: 49 of 49 killed (one survived a first run; a test was added for it).
- Off is 1.18.0: `decide()` over 3,000 random cases with the rule absent, off or not blocking, and three whole runs with the gate unset, off and misspelt: 0 differences.
- Replay on the account's record of 11 Aug to 27 Nov 2026 (79 readings), default limits, each plan day reading the record up to the day before:
  - the window limit would have held on 15 plan days (29 Sep to 9 Oct, and 20 to 23 Nov);
  - the drawdown limit on none (deepest 9.3 %);
  - on 1 Dec the rule reads "inside": 2.1 % down over 30 days, 7.8 % under the high, on the reading of 27 Nov.
- **None of the account's 13 buy days in the broker's fills fell on a hold day.** On this record the rule changes no trade. It is a brake for a loss that has not happened yet, not a rule with a measured gain.
- The CI's decision-layer lane, run locally on this tree: 5,951 passed, 38 skipped.
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors.

## Not covered
- The record ends a business day or more behind the plan (the broker's file arrives the next day). A loss inside that gap is not seen until the next file.
- The rule holds new buys only. It sells nothing and moves no stop.
- The limits (30 days, 4 %, 10 %) are the review's proposal. Nothing on this record says they are the right ones.

## After the merge
The next Daily Plan run prints "loss limit observe: ..." with the state. While the account is inside both limits the page is unchanged.

## Rollback
Repository variable `TFB_PLAN_LOSS_LIMIT=off` (the owner sets it), or `git revert`. Turning the rule `on` is the owner's switch.
