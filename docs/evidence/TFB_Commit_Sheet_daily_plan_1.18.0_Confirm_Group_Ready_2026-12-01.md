# TFB Commit Sheet — daily_plan 1.18.0 [CONFIRM][GROUP-CAP][READY] (confirmed in market sessions, counted by economic group, ready or not)

Date: 2026-12-01 (Tuesday) · Lane: GitHub Actions (🗓️ Daily Plan) · Gate: **off in the code, observe in the workflow** — labels and run-log counts only; no pick, size, stop or waiting reason changes on merge · No Render change

## Why
Owner, 1 Dec 2026 at 09:33 Riyadh: "ok let's build all needs and requreimnts", after the full review of that morning.

Two findings of that review are closed here:

1. **A recommendation was bought before it was stable.** Two names bought on Monday 30 Nov first read INVESTABLE on Saturday 28 Nov, carried one unchanged score over the weekend and lost the label on Tuesday 1 Dec. The main page's confirmation counts calendar days, so a weekend counts as two days; the plan asked for no confirmation at all.
2. **Concentration the sector limit cannot see.** The sector label files a mortgage lender under Real Estate, a container lessor under Industrials and a tanker owner under Energy. Banks, mortgage finance and REITs were about 42% of the stock value and shipping about 22%; no sector was over its cap.

## What
**`scripts/daily_plan.py` 1.18.0** — three rules, each `off | observe | on`:

- **[CONFIRM]** `TFB_PLAN_CONFIRM`, `TFB_PLAN_CONFIRM_SESSIONS` (2). A new name is confirmed when the plan's own ledger (`_Daily_Plan`) lists it as qualified, as a pick or a pipeline row, on each of the last N plan days that were sessions of its own market: Monday to Friday for a US listing, Sunday to Thursday for Tadawul. A weekend plan confirms nothing. The count runs back from the newest session and stops at the first one without the name. A pick kept from the previous plan is not asked again. `observe`: the label "[observe] confirmation: qualified on k of the last N market session(s) - would wait". `on`: the name waits in the pipeline with that reason.
- **[GROUP-CAP]** `TFB_PLAN_GROUP_CAP`, `TFB_PLAN_GROUP_MAX_PCT` (30), `TFB_PLAN_GROUP_MAP`. `econ_group` reads a name's economic group from its industry and company name: *lenders and property* (banks, mortgage and credit lenders, REITs, the Real Estate sector) and *shipping* (marine shipping, tankers, ship lessors). The share is of the account (holdings and cash), the basis of the page's position and sector caps. A group at or over the limit takes no new name; a buy that would carry its group over the limit waits and the next name takes its place. `observe` labels; `on` moves the name to the pipeline.
- **[READY]** `TFB_PLAN_READY`. Every pick ends with one line: "readiness: READY" or "readiness: NOT READY - <why>" (not confirmed; over the group limit; an analyst target held from an earlier sync; no target of any kind). When the 12-month forecast is blank and the source page has an analyst target, `observe` says the target would set TP1 and TP2 and `on` sets them, instead of a ticket with no target. `on` also keeps a name with no target of any kind in the pipeline.

`read_sources` now also reads `Name` and `Industry`; `read_ledger_lots` also returns the value per holding. Both are added keys; nothing that read them before changes.

**`.github/workflows/daily_plan.yml` 1.15.0** — the six variables are mapped; the three rules default to `observe` there. **`scripts/verify_deployment.py`** pins 1.18.0. **`.github/workflows/ci.yml` 1.1.114** runs the new test file.

## Not changed
- With the three rules off, 1.18.0 is 1.17.0: 3,000 random cases (boards, source pages, holdings, cash, previous picks) gave 0 differences in picks, quantities, entries, stops, targets, amounts, labels and waiting reasons.
- In `observe` no pick, size or reason changes (tests G3, G5, G6, G7).
- The two-level score rule (`TFB_PLAN_STABLE`), the sector limits, the market rule, the record rule, sizing and the cash floor.

## What the replay on the live ledger showed (read-only, counts only)
- The plan's ledger held 18 plan days. Of the 15 new picks in it, 14 had been on the qualified list on fewer than 2 of their market's last 2 sessions. All picks of 29 and 30 Nov read 0 of 2; the pick of 1 Dec reads 1 of 2.
- On the account basis one group stood above the 30% limit on 1 Dec and the other well under it.

Read this before switching `on`: at N = 2 the rule would have made almost every recent pick wait. That is what it is for, since about half of the INVESTABLE spells since September lasted one day, but it also means fewer buys. The observe labels over the next sessions show how many names survive the wait.

## Limits
- Holidays are not modelled: a holiday counts as a session if a plan was cut that day.
- A day with no plan in the ledger is skipped, not counted as a miss.
- The group reading is a keyword rule on the industry and the company name. `TFB_PLAN_GROUP_MAP` (SYMBOL=group pairs; SYMBOL= for none) corrects a name. A repository variable's value is printed in the public run log, so it should not name a holding.
- `on` for any of the three is a live rule and the owner's switch.

## Review (Codex on #1134), both fixed in this PR
- **P1, the workbook reader.** `read_source_page` fetches only the columns it names, and Name and Industry were not among them: in a live run every holding and candidate would have been in no group. Both are now read. Test G8b goes through that reader in a whole run.
- **P2, the published quantity.** With `TFB_PLAN_KEEP_SIZE=on` a kept pick is published at the previous plan's size, which can be larger than the equal split the cap was tested on. The selection, the entries, the sizes and the keep-size plan are now settled together (`settle`, which writes no label), the cap is tested on the quantities the plan publishes, and a name that waits is replaced by a new selection sized anew. Test G6b is the reviewer's own case (32.1% against a 30% limit).

## Evidence
- `tests/test_daily_plan_v1180_confirm_group.py`: 14 tests, G1 to G9 (off; the session count; confirm in observe and on; the group of a name; a group at the limit; a buy that crosses the limit, at the published quantity; the readiness line and the analyst target; a whole run with counts in the log and no symbol, through the workbook reader; knobs, workflow, pin and lane).
- Hand mutants: 27 of 27 killed.
- Rules off against 1.17.0 again after the review fixes: 3,000 random cases with keep-size off, observe and on and the ranker and score-rule modes varied, 0 differences.
- Daily Plan, Today Action Plan, Paper Book, plan archive and trial label suites, workflow audit and manifest pins: passed. `ruff --select E9,F63,F7,F82`: clean.

## After the merge
Read the next cut's three lines in the run log: "confirm observe: …", "group cap observe: …", "ready observe: …", and the closing readiness line on each pick of the Daily Plan page.

## Rollback
Repository variables `TFB_PLAN_CONFIRM`, `TFB_PLAN_GROUP_CAP`, `TFB_PLAN_READY` set to `off` (the owner's own action), or `git revert`.
