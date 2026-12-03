# TFB Commit Sheet — daily_plan 1.25.0 [COST] (a ticket whose commission is too large a share of it waits)

Date: 2026-12-03 (Thursday) · Lane: GitHub Actions (Daily Plan) · Gate: `TFB_PLAN_COST`, **off in the code (1.24.0, value for value), observe in the workflow** — labels and run-log counts only · No Render change · No Apps Script change

## Why
Owner, 3 Dec 2026 at 09:29 Riyadh, after the external audit of that day: start the improvements, with more checks and analysis before each update.

The analysis read the broker's own fills. The fee is USD 0.0199 a share, USD 1.99 at least an order, plus 15 % VAT. On the plan's 22 pick-days from 10 Nov:

- 14 tickets cost 0.24 % or less for the buy and the sale together;
- 1 cost 0.34 %;
- 3 were shares under USD 12 and cost 0.40 to 0.52 % whatever their size;
- 4 were small tickets and cost 0.60 to 0.67 %.

US one-month buy calls of the middle band earned +1.14 % on average, so a 0.6 % round trip takes half of it. The plan's only floor was `TFB_PLAN_MIN_TICKET_SAR` (2,000 SAR, about USD 533).

## What
**`scripts/daily_plan.py` 1.25.0**
- **The fee (pure).** `round_trip_fee(qty, price, k)` is 2 × max(the order minimum, the per-share fee × shares) × (1 + VAT), in USD and as a percent of the ticket. `fee_over()` says whether that is above the limit. `fee_share_pct()` is the per-share part alone, the least a ticket of any size costs.
- **Settings.** `TFB_PLAN_COST` = off | observe | on. `TFB_PLAN_COST_MAX_PCT` (0.35). The fee model: `TFB_PLAN_FEE_PER_SHARE_USD` (0.0199), `TFB_PLAN_FEE_MIN_USD` (1.99), `TFB_PLAN_FEE_VAT_PCT` (15). The model is read for USD names only.
- **The per-share floor.** A share so cheap that the per-share fee alone is over the limit waits at any size (at the defaults, under USD 13.08). on makes it a waiting reason unless the name already waits for another; observe labels it.
- **The split of the cash.** After the minimum ticket's own test, a pick whose ticket is over the limit gives way, the lowest-placed first, and the others are sized anew from the cash it leaves. The ticket tested is the shares the plan would publish at the entry price. At the defaults that is a ticket under USD 1,308.
- **Keep-size.** With keep-size on, a kept or new size over the limit sets keep-size aside for the cut (`why`: "a size it keeps is over the commission limit") and the equal split under the limit sizes the picks.
- **Observe says what on would do.** The preview runs the plan's own split with the limit on (the split is pure) from the candidates as they stood before the group cap took any out, then the group cap's test when that rule is on. Each name whose place or size would change says so: would wait and why, would be bought and with how many shares, or the shares it would have.
- **Every pick** ends with its round-trip commission as a share of the ticket. A pick in another currency says it is not read.
- **The upside arm** (the ranker observed) goes through the same split, so the two arms are paid for alike. With the limit on, the arm records the ticket the test read — the shares at the entry price — so it holds no ticket the test would have refused (review finding on #1146: on an ex-dividend day the entry buys more shares than the source price does, and the arm recorded the smaller ticket). Off and observe record the arm at the source price, as before.
- **The run log** gives counts and the limit only.

`group_breach()` is the group cap's own test moved into a pure function, so the preview can run it; the group cap's behaviour is unchanged.

**`.github/workflows/daily_plan.yml`** 1.22.0 maps `TFB_PLAN_COST` to `observe` and the four settings to their defaults. **`scripts/verify_deployment.py`** pins 1.25.0. **`.github/workflows/ci.yml`** 1.1.122 runs the new test file after the 1.24.0 file.

## Evidence
- `tests/test_daily_plan_v1250_cost.py`: 11 tests (F1 to F9, W1, K1). They cover:
  - the fee, its minimum, per-share part, VAT and the limit's edge;
  - observe (labels, counts, nothing moved) and on (who gives way, the reasons, the published tickets);
  - the per-share floor, a reason that is kept, a currency that is not read;
  - keep-size on, the group cap on, an ex-dividend entry;
  - 400 random cases in which what observe says on would do is what on does;
  - a whole run, the settings, the workflow, the pin and the CI lane.
- Hand mutants: 54 of 54 killed (49, and 5 on the arm's recorded ticket).
- The arm, over 3,000 random cases with the ranker observed and ex-dividend entries in play: off and observe equal 1.24.0 (0 differences; 2,289 arm tickets compared, 733 of them on an ex-dividend name). With the limit on, 1,422 arm tickets, 525 at an ex-dividend entry, none over the limit, and each label is the recorded ticket. The same run before the fix found 5 arm tickets over the limit.
- off is 1.24.0: over 3,000 random cases and 6 whole runs there were 0 differences in `decide()`, `read_ledger_lots()` and the whole runs.
- The preview against on over 9,000 more random cases (three seeds): 0 mismatches, no published ticket over the limit, no name listed twice.
- Daily Plan, paper book and manifest pin suites: 239 passed. `ruff`: clean. Workflow audit: 0 errors, 0 warnings.

## Not covered
- **Other currencies.** The fee model is the USD one. A SAR name is not read and never held by this rule.
- **Which pick gives way.** The pick over the limit gives way, as with the minimum ticket. Taking a lower-placed pick out to enlarge a higher-placed one's ticket is not tried.
- **Spread, slippage and the stop's fill** are not in the fee. The measure is commission only.
- **The other rules of the preview.** The preview reruns the split and the group cap. A rule that reads the previous plan (confirm) is not rerun.
- **The arm's price with the limit off.** Off and observe record the arm at the source price on an ex-dividend day, while the plan's own pick is entered at the price less the dividend. That difference is older than this change and is left for a change of its own.

## After the merge
The next cut prints the count line ("cost observe: ...") and labels each pick with its commission share. No pick or size changes while `TFB_PLAN_COST` is observe.

## Rollback
Repository variable `TFB_PLAN_COST=off`, or `git revert`.
