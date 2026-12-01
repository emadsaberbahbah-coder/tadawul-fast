# TFB Commit Sheet — exit_plan 1.9.0 [CAPTURE-LOTS] (a position the broker holds and the ledger does not yet)

Date: 2026-12-01 (Tuesday) · Lane: GitHub Actions (Exit Plan, hourly) · Gate: `TFB_EXIT_CAPTURE_LOTS` **off in the code, on in the workflow** — it lists what the account holds and controls no buy · No Render change · No Apps Script change

## Why
Owner, 1 Dec 2026 at 09:33 Riyadh, on the review of that morning: "ok let's build all needs and requreimnts".

The Exit Plan reads its lots from the portfolio ledger, and the ledger learns of a buy when the owner records it. On 30 Nov three buys filled in the US session. The risk watch and the Today Action Plan read their holdings from the Exit Plan's HOLDINGS table, so until the ledger was updated nothing watched those positions and nothing asked for their stops. Those are the hours in which a new position has no stop at the broker.

The hourly IBKR capture already says what the account holds.

## What
**`scripts/ibkr_capture.py` 1.3.0** — `parse()` also returns `lots`: for each symbol that holds shares, the broker's average price (weighted over the symbol's rows; none unless every row carries one) and its currency (`MIXED` when the rows disagree). The position's class is still not read. Every other key is unchanged.

**`scripts/exit_plan.py` 1.9.0** — `TFB_EXIT_CAPTURE_LOTS = off | observe | on`. A share the capture holds and the ledger does not list is a PROVISIONAL lot:
- It must have a plain ticker and be in USD (or state no currency). The position's class is not read: a capture can omit it, and an option or a bond is told by its description, which is no plain ticker. A ledger symbol and a capture symbol are the same share when their letters and digits agree without the US suffix.
- Shares: the capture's. Entry: the broker's average price; else the entry of the newest Daily Plan pick of the symbol in the last `TFB_EXIT_CAPTURE_LOT_DAYS` (7) days; else none, and the row reads CHECK.
- Its buy date is not known to the page, so the close rules wait, whatever the date of the last bar: no SELL, RAISE STOP, TAKE PROFIT or market-turn sale is issued on it. The initial stop and the first target apply. A last close already at or under that stop is said in the Why, as a note.
- It is listed under the workbook's spelling of its symbol (the source pages' or the plan's when they list the share; else the broker's class-share dot as a hyphen with the US suffix). The broker's stops are still read under the broker's spelling.
- Its Why opens with PROVISIONAL and the capture's time. When the plan's ticket carried a stop, that stop is set beside this page's first stop with the gap between them. The two rules differ (a fixed percent against the share's own ATR). Nothing is decided here.
- It is never written to the `_Exit_Plan` ledger. The stop of record starts when the ledger lists the lot.
- `on`: the lot is a row of HOLDINGS, so the risk watch watches it and the Today Action Plan asks for its stop. `observe`: the lots are listed in their own table under the plan picks, and HOLDINGS is unchanged.
- The capture must be the one the broker stops are read from (at most `TFB_EXIT_IBKR_MAX_AGE_H` old). Without it the summary says the broker's positions were not read.

**`.github/workflows/exit_plan.yml`** 1.9.0 maps `TFB_EXIT_CAPTURE_LOTS` to `on` and `TFB_EXIT_CAPTURE_LOT_DAYS` to `7`. **`scripts/verify_deployment.py`** pins exit_plan 1.9.0 and ibkr_capture 1.3.0.

## Not changed
- `off`, or the gate not set, is the 1.8.0 page, ledger and e-mail: 3,000 random books (ledger lots, prices, captures, plan rows, market states, two runs each), 0 differences, run again after the review fixes.
- The rule for a booked lot, the stop of record, the ledger's columns, the e-mail's schedule.
- `apps_script/32_Risk_Watch.gs` and `scripts/today_action_plan.py`: both read HOLDINGS as before.
- Nothing here places, changes or cancels an order.

## Review (Codex on #1136), fixed in this PR
- **P2, a completed bar dated today.** The lot was dated today so that it read as bought in a session that has not closed. A completed US bar can carry today's Riyadh date (an early close), and then the close rules applied: a SELL on a close that may precede the fill. The rule no longer rests on the date: the run sets `no_buy_date` on a provisional lot and `exit_levels` waits on it. Tests X31h and X31l (a whole run with a bar of today and a close far under the entry: HOLD with the first stop, and the note).
- **P2, a class share.** The broker writes a class share with a dot and no suffix; the lot kept that spelling, so its price history, its page row and its plan pick were not found. It now takes the workbook's spelling. Test X31k (the history request, the page's name, the plan's stop, and the broker's stop read under the broker's spelling).

- **CI, the whole suite.** `tests/test_pd_v1523_asset_class.py` holds that the Python capture reader never reads the position's class, because a capture can omit it. The first version read it when present. It is not read now; the test is unchanged and passes.

## Evidence
- `tests/test_exit_plan.py` X31 to X31l (the gate; which positions are provisional; on, observe and off through a whole run; the Today Action Plan's own reader on the page; no usable capture; the public log; the ticket's stop; workflow and pins) and `tests/test_ibkr_capture.py` C6. The two files: 80 passed. The CI's decision-layer lane, run locally on this tree (on top of #1134): 5,949 passed, 38 skipped.
- Hand mutants: 64 of 64 killed (three survived a first run; tests were added for each).
- Replay on the workbook export of 1 Dec 08:05 Riyadh against the account as IBKR returned it at 10:00 (read-only): every share position at the broker is in the ledger, so the page lists no provisional row today. With the ledger as it stood before the 30 Nov buys were recorded: three provisional lots, each on the broker's average price (0.12 to 0.20 % above the price the ledger later recorded: the commission), each with the share count the ledger later recorded, each with a ticket stop to compare.
- `ruff --select E9,F63,F7,F82`: clean.

## Not covered
- The live price history could not be fetched from the build machine, so the replay stops at which lots are provisional and on what entry. The stops themselves are covered by the tests on synthetic bars.
- A buy that adds shares to a holding the ledger already lists is not flagged. The symbol is watched either way.

## After the merge
The next hourly run prints one line, counts only: "capture lots (1.9.0, on): N share position(s) at the broker and not in the ledger ...". With N = 0 the page is the 1.8.0 page.

## Rollback
Repository variable `TFB_EXIT_CAPTURE_LOTS=observe` (their own table, HOLDINGS unchanged) or `off` (the 1.8.0 page). The owner sets it. Or `git revert`.
