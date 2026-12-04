# Commit sheet: exit_plan 1.10.0 [NEWS-ASOF] [LOT-CARRY]: no news from after the run; the stop of a lot that grew

Date: Fri 4 Dec 2026, evening, Riyadh.

Owner's message (19:37, in Arabic) passed on an outside audit of the decision path. This sheet covers its exit items:
T03 (news not available at decision time, time zones), T07 (adding shares loses the stop record) and T13 (the first
ATR of an old lot).

## Why

Reproduced on main (`a66b603c`):

| Item | 1.9.0 |
|---|---|
| T03 | `read_news` dropped news older than the window but kept an item dated after the run. One such item tightened the trail: the stop rose from 108.5125 to 112.6750 on the same prices. `First Seen (Riyadh)` was not read. |
| T03 | `_parse_ts` read 16 characters and called them UTC: "2026-12-04 16:00 +03:00" read 16:00 UTC, not 13:00 UTC. |
| T07 | The lot key is symbol \| latest buy date \| weighted buy price. Buying more shares changes it, so `prior_row` finds nothing: the position's highest stop and TP1 state are not read, and the new key restarts at its initial stop. |
| T13 | A lot bought before the first daily bar takes its first ATR from the 14 bars after the history starts, which are after the buy date. Nothing says so. |

## What

- **[NEWS-ASOF]** `TFB_EXIT_NEWS_ASOF` = on (default) | off (= 1.9.0).
  - An item whose `Published (UTC)` or `First Seen (Riyadh)` is more than 5 minutes after the run is left out of the
    count.
  - The holding's row says "<n> news item(s) dated after this run left out". The run log gives a count only.
  - `First Seen (Riyadh)` is added to the columns read.
- **`_parse_ts`** honours a trailing `Z`, `+HH:MM`, `-HH:MM` or `+HHMM`. A time without one is in the column's own
  zone (UTC, or Riyadh for First Seen), as before.
- **[LOT-CARRY]** `TFB_EXIT_LOT_CARRY` = off | observe (default) | on.
  - The rule: when a lot's key has no ledger row, the position's record is the latest row of the same symbol under
    another key whose latest buy date is the buy date of a lot held now. The lots it was written for are still held,
    so shares were added or some sold.
  - Codex P2 on #1173: a run with no holdings writes no row, so "the ledger's last day" could join a closed position
    to a new one. The held lots decide instead.
  - Codex P1 on #1173: the record's normalised stops are rebased from the old lot's dividend basis to the new lot's,
    so a dividend between the two buy dates does not scale the carried stop.
  - **observe**: the stop is unchanged. Where the record's stop is higher, the row reads "[observe] the position's
    earlier lot record carries the stop X (key ...): this lot's key starts at Y - carrying it would keep X".
  - **on**: the record is used as the lot's own. The stop never moves down, and TP1 reached stays reached.
  - A position closed and bought again holds none of its old lots: it starts afresh in every mode.
- **T13** The row says "the first stop uses the ATR of the bars to <date>, after the buy date of <date>: an estimate
  made when the history became available". This is wording only.

Stops, targets and actions are unchanged when the news is dated before the run, and in observe mode.

## Files

| File | Change |
|---|---|
| scripts/exit_plan.py | 1.9.0 -> 1.10.0 |
| .github/workflows/exit_plan.yml | 1.9.0 -> 1.10.0: `TFB_EXIT_NEWS_ASOF`, `TFB_EXIT_LOT_CARRY` |
| scripts/verify_deployment.py | the version pin |
| .github/workflows/ci.yml | the new test file in the lean lane |
| tests/test_exit_plan_v1100_news_asof.py | new: A1-A7, 25 tests |
| tests/test_exit_plan.py, tests/test_exit_plan_offers.py, tests/test_sheets_quota.py | version checks compare numbers, not strings ("1.10.0" >= "1.8.0" is false as text) |

## Evidence

- `tests/test_exit_plan_v1100_news_asof.py`: 25 passed.
- Every suite that imports the exit plan: 449 passed.
- Hand mutants: 32 of 32 killed (after the two Codex findings).
- ruff (E9, F63, F7, F82): clean. Workflow audit: 0 errors, 0 warnings.

## Deploy

No deploy step. The script runs from GitHub Actions on main. No variable needs setting. The rollback is
`TFB_EXIT_NEWS_ASOF=off`. `TFB_EXIT_LOT_CARRY=on` is the owner's call after the observe notes are read.
