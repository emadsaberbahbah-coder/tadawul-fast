# Commit sheet: the stop a pick is sized on, and bars for every called symbol

`daily_plan` 1.28.0 [STOP-MATCH] · `archive_symbol_deep` 1.5.0 [OUTCOME-ALL]

Monday 7 December 2026, Riyadh. Owner, 09:24 and 09:29: fix the defects of the outside review and fill the missing
prices for the measurement. Both defects were found by ChatGPT's review of 7 Dec and confirmed in the code and in
BigQuery before this change.

## 1. The Daily Plan sized every pick for an 8 % stop

`cap = min(weight cap, 1 % of NAV / 8 %)`, and the ticket printed a stop 8 % under the entry. The Exit Plan sets the
first stop of the same lot from the share's own ATR:

| Lot | Exit Plan's first stop | Loss at that stop on a lot sized for 8 % |
|---|---|---|
| usual | 3 x ATR, between 8 % and 12 % | up to 1.5 % of the account |
| bought in a calm or rising US market (exit_plan 1.12.0) | 4 x ATR, between 10 % and 15 % | up to 1.9 % of the account |

The ticket's stop was also not the stop the Exit Plan then managed.

**Fix.** With `TFB_PLAN_STOP_MATCH` on (the workflow's default), each candidate in a fundable currency, other than a
Tadawul share, takes its stop distance from `exit_plan.pick_levels` on its own daily bars. The plan uses the Exit
Plan's knobs and wide rule: the US market calm or rising, the state rule enforced, and the date on or after
`TFB_EXIT_STATE_FROM`. That one distance sets three things, so a stop still loses 1 % of the account:

- the pick's size cap;
- the stop printed on the ticket;
- its Risk SAR.

A share whose bars cannot be read takes the top of its band (12 %, or 15 % when wide): the smaller size, never the
larger. A Tadawul share keeps `TFB_PLAN_STOP_PCT` (8 %, the same as the Exit Plan's Tadawul band). The state rule's cut
and keep-size apply on top of each pick's own cap. The Exit Plan's `TFB_EXIT_*` stop knobs are passed to the Daily Plan
workflow with the same defaults, and a test holds the two workflows equal.

No effect today: the US market is in a shock that is still falling, so no wide stop applies, and today's plan has no
pick.

## 2. 897 of 1,829 called symbols had no bars

BigQuery, 7 Dec: 832 of the 1,399 US symbols with a forecast record had no daily bars, so 5,208 of 22,558 US records
(23 %) could not be scored by the outcome views. That includes the new market-state views of 6 Dec.

- **Why.** `symbol_bars_daily` is replaced on every run. The outcome set held only active records and matured buy and
  sell calls, so a symbol called once and then dropped, or called HOLD, lost its bars the next night.
- **Fix.** With `TFB_DEEP_OUTCOME_ALL` on (the workflow's default), the set query also lists every symbol of a record
  of any status and stance from the last 400 days, and the outcome cap rises from 1,600 to 2,000. These are bars only,
  from Yahoo, with no EODHD call. The 25-minute time budget and the single load are unchanged.

## Also confirmed, not changed here

| Item | Reading | Decision |
|---|---|---|
| `_Data_Audit` tab | generated 19 Jun 2026, shows `#ERROR!`; a manual Apps Script menu tool | retire or run by hand; nothing reads it |
| Render memory | 3.66 of 4.29 GB (85 %) before the 6 Dec restart, 3.42 GB on 7 Dec | watch; no change |
| Consistency check C12 | one holding over the 15 % position cap | the owner's decision |

## Switches and rollback

- `TFB_PLAN_STOP_MATCH=off`: daily_plan 1.27.0, value for value.
- `TFB_DEEP_OUTCOME_ALL=off`: archive_symbol_deep 1.4.1.

## Verification

- `tests/test_daily_plan_v1280_stop_match.py` (5 tests) covers:
  - the switch and the wide rule;
  - the distance equal to the Exit Plan's for the same bars;
  - the top of the band when the bars are not read;
  - size, ticket stop and Risk SAR at 1 % of NAV;
  - off equal to 1.27.0;
  - the state cut and keep-size on top;
  - the two workflows holding the same stop knobs.
- `tests/test_archive_symbol_deep_v150.py` (3 tests) covers the switch, the query (off is word for word v1.4.1), the
  cap, the workflow and the version.
- Every test that reads the workflows or the deployment pins passes (3,388 tests), along with every plan, exit, regime,
  action-page and consistency test file (587). All tests use invented symbols.

## Review fixes (Codex P2 x2 on #1202)

| Finding | Fix |
|---|---|
| The wide first stop followed the plan's own `TFB_PLAN_STATE` rule | `stop_wide(reg, exit_mode, date, from)` now follows the Exit Plan's `TFB_EXIT_STATE` (`exit_plan.state_mode()`) and the market read itself (`market_regime.read()`: calm, or a shock that is rising). The run reads the market once per cut when stop match is on, even with the plan's own state rule off. |
| The distance was worked on the last close, not the ticket's entry | `pick_stops` keeps the Exit Plan's ATR, band and multiple; `decide` works the distance with `stop_pct_at` on `entry_of(p)` (the ex-dividend entry included), so the ticket's stop is the Exit Plan's `entry - init x ATR` inside its band. |

Tests: M1 (the wide test on the Exit Plan's mode and the market read), M2 (the ATR and band per candidate; `stop_pct_at`), M6 (an ex-dividend entry: 11.42, stop 10.22 = 11.42 - 3 x 0.40). Related suites: 891 passed, 2 skipped.
