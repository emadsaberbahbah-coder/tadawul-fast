# Commit sheet: the market's state chooses the rules

`daily_plan` 1.27.0 [STATE] · `market_regime` 1.1.0 · `exit_plan` 1.12.0 [STATE] · `apply_bq_views` 1.42.0

Sunday 6 December 2026, Riyadh. Owner, 15:43 (in Arabic): the risk limit was raised to a level that stops the losses
and also stops the profits; one rule for a collapsing or stumbling market and another for a growing or normal one.
Owner, 16:17: "start building now all updates ... add and apply all the pending improvement that still waiting the
test ... the actual purchase I will not start before back to you".

This build applies the study of 6 December in enforce mode and switches on the observe rules that the study assumed
were live. Nothing here places, changes or cancels an order.

## What was wrong

- One set of limits ran in every market. Applied to the S&P 500 fund over three years, the buy rule earned 34.9 %
  while the fund rose 59.4 %: it held buys on the drawdown and crash days that were the best entries.
- The evidence rule's risk limit (30) set aside the names with a risk score of 30 to under 40, which did better than
  the names under 30 in a calm market.
- Sixty per cent of trial entries ended at the stop. The half sale at the first target and the 3 x ATR trail cut the
  winners of a calm market short.
- Two rules the study counted as live were still notes: the evidence rule and the analyst-upside ranker.

## What changed

### The state (scripts/market_regime.py 1.1.0)

From the label the regime rule already reads (SPY and the VIX):

| State | Label | |
|---|---|---|
| calm | calm | |
| weak | weak | under the 50-session average, nothing worse |
| shock | stress, drawdown, crash_day | |

- **Rising** = the 5-session change is above zero and the close is above its 10-session average.
- **Deep** = 20 % or more under the 250-session high.
- A figure that is not known is never rising and never deep. A state that cannot be read changes nothing, and the
  run log says so.

### The buy rule (scripts/daily_plan.py 1.27.0, `TFB_PLAN_STATE`)

| US market | New buys | Risk limit of the evidence rule |
|---|---|---|
| calm, or a shock that is rising | the usual size | under 40 |
| a shock that is not rising | half the size, one new name a cut | under 30 |
| weak | the regime rule's block list decides (weak is on it) | under 30 |
| deep and not rising | none until it turns up | - |

The state rule never overrides the regime rule's block list. A label on that list still holds the buy.

### The exits (scripts/exit_plan.py 1.12.0, `TFB_EXIT_STATE`), US lots only

| US market | Trail | First target (+1R) | A first stop reached |
|---|---|---|---|
| calm, or a shock that is rising | 4 x ATR | no half is sold; the stop still rises to the entry | SELL |
| weak | the usual one | TAKE PROFIT (half) | SELL |
| a shock that is not rising | the usual one | TAKE PROFIT (half) | HOLD while the close is above the floor (15 % under the entry) |

- A lot bought from `TFB_EXIT_STATE_FROM` (2026-12-07) in a calm or rising market gets a first stop of 4 x ATR, kept
  between 10 % and 15 % of the entry. Older lots keep their first stop.
- The stop of record never moves down. A tightening reason (bad news, a stale holding) still tightens in any market.
- An armed stop (the lot reached +1R) is never paused.
- The pause is on the page only. **A stop order working at the broker still fills.**

### Observe rules switched on (workflow defaults; a repository variable still overrides)

| Variable | Was | Now | Effect |
|---|---|---|---|
| `TFB_PLAN_EVIDENCE` | observe | on | a pick needs the evidence rule's PASS: an analyst target 15 % or more above the price and a risk score under the state's limit |
| `TFB_PLAN_RANKER` | observe | upside | picks are ranked by analyst upside |
| `TFB_PLAN_KEEP_SIZE` | observe | on | a pick kept from the previous plan keeps that plan's shares (fewer when the cap now allows fewer) |
| `TFB_EXIT_LOT_CARRY` | observe | on | when shares are added to or sold from a position, its earlier record (the stop, the first target reached) carries to the new lot |

### Left in observe, with the reason

| Variable | Reason |
|---|---|
| `TFB_PLAN_CONFIRM` | the owner's standing instruction |
| `TFB_PLAN_LOSS_LIMIT` | the owner has not chosen his limits |
| `TFB_PLAN_GROUP_CAP`, `TFB_PLAN_READY` | no measured result yet |
| `TFB_PLAN_COST` | a half-size ticket falls near the commission limit; it would cancel the half-size rule |
| `TFB_EXIT_MARKET_TURN` | it sells in weak and shock markets, the costliest sale the study measured |
| `TFB_NEWS_GATE` | it reads "no entry" on 84 % of days |

### Five research views (apply_bq_views 1.42.0)

| View | Rows |
|---|---|
| `v_market_state` (155) | per US close: label, state, rising, deep, rule set |
| `v_state_scorecard` (156) | the signal scorecard of `v_signal_edge`, US names, per state |
| `v_state_names` (157) | per signal day and US name: state, scores, three ranks, the 1W / 2W result |
| `v_state_limits` (158) | what each band of the risk score, the analyst upside and the investability was followed by, per state |
| `v_state_rank_trial` (159) | the top 5 by analyst upside without the plan's screen against the top 5 of the plan's ranking, per state |

They read the names the engine tracks. They are not the Rebound Watch (arm E of the paper book), which keeps its own
frozen list and record. No existing view changes; nothing in the live system reads them.

## Evidence, and what it is not

Every figure below is in-sample: the rules were chosen on these days. Forward counting starts on 7 December 2026.

| Test | Today's rules | With this build |
|---|---|---|
| S&P 500 fund, 3 years, buy rule only | +34.9 %, worst fall 8.7 % | +45.8 %, worst fall 9.3 % |
| 500 US stocks, 2 years, buy rule only | +24.1 %, worst fall 7.0 % | +31.3 %, worst fall 8.9 % |
| Replay 3 Sep to 4 Dec: + buy rule by state | +1.53 % | +1.02 % |
| Replay: + risk limit 40 in a calm market | +1.53 % | +1.81 % |
| 45,209 trial entries: exits by state | +1.78 % a trade | +2.30 % a trade |
| Replay: + exits by state | +1.53 % | **-0.42 %** |

- **The exits by state failed one of their two tests.** They were ahead on the two-year trial entries and behind on
  the three-month replay. They are enforced because the owner asked for every pending improvement to be applied; the
  rollback is one variable.
- "Today's rules" in the replay counted the evidence rule and the upside ranker as live. Both were notes until this
  build.

Read from the new views on 6 December (BigQuery `tfb_archive`):

- 705 closes with a state: 516 calm, 103 weak, 86 in a shock (21 of them rising), none deep. The close of 4 December
  is a shock that is not rising: the rule set is "half".
- The overall score ranks the US names forwards in a calm market (1W rank link +0.10, 64 days) and backwards in a weak
  one (-0.09, 31 days) and in a shock (-0.14, 14 days). No verdict is "edge" yet.
- In a calm market the names with a risk score of 30 to under 40 returned +0.40 % over two weeks against -0.25 % for
  those under 30, and those of 40 or more -1.44 % (86 days). This supports a limit of 40 in a calm market.
- An analyst upside under 15 % was followed by -2.45 % in a week in a calm market.
- **The unscreened upside list is behind the plan's own ranking wherever it can be read** (calm 1W -0.87 and -0.65
  points; weak -1.79 and -3.00; a falling shock -0.31 and -0.74, thin). No rising-shock day has a result yet. It
  controls nothing and stays a trial.

## Switches and rollback

- `TFB_PLAN_STATE` = `enforce` (default) | `observe` (labels only) | `off` (= 1.26.0, value for value). With it:
  `TFB_PLAN_STATE_HALF_PCT` (50), `TFB_PLAN_STATE_SHOCK_PICKS` (1), `TFB_PLAN_STATE_DEEP_PCT` (20),
  `TFB_PLAN_EV_RISK_MAX_CALM` (40).
- `TFB_EXIT_STATE` = `enforce` (default) | `observe` (notes only) | `off` (= 1.11.0, value for value). With it:
  `TFB_EXIT_STATE_FROM` (2026-12-07), `TFB_EXIT_WIDE_ATR_INIT` (4), `TFB_EXIT_WIDE_MIN_PCT` (10),
  `TFB_EXIT_WIDE_MAX_PCT` (15), `TFB_EXIT_WIDE_TRAIL_ATR` (4), `TFB_EXIT_STATE_FLOOR_PCT` (15).
- All are repository variables read by `.github/workflows/daily_plan.yml` (1.24.0) and
  `.github/workflows/exit_plan.yml` (1.12.0). There is no Render change in this build.
- The four switched defaults go back with their own variable (`observe`).
- Views: `git revert`, then the BigQuery views workflow in write mode. The five views can be dropped by hand.

## The owner's settings this build does not change

- For a shock to be open to buys at all, the block lists must hold only `weak`: repository variable
  `TFB_PLAN_REGIME_BLOCK=weak` and Render `TFB_MARKET_GATE_HOLD=weak` (the consistency check requires the two to be
  the same list). Until then the state rule acts only on stress days, on the risk limit and on the deep-fall guard.
- The five views reach BigQuery when the BigQuery views workflow is run in write mode on `main`.

## Verification

- `tests/test_daily_plan_v1270_state.py`, 11 tests: the state and the rule in every state, the size and the pick
  count, the risk limit, the deep-fall guard, observe and off, the labels, the run log, a plan of another market's
  names and a mixed plan, a stale history, the workflow and pins.
- `tests/test_exit_plan_v1120_state.py`, 10 tests: modes and knobs; off = 1.11.0 value for value; the trail; no half
  sale while calm or rising and the half sale later; the wide first stop by buy date and state; the paused first
  stop, its floor and the armed stop; observe changes no level or action; the pick levels; a whole run with one read
  of the states and an unread state; the entry state read from the session before the buy; the workflow and pins.
- `tests/test_bq_views.py` case v73: the five views, their sources read once, the state rule equal to
  `market_regime.state_of` and to the plan's rule on twelve sample closes, the day-to-close mapping, the fixed
  verdict rules, the screen's numbers equal to the plan's defaults.
- The five views were run in BigQuery before the commit (the readings above). The first draft of two of them read a
  source three and four times and did not finish in 15 minutes; each view now reads every source once.
- The lean CI list (314 files) passes locally, except one library smoke test that depends on the installed
  OpenTelemetry version and fails the same way without this branch.
- All tests use invented symbols.

## Review (Codex on #1199, three P2 findings, fixed before the merge)

1. **The cut reached names of other markets.** A falling US shock halved the cap and limited the whole plan to
   one pick, whatever the names' currency. Now the size and the count are cut only for the names priced in the
   state rule's currencies (`TFB_PLAN_REGIME_CCY`, USD): a plan of Tadawul names is unchanged, and in a mixed plan
   the other names keep their count and their equal share.
2. **A lot's entry state read the buy day's own close.** That close is not known at the purchase, so the first
   stop and target could change on the next run. The entry state is now the last session strictly before the buy
   date (`exit_plan.state_before`).
3. **The exits' state reader accepted a stale history.** `market_regime.read_states` now refuses a history whose
   last session is more than 5 days old, as `read()` does; the state rule then changes nothing in that run.

## Limits

- The rules were chosen on the days they are measured on. Three years hold 11 shock episodes, none of which became a
  lasting bear market; the deepest fall was 19 %. The deep-fall guard has never fired in the archive.
- The paused first stop helps only a position without a working stop order at the broker.
- The evidence rule needs an analyst target. A name without one is not picked while `TFB_PLAN_EVIDENCE` is `on`.
- The state is the US market's. Other markets keep their rules.
- `v_state_scorecard` takes as long as `v_signal_edge_daily` (several minutes). It is read once a week.
