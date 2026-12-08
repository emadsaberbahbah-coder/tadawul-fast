# Commit Sheet — apply_bq_views 1.45.0: each research day read with the plan's screen of that day (8 Dec 2026)

## Why

Outside review of 8 Dec 2026, finding **CG-8** (High, research versus production): the state-ranking SQL
(`157_v_state_names.sql`) still screened the analyst upside at 15 %, although the live Daily Plan has asked for
30 % since daily_plan 1.30.0 (merged 7 Dec 2026, 15:38 Riyadh, before that day's US session). The review asked
that every research cohort be read with the selection rules actually in force on its day.

Owner, 8 Dec 2026: "if there is still any improvement that is required let's move to do that".

## What changes

| View | Change |
|---|---|
| `v_state_names` (157) | The screened list uses the screen in force on the signal day: analyst upside 15 % or more up to 6 Dec 2026, 30 % or more from 7 Dec. New column `screen_upside_min`. Risk limits (40 calm / 30 otherwise) and the INVESTABLE test are unchanged. |
| `v_state_rank_trial` (159) | No SQL change (same hash). It reads the dated list, so the whole forward sample (from 7 Dec) is read against the 30 % screen the plan buys on. Header and description say so. |
| `v_state_limits` (158) | The upside band is split at both limits: 30 or more / 15 to under 30 / under 15 / no target (was 15 or more / under 15). The old split is the sum of the first two bands. |

Not replayed in the views (stated in the 157 header): the day's sector caps of 1.30.0, the limits with holdings,
the second source and the rebound pipeline. A change of the repository Variable `TFB_PLAN_EV_UPSIDE_MIN` needs a
new `WHEN` line in 157 — a view cannot read a Variable.

## Read on 8 Dec 2026 (BigQuery, the new SQL run read-only before the PR)

Screened names per signal day (US names the engine tracks):

| Day | Screen | Screened | With an upside |
|---|---|---|---|
| 1–6 Dec | 15 % | 3–5 | 26–31 |
| 7 Dec | 30 % | 2 | 28 |
| 8 Dec | 30 % | 1 | 25 |

The trial counts a day only when at least 2 names of a list carry a result, so many forward days will not count
against the 30 % list. That is the plan as it now runs, not a defect of the view.

Upside bands, every tracked US name (overlapping results — a description, not a test):

| State | Band | Days | 1W excess (pp) | 2W excess (pp) |
|---|---|---|---|---|
| calm | 30 or more | 44 | −0.06 | +0.34 |
| calm | 15 to under 30 | 46 | +0.55 | +0.35 |
| calm | under 15 | 43 | −2.24 | −4.83 |
| weak | 30 or more | 26 | −1.27 | +0.66 |
| weak | 15 to under 30 | 26 | +0.08 | +0.26 |
| shock | 30 or more | 17 | +0.12 | +0.95 |
| shock | 15 to under 30 | 17 | −0.50 | −1.26 |

**Reading.** On the wider list, the 30 % band did not beat the 15-to-30 band over a week in a calm or a weak
market. Over two weeks the two bands were level in a calm market, and the 30 % band was ahead in a shock. The
30 % rule of 7 Dec was read on a different set: the lots that the full rules would fill (risk, investability,
sector caps, stops, commissions and tax). Its test is the forward rows of `v_state_rank_trial`. Nothing in the
plan changes on this reading.

## Tests

- `tests/test_bq_views.py`:
  - pins the new hashes of `v_state_names` (`146661611bd1`, was `27623d9f1711`) and `v_state_limits`
    (`ff597fb0c3ff`, was `e1ab3d5e359b`);
  - updates the pinned fragments;
  - adds `case_v75`, which covers:
    - the dated `CASE`;
    - no fixed limit left in the view;
    - the screen replayed in Python at the edges (6 vs 7 Dec, 29.99 vs 30, risk under the limit);
    - the workflow's live defaults (30 upside, 30 / 40 risk);
    - both limits' bands;
    - the trial's unchanged rule.
- The suites that read the views script all pass: `test_bq_views` (75) plus 10 dependent suites (215).
- `scripts/verify_deployment.py` pins `apply_bq_views` 1.45.0.

## After merge

The views are applied by the BigQuery views workflow (`write`). Nothing live reads BigQuery: no rule, gate,
order or page changes.

## Rollback

`git revert`, then run the views workflow with `write`.
