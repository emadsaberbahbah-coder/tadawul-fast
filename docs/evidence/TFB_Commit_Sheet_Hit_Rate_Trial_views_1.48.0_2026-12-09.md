# Commit sheet: the Decision page hit rate, split and put on trial (views 1.48.0, Learning Watch 1.3.0, 9 Dec 2026)

Owner, Wed 9 Dec 2026 11:02 Riyadh, on the MODEL EVIDENCE tile: "46.40% INVESTABLE hit rate, matured records · since 2026-11-10: 28.9% (n 253) · targets of the last 30 days: 39.4% (n 1,018) I need improve this rate to be more better".

## What the tile counts

`dp2ReadHitRates_` (27_Decision_Pages_v2.gs) counts every matured INVESTABLE record of Performance_Log. It covers every market, every horizon and every state of the market. A record wins when its price rose. The archive check reproduces the tile exactly: 46.4 % on 3,084 records, with the sheet's win flag equal to "realized ROI above zero".

## What is under the number (archive check, in-sample, read only)

| Arm (this view's rule) | records | hit % | above the market % | mean excess pp |
|---|---|---|---|---|
| A the tile | 3,084 | 46.4 | 56.1 | +0.80 |
| B without Tadawul | 2,424 | 50.3 | 58.1 | +1.35 |
| C US | 1,947 | 47.0 | 54.3 | +1.11 |
| D US after a calm close | 1,025 | 51.7 | 57.0 | +1.21 |
| E D with BUY and risk LOW | 458 | 64.0 | 69.9 | +3.19 |
| F US names the selection chose | 248 | 27.0 | 44.8 | -1.22 |
| G US names it left | 1,267 | 47.5 | 58.1 | +1.69 |

Tadawul alone is 32.0 %. It is not invested.

The US market has not closed calm since 29 Oct 2026. So every record since 10 Nov was made in a weak or shocked market. The plan's regime rule already holds every USD buy in those markets (TFB_PLAN_REGIME_BLOCK = weak, stress, drawdown, crash_day).

The state rule's falling-shock exception (TFB_PLAN_STATE_SHOCK_PICKS) does not bypass that block. `daily_plan.py` says a shock is open to a buy only when the block list holds weak alone, and that is the owner's setting. The plan's own seats taken in stress won 34.8 % over 5 days (v_regime_outcomes, USD, 23 scored). No setting change is recommended.

The benchmark rose in only 32.8 % of the record windows. The absolute hit rate cannot be lifted to 60 % honestly in that market. The useful measures are the ones the plan can act on (D), the share above the market, and the gap between the chosen names and the rest.

### The two trials, same days, in-sample

| Trial | horizon | days | gap pp | hit gap pp | t_adj | reading |
|---|---|---|---|---|---|---|
| E against D | 1W | 33 | +0.92 | +12.4 | 1.40 | in-sample: unstable |
| E against D | 2W | 33 | +1.96 | +13.7 | 1.33 | in-sample: unstable |
| E against D | 1M | 43 | +3.60 | +15.2 | 0.83 | in-sample: thin |
| F against G | 1W | 21 | -0.62 | +4.5 | -0.41 | in-sample: no edge |
| F against G | 2W | 19 | -1.67 | -4.5 | -0.63 | in-sample: thin |
| F against G | 1M | 10 | -4.59 | -33.5 | -0.73 | in-sample: thin |

E looks strong as a level, but against its own list on the same days it is not proven. A check by period also had it at 50.2 % in Jul–Sep against 80.4 % in Oct–Dec. It stays a candidate.

The F rows point against the selection at every horizon, but the proof is not there. The ranker changed on 7 Dec (the analyst upside, daily_plan 1.30.0), so the forward rows of F are its first test on this measure.

## The rule fixed today

`v_hit_rate_trial` (file 161) reads every INVESTABLE record the sheet scored, horizons 1W, 2W, 1M and 3M.

- **No look-ahead.** The state of the US market is `v_market_regime`'s label of the last session BEFORE the record's date, at most 5 days old. An older or missing state counts as not calm.
- **Samples.** Records up to 9 Dec 2026 are in-sample. Records from 10 Dec are forward.
- **Trials.** E is tested against D and F against G, on the same days. A day counts when each side holds 2 or more records with an excess for the horizon.
- **Measure.** t_adj = mean / sd × √(days / horizon days), with horizon days 7, 14, 30 and 91. These are calendar days, because the records fall on calendar days (weekends included) and their targets are calendar steps, as in `v_signal_edge_daily` (Codex P2 on #1225).
- **Readings:**
  - thin: under 10 days, or under two horizons of days.
  - ahead: t_adj of 2 or more, both halves above zero, and the hit gap at or above zero.
  - behind: t_adj of −2 or less, and both halves below zero.
  - no edge: |t_adj| under 1.
  - unstable: everything else.
- **What a forward row reads:** collecting, works: ahead of its rival, fails: behind its rival, no edge, or unstable.
- **Changes only on the owner's word.** A trial earns a change only on its forward rows, and only when the owner agrees. E would narrow the plan's US buys. F reads the ranker in force.

Learning Watch 1.3.0 reads the trial rows (`rival IS NOT NULL`). That makes 23 records. In-sample rows group as IN-SAMPLE.

Nothing here changes a recommendation, a gate, a rank or an order. The live system never reads BigQuery.

## Files

- `sql/bigquery/161_v_hit_rate_trial.sql`: the new view. It reads `v_market_regime` and `v_outcome_excess`, once each. Its SELECT ran read-only on 9 Dec, and the figures above are its output.
- `scripts/apply_bq_views.py`: 1.47.0 -> 1.48.0. `scripts/learning_watch.py`: 1.2.1 -> 1.3.0, with one registry entry. `scripts/verify_deployment.py`: both pins.
- `tests/test_bq_views.py`:
  - the hash of the new view;
  - the order of files and objects, where each tail index moves by one;
  - case v77, which covers the arms, the no-look-ahead state, the trial pairing and the verdict, with the verdict and the reading modelled in Python and classified by Learning Watch.
- `tests/test_forecast_record.py`: the order after `v_forecast_record`.
- `tests/test_learning_watch.py`: 23 records, and the words of the new record and how it is read.

## After merge

Run `bq_views write` (manual dispatch on main). It creates the view and verifies every object. Learning Watch reads the view from its next run.
