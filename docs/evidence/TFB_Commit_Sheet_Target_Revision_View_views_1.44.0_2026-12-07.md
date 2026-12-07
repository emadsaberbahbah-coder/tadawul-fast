# Commit sheet: the analyst target's revision, measured (views 1.44.0, 7 Dec 2026)

Owner, Mon 7 Dec 2026 11:53 Riyadh: "we can move to the next step ... make your check and if required update". This covers defects 5 and 7 from the morning's review.

## Defect 5: GitHub skips the Exit Plan's crons. Verified, no change.

`exit_plan.yml` runs on two GitHub crons, and the hourly start from `29_Page_Refresh_Dispatch` reaches it as a `workflow_dispatch`. From 4 to 7 Dec that start arrived every hour from 07:31 to 00:41 Riyadh, with no gap, and every run succeeded. GitHub started the crons only a few times a day, and those runs only added a run between two hourly ones. The Exit Plan therefore gets its hourly run without the crons. The crons stay as a second start, and the concurrency group prevents two runs at once.

## Defect 7: the upside ranker ignores the target's age. Measured; the ranker is unchanged.

The archive check (v_signal_history targets against v_state_names outcomes, US, in-sample, 1W, gap to the list's mean that day) found:

| Top 5 by upside (revision as of the day before) | days | gap pp | t_adj | verdict |
|---|---|---|---|---|
| target raised, last 14 days | 16 | +7.75 | 1.84 | unstable |
| target cut, last 14 days | 45 | +0.17 | 0.10 | no edge |
| target cut, earlier | 44 | -1.13 | -0.70 | no edge |
| unchanged, name first seen 15+ days ago | 56 | +1.89 | 1.21 | unstable |
| unchanged, name first seen in the last 14 days | 49 | -1.54 | -1.19 | unstable |
| no earlier target | 17 | -2.28 | -0.45 | no edge |

Over the wider "upside 15+" list, a target raised in the last 14 days read +2.56 pp (61 days, t 1.99, unstable).

An old target was not the weak case. A recent raise was the strong case, but on few names. No band reads "ahead" or "behind", so the evidence does not support a penalty for an old target, and the live ranker does not change.

`v_target_revision` (file 160) keeps the count with a verdict fixed now. Forward days start on 8 Dec. A band reaches the ranker only on the owner's word, after its forward rows read "ahead" or "behind".

## Review fixes (Codex P2 x2 on #1204)

| Finding | Fix |
|---|---|
| The band used the day's last target, which could be recorded after the ranked observation | The revision is read as of the day before the signal day (`a.day < n.d`, the last such day). A name with no earlier target gets its own band, `no earlier target`. |
| A day counted while only some of the list had a result | A day counts only when at least 2 of the list's names, 4 in 5 of them, and 4 in 5 of the band's names carry a result. This is the coverage rule of `v_state_rank_trial`. |

## Files

- `sql/bigquery/160_v_target_revision.sql` (new view; research only; reads `v_signal_history` and `v_state_names` once each).
- `scripts/apply_bq_views.py` 1.43.0 -> 1.44.0; `scripts/verify_deployment.py` pin.
- `tests/test_bq_views.py`: hash of the new view, the file and object order (each tail index moves by one), and case v74. `tests/test_forecast_record.py`: the order after `v_forecast_record`.

## After merge

`bq_views write` (manual dispatch on main) creates the view and verifies all 129 objects.
