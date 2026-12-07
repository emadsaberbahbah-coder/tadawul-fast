# Commit sheet: the state rule's gaps, the missing risk score, and the state views (7 Dec 2026)

Owner, Mon 7 Dec 2026 10:54 Riyadh: "let's move to the next update requirements". This change fixes defects 3, 4, 6, 8 and 9 from the morning's review, in one PR.

| # | Defect (reproduced) | Fix | Default here | Rollback |
|---|---|---|---|---|
| 3 | When the market was 20 % or more under its 250-session high, no new US buy was allowed while it fell. On its first rising session the plan went straight back to full size and the calm risk limit of 40. | daily_plan 1.29.0 [DEEP-RISE]: deep and rising buys `TFB_PLAN_STATE_DEEP_RISE_PCT` % of the size, `TFB_PLAN_STATE_SHOCK_PICKS` (1) name a cut, at the risk limit `TFB_PLAN_EV_RISK_MAX` (30). | 50 in the workflow (code: 100 = 1.28.0) | repository Variable `TFB_PLAN_STATE_DEEP_RISE_PCT=100` |
| 4 | When the market state was not read (no answer, or a last session over 5 days old), no state rule applied and the cut ran at full size. | daily_plan 1.29.0 [STATE-UNREAD]: `TFB_PLAN_STATE_UNREAD=cautious` applies the falling-shock rule (half the size, 1 name, risk limit 30) and says so on each name. | cautious in the workflow (code: ignore = 1.28.0) | repository Variable `TFB_PLAN_STATE_UNREAD=ignore` |
| 6 | The engine's selection rule passed a share with no risk score through its risk limit (40 since 6 Dec). | data_engine_v2 5.168.0 [RISK-REQUIRED]: no risk score fails the rule ("no risk score", tag `no_risk`). The rule is demote-only, and funds and other non-shares stay exempt. | on (code default; read only while `TFB_SELECTION_GATE` is armed) | Render `TFB_SELECTION_RISK_REQUIRED=off` |
| 8 | v_state_scorecard and v_state_names gave each signal day the state of a close up to 7 days before it. scripts/market_regime.py refuses a state over 5 days old. | views 1.43.0: 5 days. | - | git revert + bq_views write |
| 9 | v_state_rank_trial counted a list on any day with 2 of its top 5 carrying a result. | views 1.43.0: at least 2 results, and at least 4 in 5 of the names the list holds that day. This was fixed before the first forward result (forward days start 7 Dec; the first 1W result arrives 14 Dec). | - | git revert + bq_views write |

v_market_state also writes `half` for a deep rise, matching the plan's new rule.

## Evidence read on 7 Dec

- v_signal_history, 27 Nov - 7 Dec: 0 rows without a risk score. Defect 6 changes no verdict today; it closes the gap before a missing score from a provider can reach it.
- v_state_rank_trial body with the new coverage rule, run against the live v_state_names: every in-sample reading is unchanged (calm 1W 33 days against the score list, 30 against the screened list; weak 24 / 23; falling shock 9 / 7). The days the rule drops never had both lists anyway. The rule protects the forward rows.

## Versions and pins

- scripts/daily_plan.py 1.28.0 -> 1.29.0; .github/workflows/daily_plan.yml 1.25.0 -> 1.26.0.
- core/data_engine_v2.py 5.167.0 -> 5.168.0 (Render deploy). docs/render_env_contract.md regenerated (one B.3 row).
- scripts/apply_bq_views.py 1.42.0 -> 1.43.0; four view hashes re-pinned (v_market_state, v_state_scorecard, v_state_names, v_state_rank_trial).
- scripts/verify_deployment.py: daily_plan 1.29.0, data engine 5.168.0, apply_bq_views 1.43.0.
- .github/workflows/ci.yml 1.1.144: tests/test_daily_plan_v1290_state_gaps.py (lean), tests/test_de_risk_required_v5168.py (engine job).

## Tests

- New: G1-G5 (plan) and R1-R3 (engine). Updated: the engine version pins in nine suites, the selection rule's no-risk row, and the state view case in tests/test_bq_views.py (the rule-set mirror, the 5-day window, the trial's coverage).
- Local: the CI lean list passed 7,203 (32 skipped). The engine and schema jobs passed 1,339, plus 2 failures that also fail on main in this environment (import side effects, tracecontext pin), so they are not caused by this PR.

## After merge

- The views take effect on the next `bq_views write`.
- The engine change takes effect on the next Render deploy, which is the owner's call. No new ENV is needed.
- The Daily Plan reads the workflow defaults on its next cut.
