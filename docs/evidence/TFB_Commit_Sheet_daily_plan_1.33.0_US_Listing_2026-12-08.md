# Commit sheet: daily_plan 1.33.0 [US-LISTING]. A name priced in dollars is bought only as a US listing

Date: 8 Dec 2026. Source: the outside review of that morning, CG-11. That finding was marked "partly accepted (low)" in the first adjudication. It was raised after the archive check below.

## What the archive showed (`v_universe_latest`, rows priced in USD)

- **The US rows:** 4,911 Global page rows are NYSE / NASDAQ, and every one carries the `.US` suffix.
- **Foreign rows priced in dollars:** 29 Global page rows are in USD under the label "NASDAQ/NYSE" but carry a foreign suffix (one example is a `.VN` row). Four rows are on a Bahrain venue (`.BH`).
- **Non-share instruments:** the Commodities page carries coins (CCC), futures (NYM, CMX, CME, CBT, NYB) and FX pairs priced in USD.
- **What the plan checked:** its fundable test read the currency alone. Any of these rows that reached the engine's list could therefore have been picked.

## The change

| Item | Value |
|---|---|
| Variable | `TFB_PLAN_US_LISTING` |
| Workflow default | `on` |
| Code default | `off` (1.32.0 behaviour) |

- **With the rule on:** a candidate priced in USD whose symbol does not end in `.US` is not picked. Its reason reads "priced in USD but not a US listing (<symbol>)".
- **Other currencies:** names in another fundable currency are untouched.
- **Rollback:** set `TFB_PLAN_US_LISTING=off`.

## The two research findings handled in this pass, without a change

- **CG-12** (the 60-second signal join in `157_v_state_names.sql`): **not a defect.** The view's own rule (its header, lines 16-19) takes "the earliest signal recorded 0-60 s after the forecast", which is the same run's signal, computed from the same snapshot. Nothing from a later run is read. Requiring "at or before" would read the previous run's signal, hours older. The first adjudication's "accepted (low)" is withdrawn.
- **CG-8** (the screened rank's 15 % upside against the live 30 %): **accepted, deferred.**
  - The live 30 % rule started on 7 Dec, so one cohort day exists at 30.
  - The view's content hash is pinned in `tests/test_bq_views.py`, so the change is a views release of its own (apply_bq_views 1.45.0, per-date thresholds: 15 before 7 Dec, 30 from it).

## Tests

- New: `tests/test_daily_plan_v1330_us_listing.py` U1-U3.
- Updated: the older suites' version tuples were widened.
- Pin: daily_plan 1.33.0.
- CI: the test is in the lean lane (the ci.yml header is left as it is, because the paper book change #1212 edits it).

Not a licensed financial adviser; the owner decides and executes every trade.
