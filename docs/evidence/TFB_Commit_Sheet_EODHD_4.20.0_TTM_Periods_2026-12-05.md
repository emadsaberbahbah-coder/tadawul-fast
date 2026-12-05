# Commit sheet: eodhd_provider 4.20.0 [TTM-PERIODS]

Date: Sat 5 Dec 2026, afternoon, Riyadh. Found by the deep audit of the scripts the owner asked for the same day.

The EODHD fundamentals now sum twelve-month figures over whole periods: four consecutive quarters, or two consecutive
half-years for an issuer that reports every six months. The periods are read from their dates. Growth pairs a period
with the same period a year earlier, also by date. `TFB_EODHD_TTM_STRICT` is on by default; `0` restores the 4.19.0
sums byte for byte. The provider runs inside the engine on Render, so the change takes effect after the owner deploys.

## Why

`revenue_ttm` was the sum of whatever the first four rows of `Income_Statement.quarterly` held
(`_sum_latest_n(rows, 4)`). Checked on the archive (BigQuery `v_universe`, 31 Oct to 4 Dec 2026). For each name, the
median EODHD figure on fallback days was compared with the median Yahoo figure:

| EODHD revenue / Yahoo revenue | Names |
|---|---|
| 0.98 to 1.02 (same) | 2,780 |
| 0.80 to 0.98, or 1.02 to 1.25 | 857 |
| 0.70 to 0.80 (three quarters) | 59 |
| above 1.40 | 540 |
| other | 150 |

The names above 1.40 are mostly half-year reporters. The median ratios run from 1.92 to 1.98 on London, Hong Kong, Australian, Paris,
Swiss and Amsterdam listings, and about 1.9 on US-listed ADRs of half-year reporters. Their "quarterly" rows are
half-years, so four rows covered two years.

The same sums fed gross profit, operating income, net income, operating cash flow and capex. The effects:

- margins could divide figures from different windows;
- free cash flow fell back to operating cash flow when capex was missing;
- the EPS fallback (net income / shares) and the ROE and ROA fallbacks doubled with revenue.

Growth compared the newest value with the fifth row by position. For a half-year reporter that is two years back; when
the newest row was empty, it is three quarters back.

On days the Yahoo pass is down, the EODHD fallback carries these figures into scoring. Doubled revenue halves
price/sales and can lift the value score. Growth measured over the wrong span moves the growth score: on replays of one
US session, 75 of 134 INVEST label changes came with the growth score moving 8 points or more (decision_ledger 1.1.1).

## What changes

| Figure | 4.19.0 | 4.20.0 (strict) |
|---|---|---|
| Revenue, gross profit, operating income, net income, operating cash flow, capex | sum of the first 4 rows with a value | 4 consecutive quarters (60-120 days apart) or 2 consecutive half-years (150-215 days apart); newest unfilled periods skipped; a gap inside the year: the latest fiscal year if it ended within ~15 months, else none |
| Gross, operating and profit margin from statements | numerator sum / revenue sum | numerator taken over exactly revenue's periods: the same quarter or half-year rows, or the same fiscal year |
| Free cash flow | CFO - capex, or CFO alone when capex is missing | CFO - capex with capex over CFO's periods; capex missing: none, tag `eodhd_fcf:no_capex` |
| Cadence | - | any quarter-sized gap among the latest periods makes a statement quarterly, so a missing quarter falls back to the fiscal year instead of reading as half-years |
| Revenue and earnings growth | newest value / fifth row - 1 | the period 320-410 days earlier, by date, then the fiscal years; none over a loss |
| Tag | - | `eodhd_ttm:2h`, `eodhd_ttm:fy` or `eodhd_ttm:none:<reason>` when revenue is not four quarters |
| Fundamentals cache key | `f:eps_basis_v1:<margin>:[at1:]<SYM>` | adds `ttm1:` so no cached legacy patch is served |

Supplier figures (`Highlights.GrossMargin`, `ProfitMargin`, `OperatingMarginTTM`) are read as before.

## Checks

| Check | Result |
|---|---|
| tests/test_eodhd_ttm_periods_v420.py | new, 21 passed (pure helpers and the real `fetch_fundamentals` with the wire replaced) |
| Hand mutants of the fix | 19 of 19 caught |
| The 65 test files that touch the engine, every test that touches the provider, the files that read `ci.yml` | 2,980 passed, 18 skipped |
| Four older tests pinned the legacy partial sums or the cache key | updated: one-row and three-quarter fixtures now carry four quarters; the proxy test runs both switch states |
| ruff `E9,F63,F7,F82`, `py_compile`, `scripts/audit_repository_workflows.py` | clean |

## Codex review of the pull request, checked and fixed

Two P2 findings, both confirmed. A quarterly statement with missing quarters (gaps of 91 and 183 days) had a median
gap of a half-year, so two quarters could be summed as twelve months; any quarter-sized gap now makes the statement
quarterly, and the gap falls back to the fiscal year. A margin numerator chose its own window and was dropped when
revenue fell back to the fiscal year; numerators (and capex for free cash flow) are now taken over exactly the
periods of the figure they divide or subtract from. Three tests and five mutants added.

## Also in this pull request

`ci.yml` 1.1.135 runs the new test file. It also runs three Top-10 JS suites that no workflow ran:
`tests/test_dt10_cash_source.js`, `test_dt10_p142_containment.js` and `test_dt10_p145_grace_sizing.js`. All three pass on
main.

## Owner steps

1. Merge the pull request.
2. Deploy the Render web service (no variable to set: the fix is on by default).
3. The engine's fund cache and fundamentals LKG may serve older patches for up to their TTLs (24 h for the cache). The
   `eodhd_ttm:` tags in the archive's warnings column show the new path at work.
4. Rollback: set `TFB_EODHD_TTM_STRICT=0` and deploy, or revert the commit.

## Files

| File | Change |
|---|---|
| core/providers/eodhd_provider.py | 4.19.0 -> 4.20.0: period helpers, the strict block, the cache segment, the WHY block |
| tests/test_eodhd_ttm_periods_v420.py | new, 21 tests |
| tests/test_eps_basis_contract.py, test_margin_producer_unit_receipts.py, test_eodhd_analyst_target.py | fixtures and pins for 4.20.0 |
| scripts/verify_deployment.py | the pin: eodhd_provider 4.20.0 |
| .github/workflows/ci.yml | 1.1.135 |
| docs/evidence/ (this sheet) | new |
