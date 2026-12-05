# TFB: One-time audit, repair and handover (4 Dec 2026)

Report time: 5 Dec 2026, about 00:50 Riyadh (4 Dec 2026, 21:50 UTC). Technical timestamps are given in UTC.
Scope: one run. No recurring task, schedule or monitor was created.
Status labels: **FOUND · PREPARED · APPLIED · TESTED · VERIFIED IN PRODUCTION · BLOCKED · ROLLED BACK**.

---

## 1. الملخص التنفيذي (العربية)

::: {dir="rtl"}
**الحالة الحالية:**

- خدمة Render سليمة. النقاط `/health` و`/healthz` و`/readyz` تعيد 200 خلال 0.2 إلى 0.6 ثانية، ولم تُسجَّل أي استجابة 5xx خلال آخر 24 ساعة.
- الإصدار المنشور هو `6667c13`، ويتأخر عن `main` بإيداعين. كلاهما يخص سكربت Today Action Plan الذي يعمل في GitHub Actions لا على Render، فلا أثر لهذا الفارق على الخدمة.
- في نافذة الفحص (16:12 إلى 21:25 UTC) فشلت 4 تشغيلات من أصل 214 تشغيلًا مكتملًا على `main`، أي 1.9%. مصدرها كلها جامع الأخبار.

**ما أُنجز:**

1. **إصلاح جامع الأخبار (طلب الدمج #1178):** فشل 9 من آخر 30 تشغيلًا، 6 منها لأن Google News يرد بالخطأ 429 أو 503. صار الجامع يعيد جلب الرموز الفاشلة بعد مهلة تهدئة (45 ثم 120 ثانية) ضمن التشغيل نفسه. مختبَر: 7 اختبارات جديدة، و223 اختبارًا ناجحًا، وقتل 5 من 5 طفرات.
2. **إصلاح دفتر المحفظة 21_Portfolio_Ledger (طلب الدمج #1179):**
   - **عيب مالي مؤكد (عالٍ):** المراكز المسعّرة بالجنيه الإسترليني GBP تُقيَّم بسعر البنس، فتظهر قيمتها بالريال أصغر بمئة مرة.
   - **عيب متوسط:** تُحتسب توزيعات أرباح لمركز اشتُري في يوم الاستحقاق (ex-date) مع أنه لا يستحقها.
   - الإصلاحان مختبَران ومُعدّان. التطبيق يتطلب لصق الملف يدويًا في مشروع Apps Script.

**أهم مسألة لم تُحل:**

- لم يُتحقق مستقلًا من أرقام المحفظة الحية. تعذّرت قراءة صفحات My_Portfolio وPortfolio_Decision وTop_10 لأن الملف كبير جدًا على أداة Drive، ولا يوجد وصول إلى Apps Script، ولوحة المعلومات تتطلب تسجيل دخول.
- **انتبه:** يظهر في `_Risk_Watch_Log` أن وقف AX.US عند 83.88 قد اختُرق يوم 3 ديسمبر ("ربما بِيع الأمر")، بينما تعرض `Risk_Watch` المركز قائمًا بوقف 82. يلزم التحقق من كشف الوسيط.

**جاهزية التوصيات:** النظام سليم تشغيليًا، وفحوص اتجاه الوقف والهدف سليمة في كل ما أمكن رؤيته. لكن لا يمكن الشهادة بصحة التوصيات الحالية أو بدقتها التنبؤية من هذه الجلسة، ولا تُستخدم أي توصية قبل مطابقة الصفحات يدويًا مع كشف IBKR.
:::

---

## 2. Detailed report

### 2.1 Resource access (baseline)

| Resource | Status | What was possible |
|---|---|---|
| GitHub repo / Actions | Accessible | Full code read. Run list and job logs. Two branches pushed, two draft PRs opened. |
| Render `srv-d4hnir15pdvs739bqe1g` | Accessible, read-only use | Service config, deploy list, app logs, 24 h metrics, live health endpoints. No deploy was triggered. |
| Google Sheets workbook | **BLOCKED (partial)** | Drive export refused ("File too large for export"). Only a metadata snippet (~859 KB) was readable: `_Diag_Response_Shape`, `Risk_Watch`, `_Risk_Watch_Log`, `Plan_Of_Record`, `_Shadow_Rank_Log`, `_Data_Audit`, `Diagnostic_Report`, `Data_Dictionary`, and part of `_Selection_Log` (Jun–Aug). **Not visible:** `My_Portfolio`, `Portfolio_Decision`(+v2), `Top_10_Investments`(+v2), cash and ledger tabs, `Today_Action_Plan`, `Exit_Plan`. |
| Apps Script project | **BLOCKED** | No Apps Script tool in this session. Only the repository copy `apps_script/*.gs` was used. Repo-to-deployed consistency was not checked. Deployment of `.gs` is a manual paste by the owner. |
| Dashboard (chatgpt.site) | **BLOCKED** | HTTP 401 "Sign in required" (ChatGPT login). No page loaded and no data endpoints were observed. |
| IBKR | Not used (as instructed) | No broker reconciliation at a current cutoff. |

### 2.2 Architecture (as verified)

- Providers (Yahoo chart, yfinance, EODHD, Google News RSS) feed the FastAPI backend on Render: `main.py`, `routes/*`, `core/*`, app 8.14.5 and entry 8.14.8, with 101 live routes and 0 failed route modules.
- About 95 GitHub Actions workflows call the backend and the Sheets API and write the workbook pages.
- Apps Script inside the workbook runs the menus, the ledger and the decision pages.
- BigQuery holds the archives, outcome views and forecast records.
- Render autoDeploy is **off**. Deploys are manual and track `main` (last: `6667c13`, 4 Dec 18:16Z, live).

### 2.3 Operational baseline and findings

| Check | Observation | Status |
|---|---|---|
| Health endpoints | `/health` 200 in 0.30 s, `/healthz` 0.55 s, `/readyz` 0.26 s; `routes_failed_count` 0 | OK |
| HTTP errors, 24 h | 0 × 5xx; 4 × 401 (auth-protected calls without a key); 2 × 499 | OK |
| Memory | 3.45–3.61 GB of the 4 GB limit for most of the day on two instances (84–88 %). Gunicorn recycles workers ("Maximum request limit of 237 exceeded"). | **FOUND (Medium)**: headroom is thin, see backlog B3 |
| Provider errors (logs) | yfinance `401 Invalid Crumb` and `429` are recurring. The circuit breaker opens and EODHD carries fundamentals. "Possibly delisted" for PASG, UTZ, BIPC, GWH, GETY, ITGR, INM, BH.A. | **FOUND (Medium)**, already known on 20 Nov; fallback works |
| Venue calendars | `.NS .VN .QA .AE .BH`: "old quote cannot be certified". By design these quotes are not certified fresh. | Known, by design |
| Actions on `main` (16:12–21:25Z, 4 Dec) | 214 completed, 198 success, 12 cancelled (superseded), **4 failure**; 432 skipped (gated) | 1.9 % failure |
| `news-archive`, last 30 runs | **9 failures.** 6 × Google News 429/503 (`selected_acquisition_incomplete`), 3 × identity-source read (2 Dec, already handled by v1.3.4), 1 × archive init. Each red run keeps **Collector Catch-up** red until the next hourly try (3 failures on 4 Dec). | **FOUND → APPLIED in PR #1178 (TESTED)** |
| CI on PR branches | Many `CI` runs "cancelled" by concurrency on superseded pushes | Normal |

### 2.4 Financial-logic audit (code)

| # | Finding | Severity | Status |
|---|---|---|---|
| F1 | `21_Portfolio_Ledger.gs` `plFxRates_`: `'GBp'.toUpperCase()` overwrites the GBP pound rate with the pence rate, so **a GBP lot is valued at 1/100** in SAR. A closed lot freezes the wrong Realized figure. Reproduced on `main` (GBP 4.98 → 0.0498). | High | **PREPARED + TESTED (PR #1179)**, not deployed (manual paste) |
| F2 | `plSyncDividends_`: a lot bought **on** the ex-date is credited the dividend (epoch vs local-midnight comparison). The amount enters Div, Total P/L, Return % and, on close, Realized. | Medium | **PREPARED + TESTED (PR #1179)** |
| F3 | One FX rate for both legs of a closed lot. Currency gain/loss is not separated for non-pegged currencies (EUR, GBP, HKD); USD is unaffected (peg). | Medium (reporting) | FOUND, backlog B5 |
| F4 | "Realized" on closed lots includes dividends (totals do not double-count). Realized, income and fees are not shown separately. | Low | FOUND, backlog B5 |
| F5 | MOH.AT labelled USD and Top-10 FX drifting off the 3.75 peg (`_Selection_Log`, Jun–Aug) | — | Already fixed before this audit: `.AT` → EUR in data_engine v5.113.0; USD at `policy://sama-usd-peg-3.75` |

Checked and found correct:
- USD→SAR direction (×3.75) on the IBKR cash path and in `pdExitStopsApply_`.
- Python sub-unit handling (`_pf_fx_key`, `_resolve_fx`, `portfolio_reconciliation`).
- Percent points vs fractions in `Unrealized P/L %`.
- Average-cost basis with buy fees, consistent across ledger and PnL pages.
- Long-direction ticket checks in `daily_plan`, `today_action_plan`, `exit_plan` and `opportunity_builder`.
- No look-ahead found in `v_outcome_engine`, `v_forecast_record` or `call_outcomes`: the base bar is on or after the recording day, excursions start the next day, and the thirds are cut on the promise, not the outcome.

### 2.5 Workbook observations (partial view only)

- **AX.US stop: High, needs an owner check.** `_Risk_Watch_Log` on 3 Dec shows the broker stop at 83.88, PRE_BELOW at 83.52, then CROSSED at 17:33Z: "The order has probably sold: check the broker". `Risk_Watch` at 5 Dec 00:08 Riyadh still lists AX.US held at 83.47 with stop **82** "working at the broker". Either the stop filled and the holding was not removed, or the stop was lowered after it was breached. This cannot be resolved without the broker statement. **BLOCKED (needs IBKR statement)**
- Alert wording: the AX.US DROP4 line says "Its stop 83.88 is −2.7 % under the price" when the stop was above the price. Low, backlog B7.
- Two "last close" values for AX.US on 3 Dec (85.59 and 85.51) in alerts an hour apart. This is likely an intraday vs final close difference, but the label does not say which. Low.
- `_Data_Audit` was last generated 19 Jun 2026 and `Diagnostic_Report` 6 Jun 2026. These diagnostic tabs are stale and should be labelled or retired. Low, backlog B8.
- Percent storage is mixed: `Data_Dictionary` defines fractions, while `_Selection_Log` "ROI %" and `_Shadow_Rank_Log` "Engine ROI %" hold whole numbers. Low; both are log tabs, not decision pages.
- Passed checks:
  - All 360 visible `_Selection_Log` rows have stop < entry low ≤ entry high < TP1 ≤ TP2.
  - `Risk_Watch` "Above the stop %" and "To the target %" recompute exactly for all 8 US rows.
  - Ticket size = shares × price in SAR.
  - No error cells in the visible text.
  - `Risk_Watch` and `Plan_Of_Record` were refreshed at 00:08–00:09 Riyadh (current).

### 2.6 Page-by-page assessment

| Page | Assessment |
|---|---|
| Dashboard (all pages) | BLOCKED: login wall |
| My_Portfolio, Portfolio_Decision(+v2), Top_10(+v2), cash and ledger | BLOCKED: not readable through Drive (file 26 MB). Code paths were audited instead (2.4). |
| Risk_Watch | Current (00:08 Riyadh), arithmetic correct, AX.US inconsistency (2.5) |
| Plan_Of_Record | Current (00:09 Riyadh): "BUY none · SELL none" |
| _Selection_Log | Direction and ticket checks pass; FX and currency issues are historical and fixed |
| _Data_Audit, Diagnostic_Report | Stale since June |

### 2.7 Manual refresh, forecasting and recommendations

- **Manual refresh:** not tested end to end. Triggering it requires the workbook menu (Apps Script), which is BLOCKED here, and a refresh writes production data. Code evidence: `11_Manual_Refresh_Coordinator.gs` and `29_Page_Refresh_Dispatch.gs` exist, and the `page_refresh_recovery` and `sync_outcome_audit` workflows ran green in the window. Status: not verified by this session.
- **Forecast and learning pipeline:** it exists and is pre-registered.
  - `forecast_record`, `call_outcomes`, `v_outcome_engine`, the `docs/hypotheses` pre-registrations, and shadow/observe gates on every new rule.
  - The first forward windows mature **2 Jan 2027 (H3)** and **5 Jan 2027 (H1)**, so there are no completed forward observations yet.
  - No accuracy or improvement figure is claimed.
- **Recommendations:** the live `Plan_Of_Record` publishes **no BUY and no SELL** today. That is a valid "No qualifying opportunity" outcome. Recommendation quality could not be re-checked row by row because the decision tabs were not readable.

### 2.8 Before / after metrics

| Metric | Before (baseline) | After (this session) | Note |
|---|---|---|---|
| Render 5xx, 24 h | 0 | 0 | No deploy made |
| `main` Actions failure rate (window above) | 4/214 (1.9 %) | not yet measurable | PR #1178 is not merged |
| news-archive failures, last 30 runs | 9/30 (6 provider-limit) | expected to drop for partial 429s; a full 503 block that lasts past 165 s still fails | Measure on the next 30 runs after merge |
| GBP lot SAR valuation (ledger) | ×0.01 (wrong) | ×1 in tests | Becomes VERIFIED only after the paste and a `plSelfTest` readback |
| Ex-date dividend credit | credited on ex-date | not credited (tests) | Existing `_Dividend_Log` rows untouched |
| Portfolio SAR reconciliation vs broker | not possible | not possible | BLOCKED (no statement, tabs unreadable) |

---

## 3. Implementation register

| ID | Root cause | Files | Link | Tests | Production | Rollback |
|---|---|---|---|---|---|---|
| R1 | Feed retry (~2 s) shorter than the Google News rate limit; no in-run recovery | `scripts/news_archive_collector.py` (1.4.0), `.github/workflows/news_archive.yml`, `tests/test_news_workflow_health.py` | [PR #1178](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1178), branch `claude/sharp-heisenberg-afdt3h` | 7 new tests; news, catch-up and workflow-audit suites 223 passed; 5 of 5 mutants killed; workflow audit 0/0 | **PREPARED · TESTED**: runs in Actions only after merge (no Render deploy needed) | Variable `TFB_NEWS_RECOVERY=off`, or revert |
| R2 | `toUpperCase()` merges GBp into GBP in the ledger FX map; dividend check compared an epoch with local midnight | `apps_script/21_Portfolio_Ledger.gs` (1.5.2), `tests/test_pl_v152_gbp_exdate.{js,py}`, `tests/test_pl_v151_fx_peg_snap.js` (version pin 1.5.x) | [PR #1179](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1179), branch `claude/ledger-fx-pence-exdate` | Harness 4 checks plus 4 of 4 mutants killed; v1.5.1 harness 7/7; bug reproduced on `main` | **PREPARED · TESTED**: owner pastes the file into Apps Script, runs `plSelfTest`, refreshes the ledger | Paste 1.5.1 back, or revert |

Locally, one pre-existing failure, `tests/test_security_pins_libsmoke_20261013.py::test_l17…`, also fails on `main`. It depends on the local library version; CI on `main` is green.

---

## 4. Prioritised backlog

| ID | Item | Impact | Dependencies | Acceptance criteria | Effort |
|---|---|---|---|---|---|
| B1 | **Resolve AX.US** stop/holding state against the IBKR statement; correct the ledger or `Risk_Watch` | High: a sold position may still count as held | Owner and broker statement | Ledger, `Risk_Watch` and broker agree on quantity and stop at one cutoff | 15 min (owner) |
| B2 | Merge #1179 and paste 1.5.2 into Apps Script. Then scan `_Dividend_Log` for AUTO rows with Ex-Date = Buy Date and any GBP lot (none is known today; holdings seen are US plus 5023.SR) | High (latent) | Owner paste | `plSelfTest` shows 1.5.2; no GBP lot at 1/100 | 20 min |
| B3 | Memory headroom: 84–88 % of 4 GB. Profile the per-worker cache or lower `max-requests` / worker count before an OOM restart | Medium | Render access | Peak below 75 % for a week, no OOM restarts | 0.5–1 day |
| B4 | Merge #1178. After 30 runs, compare news-archive failures with 9/30. If full 503 blocks persist, consider a second RSS source or a smaller batch | Medium | Merge | Under 3/30 failures, with recovery evidence in the artifacts | 15 min plus observation |
| B5 | Ledger reporting: separate FX effect on closed non-pegged lots, and show Realized excluding dividends next to Income | Medium | Design agreement | TOTALS show realized, unrealized, income, fees and FX separately and still sum to the total | 1–2 days |
| B6 | Make the decision tabs auditable from outside, e.g. a scheduled CSV snapshot of `My_Portfolio`, `Portfolio_Decision`, `Top_10` into a small Drive file or BigQuery (which already exists) | Medium: unblocks future audits | — | An auditor can read current holdings and decision rows without the 26 MB workbook | 0.5 day |
| B7 | Alert wording: DROP4 says the stop is "under" the price when it is above | Low | — | The direction word matches the sign | 1 h |
| B8 | Label or retire `_Data_Audit` and `Diagnostic_Report` (last run in June) | Low | — | Each diagnostics tab shows a current date or is archived | 1 h |
| B9 | Update `docs/apps-script-source-prerequisites.md`, which still says the ledger sources are missing although they are in `apps_script/` | Low | — | The document matches the repository | 15 min |

---

## 5. Final verdict

- **Operationally healthy:** yes. The backend is up with no 5xx errors, the scheduled pipeline is green apart from the news provider limit (PR #1178), and memory headroom is the main watch item.
- **Financially consistent:** **not fully.** The USD/SAR paths are consistent at the 3.75 peg. The ledger has a confirmed GBP pence defect and an ex-date dividend defect; both are prepared, not deployed. The live portfolio could not be reconciled to the broker, and AX.US shows a possible holding/stop inconsistency.
- **Validated enough for recommendations:** **no claim can be made from this session.** The rule checks visible to this audit (direction, ticket sizing, no look-ahead) pass, and today's plan publishes no trade. No forward window has completed (first on 2 Jan 2027), so predictive accuracy is not established. Use recommendations only after reconciling `Portfolio_Decision` with the IBKR statement.
