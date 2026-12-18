# TFB: One-time audit, repair and handover (19 Dec 2026)

Report time: 19 Dec 2026, about 01:30 Riyadh time (18 Dec 2026, 22:30 UTC). Technical timestamps are in UTC.

This was a single run. No recurring task, schedule or monitor was created. The PR subscription for #1310 ends with this session.

Status labels: **FOUND · PREPARED · APPLIED · TESTED · VERIFIED IN PRODUCTION · BLOCKED · ROLLED BACK**

---

## 1. الملخص التنفيذي (العربية)

::: {dir="rtl"}
**الحالة الحالية:**

- خدمة Render سليمة. نقطتا `/health` و`/readyz` تعيدان 200 خلال 0.5 إلى 0.8 ثانية، و`routes_failed_count` يساوي 0. لم يُسجَّل أي حدث انهيار أو نفاد ذاكرة خلال 7 أيام.
- سُجّلت 11 استجابة 500 في الساعة 12:00 UTC من يوم 18 ديسمبر، ولم يُحدَّد سببها بعد.
- الإصدار المنشور هو `a632625` (محرك البيانات 5.169.0). يتقدم عليه `main` بخمسة وسبعين إيداعًا، لكن الفرق الوحيد في كود الخدمة هو نص الشرح في محرك البيانات 5.169.1، ولا أثر له في الأرقام.
- أُغلق الطلبان #1178 و#1179 من التدقيق السابق ودُمجا.

**ما أُنجز (طلب الدمج #1310، مُعدّ ومختبَر):**

1. **عيب عالٍ:** يفشل سير عمل Research Reconcile في كل تشغيل. السبب أن الاستعلام يسمّي العمود `at`، وهي كلمة محجوزة في BigQuery. وتستخدم Research Identity وResearch Volume الاستعلام نفسه، فتتوقف عند الخطوة نفسها. صُحّح الاستعلام وأضيف اختبار.
2. **عيب منخفض:** كان تنبيه الهبوط في Risk Watch يصف وقفًا فوق السعر بأنه «‎-2.7% تحت السعر». صار النص يتبع الإشارة، ويحتاج الملف إلى لصق يدوي في Apps Script.
3. تحديث وثيقة متطلبات مصادر Apps Script التي ما زالت تقول إن خمسة ملفات مفقودة مع أنها موجودة.

**أهم مسألة لم تُحل:**

- لم يُتحقق من أرقام المحفظة الحية مقابل الوسيط.
- كبر ملف Google Sheets إلى 34.5 ميغابايت، وكان 26 ميغابايت في 4 ديسمبر، فتعذّرت قراءته عبر Drive.
- لا وصول إلى Apps Script، ولوحة المعلومات تطلب تسجيل الدخول (401).
- ما زالت حالة وقف AX.US من التدقيق السابق بحاجة إلى مطابقة مع كشف IBKR.

**جاهزية التوصيات:** النظام سليم تشغيليًا، لكن لا يمكن من هذه الجلسة الشهادة بصحة التوصيات الحالية أو بدقتها التنبؤية. أول نوافذ التقييم المستقبلية تكتمل في 2 و5 يناير 2027.
:::

---

## 2. Detailed report

### 2.1 Resource access (baseline)

| Resource | Status | What was possible |
|---|---|---|
| GitHub repo / Actions | Accessible | Full code read, run list and job logs. One branch pushed, draft PR #1310 opened. |
| Render `srv-d4hnir15pdvs739bqe1g` | Accessible, read only | Service config, deploys, events (7 days), logs, 24-hour metrics, live health endpoints. No deploy was triggered. |
| Google Sheets workbook | **BLOCKED** | Metadata only. The file is 34.5 MB (26 MB on 4 Dec) and was modified at 21:25Z, so writes are arriving. The content cannot be read through the Drive connector. |
| Apps Script project | **BLOCKED** | No Apps Script tool. Only the repository copies in `apps_script/` were read. |
| Dashboard (chatgpt.site) | **BLOCKED** | HTTP 401 (sign-in required). |
| IBKR | Not used (as instructed) | No broker reconciliation. |
| BigQuery | **BLOCKED** | The `bq` CLI has no project or credentials here, so the query fix could not be dry-run against the live service. |

### 2.2 Operational baseline

| Check | Observation | Status |
|---|---|---|
| Health | `/health` 200 in 0.48 s, `/readyz` 200 in 0.77 s, app 8.14.5 / entry 8.14.8, 0 failed routes | OK |
| Deployed revision | `a632625` (#1230, data engine 5.169.0), live since 10 Dec 09:49Z. `main` is 75 commits ahead. The only service-code difference is data engine 5.169.1 (#1285), which changes gate-reason text only. Auto-deploy is off. | OK; deploy optional |
| Render events, 7 days | One Render maintenance redeploy on 13 Dec. No `server_failed` and no OOM events. | OK |
| Memory | 3.5–3.66 GB of 4 GB (82–85 %) at peaks. Gunicorn recycles workers at the request limit, which explains the drops to 0.6–2 GB. | **FOUND (Medium)**, same as B3 on 4 Dec |
| HTTP, 24 h | About 1,700 × 200; 4 × 401; 8 × 499; **11 × 500 at 12:00–13:00Z on 18 Dec**. No request-log lines were found for these 500s. | **FOUND (Medium)**, root cause not isolated |
| Provider errors | Recurring yfinance `401 Invalid Crumb` and `429`; the circuit breaker opens and EODHD carries fundamentals. "Possibly delisted" for BIO.B, ATII, OST, INM, AMZE. The `.JO` locale guard discards ZAc data correctly. | Known; the fallback works |
| Actions on `main`, last ~24 h (first 100 runs) | 56 success, 42 skipped, 2 in progress, 0 failed in that page | OK |
| Failures on `main`, 11–18 Dec | 22 failed runs. Still failing at the latest run: **Research Reconcile** and **Research Identity**, each with only one run so far. Corporate Actions (18 Dec) was fixed by #1297. Research History, Score v6, CI, news-archive and others recovered on their next run. | **FOUND → fixed in PR #1310** |

### 2.3 Root-cause analysis: research workflows

- **Symptom:** `[research_reconcile v1.0.0] stopped: RuntimeError: query: HTTP 400: Syntax error: Unexpected keyword AT at [1:82]` (run 50287496131, 18 Dec 11:38Z).
- **Root cause:** `sql_snapshot()` returns `SELECT FORMAT_TIMESTAMP(...) AS at`. `AT` is a reserved keyword in BigQuery GoogleSQL. Column 82 of that string is exactly the alias.
- **Blast radius:**
  - `research_identity.py` (line 762) and `research_volume.py` (line 951) call `rr.sql_snapshot()` as their first query.
  - Research Identity failed at 13:15Z with a masked `RuntimeError`. The masking is by design.
  - Research Volume has the same call path.
- **Fix:** quote the alias (`` AS `at` ``). The returned key is still `at`, so nothing downstream changes.
- **Other reserved-keyword aliases:** a scan of `scripts/*.py` and `sql/` found none.
- **Status:** **PREPARED · TESTED.** It becomes VERIFIED only after merge and a green scheduled run.

### 2.4 Financial-logic and alert checks

- **Previous audit's ledger fixes (#1179: GBP pence, ex-date dividend):** merged on 5 Dec. Whether they are deployed in Apps Script cannot be checked from here, because Apps Script access is BLOCKED.
- **Risk Watch DROP wording (B7):**
  - **Before:** a stop above the price was described as "−x % under the price". That is misleading on a holding whose stop may already have filled.
  - **After:** the text reads "x % above the price: the stop is crossed and the order has probably filled - check the broker".
  - **Status:** PREPARED · TESTED.
- **Data-engine target gate:** live logs show implausible 12-month provider targets being dropped. Examples: SNTI target 495 against price 1.85; OSTX 13 against 0.92. This is the intended guard against misleading upside.
- **Not re-audited this session:** the USD/SAR peg path, sub-unit handling, cost basis and look-ahead controls. The 4 Dec audit found them correct, and no change since then touches them.

### 2.5 Page-by-page assessment

| Page | Assessment |
|---|---|
| Dashboard (all pages) | BLOCKED: login wall (401) |
| My_Portfolio, Portfolio_Decision(+v2), Top_10(+v2), cash, ledger, Risk_Watch, Plan_Of_Record | BLOCKED: the workbook is unreadable through Drive (34.5 MB). The file's modification time (21:25Z) shows writes are arriving. |

### 2.6 Manual refresh, forecasting and recommendations

- **Manual refresh:** not tested end to end. It needs the workbook menu, which is BLOCKED, and a refresh writes production data.
- **Forecast and learning:** the pre-registered pipeline exists (`forecast_record`, `call_outcomes`, `paper_recommendations` 1.2.3, and the research registry with frozen conventions). The first forward windows complete on **2 Jan 2027 (H3)** and **5 Jan 2027 (H1)**. No accuracy or improvement figure is claimed.
- **Recommendations:** could not be re-checked row by row.

### 2.7 Before / after metrics

| Metric | Before | After | Note |
|---|---|---|---|
| Research Reconcile / Identity runs | 2 of 2 failed (1 each) | Fix tested locally | Measure the next scheduled runs after merge |
| Reserved-keyword SQL aliases (scripts, sql) | 1 | 0 | Scan described in 2.3 |
| Risk Watch DROP direction text | Wrong sign when stop > price | Correct in harness (W24) | Live after paste |
| Render 5xx, 24 h | 11 (one hour) | not changed | Backlog C2 |
| Workbook size | 26 MB (4 Dec) | 34.5 MB (18 Dec) | Backlog C3 |
| Portfolio SAR reconciliation vs broker | not possible | not possible | BLOCKED |

---

## 3. Implementation register

| ID | Root cause | Files | Link | Tests | Production | Rollback |
|---|---|---|---|---|---|---|
| R1 | `AT` is reserved in BigQuery; the snapshot alias was bare | `scripts/research_reconcile.py` (1.0.1), `scripts/verify_deployment.py` (pin), `tests/test_research_reconcile.py` | [PR #1310](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1310), branch `claude/sharp-heisenberg-awa02q` | New regression test. Reconcile, identity and volume: 229 passed. | **PREPARED · TESTED.** Runs in Actions after merge; no Render deploy needed. | Revert the commit |
| R2 | The DROP alert formatted `(1 − stop/price)` without checking the sign | `apps_script/32_Risk_Watch.gs` (1.1.1), `tests/test_rw_v100_risk_watch.{js,py}` | PR #1310 | W24; harness 25/25; risk watch and exit plan: 88 passed | **PREPARED · TESTED.** The owner pastes the file into Apps Script; `tfbRiskWatchStatus` then shows v1.1.1. | Paste 1.1.0 back |
| R3 | Outdated document (B9) | `docs/apps-script-source-prerequisites.md` | PR #1310 | n/a | APPLIED in the branch | Revert |

Some local test suites fail the same way with and without this change: `verify_deployment` importers and calendar dividends, because of missing local modules. CI on GitHub is the authoritative check.

---

## 4. Prioritised backlog

| ID | Item | Impact | Dependencies | Acceptance criteria | Effort |
|---|---|---|---|---|---|
| C1 | Merge #1310, then confirm the next Research Reconcile, Identity and Volume runs | High | Merge | Each completes green at least once | 10 min |
| C2 | Isolate the 11 × 500 at 12:00Z on 18 Dec: add the request path and exception class to the error log, or check Render request logs by path | Medium | Render logs | Cause named; no unexplained 5xx for 7 days | 0.5 day |
| C3 | Workbook growth (+8.5 MB in two weeks): find the fastest-growing log tabs (`_Selection_Log`, `_Shadow_Rank_Log`, `_Risk_Watch_Log`) and archive old rows to BigQuery, which already holds the archives | Medium–High. Sheets has a 10 M-cell limit, and the size blocks every outside audit. | Owner approval to archive | Size below 25 MB; no history lost (rows in BigQuery first) | 1 day |
| B1 | Resolve the AX.US stop and holding state against the IBKR statement (open since 4 Dec) | High | Owner and statement | The ledger, `Risk_Watch` and the broker agree | 15 min |
| B3 | Memory headroom at 82–85 % of 4 GB | Medium | Render | Peak below 75 % for a week | 0.5–1 day |
| B5 | Ledger reporting: separate the FX effect and income from Realized | Medium | Design agreement | TOTALS show each component and still sum to the total | 1–2 days |
| B6 | Make the decision tabs auditable from outside (CSV or BigQuery snapshot) | Medium | — | An auditor reads holdings and decision rows without the workbook | 0.5 day |
| B8 | Label or retire `_Data_Audit` and `Diagnostic_Report` (last run in June) | Low | — | A current date, or archived | 1 h |
| C4 | Optional Render deploy of `main`, which brings data engine 5.169.1 (gate-reason text) | Low | Owner | `/health` shows engine 5.169.1 | 10 min |

---

## 5. Final verdict

- **Operationally healthy:** yes, with two watch items: 11 unexplained 500s in one hour, and memory at 82–85 % at peak. The research reconciliation workflows are broken until #1310 merges.
- **Financially consistent:** not verifiable from this session. No change since 4 Dec touches the FX, cost-basis or P&L paths. Ledger fix #1179 is merged, but its Apps Script deployment and the AX.US state are unconfirmed.
- **Validated enough for recommendations:** no claim can be made. No forward evaluation window has completed; the first completes on 2 Jan 2027. The decision tabs could not be read. Use recommendations only after reconciling `Portfolio_Decision` with the IBKR statement.
