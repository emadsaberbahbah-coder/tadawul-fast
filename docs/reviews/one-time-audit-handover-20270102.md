# TFB: One-time audit, repair and handover (2 Jan 2027)

Report time: 2 Jan 2027, about 01:30 Riyadh (1 Jan 2027, 22:30 UTC). Technical timestamps are in UTC.
Scope: one run. No recurring task, schedule or monitor was created. IBKR was not used.
Status labels: **FOUND · PREPARED · APPLIED · TESTED · VERIFIED IN PRODUCTION · BLOCKED · ROLLED BACK**.

---

## 1. الملخص التنفيذي (العربية)

::: {dir="rtl"}
**الحالة الحالية:**

- خدمة Render سليمة. النقاط `/health` و`/healthz` و`/readyz` تعيد 200، ولم تُسجَّل أي استجابة 5xx خلال آخر 24 ساعة. عدد الطلبات نحو 3,300، منها 2 برمز 401 و10 برمز 499.
- الإصدار المنشور على Render هو `a632625` (10 ديسمبر). يتأخر عن `main` بثلاثة أسابيع، ويشمل الفارق نحو 9,700 سطر في `core/` و`routes/`. النشر اليدوي مقصود، وكثير من هذه الإيداعات موسوم بأنه "مرشح إصدار، بلا نشر". لكن لا يوجد سجل إصدار يبيّن ما ينتظر النشر.
- من آخر 500 تشغيل في GitHub Actions (1 يناير، 11:49 إلى 21:25 UTC) نجح 340، وفشلت 3، وأُلغيت 4 بسبب التزامن، وتخطّى الشرط 152. أحدث تشغيل لـ CI على `main` ناجح في كل مهامه.
- ذاكرة Render تبلغ ذروتها نحو 3.77 من 4.29 جيجابايت (88%). لم يحدث انقطاع، لكن الهامش ضيق.

**أهم ما وُجد وأُصلح:**

1. **(حرج، حسّاس للوقت) توقّف تسجيل "أذرع الاختيار" (Selection Arms Record):** فشل التشغيلان في 1 يناير (13:43 و18:59 UTC) برسالة "القاعدة لا تعطي تصنيفات الصفحة".
   - **السبب الجذري، وقد تحقّقت منه من `/health` الحي:** منذ إغلاق 31 ديسمبر صار وضع السوق الأمريكي "weak". بوابة إيقاف السوق (`market_gate=enforce`, `hold=weak`) تخفّض كل سهم أمريكي INVESTABLE إلى WATCHLIST.
   - السجل المجمّد يستبعد هذه البوابة عمدًا من القاعدة، لكن فحص المطابقة كان يطالب الصفحة بكل تصنيف تعطيه القاعدة. فتوقّف الفحص عند أول أسبوع إيقاف.
   - **الخطر:** الأسبوع الأول من الاختبار التأكيدي (52 أسبوعًا، يبدأ بتكوين 31 ديسمبر) يضيع نهائيًا إذا لم يُسجَّل قبل افتتاح السوق يوم الاثنين 4 يناير.
   - **الإصلاح (PREPARED + TESTED):** `selection_arms` 1.1.3. يستثني فقط الأسماء التي يقول سبب حجبها "Market on hold:". أي اختلاف آخر يبقى موقفًا للتشغيل، ولا تتغير البصمات ولا القوائم ولا السجل المجمّد. مفتاح التراجع هو `TFB_SELECTION_ARMS_HOLD_AWARE=off`.
   - **يحتاج موافقتك ودمجه قبل الاثنين، لأنه يمسّ فحصًا في بروتوكول مجمّد.**
2. فشل فحص أسماء التحقق (Name Label) في 1 يناير كان متوقعًا، لأن صلاحية 26 ربطًا انتهت. جُدّدت بطلب الدمج #1397. أما فشلا Portfolio Evidence (30 و31 ديسمبر) فعولجا بـ #1393، ونجح تشغيل 1 يناير.

**ما بقي دون حل:** لم أتمكن من قراءة صفحات المحفظة والقرار (My_Portfolio وPortfolio_Decision وTop_10 والنقد والتكلفة)، لأن الملف أكبر مما تقرؤه أداة Drive (42 ميجابايت؛ تظهر صفحة تشخيص واحدة فقط). ولا يوجد وصول إلى Apps Script ولا إلى BigQuery، ولوحة المعلومات تطلب تسجيل دخول ChatGPT. لذلك لم تُطابَق أرقام المحفظة بالريال ولم تُراجع التوصيات صفًا صفًا.

**جاهزية التوصيات:** تشغيليًا النظام سليم. بوابة إيقاف السوق تمنع حاليًا أي شراء أمريكي جديد، وهذا سلوك متحفّظ صحيح وليس عطلًا. لا يمكن من هذه الجلسة الشهادة بصحة أرقام المحفظة أو بدقة تنبؤية، ولا تُستخدم أي توصية قبل مطابقتها يدويًا مع كشف الوسيط.
:::

---

## 2. Detailed report

### 2.1 Resource access (baseline)

| Resource | Status | What was possible |
|---|---|---|
| GitHub repo / Actions | Accessible | Full code read. Run lists and job logs. One branch pushed and one draft PR opened. |
| Render `srv-d4hnir15pdvs739bqe1g` | Accessible, read-only use | Service config, deploy list, app logs, 24 h metrics, live `/health`. **No deploy was triggered.** |
| Google Sheets workbook | **BLOCKED (partial)** | The file is 42 MB. Drive returns only one tab (`_Diag_Response_Shape`). No decision, portfolio, cash or ledger tab was readable. |
| Apps Script project | **BLOCKED** | No Apps Script tool in this session. Only the repository copy `apps_script/*.gs` was used. Repo-to-deployed consistency was not checked. |
| BigQuery (`tfb_archive`) | **BLOCKED** | No credentials in this session (`bq ls`: Invalid Credentials). |
| Dashboard (chatgpt.site) | **BLOCKED** | HTTP 401 "Sign in required". |
| IBKR | Not used (as instructed) | No broker reconciliation at a current cutoff. |

### 2.2 Architecture (as verified)

- **Providers:** Yahoo chart, yfinance, EODHD and Google News feed the FastAPI service on Render.
- **Render service:** app 8.14.5, entry 8.14.8, 101 live routes, 0 failed route modules. It computes the engine's verdicts, including the gates reported under `/health` `engine_gates`.
- **GitHub Actions:** about 110 workflows. They call the service, write the workbook through the Sheets API, and archive captures to BigQuery.
- **Apps Script:** inside the workbook. It runs the menus, the ledger and the decision pages; `.gs` changes are deployed by manual paste.
- **Render deploys are manual.** autoDeploy is **off**. The live commit is `a632625` (10 Dec 2026), reported by `/health` as `deploy.render_git_commit`.

### 2.3 Operational baseline and findings

| Check | Observation (period, denominator) | Status |
|---|---|---|
| Health endpoints | `/`, `/health`, `/healthz`, `/readyz` return 200; `routes_failed_count` 0 | OK |
| HTTP status, 24 h to 21:30Z 1 Jan | about 3,300 requests: 200 on all but 2 × 401 and 10 × 499; **0 × 5xx** | OK |
| Memory, 24 h | Peak 3.77 GB of 4.29 GB (88 %). Gunicorn recycles workers at the max-request limit. | **FOUND (Medium)**, backlog B3 |
| Deployed vs `main` | `a632625` (10 Dec) vs `bfd2e09` (1 Jan). `core/` and `routes/` differ by +9,704 / −380 lines in 10 files (producer receipts, calendar provider, data_engine_v2 5.169.1, us_sessions and others). Many commits say "release candidate, no deployment". Live engine gates match the config the research reads. | **FOUND (Medium, governance)**, backlog B1 |
| Provider errors (logs) | Recurring yfinance `401 Invalid Crumb` and `429`; the circuit breaker opens and EODHD carries fundamentals. "Possibly delisted" on a few names. Locale-mismatch guards fire correctly (PPH.JO ZAc vs ZAR; H78.SI USD vs SGD). | Known; fallback works |
| Actions, 500 most recent runs (1 Jan 11:49–21:25Z) | 340 success, **3 failure**, 4 cancelled (superseded CI), 152 skipped (gated), 1 running | 0.9 % of completed non-skipped runs |
| CI on `main` (run 53175314145, `4af35a5`) | All 8 jobs success, including the whole suite on Python 3.11 | OK |

The 3 failures:

| Run | Workflow | Root cause | Status |
|---|---|---|---|
| 53146730853 (13:43Z), 53184401594 (18:59Z) | 🎯 Selection Arms Record | US market hold. Detail in 2.4. | **FOUND → PREPARED + TESTED (fix below)** |
| 53141140536 (12:52Z) | Verified Name Label Renewal (check mode) | 26 bindings expired. Check mode fails by design until renewal. | Resolved by #1397 (101 renewed, 27 kept) |

### 2.4 Critical finding: Selection Arms confirmation week at risk

- **Symptom.** `selection_arms v1.1.2 stopped: Contradiction: the rule does not give the page's own labels: the live rule has changed, or a row was read wrong`, followed by "0 weeks held against the paper ledger". The last success was 03:46Z on 1 Jan.
- **Evidence.**
  - Live `/health` at 21:30Z on 1 Jan reads `engine_gates.market_gate = enforce`, `market_gate_hold = weak`, and `market_labels.us = weak (day 2026-12-31)`.
  - In `core/data_engine_v2.py` (the deployed `a632625`), the [MARKET-HOLD] tier demotes every still-INVESTABLE US row to WATCHLIST with block reason `Market on hold: …`.
  - `config/selection_arms_v1.json` `live_rule.not_applied` says the market hold is deliberately outside the rule ("a question of timing, the same for every arm").
  - `same_labels()` still demanded that the page label every name the rule labels. The check was verified on 8–21 Dec, when the US was calm, so it had never met a hold day.
  - No code changed between the last success and the failures (`git diff 3c28e12 bfd2e09 -- scripts` is empty apart from the January protocol config). The live selection gates (upside 15, risk 40) equal the registry's.
- **Impact.** Week 1 of the 52-week confirmation sample (formation 2026-12-31) has no valid record. A week "without a record is lost", for good, once its entry opens, which is the US open on Monday 4 Jan 2027. The same stop would recur on every week the US is held, so many weeks of the sample could be lost.
- **Fix (`scripts/selection_arms.py` 1.1.3).**
  - The query reads `v_universe.block_reason` beside the rows. The block reason is not in `FIELDS`, so no pinned digest changes.
  - A name whose row says `Market on hold:` is left out of both sides of the label comparison, and only such a name. If any row of a name is held, the name counts as held, because the page labels a name only when every row is labelled.
  - A held name that the page still labels is a contradiction. So is any other difference.
  - The block reason is kept out of the conflict test. Lists, arms, digests and the registry are unchanged.
  - Rollback: repository variable or env `TFB_SELECTION_ARMS_HOLD_AWARE=off`.
- **Why owner approval is needed.** It changes a check that the registry text describes ("the rule must give the page's own labels, name by name"). I read the change as carrying out the registry's own `not_applied` clause, not weakening eligibility, but it is a protocol decision. The PR is left as a draft.

### 2.5 Financial-logic review (code only; live figures BLOCKED)

| # | Item | Status |
|---|---|---|
| F1/F2 (4 Dec) | GBP pence ledger valuation and ex-date dividend | Fixed in `main` (PR #1179 merged 5 Dec). `21_Portfolio_Ledger.gs` 1.5.3 maps GBp→GBX. Whether the pasted Apps Script matches is **BLOCKED**. |
| F3 | A closed lot uses one frozen FX rate for both legs; an active lot converts cost at today's rate. So SAR P&L mixes price and currency effects for non-pegged currencies (EUR, GBP, HKD). USD/SAR is unaffected (3.75 peg, guarded by `PL_FX_PEG_*`). | **FOUND, still open**, backlog B5 (needs a per-lot "Buy FX" input column: schema change, owner decision) |
| F4 | "Realized G/L SAR" on closed lots includes dividends; realized, income, fees and FX are not shown separately. | FOUND, open (B5) |
| Gates vs config | Live selection and market gates on `/health` match `config/selection_arms_v1.json` and the Render env contract | OK |

### 2.6 Page-by-page assessment

| Page | Assessment |
|---|---|
| Dashboard (all pages) | **BLOCKED**: login wall |
| My_Portfolio, Portfolio_Decision(+v2), Top_10_Investments(+v2), cash/cost basis, ledgers | **BLOCKED**: not readable through Drive (42 MB) |
| `_Diag_Response_Shape` (Global_Markets probe) | The route's GET and POST agree on 115 keys. The AAPL sample shows 5 "real" blank columns (Dividend Yield, Target Price, Upside/Downside %, Provider Secondary, Row Source), and the provider/engine conflict is correctly flagged DO_NOT_INVEST. Upside differs slightly between API (−13.0 %) and sheet (−12.4 %), so the probe and the sheet were read at different moments. Low. |

### 2.7 Manual refresh, forecasting, recommendations

- **Manual refresh:** not triggered. It needs the workbook menu (BLOCKED) and writes production data.
- **Refresh evidence from Actions.**
  - `sync_outcome_audit` (run 53194612781, 20:23Z) reports `status: ok` for Market_Leaders, Global_Markets, Commodities_FX and Mutual_Funds, with no missing, failed or incomplete pages.
  - Daily Sync, Sync Watchdog and Consistency Check: 20 of 20 recent runs succeeded.
  - `decision_surface_freshness` and `full_refresh_coverage` succeeded at 20:23Z.
- **Forecast and learning:**
  - The forward pipeline (forecast_record, call_outcomes, paper ledger, selection arms) is pre-registered. It records before outcomes and evaluates only completed horizons.
  - The first forward windows mature 2 Jan (H3) and 5 Jan (H1) 2027. No matured forward sample exists yet, so **no accuracy or improvement figure is claimed.**
- **Recommendations:** the US market hold currently blocks every new US buy. That is a valid, conservative "No qualifying opportunity" state for US names.

### 2.8 Before / after

| Metric | Baseline (this run) | After (verified) |
|---|---|---|
| Render 5xx, 24 h | 0 | 0 (no deploy made) |
| Actions failures, last 500 runs | 3 (2 Selection Arms, 1 label check) | Label check resolved earlier by #1397. Selection Arms fix is PREPARED; it takes effect only after merge and the next run. |
| Selection Arms check on a held US week | Stops (0 weeks recorded) | Passes in tests when every difference is a market hold; still stops on any other difference (7 new tests) |
| Portfolio reconciliation in SAR | Not measurable (BLOCKED) | Not measurable |

---

## 3. Implementation register

| # | Root cause | Files | Links | Tests | Production | Rollback |
|---|---|---|---|---|---|---|
| R1 | Label check demanded labels that the engine's market hold (outside the frozen rule) had removed | `scripts/selection_arms.py` 1.1.2→1.1.3; `scripts/verify_deployment.py` (pin); `tests/test_selection_arms_record.py` (pin); `tests/test_selection_arms_v113_market_hold.py` (new, 7 tests); `.github/workflows/ci.yml` 1.1.241 (runs the new file) | Branch `claude/sharp-heisenberg-a55pqp`; draft PR (see PR list) | 7 new tests pass. 1,124 passed and 1 skipped in the selection-arms, freeze, registry, chain-dispatch and bulk-bars suites. CI-referencing suites: see the PR. | **PREPARED + TESTED**. Not merged, not run in production. Needs owner approval and merge before Mon 4 Jan 14:30Z. | `TFB_SELECTION_ARMS_HOLD_AWARE=off`, or revert |
| R2 | Handover report | `docs/reviews/one-time-audit-handover-20270102.md` (+ PDF) | same PR | n/a | n/a | n/a |

---

## 4. Prioritised backlog

| ID | Item | Impact | Dependency | Acceptance | Effort |
|---|---|---|---|---|---|
| B0 | **Merge R1 and dispatch 🎯 Selection Arms Record before Mon 4 Jan 14:30Z** | Keeps week 1 of the 52-week confirmation | Owner approval | Run ends green and a `selection_arms_weeks` row exists for 2026-12-31 before the entry open | 15 min |
| B1 | Release manifest for Render: list the commits in `main` not on Render and the owner's deploy decision for each | Traceability of what runs live | None | A doc or `/health` field names the pending server commits | 1 h |
| B2 | Read access for audits: a BigQuery viewer credential and a smaller workbook export (or an Apps Script read endpoint) | Unblocks portfolio, SAR and recommendation checks | Owner | Next audit reads My_Portfolio, Portfolio_Decision and Top_10 | 1 h |
| B3 | Render memory at 88 % peak | Outage risk on a spike | None | Peak under 80 % for 7 days (lower worker count or max-requests, or trim caches) | 2–4 h |
| B4 | yfinance 401/429 noise; dependabot #1396 proposes 0.2.66→1.9.0 (major) | Fundamentals fall back to EODHD (cost) | Regression run on provider suites | Crumb errors drop with no field regressions | 3 h |
| B5 | Historical FX per lot (Buy FX column), and separate realized / income / fees / FX effect in SAR | Correct SAR P&L for non-pegged holdings | Owner decision on a new input column | EUR/GBP lot shows the FX effect separately; USD unchanged | 1 day |
| B6 | Dashboard review | User-facing correctness | Login access | Each page checked against the workbook | 2 h |

---

## 5. Final verdict

- **Operationally healthy:** **yes, with one open item.** The service returns 200 with 0 × 5xx. CI is green. 340 of 343 completed, non-skipped runs in the window succeeded. The open item is the Selection Arms record, whose fix is prepared and awaits approval.
- **Financially consistent:** **not verifiable this run.** The USD/SAR peg path is guarded and consistent in code, and earlier GBP and dividend defects are fixed in `main`. Live portfolio figures, SAR totals and broker reconciliation could not be read (workbook, Apps Script and BigQuery BLOCKED). Historical FX per lot is still missing for non-pegged currencies.
- **Validated for recommendation use:** **no.** The forward evaluation has no matured sample yet (first windows mature 2 and 5 Jan 2027). Treat every recommendation as unvalidated, and check it by hand against the broker statement before acting.
