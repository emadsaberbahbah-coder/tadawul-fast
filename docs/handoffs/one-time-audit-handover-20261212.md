---
title: "TFB one-time audit and repair handover, 12 Dec 2026"
---

# TFB one-time audit and repair handover

- **Run:** 12 Dec 2026, 00:25 Asia/Riyadh (11 Dec 2026, 21:25 UTC). One-time execution; nothing recurring was created.
- **Repository baseline:** `main` at `17d3f69` (#1242).
- **Render:** `srv-d4hnir15pdvs739bqe1g`, live deploy `dep-dcd7ah40916s73bksbsg` = `a632625` (#1230), live since 10 Dec 09:49 UTC.
- **Change made:** draft PR [#1243](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1243), commit `efdd73d`.

## 1. الملخص التنفيذي (عربي)

<div dir="rtl">

**الحالة الحالية:** النظام سليم تشغيلياً.

- خدمة Render تعمل وتستجيب لنقطة ‎/health‎ بالرمز 200 خلال 0.47 ثانية.
- لم يُسجَّل أي خطأ 5xx خلال آخر 24 ساعة، ولا أي توقف أو إعادة تشغيل للخادم خلال 7 أيام.
- نجح 474 من أصل 478 تشغيلاً فعلياً لسير العمل في GitHub Actions خلال نحو 12 ساعة.
- اكتملت آخر مزامنة كاملة بنجاح (الساعة 22:22 بتوقيت الرياض)، وصدرت بعدها تغذية القرار.

**التحسين المنجز:** إصلاح السبب الجذري للفشل الوحيد في الإنتاج اليوم.

- **ما حدث:** فشل إصدار تغذية القرار (Release Decision Feed) بسبب انتهاء مهلة قراءة Google Sheets.
- **السبب:** كانت تُعاد المحاولة مرة واحدة فقط بعد 5 ثوانٍ، بينما المصنف ما زال مشغولاً بعد المزامنة.
- **الإصلاح:** الإصدار ينتظر الآن 30 ثم 60 ثانية، كما تفعل أدوات التدقيق المجاورة.
- **الحالة:** الإصلاح مُختبر ومرفوع كطلب دمج مسودة رقم ‎#1243‎، وينتظر موافقتك على الدمج.

**المشكلة الرئيسية غير المحلولة:** أجزاء من النظام لم أتمكن من التحقق منها في هذه الجلسة.

- مشروع Apps Script: لا يوجد وصول من هذه الجلسة.
- لوحة المعلومات الخارجية: تتطلب تسجيل الدخول.
- المطابقة مع حساب IBKR: غير متحققة، حسب تعليماتك.
- محتوى الخلايا في جداول Google: وصول للقراءة فقط، ولم يُفحص.

**جاهزية التوصيات:** بوابات النشر والتدقيق الآلية مرّت في آخر دورة.

- لا أستطيع تأكيد صحة الأرصدة بالريال السعودي أو مطابقتها مع الوسيط من هذه الجلسة.
- لذلك تُستخدم التوصيات كمدخل للقرار فقط، لا كتعليمات تنفيذ، إلى أن تتم مطابقة كشف الوسيط.

</div>

## 2. Access and baseline

| Resource | Access in this run | Status |
|---|---|---|
| GitHub repo, Actions, PRs | Full (scoped token) | Inspected |
| Render service | Render MCP: service, deploys, events, logs, metrics (read) | Inspected |
| Render `/health` | Public HTTPS | Verified 200, 0.47 s, `service_version 8.14.8`, `routes_failed_count 0` |
| Google Sheet `1QaOSNHq…G04` | Drive connector, metadata only (`canEdit: false`) | Last modified 21:24 UTC; cells **not inspected** |
| Apps Script project `1IvEj8sw…` | No connector | **BLOCKED** |
| Dashboard `tfb-investment-platform…chatgpt.site` | HTTP 401 "Sign in required" | **BLOCKED** |
| IBKR | Not used, per instruction | Broker reconciliation **not verified** |

**Deployed code is the same as `main` for the web service.** Every file changed between `a632625` (live) and `17d3f69` (main) is under `scripts/`, `.github/workflows/`, `apps_script/`, `docs/` or `tests/`. None is under `core/`, `routes/`, `main.py`, `config.py` or `env.py`. No Render redeploy is pending.

**Apps Script drift risk.** `apps_script/32_Risk_Watch.gs` changed on 11 Dec (#1233). I could not confirm that the live Apps Script project carries this version.

## 3. Architecture as verified

The data flows through these stages:

1. **Providers.** EODHD is primary. Yahoo chart and fundamentals, via yfinance, are the fallback.
2. **FastAPI on Render.** Version 8.14.8, 101 live routes, global auth enforced.
3. **GitHub Actions page sync.** `run_dashboard_sync` writes to Google Sheets. The four pages are Market_Leaders, Global_Markets, Commodities_FX and Mutual_Funds, plus My_Portfolio.
4. **Audits.** The decision-surface freshness and full-refresh coverage audits run after the sync.
5. **Release.** `release_decision_feed` promotes the decision feed from the final veto to EXECUTABLE.
6. **Downstream plans.** Today Action Plan, Exit Plan, Daily Plan, Evidence Board, News, and the learning and trial workflows.
7. **Prediction ledger.** The ledger, the tracker and the BigQuery views carry the prediction and evaluation pipeline.

The sources of truth and their controls were already documented in `docs/` and were not changed in this run.

## 4. Findings and metrics

### 4.1 Operational metrics

| Metric | Value | Window / denominator | Source |
|---|---|---|---|
| Workflow runs, success | 474 | 800 runs, 09:21–21:19 UTC 11 Dec | Actions API |
| Workflow runs, skipped (gated, by design) | 322 | same | same |
| Workflow runs, failure | **2** (0.42 % of 478 non-skipped) | same | same |
| Workflow runs, cancelled | 2 | same | same |
| Render HTTP 2xx | 1,644 | 24 h to 21:30 UTC | Render metrics |
| Render HTTP 401 / 499 / 5xx | 2 / 4 / **0** | same | same |
| Render memory, peak | 3.81 GB of 4.29 GB (**88.7 %**) | 24 h, 2 h buckets | same |
| Render CPU, mean of buckets | 0.004–0.32 CPU | same | same |
| Render server failures or restarts | 0 | 7 days | Render events |
| EODHD quota use at sync | 12.4–12.6 % | sync 48857517688 | sync log |

### 4.2 The two failures

1. **Release Decision Feed 48868573911** (20:25 UTC): `layout_fault` with `TimeoutError: The read operation timed out`.
   - It was a dispatched run, one minute after Release After Sync 48868445175 had already released the feed.
   - The run failed closed and wrote nothing.
   - **Root cause:** the release was the last Sheets reader on the 1.4.1 schedule, which gives one retry after 5 s. The audits beside it wait 30 s and then 60 s.
   - **Status: APPLIED (branch) · TESTED. Not yet merged.**
2. **Workflow Repair Regression 48772620923** (11:23 UTC): its post-merge audit step failed once. The next four runs passed (10:53, 12:16, 12:34 and later). This is transient, so no change was made. **Status: FOUND.**

### 4.3 Data refresh (last full sync, run 48857517688, started 19:22 UTC)

| Page | Status | Rows written |
|---|---|---|
| Market_Leaders | SUCCESS | 255 |
| Global_Markets | SUCCESS | 6,562 (60 retired symbols excluded) |
| Commodities_FX | SUCCESS | 453 |
| Mutual_Funds | SUCCESS | 2,422 (52 retired symbols excluded) |
| My_Portfolio | SUCCESS | 8 |

- The final upstream verdict was `EXECUTABLE` (ML, GM, CFX and MF all OK), and `readiness_committed=true`.
- **Intermediate states during the run.** Interim legs showed `NOT_ACTIONABLE(aged:…)` while pages were still being refreshed. This is the expected behaviour of the interim state.

### 4.4 Provider noise (FOUND, already controlled)

- **What the logs show.** Render error logs carry many yfinance `HTTP 401 Invalid Crumb` and `possibly delisted; no price data found` lines for US ETFs and small caps.
- **Already handled in code.** `core/providers/yahoo_fundamentals_provider.py` documents this as a Yahoo-side crumb block. A circuit breaker handles it (`_AUTH_BLOCK_MARKERS`), and EODHD stays the primary source.
- **No new defect.** Open PR #924 targets the history-404 part.

### 4.5 Not verified (BLOCKED)

The following were not verified in this run:

- Cell-level checks: SAR consolidation, FX rate and direction, cost basis, P&L split, and `Portfolio_Decision`/`Top_10` content.
- The Apps Script triggers, executions and quotas.
- Every page of the dashboard.
- The broker reconciliation.
- Forecast calibration and sample sizes. These live in BigQuery views that this session cannot query.

No claim is made about any of them.

### 4.6 Local test run (context, not a defect claim)

- **Setup.** Full suite under local Python 3.13 with `requirements.txt` installed. Production runs 3.11.9.
- **Result.** 9,349 passed, 71 failed, 37 errors. The errors are mostly `ImportError` or `ModuleNotFoundError`, which comes from this environment.
- **CI on `main` is green.** CI run 48869630523 passed, so CI stays authoritative.
- **Suites touched by the change:** 430 passed, 14 skipped.

## 5. Implementation register

| # | Item | Root cause | Files | Commit / PR | Tests | Production verification | Rollback | Status |
|---|---|---|---|---|---|---|---|---|
| 1 | Release key-block read time-out waits 30 s / 60 s, twice | The 1.4.1 retry came 5 s later, inside the same busy-workbook window; the audits already used `sheets_quota.READ_WAITS` | `scripts/release_decision_feed.py` (1.5.0 → 1.5.1), `scripts/verify_deployment.py` (pin), `.github/workflows/ci.yml` (lean lane), 5 test files, commit sheet in `docs/evidence/` | `efdd73d`, [PR #1243](https://github.com/emadsaberbahbah-coder/tadawul-fast/pull/1243) (draft) | New `tests/test_release_read_timeout_wait.py` + case n30b; 131 + 299 passed locally; CI pending on PR | Pending merge. First check: a `Release*` run log showing `"read_retries"` with waits of 30 / 60 on a time-out | Revert the commit, or set env `TFB_RELEASE_READ_TIMEOUT_WAIT=0` | APPLIED (branch) · TESTED |

Nothing was deployed to Render. This change runs only in GitHub Actions.

## 6. Prioritised remaining backlog

| Priority | Item | Impact | Dependency | Acceptance criteria | Effort |
|---|---|---|---|---|---|
| High | Merge #1243 after CI | Removes one known red-run class from the release | Owner review | CI green; next timed-out release read succeeds or fails only after 30 s + 60 s waits | 5 min |
| High | Broker reconciliation at one cutoff | SAR totals and P&L cannot be called financially consistent without it | Owner supplies an IBKR statement or export | Holdings, quantities, cash and cost basis tie out within a documented tolerance, in SAR and in the trading currency | 1–2 h |
| High | Confirm the Apps Script project matches the repo (esp. `32_Risk_Watch.gs` 1.1.0, #1233) | Risk Watch e-mails may run an older rule | Apps Script access (clasp or editor) | The deployed file version line equals the repo's | 15 min |
| Medium | Set the Render health check path to `/health` (currently empty) | Without it, Render can promote a deploy that boots but does not serve | Render dashboard → Settings | `healthCheckPath=/health`; the next deploy goes live only after 200 | 5 min, no cost |
| Medium | Watch Render memory (peak 88.7 % of 4 GB) | Risk of an OOM restart during a heavy sync | None | Peak under 80 %, or a documented headroom decision; no `server_failed` events | 1–2 h investigation |
| Medium | Close or rebase the 20 stale open PRs (#846–#1133) | Several reuse version numbers that `main` has since taken (e.g. #915 `track_performance 6.56.0`) | Owner decision | Each PR is merged, rebased with a new version, or closed with a reason | 1 h |
| Medium | Re-run this audit with Sheets read access and BigQuery access | Covers §4.5: SAR, FX, cost basis, recommendation evidence, calibration | Sheets and BigQuery connectors | Each check reports source, timestamp, denominator and tolerance | 2–3 h |
| Enhancement | Dashboard page review | Content, labels and freshness indicators | Dashboard sign-in for the reviewer | Per-page findings with screenshots | 1–2 h |

## 7. Final verdict

| Question | Verdict | Basis |
|---|---|---|
| Operationally healthy? | **Yes, with one transient defect class repaired (pending merge)** | Render 200 with 0 5xx in 24 h; 0 server failures in 7 days; 2 of 478 non-skipped runs failed and both are explained; last full sync and release succeeded |
| Financially consistent (SAR, FX, P&L)? | **Not verified in this run** | No cell-level Sheets access and no broker statement (§4.5) |
| Sufficiently validated for recommendation use? | **Usable as decision input only** | The automated publication gates passed. Reconciliation and calibration were not re-verified here. No profit or accuracy claim is made |
