# Commit sheet: portfolio_evidence 1.0.1 (F1 portfolio evidence, F2 trial C-3), stage 1

Date: 17 Dec 2026. Branch `claude/portfolio-evidence`. Version 1.0.0 was frozen earlier the same evening and never ran. 1.0.1 is its dated amendment, which applies ChatGPT's review B1–B10, its rulings R-1 and R-2, and the stage-1 conditions agreed for this build.

## Why

On 17 Dec the owner asked why the system cannot select the best investments. The review was done with ChatGPT the same evening. Its central finding is that call-by-call averages count a name every day it stays on the list, so they cannot show whether the system chooses better securities.

This build holds each recommendation arm as a real portfolio:

- four staggered weekly cohorts of at most two names;
- 10% a slot;
- sector caps and whole shares;
- v6 costs and net dividends.

Each arm is measured against its own exposure-matched SPY book. That separates selection from market exposure, repetition, costs and constraints. The build also registers trial C-3 (C-2 plus persistence on the list).

## Staging (agreed with ChatGPT)

| Stage | What | State |
|---|---|---|
| 1 | The history replay (formations 4 Sep–11 Dec, in-sample, diagnostic) with every correction that applies to it | This PR |
| 2 | A dedicated pre-open research capture of the two tabs, in its own tables | Next |
| 3 | An archive of dividend events (with payment dates) and split events, then the forward record after ChatGPT's recheck | After stage 2 |

The forward record is held: `periods.forward_enabled` is false. While it is held, no run, scheduled or manual:

- freezes a session, bar or event;
- writes a forward row;
- issues a qualification verdict.

The forward start was re-registered prospectively, before 18 Dec, as the formation of 8 Jan 2027. Its five C-3 sessions are 4–8 Jan. The 104-week calendar runs from that formation and cannot slide.

## What changed from 1.0.0

- **B1 – calendar and ranking:**
  - The NYSE calendar for 2026–2028 is in the config, with the 13:00 early closes. SPY's sessions must equal it, or the run stops.
  - C-2 is ranked per session from that session's own records, using C-2's own conventions: eligible means not HIGH confidence, reliability below 80, and an analyst target present. Names are ranked by upside, then code; the first ceil(n/2) are kept.
  - The day-level rank in `v_c2_calls` is never read.
- **B2 – frozen lists:** the frozen lists carry each name's sector, issuer key and the session's regime. This machinery is held with the forward record.
- **B3 – exits:** they follow the research registry's lifecycle:
  - missing sessions 1–9: the holding is locked;
  - the tenth missing session: a provisional exit, marked at D1;
  - a returning bar restores the holding;
  - final after 63 missing sessions, with the cash available at the next execution open.
  - D0 and D2 are run whenever a provisional exit occurs. A bar with no volume counts as missing.
- **B4 – selections:** they are frozen at the formation close, using formation-close wealth and holdings.
  - An issuer held at the formation is never bought again at that open.
  - A missing open leaves the slot in cash; it is never replaced.
  - If a scheduled exit fails, the lowest-ranked new pick is dropped, so holdings never exceed eight.
- **B5 – the matched book:**
  - Financing is at an explicit 0% rate, and its largest financing and exposure are reported.
  - A missing SPY open leaves that week's matched leg unresolved.
  - SPY held is recorded as a holding, with its fee and dividends.
- **B6:** the equal-weight budget is divided only by calls not already held.
- **B7:** history books stop at the terminal execution open. Until that open occurs, the replay is labelled interim.
- **B8 – the promotion reading:**
  - It uses exactly the first 104 weeks of the fixed calendar, with unrounded statistics.
  - It requires: both compounded stress advantages positive; a drawdown no more than 2 points worse than the matched book, with the starting capital as the first peak; 30 distinct issuers with a completed C-3 investment; 26 genuine same-book differences; t ≥ 2; both bootstrap block lengths above zero.
  - The draw count is fixed at 49,999.
  - An unresolved matched leg or nonpositive benchmark wealth withholds qualification.
  - Each weekly row carries the formation that opened the week.
- **B9 – publication:** member rows are written before their session row. The session row binds its run, member count and SHA-256, and a reader stops on any mismatch. Bars and events are frozen at first sight. All of this is held with the forward record.
- **B10 – dividends and corporate actions:**
  - Dividends are paid on holdings held overnight into the ex-date.
  - An implied close-to-adjusted factor beyond 25% is a corporate action, never a dividend, and the holding is locked.
  - The provider restating frozen closes marks a corporate action.
- **R-2(b) – genuine differences:** C-3's funded selection is compared with the selection C-2's list would make on C-3's own book. The empty-book comparison is reported as a diagnostic.

The history replay uses two historical approximations, both labelled:

- the first-appearance capture vintage;
- dividend cash credited at the ex-date, because payment dates are not in the bars.

## ChatGPT's recheck of the first push (six corrections, all applied)

1. **History records at first appearance.** Each record's fields are taken as the archive first captured them. The analyst target ignores any signal stamped at or after the execution open, and late records are counted.
2. **Valid observations.** A session is valid for valuation when the close and the volume are both positive. It is valid for execution only when the open is positive as well.
3. **Matched SPY book.** A missing SPY open defers the matched trade to the next SPY open; zero and later closes are never used. That week's matched leg stays unresolved until then.
4. **Restoration and reconciliation.**
   - A holding is restored before exits when its bar returns on an execution day.
   - Terminal values and trade results use the same marks.
   - Trade results reconcile to wealth, which is tested for every arm under D0, D1 and D2.
   - D0 and D2 are run for every affected arm.
5. **Genuine differences.** These compare funded selections on the same book under the same execution constraints.
6. **Config and workflow text.** Stale dates were removed, and the history's issuer identity is labelled code-level. Calendar coverage into January 2029 is required before activation.

## ChatGPT's second recheck (five corrections, all applied)

1. **Signal vintage.** Analyst targets now come from raw `signal_history`, taking each signal at its earliest version before a missing target is filtered. Checked on the archive today: 805 records, 768 with a target in the following 60 seconds and 636 with one in the preceding three days. These are the same counts as before.
2. **Restoration.** A holding is restored only by an executable open; a close alone never restores it at the open. Corporate actions are applied first, and they reach provisional holdings too.
3. **Matched-book dividends.** SPY dividends are reckoned on units held overnight before any queued trade runs. Queued sales are included and delayed purchases are excluded.
4. **No exit cash without a document.** The archive holds no primary documents, so a verified outage or a documented suspension cannot be told apart from an exit. A provisional holding therefore keeps its mark, never becomes cash, and is counted as a withheld final.
5. **Reporting and wording.** History late records are reported. The history's issuer identity is labelled code-level. Selection is worded as frozen at the simulated pre-open cutoff, from the wealth and holdings at the formation close.

## ChatGPT's third recheck (two calculation corrections and one wording fix, all applied)

1. **Corporate actions.** A holding keeps the effective mark it had when the action began until the action is resolved. For a provisional holding that is its scenario mark, and it is kept at every close and at the terminal open.
2. **Unresolved matched legs.** Any unresolved matched leg suppresses the arm's matched return, selection, timing and matched drawdown in the report, and it withholds qualification. This includes a matched sale still queued at the end. The weekly matched returns of affected weeks are left empty.
3. **Wording.** Every selection is now worded as frozen at the simulated pre-open cutoff.

In its fourth recheck ChatGPT asked for one more change. When a matched leg is unresolved, the reading now also suppresses every statistic against the matched book: the mean, t, stress advantage, drawdown comparison and bootstrap bounds. The statistics of C-3 against C-2 still stand. Unresolved weeks and queued sales are counted separately, and the change has a regression test. ChatGPT then cleared Stage 1 to merge once CI is green.

## Files

| File | What |
|---|---|
| `config/portfolio_evidence_v1.json` | 1.0.1, with the dated amendment. Pinned by SHA-256. |
| `scripts/portfolio_evidence.py` | 1.0.1, new. |
| `.github/workflows/portfolio_evidence.yml` | Runs Tuesday to Saturday at 07:17 UTC. Gate `TFB_PORTFOLIO_EVIDENCE` (default on). |
| `tests/test_portfolio_evidence.py` | 23 tests (P1–P10), invented codes only, including the unresolved-matched regression. Of 33 mutations, 32 are caught. The survivor blanks the reconciliation diagnostic itself; the reconciliation property is tested directly. |
| `.github/workflows/ci.yml` | 1.1.188, which runs the new tests. |
| `scripts/verify_deployment.py` | Pin `portfolio_evidence 1.0.1`. |

## First in-sample reading (local run of 1.0.0 logic, weekly valuation)

These figures are diagnostic only, from 4 Sep to 16 Dec:

| Arm | Return | Its matched SPY book |
|---|---|---|
| SPY held | −9.6% | – |
| C-2 | −10.7% | −8.5% |
| C-3 | −5.6% | −6.6% |

No selection skill is established. The losses come mainly from market exposure, about 2% of capital in costs, and a fat left tail among the highest-upside names. The exact figures will come from the first scheduled run.
